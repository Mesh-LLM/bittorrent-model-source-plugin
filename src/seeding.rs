//! Phase 2: Opt-in mesh-local BitTorrent seeding (`mesh_seeding = "mesh"`).
//!
//! Disabled by default. When enabled by the operator, this module maintains a
//! single shared `librqbit` seeding session bound to `config.listen_addr` and
//! serves verified cached model files from a private hardlinked (or copied)
//! seeding view — never writing into the host's canonical Hugging Face `blobs/`
//! directory.
//!
//! Note: any peer that knows a seeded torrent's infohash and can reach the
//! bound TCP port can download its pieces. Operators on public networks should
//! firewall `listen_port` to their private mesh/LAN or keep `mesh_seeding = "disabled"`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use librqbit::api::TorrentIdOrHash;
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions,
};
use tokio::sync::Mutex;

use crate::config::{BitTorrentPluginConfig, MeshSeedingMode};
use crate::gossip::{GossipTorrentHint, now_unix_ms};
use crate::reference::{is_safe_peer_addr, normalize_torrent_path, safe_relative_path};
use crate::types::TorrentFileEntry;

/// Bounded number of concurrently seeded torrents in one plugin process.
const MAX_SEEDING_TORRENTS: usize = 32;
/// Base timeout for local piece verification before seeding (scaled upward for large models).
const SEED_VERIFY_BASE_TIMEOUT_SECS: u64 = 120;
const SEED_VERIFY_MAX_TIMEOUT_SECS: u64 = 30 * 60;
/// Conservative local hashing throughput assumption (25 MiB/s) for sizing verify timeout.
const SEED_VERIFY_BYTES_PER_SEC: u64 = 25 * 1024 * 1024;

/// Input file description for seeding verified local files.
#[derive(Clone, Debug)]
pub struct SeedFileInput {
    pub relative_path: String,
    pub cached_path: PathBuf,
    pub sha256: Option<String>,
}

/// Metadata for an actively seeded torrent.
#[derive(Clone, Debug)]
pub struct SeededTorrentInfo {
    pub torrent_id: usize,
    pub infohash_v1: String,
    pub repo: Option<String>,
    pub revision: Option<String>,
    pub files: Vec<TorrentFileEntry>,
    pub peer_addr: Option<SocketAddr>,
    pub view_dir: PathBuf,
    pub last_used: Instant,
}

/// Manages opt-in mesh-local BitTorrent seeding.
pub struct MeshSeeder {
    max_torrents: usize,
    state: Mutex<MeshSeederInner>,
}

#[derive(Default)]
struct MeshSeederInner {
    session: Option<Arc<Session>>,
    seed_root: Option<PathBuf>,
    listen_addr: Option<SocketAddr>,
    seeded: BTreeMap<String, SeededTorrentInfo>,
    evicted_infohashes: Vec<String>,
}

impl Default for MeshSeeder {
    fn default() -> Self {
        Self {
            max_torrents: MAX_SEEDING_TORRENTS,
            state: Mutex::new(MeshSeederInner::default()),
        }
    }
}

impl MeshSeeder {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Construct a seeder with an explicit LRU capacity (used in tests).
    pub fn with_max_torrents(max_torrents: usize) -> Arc<Self> {
        Arc::new(Self {
            max_torrents: max_torrents.max(1),
            state: Mutex::new(MeshSeederInner::default()),
        })
    }

    pub async fn seeding_count(&self) -> usize {
        self.state.lock().await.seeded.len()
    }

    pub async fn listen_addr(&self) -> Option<SocketAddr> {
        self.state.lock().await.listen_addr
    }

    /// Drain infohashes of recently LRU-evicted seeded torrents so callers can
    /// prune corresponding local gossip hints.
    pub async fn take_evicted_infohashes(&self) -> Vec<String> {
        std::mem::take(&mut self.state.lock().await.evicted_infohashes)
    }

    /// Seed one verified cached file when `config.mesh_seeding == MeshSeedingMode::Mesh`.
    pub async fn seed_cached_file(
        &self,
        config: &BitTorrentPluginConfig,
        repo: Option<&str>,
        revision: Option<&str>,
        relative_path: &str,
        cached_path: &Path,
        sha256: Option<String>,
    ) -> Result<Option<GossipTorrentHint>> {
        self.seed_cached_files(
            config,
            repo,
            revision,
            &[SeedFileInput {
                relative_path: relative_path.to_string(),
                cached_path: cached_path.to_path_buf(),
                sha256,
            }],
        )
        .await
    }

    /// Seed a batch of verified local files (for example a primary GGUF + split
    /// shards or sidecars) as a single torrent from a private hardlinked view.
    ///
    /// Hashing (`librqbit::create_torrent`) runs outside the seeder lock so
    /// concurrent `status` calls never stall. Waits for `librqbit` piece
    /// verification to reach 100% before returning a [`GossipTorrentHint`].
    pub async fn seed_cached_files(
        &self,
        config: &BitTorrentPluginConfig,
        repo: Option<&str>,
        revision: Option<&str>,
        inputs: &[SeedFileInput],
    ) -> Result<Option<GossipTorrentHint>> {
        if config.mesh_seeding != MeshSeedingMode::Mesh || inputs.is_empty() {
            return Ok(None);
        }

        // 1. Ensure the seeding session exists and obtain its private root dir.
        let (session, seed_root, bound_addr) = {
            let mut guard = self.state.lock().await;
            ensure_seeding_session(&mut guard, config).await?
        };

        // 2. Build a private per-torrent hardlinked view off the async runtime
        //    so multi-GB files never block tokio workers or duplicate bytes
        //    across filesystems (M-2).
        let view_dir = seed_root.join(format!("view-{}", uuid::Uuid::new_v4()));
        let mut view_guard = ViewDirGuard::new(view_dir.clone());
        let view_dir_for_task = view_dir.clone();
        let repo_for_task = repo.map(str::to_string);
        let inputs_for_task = inputs.to_vec();
        let (torrent_root, output_folder, torrent_name, file_entries, total_bytes) =
            tokio::task::spawn_blocking(move || {
                prepare_seeding_view(
                    &view_dir_for_task,
                    repo_for_task.as_deref(),
                    &inputs_for_task,
                )
            })
            .await
            .context("join seeding view preparation task")??;

        // 3. Hash & build metainfo OUTSIDE the lock with piece size scaled to
        //    total model size so even 100 GiB models stay well under the 32 MiB
        //    metainfo cap.
        let piece_length = select_piece_length(total_bytes);
        let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
        let created = librqbit::create_torrent(
            &torrent_root,
            CreateTorrentOptions {
                name: Some(&torrent_name),
                piece_length: Some(piece_length),
                trackers: Vec::new(),
            },
            &spawner,
        )
        .await
        .context("create BitTorrent metainfo for mesh seeding")?;
        let infohash_v1 = hex::encode(created.info_hash().0);
        let torrent_bytes = created
            .as_bytes()
            .context("serialize created torrent")?
            .to_vec();

        // 4. Register in session if not already seeding this exact infohash,
        //    and confirm 100% piece verification (bounded timeout) before advertising!
        let already_seeded = {
            let mut guard = self.state.lock().await;
            if let Some(existing) = guard.seeded.get_mut(&infohash_v1) {
                existing.last_used = Instant::now();
                true
            } else {
                false
            }
        };

        let mut added_torrent_id = None;
        if !already_seeded {
            added_torrent_id = Some(
                register_and_verify_seeded_torrent(
                    &session,
                    torrent_bytes,
                    &output_folder,
                    total_bytes,
                )
                .await?,
            );
        }

        let advertised_addr = select_advertised_peer_addr(config, bound_addr);
        let mut to_evict = Vec::new();
        if let Some(torrent_id) = added_torrent_id {
            view_guard.disarm();
            let mut guard = self.state.lock().await;
            while guard.seeded.len() >= self.max_torrents {
                if let Some(evict_key) = guard
                    .seeded
                    .iter()
                    .min_by_key(|(_, info)| info.last_used)
                    .map(|(k, _)| k.clone())
                {
                    if let Some(removed) = guard.seeded.remove(&evict_key) {
                        guard.evicted_infohashes.push(removed.infohash_v1.clone());
                        to_evict.push(removed);
                    }
                } else {
                    break;
                }
            }
            guard.seeded.insert(
                infohash_v1.clone(),
                SeededTorrentInfo {
                    torrent_id,
                    infohash_v1: infohash_v1.clone(),
                    repo: repo.map(str::to_string),
                    revision: revision.map(str::to_string),
                    files: file_entries.clone(),
                    peer_addr: advertised_addr,
                    view_dir,
                    last_used: Instant::now(),
                },
            );
        }

        // Remove evicted torrents from the live librqbit session BEFORE removing
        // their view directories so open descriptors and seeding stop cleanly (M4).
        for evicted in to_evict {
            let _ = session
                .delete(TorrentIdOrHash::Id(evicted.torrent_id), false)
                .await;
            let _ = std::fs::remove_dir_all(&evicted.view_dir);
        }

        Ok(Some(GossipTorrentHint {
            repo: repo.map(str::to_string),
            revision: revision.map(str::to_string),
            infohash_v1,
            infohash_v2: None,
            files: file_entries,
            trackers: Vec::new(),
            bt_peer_addr: advertised_addr.map(|a| a.to_string()),
            announced_at_unix_ms: now_unix_ms(),
        }))
    }

    pub async fn shutdown(&self) {
        let (session, seed_root) = {
            let mut guard = self.state.lock().await;
            guard.seeded.clear();
            guard.listen_addr = None;
            (guard.session.take(), guard.seed_root.take())
        };
        if let Some(session) = session {
            session.stop().await;
        }
        if let Some(root) = seed_root {
            let _ = std::fs::remove_dir_all(root);
        }
    }
}

struct ViewDirGuard {
    path: PathBuf,
    armed: bool,
}

async fn register_and_verify_seeded_torrent(
    session: &Arc<Session>,
    torrent_bytes: Vec<u8>,
    output_folder: &Path,
    total_bytes: u64,
) -> Result<usize> {
    let response = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                output_folder: Some(output_folder.display().to_string()),
                overwrite: true,
                disable_trackers: true,
                ..Default::default()
            }),
        )
        .await
        .context("register seeded torrent in mesh seeding session")?;
    let handle = response
        .into_handle()
        .context("seeder returned no handle")?;
    let torrent_id = handle.id();
    let verify_timeout = Duration::from_secs(
        SEED_VERIFY_BASE_TIMEOUT_SECS
            .saturating_add(total_bytes / SEED_VERIFY_BYTES_PER_SEC)
            .min(SEED_VERIFY_MAX_TIMEOUT_SECS),
    );
    if let Err(err) = tokio::time::timeout(verify_timeout, handle.wait_until_completed())
        .await
        .map_err(|_| anyhow::anyhow!("timed out verifying seeded torrent pieces"))
        .and_then(|res| res.context("verify seeded torrent pieces reached 100%"))
    {
        let _ = session.delete(TorrentIdOrHash::Id(torrent_id), false).await;
        return Err(err);
    }
    Ok(torrent_id)
}

impl ViewDirGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ViewDirGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

fn select_advertised_peer_addr(
    config: &BitTorrentPluginConfig,
    bound_addr: SocketAddr,
) -> Option<SocketAddr> {
    if let Some(explicit) = config.parsed_announce_addr()
        && is_safe_peer_addr(explicit, config.allow_loopback_peers)
    {
        return Some(explicit);
    }
    if is_safe_peer_addr(bound_addr, config.allow_loopback_peers) {
        return Some(bound_addr);
    }
    tracing::warn!(
        bound = %bound_addr,
        "mesh_seeding is enabled but no routable announce_addr is configured; omitting bt_peer_addr"
    );
    None
}

/// Choose a piece length that keeps metainfo well below 32 MiB even for 100+ GiB models.
pub fn select_piece_length(total_bytes: u64) -> u32 {
    const KIB: u32 = 1024;
    const MIB: u32 = 1024 * 1024;
    if total_bytes <= 16 * 1024 * 1024 {
        32 * KIB
    } else if total_bytes <= 256 * 1024 * 1024 {
        256 * KIB
    } else if total_bytes <= 4 * 1024 * 1024 * 1024 {
        2 * MIB
    } else {
        16 * MIB
    }
}

fn prepare_seeding_view(
    view_dir: &Path,
    repo: Option<&str>,
    inputs: &[SeedFileInput],
) -> Result<(PathBuf, PathBuf, String, Vec<TorrentFileEntry>, u64)> {
    std::fs::create_dir_all(view_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(view_dir, std::fs::Permissions::from_mode(0o700));
    }

    let mut entries = Vec::with_capacity(inputs.len());
    let mut total_bytes = 0u64;

    if inputs.len() == 1 && !inputs[0].relative_path.contains('/') {
        let input = &inputs[0];
        let safe_rel = safe_relative_path(&input.relative_path)?;
        let normalized = normalize_torrent_path(&safe_rel.to_string_lossy());
        let canonical = input
            .cached_path
            .canonicalize()
            .with_context(|| format!("resolve cached file {}", input.cached_path.display()))?;
        anyhow::ensure!(
            canonical.is_file(),
            "cached file {} is not a regular file",
            canonical.display()
        );
        let size = std::fs::metadata(&canonical)?.len();
        let target = view_dir.join(&safe_rel);
        link_or_copy_read_source(&canonical, &target)?;
        total_bytes = size;
        entries.push(TorrentFileEntry {
            path: normalized.clone(),
            size_bytes: Some(size),
            sha256: input.sha256.clone(),
            merkle_root: None,
        });
        return Ok((
            target,
            view_dir.to_path_buf(),
            normalized,
            entries,
            total_bytes,
        ));
    }

    let root_name = repo
        .and_then(|r| r.rsplit('/').next())
        .and_then(|seg| safe_relative_path(seg).ok())
        .and_then(|p| p.file_name().and_then(|n| n.to_str()).map(str::to_string))
        .filter(|s| !s.is_empty() && !s.contains(':'))
        .unwrap_or_else(|| "model".to_string());
    let content_dir = view_dir.join(&root_name);
    std::fs::create_dir_all(&content_dir)?;

    for input in inputs {
        let safe_rel = safe_relative_path(&input.relative_path)?;
        let normalized = normalize_torrent_path(&safe_rel.to_string_lossy());
        let canonical = input
            .cached_path
            .canonicalize()
            .with_context(|| format!("resolve cached file {}", input.cached_path.display()))?;
        if !canonical.is_file() {
            bail!("cached file {} is not a regular file", canonical.display());
        }
        let size = std::fs::metadata(&canonical)?.len();
        let target = content_dir.join(&safe_rel);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        link_or_copy_read_source(&canonical, &target)?;
        total_bytes = total_bytes.saturating_add(size);
        entries.push(TorrentFileEntry {
            path: normalized,
            size_bytes: Some(size),
            sha256: input.sha256.clone(),
            merkle_root: None,
        });
    }

    Ok((
        content_dir.clone(),
        content_dir,
        root_name,
        entries,
        total_bytes,
    ))
}

fn link_or_copy_read_source(src: &Path, dst: &Path) -> Result<()> {
    std::fs::hard_link(src, dst).with_context(|| {
        format!(
            "hardlink {} -> {} failed (mesh seeding requires plugin cache directory and model cache to be on the same filesystem to avoid duplicating multi-GB weights; set XDG_CACHE_HOME onto the model cache filesystem)",
            src.display(),
            dst.display()
        )
    })
}

async fn ensure_seeding_session(
    inner: &mut MeshSeederInner,
    config: &BitTorrentPluginConfig,
) -> Result<(Arc<Session>, PathBuf, SocketAddr)> {
    if let (Some(session), Some(root), Some(addr)) = (
        inner.session.as_ref(),
        inner.seed_root.as_ref(),
        inner.listen_addr,
    ) {
        return Ok((session.clone(), root.clone(), addr));
    }

    let seeding_base = private_plugin_cache_dir("seeding");
    sweep_dead_pid_dirs(&seeding_base, "session-");
    let seed_root = seeding_base.join(format!(
        "session-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&seed_root)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&seed_root, std::fs::Permissions::from_mode(0o700));
    }

    let bind_ip = config.parsed_listen_ip();
    let listen_addr = SocketAddr::new(bind_ip, config.listen_port);
    let ipv4_only = bind_ip.is_ipv4();

    let mut opts = SessionOptions {
        dht: None,
        disable_trackers: true,
        persistence: None,
        fastresume: false,
        disable_local_service_discovery: !config.enable_lsd,
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr,
            ipv4_only,
            enable_upnp_port_forwarding: false,
            ..Default::default()
        }),
        ..Default::default()
    };
    if config.max_upload_bytes_per_sec > 0 {
        let clamped = config.max_upload_bytes_per_sec.min(u64::from(u32::MAX)) as u32;
        opts.ratelimits.upload_bps = NonZeroU32::new(clamped);
    }

    let session = Session::new_with_opts(seed_root.clone(), opts)
        .await
        .context("start mesh-local BitTorrent seeding session")?;
    let bound = session.listen_addr().unwrap_or(listen_addr);

    inner.session = Some(session.clone());
    inner.seed_root = Some(seed_root.clone());
    inner.listen_addr = Some(bound);
    Ok((session, seed_root, bound))
}

/// Remove stale `<prefix><pid>-<uuid>` directories belonging to dead processes
/// without disturbing live concurrent plugin instances or parallel test runners.
pub(crate) fn sweep_dead_pid_dirs(root: &Path, prefix: &str) {
    let my_pid = std::process::id();
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(rest) = name_str.strip_prefix(prefix) else {
            continue;
        };
        let Some((pid_str, _)) = rest.split_once('-') else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<u32>() else {
            continue;
        };
        if pid == my_pid || is_pid_alive(pid) {
            continue;
        }
        let _ = std::fs::remove_dir_all(entry.path());
    }
}

fn is_pid_alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        Path::new("/proc").join(pid.to_string()).exists()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        // On platforms without `/proc`, avoid racing live sibling processes.
        true
    }
}

/// Private per-user cache directory for plugin runtime state (0700 on Unix).
pub(crate) fn private_plugin_cache_dir(subdir: &str) -> PathBuf {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".cache"))
        })
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("mesh-llm-bt-{}", std::process::id()))
        });
    let dir = base.join("mesh-llm-bittorrent").join(subdir);
    let _ = std::fs::create_dir_all(&dir);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    }
    dir
}
