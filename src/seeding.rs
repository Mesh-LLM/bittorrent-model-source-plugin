//! Phase 2: Opt-in mesh-local BitTorrent seeding (`mesh_seeding = "mesh"`).
//!
//! Disabled by default. When enabled by the operator, this module maintains a
//! single shared `librqbit` seeding session listening on the configured TCP
//! port and creates/serves torrents for verified cached model files so other
//! mesh peers can swarm directly from `bt_peer_addr` without public trackers.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions,
};
use tokio::sync::Mutex;

use crate::config::{BitTorrentPluginConfig, MeshSeedingMode};
use crate::gossip::{GossipTorrentHint, now_unix_ms};
use crate::reference::normalize_torrent_path;
use crate::types::TorrentFileEntry;

/// Bounded number of concurrently seeded torrents in one plugin process.
const MAX_SEEDING_TORRENTS: usize = 32;

/// Metadata for an actively seeded torrent.
#[derive(Clone, Debug)]
pub struct SeededTorrentInfo {
    pub infohash_v1: String,
    pub repo: Option<String>,
    pub revision: Option<String>,
    pub files: Vec<TorrentFileEntry>,
    pub peer_addr: SocketAddr,
}

/// Manages opt-in mesh-local BitTorrent seeding.
pub struct MeshSeeder {
    state: Mutex<MeshSeederInner>,
}

#[derive(Default)]
struct MeshSeederInner {
    session: Option<Arc<Session>>,
    listen_addr: Option<SocketAddr>,
    seeded: BTreeMap<String, SeededTorrentInfo>,
}

impl Default for MeshSeeder {
    fn default() -> Self {
        Self {
            state: Mutex::new(MeshSeederInner::default()),
        }
    }
}

impl MeshSeeder {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn seeding_count(&self) -> usize {
        self.state.lock().await.seeded.len()
    }

    pub async fn listen_addr(&self) -> Option<SocketAddr> {
        self.state.lock().await.listen_addr
    }

    /// Seed a verified local file (or directory of cached files) when
    /// `config.mesh_seeding == MeshSeedingMode::Mesh`, returning a
    /// [`GossipTorrentHint`] carrying this node's `bt_peer_addr`.
    pub async fn seed_cached_file(
        &self,
        config: &BitTorrentPluginConfig,
        repo: Option<&str>,
        revision: Option<&str>,
        relative_path: &str,
        cached_path: &Path,
        sha256: Option<String>,
    ) -> Result<Option<GossipTorrentHint>> {
        if config.mesh_seeding != MeshSeedingMode::Mesh {
            return Ok(None);
        }
        if !cached_path.is_file() {
            return Ok(None);
        }

        let mut guard = self.state.lock().await;
        if guard.seeded.len() >= MAX_SEEDING_TORRENTS {
            tracing::debug!(
                limit = MAX_SEEDING_TORRENTS,
                "mesh seeder at capacity; skipping additional torrent"
            );
            return Ok(None);
        }

        let (session, local_addr) = ensure_seeding_session(&mut guard, config).await?;
        let canonical = cached_path
            .canonicalize()
            .unwrap_or_else(|_| cached_path.to_path_buf());
        let parent_dir = canonical
            .parent()
            .context("cached file has no parent directory")?
            .to_path_buf();
        let size_bytes = std::fs::metadata(&canonical)?.len();

        let torrent_name = Path::new(relative_path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("model.gguf");
        let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
        let created = librqbit::create_torrent(
            &canonical,
            CreateTorrentOptions {
                name: Some(torrent_name),
                piece_length: Some(32 * 1024),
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

        if !guard.seeded.contains_key(&infohash_v1) {
            let add_opts = AddTorrentOptions {
                output_folder: Some(parent_dir.display().to_string()),
                overwrite: true,
                disable_trackers: true,
                ..Default::default()
            };
            session
                .add_torrent(AddTorrent::from_bytes(torrent_bytes), Some(add_opts))
                .await
                .context("register seeded torrent in mesh seeding session")?;
        }

        let advertised_addr = config.parsed_announce_addr().unwrap_or(local_addr);
        let file_entry = TorrentFileEntry {
            path: normalize_torrent_path(relative_path),
            size_bytes: Some(size_bytes),
            sha256,
            merkle_root: None,
        };
        let info = SeededTorrentInfo {
            infohash_v1: infohash_v1.clone(),
            repo: repo.map(str::to_string),
            revision: revision.map(str::to_string),
            files: vec![file_entry.clone()],
            peer_addr: advertised_addr,
        };
        guard.seeded.insert(infohash_v1.clone(), info);

        Ok(Some(GossipTorrentHint {
            repo: repo.map(str::to_string),
            revision: revision.map(str::to_string),
            infohash_v1,
            infohash_v2: None,
            files: vec![file_entry],
            trackers: Vec::new(),
            bt_peer_addr: Some(advertised_addr.to_string()),
            announced_at_unix_ms: now_unix_ms(),
        }))
    }

    pub async fn shutdown(&self) {
        let session = {
            let mut guard = self.state.lock().await;
            guard.seeded.clear();
            guard.listen_addr = None;
            guard.session.take()
        };
        if let Some(session) = session {
            session.stop().await;
        }
    }
}

async fn ensure_seeding_session(
    inner: &mut MeshSeederInner,
    config: &BitTorrentPluginConfig,
) -> Result<(Arc<Session>, SocketAddr)> {
    if let (Some(session), Some(addr)) = (inner.session.as_ref(), inner.listen_addr) {
        return Ok((session.clone(), addr));
    }

    let seed_root = std::env::temp_dir().join(format!("mesh-llm-bt-seed-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&seed_root)?;
    let listen_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), config.listen_port);

    let mut opts = SessionOptions {
        dht: None,
        disable_trackers: true,
        persistence: None,
        fastresume: false,
        disable_local_service_discovery: !config.enable_lsd,
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr,
            ipv4_only: true,
            enable_upnp_port_forwarding: false,
            ..Default::default()
        }),
        ..Default::default()
    };
    if config.max_upload_bytes_per_sec > 0 {
        let clamped = config.max_upload_bytes_per_sec.min(u64::from(u32::MAX)) as u32;
        opts.ratelimits.upload_bps = NonZeroU32::new(clamped);
    }

    let session = Session::new_with_opts(seed_root, opts)
        .await
        .context("start mesh-local BitTorrent seeding session")?;
    let bound = session.listen_addr().unwrap_or(listen_addr);

    inner.session = Some(session.clone());
    inner.listen_addr = Some(bound);
    Ok((session, bound))
}
