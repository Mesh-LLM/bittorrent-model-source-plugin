//! `model_source.v1` request handler implementing all 8 host operations:
//! `availability`, `resolve`, `search`, `describe`, `fetch`, `cancel`,
//! `read_range`, and `notify_cached`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use mesh_llm_plugin::PluginContext;
use mesh_llm_plugin::model_source::{
    ModelSourceAck, ModelSourceAvailability, ModelSourceCachedFile, ModelSourceDescription,
    ModelSourceFetchRequest, ModelSourceFetchResult, ModelSourceFetchedFile, ModelSourceFileInfo,
    ModelSourceRangeResult, ModelSourceRequest, ModelSourceResolvedUri, ModelSourceResponse,
    ModelSourceSearchHit, ModelSourceSearchResults,
};
use tokio::sync::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;

use crate::config::{BitTorrentPluginConfig, MeshSeedingMode, plugin_config_schema};
use crate::engine::download_torrent_files;
use crate::gossip::{
    GossipSnapshot, GossipStore, GossipTorrentHint, GossipTorrentIndex, TORRENT_HINTS_CHANNEL,
    TorrentHintMessage, now_unix_ms,
};
use crate::index::IndexRegistry;
use crate::range_reader::TorrentRangeReaderPool;
use crate::reference::{TorrentRef, normalize_torrent_path, validate_commit_sha};
use crate::seeding::MeshSeeder;
use crate::types::{TorrentCandidate, TorrentDownloadOptions, TorrentFileEntry};

/// Shared runtime state owned by the BitTorrent plugin process.
#[derive(Clone)]
pub struct PluginState {
    pub config: Arc<RwLock<BitTorrentPluginConfig>>,
    pub indexes: Arc<RwLock<IndexRegistry>>,
    pub gossip: Arc<GossipStore>,
    pub seeder: Arc<MeshSeeder>,
    pub range_pool: Arc<TorrentRangeReaderPool>,
    pub active_fetches: Arc<Mutex<HashMap<String, CancellationToken>>>,
    pub known_peers: Arc<RwLock<HashSet<String>>>,
    pub recent_hints: Arc<Mutex<HashMap<String, GossipTorrentHint>>>,
    pub bytes_downloaded: Arc<AtomicU64>,
}

impl Default for PluginState {
    fn default() -> Self {
        Self::new()
    }
}

impl PluginState {
    pub fn new() -> Self {
        let gossip = GossipStore::new();
        let default_cfg = BitTorrentPluginConfig::default();
        let gossip_index = Arc::new(GossipTorrentIndex::new(
            gossip.clone(),
            default_cfg.trust_mesh_gossip,
        ));
        let indexes = default_cfg
            .build_index_registry(gossip_index)
            .unwrap_or_default();
        Self {
            config: Arc::new(RwLock::new(default_cfg)),
            indexes: Arc::new(RwLock::new(indexes)),
            gossip,
            seeder: MeshSeeder::new(),
            range_pool: TorrentRangeReaderPool::new(),
            active_fetches: Arc::new(Mutex::new(HashMap::new())),
            known_peers: Arc::new(RwLock::new(HashSet::new())),
            recent_hints: Arc::new(Mutex::new(HashMap::new())),
            bytes_downloaded: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Reconfigure the plugin from host-supplied `[plugin.config]` JSON.
    pub async fn apply_config(&self, config: BitTorrentPluginConfig) -> Result<()> {
        let gossip_index = Arc::new(GossipTorrentIndex::new(
            self.gossip.clone(),
            config.trust_mesh_gossip,
        ));
        let registry = config.build_index_registry(gossip_index)?;
        *self.config.write().await = config;
        *self.indexes.write().await = registry;
        Ok(())
    }

    pub async fn status_snapshot(&self) -> serde_json::Value {
        let cfg = self.config.read().await.clone();
        let indexes = self.indexes.read().await;
        let active_downloads = self.active_fetches.lock().await.len();
        let peer_count = self.known_peers.read().await.len();
        let gossip: GossipSnapshot = self.gossip.snapshot();
        let seeding_count = self.seeder.seeding_count().await;
        let listen_addr = self.seeder.listen_addr().await.map(|a| a.to_string());
        let range_sessions = self.range_pool.open_count().await;

        serde_json::json!({
            "indexes": indexes.names(),
            "active_downloads": active_downloads,
            "bytes_downloaded": self.bytes_downloaded.load(Ordering::Relaxed),
            "mesh_peers": peer_count,
            "gossip": gossip,
            "mesh_seeding": cfg.mesh_seeding,
            "seeding_torrents": seeding_count,
            "seeding_listen_addr": listen_addr,
            "open_range_sessions": range_sessions,
            "enable_dht": cfg.enable_dht,
        })
    }

    pub async fn cancel_fetch(&self, fetch_id: &str) -> bool {
        let token = self.active_fetches.lock().await.remove(fetch_id);
        if let Some(token) = token {
            token.cancel();
            true
        } else {
            false
        }
    }
}

/// Dispatch a single `model_source.v1` request.
pub async fn handle_model_source_request(
    state: &PluginState,
    request: ModelSourceRequest,
    ctx: &mut PluginContext<'_>,
) -> Result<ModelSourceResponse> {
    match request {
        ModelSourceRequest::Availability {
            repo,
            revision,
            file,
        } => {
            let availability =
                handle_availability(state, &repo, revision.as_deref(), file.as_deref()).await;
            Ok(ModelSourceResponse::Availability(availability))
        }
        ModelSourceRequest::Resolve { uri, file } => {
            let resolved = handle_resolve(&uri, file.as_deref())?;
            Ok(ModelSourceResponse::Resolve(resolved))
        }
        ModelSourceRequest::Search { query, limit } => {
            let results = handle_search(state, &query, limit);
            Ok(ModelSourceResponse::Search(results))
        }
        ModelSourceRequest::Describe {
            repo,
            revision,
            branch,
        } => {
            let desc =
                handle_describe(state, &repo, revision.as_deref(), branch.as_deref()).await?;
            Ok(ModelSourceResponse::Describe(desc))
        }
        ModelSourceRequest::Fetch(fetch) => {
            let result = handle_fetch(state, fetch).await?;
            Ok(ModelSourceResponse::Fetch(result))
        }
        ModelSourceRequest::Cancel { fetch_id } => {
            let accepted = state.cancel_fetch(&fetch_id).await;
            Ok(ModelSourceResponse::Cancel(ModelSourceAck { accepted }))
        }
        ModelSourceRequest::ReadRange {
            repo,
            revision,
            file,
            offset,
            length,
        } => {
            let result = handle_read_range(state, &repo, &revision, &file, offset, length).await?;
            Ok(ModelSourceResponse::ReadRange(result))
        }
        ModelSourceRequest::NotifyCached {
            repo,
            revision,
            direct_uri,
            files,
        } => {
            handle_notify_cached(
                state,
                repo.as_deref(),
                revision.as_deref(),
                direct_uri.as_deref(),
                &files,
                ctx,
            )
            .await;
            Ok(ModelSourceResponse::NotifyCached(ModelSourceAck {
                accepted: true,
            }))
        }
    }
}

async fn handle_availability(
    state: &PluginState,
    repo: &str,
    revision: Option<&str>,
    file: Option<&str>,
) -> ModelSourceAvailability {
    let indexes = state.indexes.read().await.clone();
    let candidates = indexes.resolve_repo(repo, revision).await;
    let Some(best) = select_best_candidate(&candidates, revision, file) else {
        return ModelSourceAvailability::default();
    };

    let size_bytes = file
        .and_then(|f| best.find_file(f).and_then(|entry| entry.size_bytes))
        .or_else(|| {
            let sum: u64 = best.files.iter().filter_map(|f| f.size_bytes).sum();
            (sum > 0).then_some(sum)
        });
    let mut metadata = BTreeMap::new();
    metadata.insert("source_index".into(), serde_json::json!(best.source_index));
    if let Some(seeders) = best.seeders {
        metadata.insert("seeders".into(), serde_json::json!(seeders));
    }
    if !best.direct_peers.is_empty() {
        metadata.insert(
            "mesh_peers".into(),
            serde_json::json!(best.direct_peers.len()),
        );
    }
    if let Some(v2) = best.infohash_v2.as_deref() {
        metadata.insert("infohash_v2".into(), serde_json::json!(v2));
    }

    let summary = match best.seeders {
        Some(seeders) => Some(format!(
            "BitTorrent via {} ({seeders} seeders)",
            best.source_index
        )),
        None => Some(format!("BitTorrent via {}", best.source_index)),
    };

    ModelSourceAvailability {
        listed: true,
        revision: best.revision.clone(),
        content_id: best.canonical_infohash().map(str::to_string),
        size_bytes,
        license_gate: Some(false),
        summary,
        metadata,
    }
}

fn handle_resolve(uri: &str, file: Option<&str>) -> Result<ModelSourceResolvedUri> {
    let parsed = TorrentRef::parse(uri).context("parse BitTorrent direct URI")?;
    let primary = file
        .map(normalize_torrent_path)
        .filter(|s| !s.is_empty())
        .or_else(|| parsed.file_path.as_deref().map(normalize_torrent_path));
    let mut metadata = BTreeMap::new();
    if let Some(v2) = parsed.infohash_v2.as_deref() {
        metadata.insert("infohash_v2".into(), serde_json::json!(v2));
    }
    if !parsed.trackers.is_empty() {
        metadata.insert("trackers".into(), serde_json::json!(parsed.trackers.len()));
    }
    Ok(ModelSourceResolvedUri {
        content_id: parsed.infohash_v1,
        immutable: true,
        primary_relative_path: primary,
        size_bytes: None,
        metadata,
    })
}

fn handle_search(state: &PluginState, query: &str, limit: u32) -> ModelSourceSearchResults {
    let needle = query.trim().to_ascii_lowercase();
    let max_hits = limit as usize;
    if needle.is_empty() || max_hits == 0 {
        return ModelSourceSearchResults::default();
    }

    let mut hits = Vec::new();
    for hint in state.gossip.list_all_hints() {
        if hits.len() >= max_hits {
            break;
        }
        let repo_match = hint
            .repo
            .as_deref()
            .is_some_and(|r| r.to_ascii_lowercase().contains(&needle));
        let file_match = hint
            .files
            .iter()
            .any(|f| f.path.to_ascii_lowercase().contains(&needle));
        let ih_match = hint.infohash_v1.contains(&needle);
        if !repo_match && !file_match && !ih_match {
            continue;
        }

        let primary_file = hint.files.first().map(|f| f.path.as_str());
        let model_ref = match (hint.repo.as_deref(), primary_file) {
            (Some(repo), Some(file)) => format!("{repo}/{file}"),
            (Some(repo), None) => repo.to_string(),
            (None, Some(file)) => format!("bt://{}/{file}", hint.infohash_v1),
            (None, None) => format!("bt://{}", hint.infohash_v1),
        };
        let total_size: u64 = hint.files.iter().filter_map(|f| f.size_bytes).sum();
        let mut metadata = BTreeMap::new();
        metadata.insert("infohash_v1".into(), serde_json::json!(hint.infohash_v1));
        if hint.bt_peer_addr.is_some() {
            metadata.insert("mesh_seeded".into(), serde_json::json!(true));
        }

        hits.push(ModelSourceSearchHit {
            model_ref,
            name: hint.repo.clone(),
            description: Some("Mesh-gossiped BitTorrent swarm".to_string()),
            size_bytes: (total_size > 0).then_some(total_size),
            revision: hint.revision.clone(),
            metadata,
        });
    }

    ModelSourceSearchResults { hits }
}

async fn handle_describe(
    state: &PluginState,
    repo: &str,
    revision: Option<&str>,
    branch: Option<&str>,
) -> Result<ModelSourceDescription> {
    let indexes = state.indexes.read().await.clone();
    let candidates = indexes.resolve_repo(repo, revision).await;
    let best = select_best_candidate(&candidates, revision, None)
        .with_context(|| format!("no BitTorrent swarm found for {repo}"))?;

    // Commit-membership authority rule (spec Section 7):
    // - Never allow untrusted gossip to vouch for an unpinned branch on its own.
    // - An HTTP index (or explicitly trusted mesh gossip) matching the requested
    //   pinned commit vouches for `branch_contains_commit = Some(true)` when
    //   `branch` is requested and the candidate carries a valid 40-hex commit.
    let branch_contains_commit = match branch {
        Some(_) => {
            let has_authoritative_source = best.source_index != "gossip" || best.trusted_manifest;
            let requested_commit = revision.and_then(|r| validate_commit_sha(r).ok());
            if has_authoritative_source
                && requested_commit.is_some()
                && best.revision == requested_commit
            {
                Some(true)
            } else {
                None
            }
        }
        None => None,
    };

    let files = best
        .files
        .iter()
        .map(|entry| ModelSourceFileInfo {
            path: entry.path.clone(),
            size_bytes: entry.size_bytes,
            sha256: entry.sha256.clone(),
        })
        .collect();

    Ok(ModelSourceDescription {
        revision: best.revision.clone(),
        files,
        branch_contains_commit,
    })
}

async fn handle_fetch(
    state: &PluginState,
    fetch: ModelSourceFetchRequest,
) -> Result<ModelSourceFetchResult> {
    let dest_dir = PathBuf::from(&fetch.dest_dir);
    if !dest_dir.is_dir() {
        bail!(
            "host staging directory does not exist: {}",
            dest_dir.display()
        );
    }

    let cfg = state.config.read().await.clone();
    let fetch_id = fetch
        .fetch_id
        .clone()
        .unwrap_or_else(|| format!("bt-{}", uuid::Uuid::new_v4()));
    let cancel_token = CancellationToken::new();
    state
        .active_fetches
        .lock()
        .await
        .insert(fetch_id.clone(), cancel_token.clone());

    let outcome = execute_fetch(state, &cfg, &fetch, &dest_dir, cancel_token).await;
    state.active_fetches.lock().await.remove(&fetch_id);
    outcome
}

async fn execute_fetch(
    state: &PluginState,
    cfg: &BitTorrentPluginConfig,
    fetch: &ModelSourceFetchRequest,
    dest_dir: &Path,
    cancel_token: CancellationToken,
) -> Result<ModelSourceFetchResult> {
    let (mut candidate, target_files, repo_name) = if let Some(uri) = fetch.direct_uri.as_deref() {
        let parsed = TorrentRef::parse(uri).context("parse direct BitTorrent URI")?;
        let mut targets = Vec::new();
        if let Some(f) = fetch.file.as_deref().filter(|s| !s.trim().is_empty()) {
            targets.push(normalize_torrent_path(f));
        } else if let Some(f) = parsed.file_path.as_deref() {
            targets.push(normalize_torrent_path(f));
        }
        let candidate = parsed.into_candidate();
        (candidate, targets, None)
    } else {
        let repo = fetch
            .repo
            .as_deref()
            .context("fetch request missing both direct_uri and repo")?;
        let indexes = state.indexes.read().await.clone();
        let candidates = indexes.resolve_repo(repo, fetch.revision.as_deref()).await;
        let targets = requested_target_files(fetch);
        let best =
            select_best_candidate_for_files(&candidates, fetch.revision.as_deref(), &targets)
                .with_context(|| {
                    format!("no BitTorrent swarm satisfies requested files for {repo}")
                })?;
        (best.clone(), targets, Some(repo.to_string()))
    };

    // Strip BEP-19 web-seeds if policy forbids them.
    if !cfg.allow_web_seeds
        && let Some(magnet) = candidate.magnet.as_deref()
    {
        candidate.magnet = Some(crate::reference::strip_web_seeds_from_magnet(magnet));
    }

    // Pool any live direct mesh peer addresses for this infohash from gossip.
    if let Some(ih) = candidate.canonical_infohash() {
        for addr in state.gossip.direct_peers_for_infohash(ih) {
            if !candidate.direct_peers.contains(&addr) {
                candidate.direct_peers.push(addr);
            }
        }
    }

    let mut options = TorrentDownloadOptions::new(dest_dir.to_path_buf());
    options.target_files = target_files;
    options.enable_dht = cfg.enable_dht;
    options.disable_trackers = cfg.disable_trackers;
    options.enable_lsd = cfg.enable_lsd;
    options.max_upload_bytes_per_sec = cfg.max_upload_bytes_per_sec;
    options.stall_timeout = cfg.stall_timeout();
    options.initial_peers = candidate.direct_peers.clone();
    options.cancel_token = Some(cancel_token);
    if options.target_files.is_empty() && fetch.direct_uri.is_some() {
        // Select the primary GGUF file automatically on bare magnets instead
        // of pulling an entire 200 GiB multi-quant repository.
        options.file_selector = Some(Arc::new(select_primary_gguf_for_direct_uri));
    }

    let download = download_torrent_files(&candidate, &options).await?;
    state
        .bytes_downloaded
        .fetch_add(download.total_bytes, Ordering::Relaxed);

    let mut out_files = Vec::with_capacity(download.files.len());
    let mut hint_files = Vec::with_capacity(download.files.len());
    for file in &download.files {
        let rel = normalize_torrent_path(&file.relative_path.to_string_lossy());
        let staged_rel = file
            .staged_path
            .strip_prefix(dest_dir)
            .with_context(|| {
                format!(
                    "staged file {} is outside host dest_dir {}",
                    file.staged_path.display(),
                    dest_dir.display()
                )
            })?
            .to_string_lossy()
            .replace('\\', "/");
        let sha256 = file.expected_sha256.clone();
        hint_files.push(TorrentFileEntry {
            path: rel.clone(),
            size_bytes: Some(file.size_bytes),
            sha256: sha256.clone(),
            merkle_root: None,
        });
        out_files.push(ModelSourceFetchedFile {
            relative_path: rel,
            staged_path: staged_rel,
            size_bytes: Some(file.size_bytes),
            sha256,
        });
    }

    // Remember this torrent so a subsequent `notify_cached` can gossip the
    // verified infohash to mesh peers.
    let hint = GossipTorrentHint {
        repo: repo_name,
        revision: candidate.revision.clone(),
        infohash_v1: download.infohash_v1.clone(),
        infohash_v2: download.infohash_v2.clone(),
        files: hint_files,
        trackers: candidate.trackers.clone(),
        bt_peer_addr: None,
        announced_at_unix_ms: now_unix_ms(),
    };
    state.recent_hints.lock().await.insert(
        recent_hint_key(fetch.repo.as_deref(), fetch.direct_uri.as_deref()),
        hint,
    );

    let primary_relative_path = out_files.first().map(|f| f.relative_path.clone());
    Ok(ModelSourceFetchResult {
        revision: candidate.revision,
        content_id: Some(download.infohash_v1),
        files: out_files,
        primary_relative_path,
        total_bytes: download.total_bytes,
        elapsed_ms: download.elapsed.as_millis().min(u128::from(u64::MAX)) as u64,
    })
}

async fn handle_read_range(
    state: &PluginState,
    repo: &str,
    revision: &str,
    file: &str,
    offset: u64,
    length: u64,
) -> Result<ModelSourceRangeResult> {
    let cfg = state.config.read().await.clone();
    let indexes = state.indexes.read().await.clone();
    let candidates = indexes.resolve_repo(repo, Some(revision)).await;
    let mut candidate = select_best_candidate(&candidates, Some(revision), Some(file))
        .with_context(|| format!("no BitTorrent swarm found for {repo}@{revision}/{file}"))?
        .clone();

    if let Some(ih) = candidate.canonical_infohash() {
        for addr in state.gossip.direct_peers_for_infohash(ih) {
            if !candidate.direct_peers.contains(&addr) {
                candidate.direct_peers.push(addr);
            }
        }
    }

    let mut options = TorrentDownloadOptions::new(std::env::temp_dir().join("mesh-llm-bt-range"));
    options.enable_dht = cfg.enable_dht;
    options.disable_trackers = cfg.disable_trackers;
    options.enable_lsd = cfg.enable_lsd;
    options.stall_timeout = cfg.stall_timeout();
    options.initial_peers = candidate.direct_peers.clone();

    let (bytes, total_size) = state
        .range_pool
        .read_range(&candidate, file, offset, length, &options)
        .await?;
    let data_base64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
    Ok(ModelSourceRangeResult {
        data_base64,
        total_size: Some(total_size),
    })
}

async fn handle_notify_cached(
    state: &PluginState,
    repo: Option<&str>,
    revision: Option<&str>,
    direct_uri: Option<&str>,
    files: &[ModelSourceCachedFile],
    ctx: &mut PluginContext<'_>,
) {
    let cfg = state.config.read().await.clone();
    let mut hints_to_broadcast = Vec::new();

    // 1. Opt-in mesh-local seeding: create/serve a local torrent and advertise
    //    `bt_peer_addr` over `mesh_channel("torrent-hints")`.
    if cfg.mesh_seeding == MeshSeedingMode::Mesh {
        for file in files {
            let path = Path::new(&file.cached_path);
            match state
                .seeder
                .seed_cached_file(
                    &cfg,
                    repo,
                    revision,
                    &file.relative_path,
                    path,
                    file.sha256.clone(),
                )
                .await
            {
                Ok(Some(hint)) => {
                    if let Ok(saved) = state.gossip.record_local_hint(hint) {
                        hints_to_broadcast.push(saved);
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        file = %file.relative_path,
                        error = %err,
                        "failed to start mesh-local seeding for cached model"
                    );
                }
            }
        }
    } else if cfg.gossip_enabled {
        // 2. Seeding disabled, gossip enabled: re-announce verified infohash from
        //    our recent BitTorrent fetch (no bt_peer_addr) so peers learn the swarm.
        let key = recent_hint_key(repo, direct_uri);
        if let Some(mut hint) = state.recent_hints.lock().await.remove(&key) {
            if let Some(rev) = revision.and_then(|r| validate_commit_sha(r).ok()) {
                hint.revision = Some(rev);
            }
            if let Ok(saved) = state.gossip.record_local_hint(hint) {
                hints_to_broadcast.push(saved);
            }
        }
    }

    if !cfg.gossip_enabled || hints_to_broadcast.is_empty() {
        return;
    }

    let peers: Vec<String> = state.known_peers.read().await.iter().cloned().collect();
    for hint in hints_to_broadcast {
        let message = TorrentHintMessage::Announce { hint };
        for peer_id in &peers {
            let _ = ctx
                .send_json_channel(TORRENT_HINTS_CHANNEL, peer_id, "announce", &message)
                .await;
        }
    }
}

fn recent_hint_key(repo: Option<&str>, direct_uri: Option<&str>) -> String {
    if let Some(uri) = direct_uri {
        format!("uri:{uri}")
    } else {
        format!("repo:{}", repo.unwrap_or(""))
    }
}

fn requested_target_files(fetch: &ModelSourceFetchRequest) -> Vec<String> {
    if !fetch.expected_files.is_empty() {
        return fetch
            .expected_files
            .iter()
            .map(|f| normalize_torrent_path(&f.path))
            .collect();
    }
    fetch
        .file
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(|f| vec![normalize_torrent_path(f)])
        .unwrap_or_default()
}

fn select_best_candidate<'a>(
    candidates: &'a [TorrentCandidate],
    revision: Option<&str>,
    file: Option<&str>,
) -> Option<&'a TorrentCandidate> {
    let pinned_commit = revision.and_then(|r| validate_commit_sha(r).ok());
    candidates
        .iter()
        .filter(|cand| {
            if let Some(want) = pinned_commit.as_deref()
                && cand.revision.as_deref() != Some(want)
            {
                return false;
            }
            if let Some(want_file) = file
                && !cand.files.is_empty()
                && cand.find_file(want_file).is_none()
            {
                return false;
            }
            true
        })
        .max_by_key(|cand| {
            (
                cand.trusted_manifest,
                !cand.direct_peers.is_empty(),
                cand.torrent_url.is_some() || cand.torrent_bytes.is_some(),
                cand.seeders.unwrap_or(0),
            )
        })
}

fn select_best_candidate_for_files<'a>(
    candidates: &'a [TorrentCandidate],
    revision: Option<&str>,
    target_files: &[String],
) -> Option<&'a TorrentCandidate> {
    let pinned_commit = revision.and_then(|r| validate_commit_sha(r).ok());
    candidates
        .iter()
        .filter(|cand| {
            if let Some(want) = pinned_commit.as_deref()
                && cand.revision.as_deref() != Some(want)
            {
                return false;
            }
            if !cand.files.is_empty() && !target_files.is_empty() {
                return target_files.iter().all(|f| cand.find_file(f).is_some());
            }
            true
        })
        .max_by_key(|cand| {
            (
                cand.trusted_manifest,
                !cand.direct_peers.is_empty(),
                cand.torrent_url.is_some() || cand.torrent_bytes.is_some(),
                cand.seeders.unwrap_or(0),
            )
        })
}

fn select_primary_gguf_for_direct_uri(files: &[TorrentFileEntry]) -> Result<Vec<String>> {
    if files.len() == 1 {
        return Ok(vec![files[0].path.clone()]);
    }
    let mut ggufs: Vec<&TorrentFileEntry> = files
        .iter()
        .filter(|entry| {
            let lower = entry.path.to_ascii_lowercase();
            lower.ends_with(".gguf") && !lower.contains("mmproj")
        })
        .collect();
    if ggufs.is_empty() {
        bail!(
            "bare BitTorrent URI contains {} files and no .gguf model; pass --file <path>",
            files.len()
        );
    }
    // Prefer Q4_K_M if present, otherwise first alphabetically.
    ggufs.sort_by_key(|entry| {
        let upper = entry.path.to_ascii_uppercase();
        (!upper.contains("Q4_K_M"), entry.path.clone())
    });
    Ok(vec![ggufs[0].path.clone()])
}

/// Expose the config schema helper for `src/plugin.rs`.
pub fn manifest_config_schema(plugin_name: &str) -> mesh_llm_plugin::ManifestEntry {
    plugin_config_schema(plugin_name)
}

/// Default status freshness interval for `plugin_status.v1`.
pub const STATUS_FRESH_FOR: Duration = Duration::from_secs(60);
