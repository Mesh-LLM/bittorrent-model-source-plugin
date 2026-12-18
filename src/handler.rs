//! `model_source.v1` request handler implementing all 8 host operations:
//! `availability`, `resolve`, `search`, `describe`, `fetch`, `cancel`,
//! `read_range`, and `notify_cached`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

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
use crate::engine::{download_torrent_files, run_cancellable};
use crate::gossip::{
    GossipSnapshot, GossipStore, GossipTorrentHint, GossipTorrentIndex, TORRENT_HINTS_CHANNEL,
    TorrentHintMessage, now_unix_ms,
};
use crate::index::IndexRegistry;
use crate::range_reader::TorrentRangeReaderPool;
use crate::reference::{
    TorrentRef, normalize_torrent_path, strip_web_seeds_from_magnet, validate_commit_sha,
    validate_sha256,
};
use crate::seeding::{MeshSeeder, SeedFileInput};
use crate::types::{TorrentCandidate, TorrentDownloadOptions, TorrentFileEntry};

/// How long a recently fetched BitTorrent hint stays eligible for `notify_cached`
/// re-announcement when `mesh_seeding = "disabled"`.
const RECENT_HINT_TTL: Duration = Duration::from_secs(5 * 60);
/// Maximum cached recent-fetch hints retained awaiting `notify_cached`.
const MAX_RECENT_HINTS: usize = 64;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct RecentHintKey {
    target: String,
    sorted_paths: Vec<String>,
}

#[derive(Clone, Debug)]
struct RecentHintEntry {
    hint: GossipTorrentHint,
    recorded_at: Instant,
}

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
    recent_hints: Arc<Mutex<HashMap<RecentHintKey, RecentHintEntry>>>,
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
            default_cfg.allow_loopback_peers,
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

    /// Reconfigure the plugin from host-supplied `[plugin.settings]` JSON.
    pub async fn apply_config(&self, config: BitTorrentPluginConfig) -> Result<()> {
        let gossip_index = Arc::new(GossipTorrentIndex::new(
            self.gossip.clone(),
            config.trust_mesh_gossip,
            config.allow_loopback_peers,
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

fn is_manifest_authoritative(cand: &TorrentCandidate) -> bool {
    cand.source_index != "gossip" || cand.trusted_manifest
}

async fn handle_availability(
    state: &PluginState,
    repo: &str,
    revision: Option<&str>,
    file: Option<&str>,
) -> ModelSourceAvailability {
    let indexes = state.indexes.read().await.clone();
    let candidates: Vec<TorrentCandidate> = indexes
        .resolve_repo(repo, revision)
        .await
        .into_iter()
        .filter(is_manifest_authoritative)
        .collect();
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
    if let Some(spec) = best.packing_spec.as_deref() {
        metadata.insert("packing_spec".into(), serde_json::json!(spec));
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
        license_gate: None,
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
    // Trust boundary (C1): untrusted mesh gossip must never supply SHA-256
    // digests or commit revisions in `describe`.
    let candidates: Vec<TorrentCandidate> = indexes
        .resolve_repo(repo, revision)
        .await
        .into_iter()
        .filter(is_manifest_authoritative)
        .collect();
    let best = select_best_candidate(&candidates, revision, None)
        .with_context(|| format!("no trusted BitTorrent manifest found for {repo}"))?;

    // Branch membership (H4): return `Some(true)` ONLY when a non-gossip index
    // explicitly attests `branch` in `attested_branches` for the requested commit.
    let branch_contains_commit = match branch {
        Some(want_branch) => {
            let requested_commit = revision.and_then(|r| validate_commit_sha(r).ok());
            if best.source_index != "gossip"
                && requested_commit.is_some()
                && best.revision == requested_commit
                && best.attested_branches.iter().any(|b| b == want_branch)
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

struct PreparedFetchTarget {
    candidate: TorrentCandidate,
    target_files: Vec<String>,
    direct_selector: Option<String>,
    repo_name: Option<String>,
    authoritative_revision: Option<String>,
    host_expected_sha256: HashMap<String, String>,
}

async fn resolve_fetch_target(
    state: &PluginState,
    fetch: &ModelSourceFetchRequest,
) -> Result<PreparedFetchTarget> {
    if let Some(uri) = fetch.direct_uri.as_deref() {
        let parsed = TorrentRef::parse(uri).context("parse direct BitTorrent URI")?;
        let direct_selector = fetch
            .file
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| parsed.file_path.clone());
        return Ok(PreparedFetchTarget {
            candidate: parsed.into_candidate(),
            target_files: Vec::new(),
            direct_selector,
            repo_name: None,
            authoritative_revision: None,
            host_expected_sha256: HashMap::new(),
        });
    }

    let repo = fetch
        .repo
        .as_deref()
        .context("fetch request missing both direct_uri and repo")?;
    let indexes = state.indexes.read().await.clone();
    let candidates = indexes.resolve_repo(repo, fetch.revision.as_deref()).await;
    let targets = requested_target_files(fetch);
    let host_expected_sha256 = collect_host_expected_sha256(fetch, &targets)?;
    let pinned_commit = fetch
        .revision
        .as_deref()
        .and_then(|r| validate_commit_sha(r).ok());
    let host_pins_all = !targets.is_empty()
        && pinned_commit.is_some()
        && targets.iter().all(|f| host_expected_sha256.contains_key(f));

    let eligible: Vec<&TorrentCandidate> = candidates
        .iter()
        .filter(|cand| {
            candidate_eligible_for_repo_fetch(
                cand,
                pinned_commit.as_deref(),
                &targets,
                &host_expected_sha256,
                host_pins_all,
            )
        })
        .collect();

    let best = eligible
        .into_iter()
        .max_by_key(|cand| candidate_rank(cand))
        .with_context(|| {
            format!("no trusted BitTorrent swarm with verified digests satisfies {repo}")
        })?
        .clone();

    let authoritative_revision = pinned_commit
        .or_else(|| {
            best.revision
                .as_deref()
                .and_then(|r| validate_commit_sha(r).ok())
        })
        .context("BitTorrent repo fetch requires a validated 40-hex commit revision")?;

    Ok(PreparedFetchTarget {
        candidate: best,
        target_files: targets,
        direct_selector: None,
        repo_name: Some(repo.to_string()),
        authoritative_revision: Some(authoritative_revision),
        host_expected_sha256,
    })
}

fn candidate_eligible_for_repo_fetch(
    cand: &TorrentCandidate,
    pinned_commit: Option<&str>,
    targets: &[String],
    host_expected_sha256: &HashMap<String, String>,
    host_pins_all: bool,
) -> bool {
    let authoritative = is_manifest_authoritative(cand);
    if !authoritative && !host_pins_all {
        return false;
    }
    if let Some(want) = pinned_commit {
        if authoritative && cand.revision.as_deref() != Some(want) {
            return false;
        }
    } else if cand
        .revision
        .as_deref()
        .and_then(|r| validate_commit_sha(r).ok())
        .is_none()
    {
        return false;
    }

    if !cand.files.is_empty() && !targets.is_empty() {
        let files_present = targets.iter().all(|f| cand.find_file(f).is_some());
        if !files_present {
            return false;
        }
    }

    // Fail fast (M6 + C1): every requested repo file must have an authoritative
    // SHA-256 from either the host's expected_files or a trusted manifest.
    if targets.is_empty() {
        return authoritative
            && !cand.files.is_empty()
            && cand.files.iter().all(|f| f.sha256.is_some());
    }
    targets.iter().all(|target| {
        host_expected_sha256.contains_key(target)
            || (authoritative
                && cand
                    .find_file(target)
                    .and_then(|e| e.sha256.as_ref())
                    .is_some())
    })
}

fn collect_host_expected_sha256(
    fetch: &ModelSourceFetchRequest,
    targets: &[String],
) -> Result<HashMap<String, String>> {
    let mut map = HashMap::new();
    for entry in &fetch.expected_files {
        if let Some(raw_sha) = entry.expected_sha256.as_deref() {
            let valid = validate_sha256(raw_sha)?;
            map.insert(normalize_torrent_path(&entry.path), valid);
        }
    }
    if let Some(raw_sha) = fetch.expected_sha256.as_deref()
        && targets.len() == 1
    {
        let valid = validate_sha256(raw_sha)?;
        map.entry(targets[0].clone()).or_insert(valid);
    }
    Ok(map)
}

async fn execute_fetch(
    state: &PluginState,
    cfg: &BitTorrentPluginConfig,
    fetch: &ModelSourceFetchRequest,
    dest_dir: &Path,
    cancel_token: CancellationToken,
) -> Result<ModelSourceFetchResult> {
    let deadline = fetch
        .timeout_ms
        .filter(|&ms| ms > 0)
        .map(|ms| Instant::now() + Duration::from_millis(ms));
    let mut prepared = run_cancellable(
        resolve_fetch_target(state, fetch),
        Some(&cancel_token),
        deadline,
        None,
        "resolving BitTorrent indexes",
    )
    .await?;

    // Always strip BEP-19 web-seeds so magnets never silently issue HTTP requests.
    if let Some(magnet) = prepared.candidate.magnet.as_deref() {
        prepared.candidate.magnet = Some(strip_web_seeds_from_magnet(magnet));
    }

    // Pool safe live direct mesh peer addresses for this infohash from gossip.
    if let Some(ih) = prepared.candidate.canonical_infohash() {
        for addr in state
            .gossip
            .direct_peers_for_infohash(ih, cfg.allow_loopback_peers)
        {
            if !prepared.candidate.direct_peers.contains(&addr) {
                prepared.candidate.direct_peers.push(addr);
            }
        }
    }

    let remaining_total = match deadline {
        Some(limit) => {
            let rem = limit.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!("BitTorrent fetch exceeded total timeout before transfer started");
            }
            Some(rem)
        }
        None => None,
    };

    let options = build_fetch_download_options(
        cfg,
        dest_dir,
        &prepared,
        fetch.direct_uri.is_some(),
        remaining_total,
        cancel_token.clone(),
    );

    let download = download_torrent_files(&prepared.candidate, &options).await?;
    state
        .bytes_downloaded
        .fetch_add(download.total_bytes, Ordering::Relaxed);

    let authoritative_manifest = is_manifest_authoritative(&prepared.candidate);
    let mut out_files = Vec::with_capacity(download.files.len());
    let mut staged_paths_for_hash = Vec::with_capacity(download.files.len());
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
        // Digest provenance (C1): prefer host-supplied expected SHA-256, otherwise
        // take the digest only from an authoritative manifest (never untrusted gossip).
        let sha256 = prepared
            .host_expected_sha256
            .get(&rel)
            .cloned()
            .or_else(|| {
                authoritative_manifest
                    .then(|| file.expected_sha256.clone())
                    .flatten()
            });
        staged_paths_for_hash.push((rel.clone(), file.staged_path.clone(), file.size_bytes));
        out_files.push(ModelSourceFetchedFile {
            relative_path: rel,
            staged_path: staged_rel,
            size_bytes: Some(file.size_bytes),
            sha256,
        });
    }

    if cfg.gossip_enabled
        && cfg.mesh_seeding == MeshSeedingMode::Disabled
        && let Some(repo_name) = prepared.repo_name
    {
        maybe_record_recent_fetch_hint(
            state,
            RecentHintRecord {
                repo_name,
                authoritative_revision: prepared.authoritative_revision.clone(),
                infohash_v1: download.infohash_v1.clone(),
                infohash_v2: download.infohash_v2.clone(),
                staged_paths_for_hash,
                paths: out_files.iter().map(|f| f.relative_path.clone()).collect(),
            },
            &cancel_token,
            deadline,
        )
        .await;
    }

    let primary_relative_path = out_files.first().map(|f| f.relative_path.clone());
    Ok(ModelSourceFetchResult {
        revision: prepared.authoritative_revision,
        content_id: Some(download.infohash_v1),
        files: out_files,
        primary_relative_path,
        total_bytes: download.total_bytes,
        elapsed_ms: download.elapsed.as_millis().min(u128::from(u64::MAX)) as u64,
    })
}

struct RecentHintRecord {
    repo_name: String,
    authoritative_revision: Option<String>,
    infohash_v1: String,
    infohash_v2: Option<String>,
    staged_paths_for_hash: Vec<(String, PathBuf, u64)>,
    paths: Vec<String>,
}

fn build_fetch_download_options(
    cfg: &BitTorrentPluginConfig,
    dest_dir: &Path,
    prepared: &PreparedFetchTarget,
    is_direct_uri: bool,
    remaining_total: Option<Duration>,
    cancel_token: CancellationToken,
) -> TorrentDownloadOptions {
    let mut options = TorrentDownloadOptions::new(dest_dir.to_path_buf());
    options.target_files = prepared.target_files.clone();
    options.enable_dht = cfg.enable_dht;
    options.disable_trackers = cfg.disable_trackers;
    options.enable_lsd = cfg.enable_lsd;
    options.max_upload_bytes_per_sec = cfg.max_upload_bytes_per_sec;
    options.stall_timeout = cfg.stall_timeout();
    options.total_timeout = remaining_total;
    options.initial_peers = prepared.candidate.direct_peers.clone();
    options.cancel_token = Some(cancel_token);
    options.allow_loopback_peers = cfg.allow_loopback_peers;
    if is_direct_uri {
        let selector = prepared.direct_selector.clone();
        options.file_selector = Some(Arc::new(move |files| match selector.as_deref() {
            Some(sel) => select_files_for_direct_uri_selector(files, sel),
            None => select_primary_gguf_for_direct_uri(files),
        }));
    }
    options
}

async fn maybe_record_recent_fetch_hint(
    state: &PluginState,
    record: RecentHintRecord,
    cancel_token: &CancellationToken,
    deadline: Option<Instant>,
) {
    match run_cancellable(
        compute_staged_hint_files(record.staged_paths_for_hash),
        Some(cancel_token),
        deadline,
        None,
        "hashing staged files for gossip hint",
    )
    .await
    {
        Ok(hint_files) => {
            let hint = GossipTorrentHint {
                repo: Some(record.repo_name.clone()),
                revision: record.authoritative_revision,
                infohash_v1: record.infohash_v1,
                infohash_v2: record.infohash_v2,
                files: hint_files,
                trackers: Vec::new(),
                bt_peer_addr: None,
                announced_at_unix_ms: now_unix_ms(),
            };
            let key = recent_hint_key(
                Some(&record.repo_name),
                None,
                record.paths.iter().map(String::as_str),
            );
            record_recent_hint(state, key, hint).await;
        }
        Err(err) => {
            tracing::warn!(
                error = %err,
                "skipping recent gossip hint registration after staged-file hashing error"
            );
        }
    }
}

async fn compute_staged_hint_files(
    staged: Vec<(String, PathBuf, u64)>,
) -> Result<Vec<TorrentFileEntry>> {
    tokio::task::spawn_blocking(move || {
        use sha2::{Digest, Sha256};
        use std::io::Read;

        let mut out = Vec::with_capacity(staged.len());
        let mut buf = vec![0u8; 256 * 1024];
        for (path, staged_path, size_bytes) in staged {
            let mut file = std::fs::File::open(&staged_path).with_context(|| {
                format!("open staged file {} for SHA-256", staged_path.display())
            })?;
            let mut hasher = Sha256::new();
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            let actual_sha256 = hex::encode(hasher.finalize());
            out.push(TorrentFileEntry {
                path,
                size_bytes: Some(size_bytes),
                sha256: Some(actual_sha256),
                merkle_root: None,
            });
        }
        Ok::<_, anyhow::Error>(out)
    })
    .await
    .context("join staged-file SHA-256 task")?
}

async fn record_recent_hint(state: &PluginState, key: RecentHintKey, hint: GossipTorrentHint) {
    let mut guard = state.recent_hints.lock().await;
    guard.retain(|_, entry| entry.recorded_at.elapsed() < RECENT_HINT_TTL);
    if !guard.contains_key(&key)
        && guard.len() >= MAX_RECENT_HINTS
        && let Some(oldest) = guard
            .iter()
            .min_by_key(|(_, entry)| entry.recorded_at)
            .map(|(k, _)| k.clone())
    {
        guard.remove(&oldest);
    }
    guard.insert(
        key,
        RecentHintEntry {
            hint,
            recorded_at: Instant::now(),
        },
    );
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
    let mut candidate = match state.range_pool.cached_candidate(repo, revision).await {
        Some(cached) if cached.files.is_empty() || cached.find_file(file).is_some() => cached,
        _ => {
            let indexes = state.indexes.read().await.clone();
            let candidates: Vec<TorrentCandidate> = indexes
                .resolve_repo(repo, Some(revision))
                .await
                .into_iter()
                .filter(is_manifest_authoritative)
                .collect();
            let resolved = select_best_candidate(&candidates, Some(revision), Some(file))
                .with_context(|| {
                    format!("no trusted BitTorrent swarm found for {repo}@{revision}/{file}")
                })?
                .clone();
            state
                .range_pool
                .cache_candidate(repo, revision, resolved.clone())
                .await;
            resolved
        }
    };

    if let Some(ih) = candidate.canonical_infohash() {
        for addr in state
            .gossip
            .direct_peers_for_infohash(ih, cfg.allow_loopback_peers)
        {
            if !candidate.direct_peers.contains(&addr) {
                candidate.direct_peers.push(addr);
            }
        }
    }

    let mut options = TorrentDownloadOptions::new(PathBuf::new());
    options.enable_dht = cfg.enable_dht;
    options.disable_trackers = cfg.disable_trackers;
    options.enable_lsd = cfg.enable_lsd;
    options.stall_timeout = cfg.stall_timeout();
    options.initial_peers = candidate.direct_peers.clone();
    options.allow_loopback_peers = cfg.allow_loopback_peers;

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

    // 1. Opt-in mesh-local seeding: seed the entire notified file set as one
    //    torrent from a private hardlinked view and advertise `announce_addr`.
    if cfg.mesh_seeding == MeshSeedingMode::Mesh && !files.is_empty() {
        let inputs: Vec<SeedFileInput> = files
            .iter()
            .map(|f| SeedFileInput {
                relative_path: f.relative_path.clone(),
                cached_path: PathBuf::from(&f.cached_path),
                sha256: f.sha256.clone(),
            })
            .collect();
        match state
            .seeder
            .seed_cached_files(&cfg, repo, revision, &inputs)
            .await
        {
            Ok(Some(hint)) => {
                for evicted_ih in state.seeder.take_evicted_infohashes().await {
                    state.gossip.remove_local_hint(&evicted_ih);
                }
                if let Ok(saved) = state
                    .gossip
                    .record_local_hint(hint, cfg.allow_loopback_peers)
                {
                    hints_to_broadcast.push(saved);
                }
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    repo = ?repo,
                    error = %err,
                    "failed to start mesh-local seeding for cached model"
                );
            }
        }
    } else if cfg.gossip_enabled && !files.is_empty() {
        // 2. Seeding disabled, gossip enabled: re-announce only when a matching
        //    non-expired recent BitTorrent fetch agrees on paths and digests (M2).
        let key = recent_hint_key(
            repo,
            direct_uri,
            files.iter().map(|f| f.relative_path.as_str()),
        );
        let maybe_entry = {
            let mut guard = state.recent_hints.lock().await;
            guard.retain(|_, entry| entry.recorded_at.elapsed() < RECENT_HINT_TTL);
            guard.remove(&key)
        };
        if let Some(entry) = maybe_entry
            && hint_matches_notified_files(&entry.hint, revision, files)
        {
            let mut hint = entry.hint;
            if let Some(rev) = revision.and_then(|r| validate_commit_sha(r).ok()) {
                hint.revision = Some(rev);
            }
            if let Ok(saved) = state
                .gossip
                .record_local_hint(hint, cfg.allow_loopback_peers)
            {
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

fn hint_matches_notified_files(
    hint: &GossipTorrentHint,
    notified_revision: Option<&str>,
    notified_files: &[ModelSourceCachedFile],
) -> bool {
    if let Some(hint_rev) = hint.revision.as_deref() {
        let Some(notified_rev) = notified_revision.and_then(|r| validate_commit_sha(r).ok()) else {
            return false;
        };
        if !hint_rev.eq_ignore_ascii_case(&notified_rev) {
            return false;
        }
    }
    for notified in notified_files {
        let norm = normalize_torrent_path(&notified.relative_path);
        let Some(recorded) = hint.files.iter().find(|f| f.path == norm) else {
            return false;
        };
        // Require BOTH sides to provide a SHA-256 and agree on the actual
        // hashed staged bytes (M3), so a failed/rejected swarm cannot match a
        // subsequent Hugging Face fetch for the same repo.
        let (Some(want_sha), Some(got_sha)) =
            (notified.sha256.as_deref(), recorded.sha256.as_deref())
        else {
            return false;
        };
        if !want_sha.eq_ignore_ascii_case(got_sha) {
            return false;
        }
    }
    true
}

fn recent_hint_key<'a>(
    repo: Option<&str>,
    direct_uri: Option<&str>,
    paths: impl IntoIterator<Item = &'a str>,
) -> RecentHintKey {
    let target = if let Some(uri) = direct_uri {
        format!("uri:{uri}")
    } else {
        format!("repo:{}", repo.unwrap_or("").to_ascii_lowercase())
    };
    let mut sorted_paths: Vec<String> = paths.into_iter().map(normalize_torrent_path).collect();
    sorted_paths.sort();
    sorted_paths.dedup();
    RecentHintKey {
        target,
        sorted_paths,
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

fn candidate_rank(cand: &TorrentCandidate) -> (bool, bool, bool, u32) {
    (
        cand.trusted_manifest,
        !cand.direct_peers.is_empty(),
        cand.torrent_url.is_some() || cand.torrent_bytes.is_some(),
        cand.seeders.unwrap_or(0),
    )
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
        .max_by_key(|cand| candidate_rank(cand))
}

/// Extract the logical family stem for split GGUF files like
/// `model-Q4_K_M-00001-of-00003.gguf` -> `model-Q4_K_M`, returning `None`
/// for non-split files.
fn split_gguf_stem(path: &str) -> Option<String> {
    let stripped = path
        .strip_suffix(".gguf")
        .or_else(|| path.strip_suffix(".GGUF"))?;
    let (prefix, total_str) = stripped.rsplit_once("-of-")?;
    let (stem, idx_str) = prefix.rsplit_once('-')?;
    if idx_str.len() == 5
        && total_str.len() == 5
        && idx_str.bytes().all(|b| b.is_ascii_digit())
        && total_str.bytes().all(|b| b.is_ascii_digit())
    {
        Some(stem.to_ascii_lowercase())
    } else {
        None
    }
}

fn expand_split_gguf_family(files: &[TorrentFileEntry], chosen_path: &str) -> Vec<String> {
    let Some(stem) = split_gguf_stem(chosen_path) else {
        return vec![chosen_path.to_string()];
    };
    let mut shards: Vec<String> = files
        .iter()
        .filter(|entry| split_gguf_stem(&entry.path).as_deref() == Some(stem.as_str()))
        .map(|entry| entry.path.clone())
        .collect();
    shards.sort();
    if shards.is_empty() {
        vec![chosen_path.to_string()]
    } else {
        shards
    }
}

fn select_files_for_direct_uri_selector(
    files: &[TorrentFileEntry],
    raw_selector: &str,
) -> Result<Vec<String>> {
    let selector = normalize_torrent_path(raw_selector);
    if selector.is_empty() {
        return select_primary_gguf_for_direct_uri(files);
    }

    // 1. Exact path match, case-insensitive path match, or unique basename match.
    if let Some(entry) = files
        .iter()
        .find(|e| e.path == selector)
        .or_else(|| {
            files
                .iter()
                .find(|e| e.path.eq_ignore_ascii_case(&selector))
        })
        .or_else(|| unique_basename_entry(files, &selector))
    {
        return Ok(expand_split_gguf_family(files, &entry.path));
    }

    // 2. Quant/substring selector matching (e.g. `--file Q4_K_M`) over GGUF files,
    //    grouping split GGUF shards into one family.
    let needle_lower = selector.to_ascii_lowercase();
    let allow_mmproj = needle_lower.contains("mmproj");
    let matching: Vec<&TorrentFileEntry> = files
        .iter()
        .filter(|entry| {
            let lower = entry.path.to_ascii_lowercase();
            lower.ends_with(".gguf")
                && (allow_mmproj || !lower.contains("mmproj"))
                && lower.contains(&needle_lower)
        })
        .collect();

    if matching.is_empty() {
        bail!("requested selector '{selector}' did not match any file in torrent metainfo");
    }

    let families = group_gguf_families(&matching);
    if families.len() == 1 {
        return Ok(families.into_values().next().unwrap_or_default());
    }

    // Disambiguate with token-boundary match (e.g. `Q4_K` vs `Q4_K_M`).
    let token_matches: Vec<&TorrentFileEntry> = matching
        .iter()
        .copied()
        .filter(|entry| contains_quant_token(&entry.path, &needle_lower))
        .collect();
    let token_families = group_gguf_families(&token_matches);
    if token_families.len() == 1 {
        return Ok(token_families.into_values().next().unwrap_or_default());
    }

    let names: Vec<&str> = matching.iter().take(5).map(|e| e.path.as_str()).collect();
    bail!(
        "selector '{selector}' matched multiple model files ({}); pass a more specific --file path",
        names.join(", ")
    );
}

fn unique_basename_entry<'a>(
    files: &'a [TorrentFileEntry],
    needle: &str,
) -> Option<&'a TorrentFileEntry> {
    let needle_name = Path::new(needle).file_name().and_then(|n| n.to_str())?;
    let mut matches = files.iter().filter(|entry| {
        Path::new(&entry.path)
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|name| name.eq_ignore_ascii_case(needle_name))
    });
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

fn group_gguf_families(entries: &[&TorrentFileEntry]) -> BTreeMap<String, Vec<String>> {
    let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for entry in entries {
        let key = split_gguf_stem(&entry.path).unwrap_or_else(|| entry.path.to_ascii_lowercase());
        grouped.entry(key).or_default().push(entry.path.clone());
    }
    for list in grouped.values_mut() {
        list.sort();
        list.dedup();
    }
    grouped
}

fn contains_quant_token(path: &str, needle_lower: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut offset = 0;
    while let Some(pos) = lower[offset..].find(needle_lower) {
        let start = offset + pos;
        let end = start + needle_lower.len();
        let left_ok = start == 0 || matches!(bytes[start - 1], b'-' | b'_' | b'.' | b'/');
        let right_ok = end == bytes.len() || matches!(bytes[end], b'-' | b'_' | b'.' | b'/');
        if left_ok && right_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn select_primary_gguf_for_direct_uri(files: &[TorrentFileEntry]) -> Result<Vec<String>> {
    if files.len() == 1 {
        return Ok(vec![files[0].path.clone()]);
    }
    let ggufs: Vec<&TorrentFileEntry> = files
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
    let families = group_gguf_families(&ggufs);
    let mut family_list: Vec<(String, Vec<String>)> = families.into_iter().collect();
    // Prefer Q4_K_M if present, otherwise first alphabetically.
    family_list.sort_by_key(|(key, _)| (!key.contains("q4_k_m"), key.clone()));
    Ok(family_list
        .into_iter()
        .next()
        .map(|(_, paths)| paths)
        .unwrap_or_default())
}

/// Expose the config schema helper for `src/plugin.rs`.
pub fn manifest_config_schema(plugin_name: &str) -> mesh_llm_plugin::ManifestEntry {
    plugin_config_schema(plugin_name)
}

/// Default status freshness interval for `plugin_status.v1`.
pub const STATUS_FRESH_FOR: Duration = Duration::from_secs(60);
