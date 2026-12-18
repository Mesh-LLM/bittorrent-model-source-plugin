//! Phase 2: Mesh-native torrent hint gossip (`mesh_channel("torrent-hints")`)
//! and [`GossipTorrentIndex`] for FB-Murder-style cluster swarming.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::index::TorrentIndex;
use crate::reference::{
    build_magnet_uri, is_safe_peer_addr, is_safe_tracker_url, normalize_torrent_path,
    parse_infohash_v1, parse_infohash_v2, safe_relative_path, validate_commit_sha, validate_sha256,
};
use crate::types::{TorrentCandidate, TorrentFileEntry};

/// Mesh channel name used to gossip torrent source hints between peers.
pub const TORRENT_HINTS_CHANNEL: &str = "torrent-hints";

/// Maximum distinct peers retained in the gossip store.
const MAX_GOSSIP_PEERS: usize = 256;
/// Maximum hints retained per peer (prevents memory DoS from noisy peers).
const MAX_HINTS_PER_PEER: usize = 32;
/// Maximum trackers accepted per gossiped hint.
const MAX_GOSSIP_TRACKERS: usize = 4;
/// Maximum files accepted per gossiped hint.
const MAX_GOSSIP_FILES: usize = 64;
/// Maximum byte length of a single file path inside a gossiped hint.
const MAX_GOSSIP_PATH_BYTES: usize = 256;

/// JSON message exchanged on `mesh_channel("torrent-hints")`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TorrentHintMessage {
    /// Announce a verified model torrent (and optional direct `bt_peer_addr`).
    Announce { hint: GossipTorrentHint },
    /// Ask a peer to re-broadcast its known local hints (optionally filtered by `repo`).
    RequestHints {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repo: Option<String>,
    },
}

/// Wire-safe torrent hint advertised by a mesh peer.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GossipTorrentHint {
    /// Optional Hugging Face-namespace repository (`org/repo`) if repo-addressed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// Optional immutable 40-char commit SHA for `repo`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// Verified BitTorrent v1 infohash (40 lowercase hex chars).
    pub infohash_v1: String,
    /// Optional advisory BitTorrent v2 infohash (64 lowercase hex chars).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub infohash_v2: Option<String>,
    /// Safe relative files inside the torrent with optional SHA-256 digests.
    #[serde(default)]
    pub files: Vec<TorrentFileEntry>,
    /// Bounded list of tracker URLs (`<= 4`; stripped from untrusted hints).
    #[serde(default)]
    pub trackers: Vec<String>,
    /// Optional direct BitTorrent `"ip:port"` socket address when the peer is
    /// actively seeding to the mesh (enables zero-DHT cluster rollouts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bt_peer_addr: Option<String>,
    /// Advisory sender timestamp (never used for receiver eviction ordering).
    #[serde(default)]
    pub announced_at_unix_ms: u64,
}

impl GossipTorrentHint {
    /// Validate and normalize an untrusted hint received from a mesh peer.
    pub fn validate_and_normalize(mut self, allow_loopback_peers: bool) -> Result<Self> {
        let infohash_v1 = parse_infohash_v1(&self.infohash_v1)?;
        self.infohash_v1 = infohash_v1;
        self.infohash_v2 = self
            .infohash_v2
            .as_deref()
            .and_then(|v| parse_infohash_v2(v).ok());

        if let Some(repo) = self.repo.as_deref() {
            let trimmed = repo.trim();
            if trimmed.is_empty()
                || !trimmed.contains('/')
                || trimmed.len() > 256
                || trimmed.chars().any(|c| c.is_control())
            {
                bail!("gossip hint has invalid repo {repo:?}");
            }
            self.repo = Some(trimmed.to_string());
        }
        if let Some(rev) = self.revision.as_deref() {
            let valid = validate_commit_sha(rev)?;
            self.revision = Some(valid);
        }

        if self.files.len() > MAX_GOSSIP_FILES {
            bail!("gossip hint exceeds maximum file count ({MAX_GOSSIP_FILES})");
        }
        let mut clean_files = Vec::with_capacity(self.files.len());
        for mut file in self.files {
            anyhow::ensure!(
                file.path.len() <= MAX_GOSSIP_PATH_BYTES,
                "gossip hint file path exceeds {MAX_GOSSIP_PATH_BYTES} bytes"
            );
            let safe = safe_relative_path(&file.path)?;
            file.path = normalize_torrent_path(&safe.to_string_lossy());
            file.sha256 = file.sha256.as_deref().and_then(|s| validate_sha256(s).ok());
            file.merkle_root = file
                .merkle_root
                .as_deref()
                .and_then(|s| validate_sha256(s).ok());
            clean_files.push(file);
        }
        self.files = clean_files;

        self.trackers.truncate(MAX_GOSSIP_TRACKERS);
        self.trackers
            .retain(|tr| is_safe_tracker_url(tr, allow_loopback_peers));

        if let Some(addr) = self.bt_peer_addr.as_deref() {
            let trimmed = addr.trim();
            if trimmed.is_empty() {
                self.bt_peer_addr = None;
            } else {
                let parsed: SocketAddr = trimmed
                    .parse()
                    .map_err(|_| anyhow::anyhow!("invalid gossip bt_peer_addr {addr:?}"))?;
                anyhow::ensure!(
                    is_safe_peer_addr(parsed, allow_loopback_peers),
                    "gossip bt_peer_addr {addr:?} is not a routable peer address"
                );
                self.bt_peer_addr = Some(parsed.to_string());
            }
        }

        // Stamp receive time locally so peers cannot manipulate eviction order.
        self.announced_at_unix_ms = now_unix_ms();
        Ok(self)
    }

    pub fn parsed_peer_addr(&self) -> Option<SocketAddr> {
        self.bt_peer_addr.as_deref()?.parse().ok()
    }
}

/// Summary snapshot of the gossip store for `plugin_status.v1` and control calls.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GossipSnapshot {
    pub known_peers: usize,
    pub total_hints: usize,
    pub local_hints: usize,
}

#[derive(Clone, Debug)]
struct StoredHint {
    hint: GossipTorrentHint,
    received_at_unix_ms: u64,
}

/// Bounded in-memory store of mesh-gossiped torrent hints keyed by peer ID and infohash.
#[derive(Default)]
pub struct GossipStore {
    inner: RwLock<GossipStoreInner>,
}

#[derive(Default)]
struct GossipStoreInner {
    /// `peer_id -> (infohash_v1 -> stored hint)`
    by_peer: HashMap<String, BTreeMap<String, StoredHint>>,
    /// Hints produced locally by this node (for answering `RequestHints` and `peer_up`).
    local_hints: BTreeMap<String, StoredHint>,
}

impl GossipStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Record a validated hint received from `peer_id`.
    pub fn record_peer_hint(
        &self,
        peer_id: &str,
        hint: GossipTorrentHint,
        allow_loopback_peers: bool,
    ) -> Result<()> {
        let hint = hint.validate_and_normalize(allow_loopback_peers)?;
        let now = now_unix_ms();
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.by_peer.contains_key(peer_id)
            && guard.by_peer.len() >= MAX_GOSSIP_PEERS
            && let Some(evict_peer) = guard
                .by_peer
                .iter()
                .min_by_key(|(_, hints)| {
                    hints
                        .values()
                        .map(|h| h.received_at_unix_ms)
                        .max()
                        .unwrap_or(0)
                })
                .map(|(id, _)| id.clone())
        {
            guard.by_peer.remove(&evict_peer);
        }
        let peer_map = guard.by_peer.entry(peer_id.to_string()).or_default();
        if !peer_map.contains_key(&hint.infohash_v1)
            && peer_map.len() >= MAX_HINTS_PER_PEER
            && let Some(oldest_key) = peer_map
                .iter()
                .min_by_key(|(_, h)| h.received_at_unix_ms)
                .map(|(k, _)| k.clone())
        {
            peer_map.remove(&oldest_key);
        }
        peer_map.insert(
            hint.infohash_v1.clone(),
            StoredHint {
                hint,
                received_at_unix_ms: now,
            },
        );
        Ok(())
    }

    /// Record a local hint produced by this node (for announcing to new peers).
    pub fn record_local_hint(
        &self,
        hint: GossipTorrentHint,
        allow_loopback_peers: bool,
    ) -> Result<GossipTorrentHint> {
        let hint = hint.validate_and_normalize(allow_loopback_peers)?;
        let now = now_unix_ms();
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.local_hints.contains_key(&hint.infohash_v1)
            && guard.local_hints.len() >= MAX_HINTS_PER_PEER
            && let Some(oldest_key) = guard
                .local_hints
                .iter()
                .min_by_key(|(_, h)| h.received_at_unix_ms)
                .map(|(k, _)| k.clone())
        {
            guard.local_hints.remove(&oldest_key);
        }
        guard.local_hints.insert(
            hint.infohash_v1.clone(),
            StoredHint {
                hint: hint.clone(),
                received_at_unix_ms: now,
            },
        );
        Ok(hint)
    }

    /// Remove a local hint when a seeded torrent is evicted.
    pub fn remove_local_hint(&self, infohash_v1: &str) -> bool {
        let needle = infohash_v1.trim().to_ascii_lowercase();
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.local_hints.remove(&needle).is_some()
    }

    /// Remove all hints advertised by `peer_id` when that peer leaves the mesh.
    pub fn remove_peer(&self, peer_id: &str) -> usize {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.by_peer.remove(peer_id).map(|m| m.len()).unwrap_or(0)
    }

    /// Return local hints matching an optional `repo` filter for peer sync.
    pub fn local_hints_for_repo(&self, repo: Option<&str>) -> Vec<GossipTorrentHint> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .local_hints
            .values()
            .filter(|stored| match repo {
                Some(want) => stored
                    .hint
                    .repo
                    .as_deref()
                    .is_some_and(|r| r.eq_ignore_ascii_case(want)),
                None => true,
            })
            .map(|stored| stored.hint.clone())
            .collect()
    }

    /// Return all safe direct peer `SocketAddr`s advertising `infohash_v1`.
    pub fn direct_peers_for_infohash(
        &self,
        infohash_v1: &str,
        allow_loopback_peers: bool,
    ) -> Vec<SocketAddr> {
        let needle = infohash_v1.trim().to_ascii_lowercase();
        let guard = self
            .inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut peers = Vec::new();
        for peer_hints in guard.by_peer.values() {
            if let Some(stored) = peer_hints.get(&needle)
                && let Some(addr) = stored.hint.parsed_peer_addr()
                && is_safe_peer_addr(addr, allow_loopback_peers)
                && !peers.contains(&addr)
            {
                peers.push(addr);
            }
        }
        peers
    }

    /// List all unique gossiped hints across peers (for control inspection & search).
    pub fn list_all_hints(&self) -> Vec<GossipTorrentHint> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut merged: BTreeMap<String, StoredHint> = BTreeMap::new();
        for peer_hints in guard.by_peer.values() {
            for (ih, stored) in peer_hints {
                merged
                    .entry(ih.clone())
                    .and_modify(|existing| {
                        if stored.received_at_unix_ms > existing.received_at_unix_ms {
                            *existing = stored.clone();
                        }
                    })
                    .or_insert_with(|| stored.clone());
            }
        }
        merged.into_values().map(|s| s.hint).collect()
    }

    pub fn snapshot(&self) -> GossipSnapshot {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let total_hints = guard.by_peer.values().map(BTreeMap::len).sum();
        GossipSnapshot {
            known_peers: guard.by_peer.len(),
            total_hints,
            local_hints: guard.local_hints.len(),
        }
    }

    /// Aggregate matching peer hints for `(repo, revision)` into deduplicated
    /// [`TorrentCandidate`]s with pooled `direct_peers` for cluster swarming.
    ///
    /// **Trust boundary:** When `trust_mesh_gossip == false`, SHA-256 digests,
    /// revision authority, and third-party trackers are stripped from gossip
    /// candidates so an untrusted peer can NEVER poison the host's cache or
    /// aim outbound tracker requests.
    pub fn resolve_candidates(
        &self,
        repo: &str,
        revision: Option<&str>,
        trust_mesh_gossip: bool,
        allow_loopback_peers: bool,
    ) -> Vec<TorrentCandidate> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pinned_rev = revision.and_then(|r| validate_commit_sha(r).ok());
        let mut grouped: BTreeMap<String, TorrentCandidate> = BTreeMap::new();

        for peer_hints in guard.by_peer.values() {
            for stored in peer_hints.values() {
                let hint = &stored.hint;
                let Some(hint_repo) = hint.repo.as_deref() else {
                    continue;
                };
                if !hint_repo.eq_ignore_ascii_case(repo) {
                    continue;
                }
                if let Some(want_rev) = pinned_rev.as_deref()
                    && hint.revision.as_deref() != Some(want_rev)
                {
                    continue;
                }

                let entry = grouped.entry(hint.infohash_v1.clone()).or_insert_with(|| {
                    let trackers = if trust_mesh_gossip {
                        hint.trackers
                            .iter()
                            .filter(|tr| is_safe_tracker_url(tr, allow_loopback_peers))
                            .cloned()
                            .collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    };
                    let files: Vec<TorrentFileEntry> = hint
                        .files
                        .iter()
                        .map(|f| TorrentFileEntry {
                            path: f.path.clone(),
                            size_bytes: f.size_bytes,
                            sha256: trust_mesh_gossip.then(|| f.sha256.clone()).flatten(),
                            merkle_root: trust_mesh_gossip.then(|| f.merkle_root.clone()).flatten(),
                        })
                        .collect();
                    let all_have_sha =
                        !files.is_empty() && files.iter().all(|f| f.sha256.is_some());
                    let magnet = build_magnet_uri(
                        Some(&hint.infohash_v1),
                        hint.infohash_v2.as_deref(),
                        &trackers,
                    );
                    TorrentCandidate {
                        source_index: "gossip".to_string(),
                        infohash_v1: Some(hint.infohash_v1.clone()),
                        infohash_v2: hint.infohash_v2.clone(),
                        magnet,
                        torrent_url: None,
                        torrent_bytes: None,
                        revision: trust_mesh_gossip.then(|| hint.revision.clone()).flatten(),
                        files,
                        trackers,
                        direct_peers: Vec::new(),
                        seeders: Some(0),
                        packing_spec: None,
                        attested_branches: Vec::new(),
                        trusted_manifest: trust_mesh_gossip && all_have_sha,
                    }
                });

                if let Some(addr) = hint.parsed_peer_addr()
                    && is_safe_peer_addr(addr, allow_loopback_peers)
                    && !entry.direct_peers.contains(&addr)
                {
                    entry.direct_peers.push(addr);
                    entry.seeders = Some(entry.direct_peers.len() as u32);
                }
                if trust_mesh_gossip {
                    for tracker in &hint.trackers {
                        if is_safe_tracker_url(tracker, allow_loopback_peers)
                            && !entry.trackers.contains(tracker)
                            && entry.trackers.len() < MAX_GOSSIP_TRACKERS
                        {
                            entry.trackers.push(tracker.clone());
                        }
                    }
                }
            }
        }

        let mut candidates: Vec<TorrentCandidate> = grouped.into_values().collect();
        candidates.sort_by_key(|a| std::cmp::Reverse(a.direct_peers.len()));
        candidates
    }
}

/// [`TorrentIndex`] backed by [`GossipStore`].
pub struct GossipTorrentIndex {
    store: Arc<GossipStore>,
    trust_mesh_gossip: bool,
    allow_loopback_peers: bool,
}

impl GossipTorrentIndex {
    pub fn new(
        store: Arc<GossipStore>,
        trust_mesh_gossip: bool,
        allow_loopback_peers: bool,
    ) -> Self {
        Self {
            store,
            trust_mesh_gossip,
            allow_loopback_peers,
        }
    }

    pub fn store(&self) -> &Arc<GossipStore> {
        &self.store
    }
}

#[async_trait]
impl TorrentIndex for GossipTorrentIndex {
    fn name(&self) -> &str {
        "gossip"
    }

    async fn resolve_repo(
        &self,
        repo: &str,
        revision: Option<&str>,
    ) -> Result<Vec<TorrentCandidate>> {
        Ok(self.store.resolve_candidates(
            repo,
            revision,
            self.trust_mesh_gossip,
            self.allow_loopback_peers,
        ))
    }
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
