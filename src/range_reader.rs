//! Phase 3: Piece-selective BitTorrent byte-range reader (`read_range`).
//!
//! Backs `ModelSourceRequest::ReadRange` without downloading an entire multi-GB
//! GGUF:
//! - Adds each torrent with `only_files: Some(vec![])` and `paused: true` so
//!   `librqbit` performs ZERO background whole-file downloads.
//! - Retains at most ONE parked `FileStream` per open session (1 of 8
//!   `BlockingSpawner` permits) so probing arbitrarily many files or split GGUF
//!   shards in one torrent can never exhaust permits or deadlock.
//! - Parks the active `FileStream` at `SeekFrom::End(0)` immediately after each
//!   read (at most 1 trailing piece on non-piece-aligned files) while keeping
//!   peers connected for consecutive reads.
//! - Maintains a bounded 2-slot LRU session pool with 10-minute idle eviction,
//!   per-key open locking, RAII staging cleanup, a private `0700` PID-scoped
//!   staging root, and a candidate cache.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, ManagedTorrent, Session, SessionOptions,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt};
use tokio::sync::Mutex;

use crate::engine::{load_torrent_bytes, parse_validated_file_entries};
use crate::reference::{build_magnet_uri, is_safe_tracker_url, parse_magnet_uri};
use crate::seeding::{private_plugin_cache_dir, sweep_dead_pid_dirs};
use crate::types::{TorrentCandidate, TorrentDownloadOptions};

trait AsyncReadSeek: AsyncRead + AsyncSeek {}
impl<T: AsyncRead + AsyncSeek> AsyncReadSeek for T {}
type BoxedFileStream = Box<dyn AsyncReadSeek + Send + Unpin>;

/// Maximum open range-read torrent sessions retained concurrently.
const MAX_OPEN_RANGE_SESSIONS: usize = 2;
/// Idle timeout after which a cached range-read torrent session is evicted.
const RANGE_SESSION_IDLE_TTL: Duration = Duration::from_secs(10 * 60);
/// TTL for cached `(repo, revision) -> TorrentCandidate` resolutions.
const CANDIDATE_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
/// Hard cap on a single byte-range read (8 MiB -> ~10.7 MiB base64, safely
/// inside MeshLLM's 16 MiB plugin RPC frame cap).
pub const MAX_RANGE_READ_BYTES: u64 = 8 * 1024 * 1024;

struct OpenRangeSession {
    session: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    file_indices: HashMap<String, (usize, u64)>,
    /// Single active/parked `FileStream` per session (holding at most 1 of
    /// `librqbit`'s 8 `BlockingSpawner` permits) so reading across >= 8 files
    /// in one torrent can never exhaust permits or deadlock.
    active_stream: Mutex<Option<(usize, BoxedFileStream)>>,
    unpaused: AtomicBool,
    staging_dir: PathBuf,
    last_used: Mutex<Instant>,
}

struct CachedCandidate {
    candidate: TorrentCandidate,
    cached_at: Instant,
}

/// Bounded LRU pool of open read-only BitTorrent sessions for sparse byte-range reads.
pub struct TorrentRangeReaderPool {
    staging_root: PathBuf,
    entries: Mutex<HashMap<String, Arc<OpenRangeSession>>>,
    open_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    candidate_cache: Mutex<HashMap<(String, String), CachedCandidate>>,
}

impl Default for TorrentRangeReaderPool {
    fn default() -> Self {
        let staging_root = private_plugin_cache_dir("range-staging");
        sweep_dead_pid_dirs(&staging_root, "range-");
        Self {
            staging_root,
            entries: Mutex::new(HashMap::new()),
            open_locks: Mutex::new(HashMap::new()),
            candidate_cache: Mutex::new(HashMap::new()),
        }
    }
}

impl TorrentRangeReaderPool {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn open_count(&self) -> usize {
        self.entries.lock().await.len()
    }

    pub async fn cached_candidate(&self, repo: &str, revision: &str) -> Option<TorrentCandidate> {
        let key = (repo.to_ascii_lowercase(), revision.to_ascii_lowercase());
        let mut guard = self.candidate_cache.lock().await;
        if let Some(entry) = guard.get(&key) {
            if entry.cached_at.elapsed() < CANDIDATE_CACHE_TTL {
                return Some(entry.candidate.clone());
            }
            guard.remove(&key);
        }
        None
    }

    pub async fn cache_candidate(&self, repo: &str, revision: &str, candidate: TorrentCandidate) {
        let key = (repo.to_ascii_lowercase(), revision.to_ascii_lowercase());
        let mut guard = self.candidate_cache.lock().await;
        if guard.len() >= 32 {
            guard.retain(|_, v| v.cached_at.elapsed() < CANDIDATE_CACHE_TTL);
        }
        guard.insert(
            key,
            CachedCandidate {
                candidate,
                cached_at: Instant::now(),
            },
        );
    }

    /// Evict idle range sessions whose `last_used` exceeded [`RANGE_SESSION_IDLE_TTL`].
    pub async fn evict_idle(&self) {
        let candidates: Vec<(String, Arc<OpenRangeSession>)> = {
            let guard = self.entries.lock().await;
            guard.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        let now = Instant::now();
        let mut stale_keys = Vec::new();
        for (key, entry) in candidates {
            let last = *entry.last_used.lock().await;
            if now.duration_since(last) >= RANGE_SESSION_IDLE_TTL {
                stale_keys.push(key);
            }
        }
        if stale_keys.is_empty() {
            return;
        }
        let evicted = {
            let mut guard = self.entries.lock().await;
            stale_keys
                .iter()
                .filter_map(|k| guard.remove(k))
                .collect::<Vec<_>>()
        };
        {
            let mut locks = self.open_locks.lock().await;
            for key in &stale_keys {
                if locks
                    .get(key)
                    .is_some_and(|lock| Arc::strong_count(lock) == 1)
                {
                    locks.remove(key);
                }
            }
        }
        stop_evicted(evicted).await;
    }

    /// Read `[offset, offset + length)` from `file_path` inside `candidate`
    /// using piece-selective BitTorrent streaming (`ManagedTorrent::stream`
    /// with `only_files: Some(vec![])`).
    ///
    /// Returns `(bytes, total_file_size)`.
    pub async fn read_range(
        &self,
        candidate: &TorrentCandidate,
        file_path: &str,
        offset: u64,
        length: u64,
        options: &TorrentDownloadOptions,
    ) -> Result<(Vec<u8>, u64)> {
        if length == 0 || length > MAX_RANGE_READ_BYTES {
            bail!("read_range length {length} outside allowed 1..={MAX_RANGE_READ_BYTES}");
        }

        let cache_key = candidate
            .canonical_infohash()
            .map(str::to_string)
            .or_else(|| candidate.torrent_url.clone())
            .or_else(|| candidate.magnet.clone())
            .context("range-read candidate has no infohash, torrent_url, or magnet")?;

        let (entry, file_id, total_size) = self
            .get_or_open(&cache_key, candidate, file_path, options)
            .await?;

        if offset >= total_size {
            return Ok((Vec::new(), total_size));
        }
        let to_read = length.min(total_size - offset) as usize;
        let timeout = if options.stall_timeout.is_zero() {
            Duration::from_secs(30)
        } else {
            options.stall_timeout
        };

        let bytes = tokio::time::timeout(timeout, async {
            let mut slot = entry.active_stream.lock().await;
            let needs_open = slot
                .as_ref()
                .is_none_or(|(active_id, _)| *active_id != file_id);
            if needs_open {
                // Open the replacement FileStream BEFORE dropping the previous
                // one so `streams` is never momentarily empty (peak 2 of 8
                // BlockingSpawner permits, returning to 1 immediately on assign).
                let new_stream = entry
                    .handle
                    .clone()
                    .stream(file_id)
                    .await
                    .context("open BitTorrent FileStream")?;
                *slot = Some((file_id, Box::new(new_stream)));
            }

            let (_, stream) = slot.as_mut().expect("active stream just populated");
            stream
                .seek(SeekFrom::Start(offset))
                .await
                .context("seek BitTorrent FileStream")?;
            if !entry.unpaused.load(Ordering::Acquire) {
                entry
                    .session
                    .unpause(&entry.handle)
                    .await
                    .context("unpause range_read torrent")?;
                entry.unpaused.store(true, Ordering::Release);
            }
            let mut buf = vec![0u8; to_read];
            let read_res =
                read_exact_with_peer_wakeup(&entry.session, &entry.handle, stream, &mut buf)
                    .await
                    .context("read requested byte range from BitTorrent FileStream");
            // Park stream at EOF immediately so librqbit stops lookahead while
            // keeping peers connected for consecutive range reads.
            let _ = stream.seek(SeekFrom::End(0)).await;
            read_res?;
            Ok::<Vec<u8>, anyhow::Error>(buf)
        })
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "BitTorrent read_range timed out after {}s for {file_path}@{offset}+{length}",
                timeout.as_secs()
            )
        })??;

        *entry.last_used.lock().await = Instant::now();
        Ok((bytes, total_size))
    }

    async fn get_or_open(
        &self,
        cache_key: &str,
        candidate: &TorrentCandidate,
        file_path: &str,
        options: &TorrentDownloadOptions,
    ) -> Result<(Arc<OpenRangeSession>, usize, u64)> {
        // Fast path: already open in pool.
        if let Some(hit) = self.try_lookup_open(cache_key, file_path).await? {
            return Ok(hit);
        }

        // Per-key open lock serializes concurrent cold opens for the same torrent
        // so we never open duplicate sessions or leak staging directories.
        let key_lock = {
            let mut locks = self.open_locks.lock().await;
            locks
                .entry(cache_key.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _open_guard = key_lock.lock().await;

        // Re-check after acquiring the per-key lock.
        if let Some(hit) = self.try_lookup_open(cache_key, file_path).await? {
            return Ok(hit);
        }

        self.evict_idle().await;

        let opened = Arc::new(open_range_session(&self.staging_root, candidate, options).await?);
        let &(file_id, size) = lookup_file_index(&opened.file_indices, file_path)
            .with_context(|| format!("file {file_path:?} not found in opened torrent"))?;

        let mut overflow = Vec::new();
        let mut evicted_keys = Vec::new();
        {
            let mut guard = self.entries.lock().await;
            while guard.len() >= MAX_OPEN_RANGE_SESSIONS {
                let mut oldest: Option<(String, Instant)> = None;
                for (k, entry) in guard.iter() {
                    let ts = *entry.last_used.lock().await;
                    if oldest.as_ref().is_none_or(|(_, best)| ts < *best) {
                        oldest = Some((k.clone(), ts));
                    }
                }
                if let Some((lru_key, _)) = oldest {
                    if let Some(removed) = guard.remove(&lru_key) {
                        evicted_keys.push(lru_key);
                        overflow.push(removed);
                    }
                } else {
                    break;
                }
            }
            if let Some(previous) = guard.insert(cache_key.to_string(), opened.clone()) {
                overflow.push(previous);
            }
        }
        if !evicted_keys.is_empty() {
            let mut locks = self.open_locks.lock().await;
            for key in &evicted_keys {
                if locks
                    .get(key)
                    .is_some_and(|lock| Arc::strong_count(lock) == 1)
                {
                    locks.remove(key);
                }
            }
        }
        stop_evicted(overflow).await;

        Ok((opened, file_id, size))
    }

    async fn try_lookup_open(
        &self,
        cache_key: &str,
        file_path: &str,
    ) -> Result<Option<(Arc<OpenRangeSession>, usize, u64)>> {
        let entry = {
            let guard = self.entries.lock().await;
            guard.get(cache_key).cloned()
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        *entry.last_used.lock().await = Instant::now();
        let &(file_id, size) = lookup_file_index(&entry.file_indices, file_path)
            .with_context(|| format!("file {file_path:?} not found in open BitTorrent session"))?;
        Ok(Some((entry, file_id, size)))
    }

    pub async fn shutdown(&self) {
        let all: Vec<Arc<OpenRangeSession>> = {
            let mut guard = self.entries.lock().await;
            guard.drain().map(|(_, v)| v).collect()
        };
        self.open_locks.lock().await.clear();
        self.candidate_cache.lock().await.clear();
        stop_evicted(all).await;
    }
}

struct RangeStagingGuard {
    path: PathBuf,
    armed: bool,
}

impl RangeStagingGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for RangeStagingGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

fn lookup_file_index<'a>(
    indices: &'a HashMap<String, (usize, u64)>,
    file_path: &str,
) -> Option<&'a (usize, u64)> {
    let normalized = crate::reference::normalize_torrent_path(file_path);
    if let Some(found) = indices.get(&normalized) {
        return Some(found);
    }
    if let Some((_, found)) = indices
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(&normalized))
    {
        return Some(found);
    }
    let basename = Path::new(&normalized)
        .file_name()
        .and_then(|n| n.to_str())?;
    let mut matches = indices.iter().filter(|(k, _)| {
        Path::new(k)
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.eq_ignore_ascii_case(basename))
    });
    let (_, first) = matches.next()?;
    matches.next().is_none().then_some(first)
}

async fn open_range_session(
    staging_root: &Path,
    candidate: &TorrentCandidate,
    options: &TorrentDownloadOptions,
) -> Result<OpenRangeSession> {
    let staging_dir = staging_root.join(format!(
        "range-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&staging_dir)?;
    let mut staging_guard = RangeStagingGuard::new(staging_dir.clone());

    let session_opts = SessionOptions {
        dht: options.enable_dht.then_some(DhtSessionConfig {
            bootstrap_addrs: None,
            port: None,
            persistence: None,
        }),
        disable_trackers: options.disable_trackers,
        persistence: None,
        fastresume: false,
        disable_local_service_discovery: !options.enable_lsd,
        listen: None,
        ..Default::default()
    };
    let session = Session::new_with_opts(staging_dir.clone(), session_opts)
        .await
        .context("start librqbit session for range_read")?;

    let preloaded_bytes = load_torrent_bytes(candidate).await?;
    let mut initial_peers = candidate.direct_peers.clone();
    for peer in &options.initial_peers {
        if !initial_peers.contains(peer) {
            initial_peers.push(*peer);
        }
    }

    let safe_trackers: Vec<String> = candidate
        .trackers
        .iter()
        .filter(|tr| is_safe_tracker_url(tr, options.allow_loopback_peers))
        .cloned()
        .collect();
    let add_torrent = build_range_add_torrent(candidate, preloaded_bytes, &safe_trackers, options)?;

    // Pass `only_files: Some(vec![])` AND `paused: true` so librqbit downloads
    // ZERO background pieces and does not race peer connections before the first
    // `FileStream` is registered.
    let add_opts = AddTorrentOptions {
        paused: true,
        output_folder: Some(staging_dir.display().to_string()),
        overwrite: true,
        only_files: Some(Vec::new()),
        disable_trackers: options.disable_trackers,
        trackers: if options.disable_trackers || safe_trackers.is_empty() {
            None
        } else {
            Some(safe_trackers)
        },
        initial_peers: (!initial_peers.is_empty()).then_some(initial_peers),
        ..Default::default()
    };

    let timeout = if options.stall_timeout.is_zero() {
        Duration::from_secs(30)
    } else {
        options.stall_timeout
    };
    let handle =
        match tokio::time::timeout(timeout, session.add_torrent(add_torrent, Some(add_opts))).await
        {
            Ok(Ok(response)) => match response.into_handle() {
                Some(handle) => handle,
                None => {
                    session.stop().await;
                    bail!("librqbit returned no torrent handle for range_read");
                }
            },
            Ok(Err(err)) => {
                session.stop().await;
                return Err(err).context("add torrent for range_read");
            }
            Err(_) => {
                session.stop().await;
                bail!("timed out opening torrent for range_read");
            }
        };

    if let Err(err) = tokio::time::timeout(timeout, handle.wait_until_initialized())
        .await
        .map_err(|_| anyhow::anyhow!("timed out initializing torrent for range_read"))
        .and_then(|res| res.context("initialize torrent for range_read"))
    {
        session.stop().await;
        return Err(err);
    }

    let mut file_indices = HashMap::new();
    handle.with_metadata(|meta| {
        for (idx, info) in meta.file_infos.iter().enumerate() {
            if info.attrs.padding {
                continue;
            }
            let rel =
                crate::reference::normalize_torrent_path(&info.relative_filename.to_string_lossy());
            file_indices.insert(rel, (idx, info.len));
        }
    })?;

    staging_guard.disarm();
    Ok(OpenRangeSession {
        session,
        handle,
        file_indices,
        active_stream: Mutex::new(None),
        unpaused: AtomicBool::new(false),
        staging_dir,
        last_used: Mutex::new(Instant::now()),
    })
}

async fn stop_evicted(entries: Vec<Arc<OpenRangeSession>>) {
    for entry in entries {
        *entry.active_stream.lock().await = None;
        entry.session.stop().await;
        let _ = std::fs::remove_dir_all(&entry.staging_dir);
    }
}

/// Read `buf` from `stream`, periodically recovering peers when zero peers are
/// live to work around `librqbit` 9.1.0's `NotNeeded`/`Dead` peer disconnect
/// race when switching between files on an `only_files = []` torrent.
async fn read_exact_with_peer_wakeup(
    session: &Arc<Session>,
    handle: &Arc<ManagedTorrent>,
    stream: &mut BoxedFileStream,
    buf: &mut [u8],
) -> std::io::Result<()> {
    const MIN_RESET_INTERVAL: Duration = Duration::from_secs(2);
    let read_fut = stream.read_exact(buf);
    tokio::pin!(read_fut);
    let mut wakeup = tokio::time::interval(Duration::from_millis(250));
    wakeup.tick().await;
    let mut last_reset: Option<Instant> = None;
    loop {
        tokio::select! {
            res = &mut read_fut => return res.map(|_| ()),
            _ = wakeup.tick() => {
                if last_reset.is_some_and(|ts| ts.elapsed() < MIN_RESET_INTERVAL) {
                    continue;
                }
                if let Some(live) = handle.stats().live {
                    let ps = live.snapshot.peer_stats;
                    // Only reset when peers have already been discovered (`seen > 0`)
                    // and none are live or connecting (covering dead, not_needed,
                    // queued, and librqbit 9.1.0's stuck-on-disconnect peer state) —
                    // never interrupt a cold tracker/DHT lookup (`seen == 0`) (M-1).
                    let all_seen_stuck = ps.seen > 0 && ps.live == 0 && ps.connecting == 0;
                    if all_seen_stuck {
                        last_reset = Some(Instant::now());
                        let _ = session.pause(handle).await;
                        let _ = session.unpause(handle).await;
                    }
                }
            }
        }
    }
}

fn build_range_add_torrent(
    candidate: &TorrentCandidate,
    preloaded_bytes: Option<Vec<u8>>,
    safe_trackers: &[String],
    options: &TorrentDownloadOptions,
) -> Result<AddTorrent<'static>> {
    if let Some(torrent_bytes) = preloaded_bytes {
        let _ = parse_validated_file_entries(
            &torrent_bytes,
            !options.disable_trackers,
            options.allow_loopback_peers,
        )?;
        return Ok(AddTorrent::from_bytes(torrent_bytes));
    }
    let magnet = match candidate.magnet.as_deref() {
        Some(raw) => {
            let parsed = parse_magnet_uri(raw)?;
            let filtered: Vec<String> = parsed
                .trackers
                .iter()
                .chain(safe_trackers.iter())
                .filter(|tr| is_safe_tracker_url(tr, options.allow_loopback_peers))
                .cloned()
                .collect();
            build_magnet_uri(
                Some(&parsed.infohash_v1),
                parsed.infohash_v2.as_deref(),
                &filtered,
            )
            .context("rebuild sanitized magnet URI for range_read")?
        }
        None => {
            let ih = candidate
                .infohash_v1
                .as_deref()
                .context("range-read candidate missing both .torrent and infohash_v1")?;
            build_magnet_uri(Some(ih), candidate.infohash_v2.as_deref(), safe_trackers)
                .context("build magnet URI for range_read")?
        }
    };
    Ok(AddTorrent::from_url(magnet))
}
