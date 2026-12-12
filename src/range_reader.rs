//! Phase 3: Piece-selective BitTorrent byte-range reader (`read_range`).
//!
//! Backs `ModelSourceRequest::ReadRange` without downloading an entire multi-GB
//! GGUF: opens (or reuses from a bounded 2-slot LRU pool with 10-minute idle
//! eviction, matching MeshLLM's `ClaimedModels` cache) a read-only `librqbit`
//! session, calls `ManagedTorrent::stream(file_id)`, seeks to `offset`, and
//! reads only the pieces overlapping `[offset, offset + length)`.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, ManagedTorrent, Session, SessionOptions,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::Mutex;

use crate::engine::{
    load_torrent_bytes, match_selected_file_indices, parse_validated_file_entries,
};
use crate::reference::{build_magnet_uri, parse_magnet_uri, strip_web_seeds_from_magnet};
use crate::types::{TorrentCandidate, TorrentDownloadOptions};

/// Maximum open range-read torrent sessions retained concurrently.
const MAX_OPEN_RANGE_SESSIONS: usize = 2;
/// Idle timeout after which a cached range-read torrent session is evicted.
const RANGE_SESSION_IDLE_TTL: Duration = Duration::from_secs(10 * 60);
/// Hard cap on a single byte-range read (16 MiB).
pub const MAX_RANGE_READ_BYTES: u64 = 16 * 1024 * 1024;

struct OpenRangeSession {
    session: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    file_indices: HashMap<String, (usize, u64)>,
    staging_dir: PathBuf,
    last_used: Instant,
}

/// Bounded LRU pool of open read-only BitTorrent sessions for sparse byte-range reads.
pub struct TorrentRangeReaderPool {
    entries: Mutex<HashMap<String, OpenRangeSession>>,
}

impl Default for TorrentRangeReaderPool {
    fn default() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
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

    /// Read `[offset, offset + length)` from `file_path` inside `candidate`
    /// using piece-selective BitTorrent streaming (`ManagedTorrent::stream`).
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

        let (handle, file_id, total_size) = self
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

        let bytes = tokio::time::timeout(timeout, async move {
            let mut stream = handle
                .stream(file_id)
                .await
                .context("open BitTorrent FileStream")?;
            stream
                .seek(SeekFrom::Start(offset))
                .await
                .context("seek BitTorrent FileStream")?;
            let mut buf = vec![0u8; to_read];
            stream
                .read_exact(&mut buf)
                .await
                .context("read requested byte range from BitTorrent FileStream")?;
            Ok::<Vec<u8>, anyhow::Error>(buf)
        })
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "BitTorrent read_range timed out after {}s for {file_path}@{offset}+{length}",
                timeout.as_secs()
            )
        })??;

        Ok((bytes, total_size))
    }

    async fn get_or_open(
        &self,
        cache_key: &str,
        candidate: &TorrentCandidate,
        file_path: &str,
        options: &TorrentDownloadOptions,
    ) -> Result<(Arc<ManagedTorrent>, usize, u64)> {
        let mut evicted = Vec::new();
        {
            let mut guard = self.entries.lock().await;
            let now = Instant::now();
            let stale_keys: Vec<String> = guard
                .iter()
                .filter(|(k, v)| {
                    k.as_str() != cache_key
                        && now.duration_since(v.last_used) >= RANGE_SESSION_IDLE_TTL
                })
                .map(|(k, _)| k.clone())
                .collect();
            for key in stale_keys {
                if let Some(removed) = guard.remove(&key) {
                    evicted.push(removed);
                }
            }
            if let Some(entry) = guard.get_mut(cache_key) {
                entry.last_used = now;
                if let Some(&(file_id, size)) = entry.file_indices.get(file_path) {
                    return Ok((entry.handle.clone(), file_id, size));
                }
                // Try case-insensitive / basename match on already-open torrent.
                if let Some(&(file_id, size)) = lookup_file_index(&entry.file_indices, file_path) {
                    return Ok((entry.handle.clone(), file_id, size));
                }
                bail!("file {file_path:?} not found in open BitTorrent session");
            }
        }
        stop_evicted(evicted).await;

        let opened = open_range_session(candidate, file_path, options).await?;
        let &(file_id, size) = lookup_file_index(&opened.file_indices, file_path)
            .with_context(|| format!("file {file_path:?} not found in opened torrent"))?;
        let handle = opened.handle.clone();

        let mut overflow = Vec::new();
        {
            let mut guard = self.entries.lock().await;
            while guard.len() >= MAX_OPEN_RANGE_SESSIONS {
                if let Some(lru_key) = guard
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(k, _)| k.clone())
                {
                    if let Some(removed) = guard.remove(&lru_key) {
                        overflow.push(removed);
                    }
                } else {
                    break;
                }
            }
            guard.insert(cache_key.to_string(), opened);
        }
        stop_evicted(overflow).await;

        Ok((handle, file_id, size))
    }

    pub async fn shutdown(&self) {
        let all: Vec<OpenRangeSession> = {
            let mut guard = self.entries.lock().await;
            guard.drain().map(|(_, v)| v).collect()
        };
        stop_evicted(all).await;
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
    let basename = std::path::Path::new(&normalized)
        .file_name()
        .and_then(|n| n.to_str())?;
    let mut matches = indices.iter().filter(|(k, _)| {
        std::path::Path::new(k)
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.eq_ignore_ascii_case(basename))
    });
    let (_, first) = matches.next()?;
    matches.next().is_none().then_some(first)
}

async fn open_range_session(
    candidate: &TorrentCandidate,
    file_path: &str,
    options: &TorrentDownloadOptions,
) -> Result<OpenRangeSession> {
    let staging_dir = options
        .staging_root
        .join(format!("range-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&staging_dir)?;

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

    let (add_torrent, only_files) = if let Some(torrent_bytes) = preloaded_bytes {
        let entries = parse_validated_file_entries(&torrent_bytes)?;
        let selected = match_selected_file_indices(&entries, &[file_path.to_string()])?;
        (AddTorrent::from_bytes(torrent_bytes), selected)
    } else {
        let magnet = match candidate.magnet.as_deref() {
            Some(raw) => {
                parse_magnet_uri(raw)?;
                strip_web_seeds_from_magnet(raw)
            }
            None => {
                let ih = candidate
                    .infohash_v1
                    .as_deref()
                    .context("range-read candidate missing both .torrent and infohash_v1")?;
                build_magnet_uri(
                    Some(ih),
                    candidate.infohash_v2.as_deref(),
                    &candidate.trackers,
                )
                .context("build magnet URI for range_read")?
            }
        };
        (AddTorrent::from_url(magnet), None)
    };

    let add_opts = AddTorrentOptions {
        output_folder: Some(staging_dir.display().to_string()),
        overwrite: true,
        only_files,
        disable_trackers: options.disable_trackers,
        trackers: if options.disable_trackers {
            None
        } else if !candidate.trackers.is_empty() {
            Some(candidate.trackers.clone())
        } else {
            None
        },
        initial_peers: (!initial_peers.is_empty()).then_some(initial_peers),
        ..Default::default()
    };

    let timeout = if options.stall_timeout.is_zero() {
        Duration::from_secs(30)
    } else {
        options.stall_timeout
    };
    let response = tokio::time::timeout(timeout, session.add_torrent(add_torrent, Some(add_opts)))
        .await
        .map_err(|_| anyhow::anyhow!("timed out opening torrent for range_read"))?
        .context("add torrent for range_read")?;
    let handle = response
        .into_handle()
        .context("librqbit returned no torrent handle for range_read")?;
    tokio::time::timeout(timeout, handle.wait_until_initialized())
        .await
        .map_err(|_| anyhow::anyhow!("timed out initializing torrent for range_read"))?
        .context("initialize torrent for range_read")?;

    let mut file_indices = HashMap::new();
    handle.with_metadata(|meta| {
        for (idx, info) in meta.file_infos.iter().enumerate() {
            let rel =
                crate::reference::normalize_torrent_path(&info.relative_filename.to_string_lossy());
            file_indices.insert(rel, (idx, info.len));
        }
    })?;

    Ok(OpenRangeSession {
        session,
        handle,
        file_indices,
        staging_dir,
        last_used: Instant::now(),
    })
}

async fn stop_evicted(entries: Vec<OpenRangeSession>) {
    for entry in entries {
        entry.session.stop().await;
        let _ = std::fs::remove_dir_all(&entry.staging_dir);
    }
}
