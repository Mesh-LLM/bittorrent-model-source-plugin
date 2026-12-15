use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, DhtSessionConfig, ListOnlyResponse,
    ManagedTorrent, Session, SessionOptions, TorrentStatsState,
};
use tokio_util::sync::CancellationToken;

use crate::index::http::{build_index_http_client, read_bounded_response};
use crate::reference::{
    build_magnet_uri, is_safe_tracker_url, normalize_torrent_path, parse_magnet_uri,
    redact_torrent_label, safe_relative_path,
};
use crate::types::{
    DEFAULT_STALL_TIMEOUT_SECS, DownloadedTorrentFile, MAX_TORRENT_FILES,
    MAX_TORRENT_METAINFO_BYTES, TorrentCandidate, TorrentDownloadOptions, TorrentDownloadProgress,
    TorrentDownloadResult, TorrentFileEntry,
};

/// Timeout for fetching an HTTP `.torrent` metainfo file.
const TORRENT_HTTP_TIMEOUT: Duration = Duration::from_secs(20);

/// RAII guard that removes a temporary staging directory on Drop unless disarmed.
struct StagingDirGuard {
    path: PathBuf,
    armed: bool,
}

impl StagingDirGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StagingDirGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

struct PreparedDownload {
    torrent_bytes: Vec<u8>,
    only_files: Option<Vec<usize>>,
    /// Maps a selected torrent file index to the exact relative path requested by
    /// the caller (for repo fetches where the torrent stores a case variant or
    /// subdir prefix). Direct-URI selectors keep the torrent's own relative path.
    reported_paths: HashMap<usize, PathBuf>,
    seen_peers: Vec<SocketAddr>,
}

/// Download the selected files of `candidate` into a fresh staging directory under
/// `options.staging_root`, verify torrent metadata safety, report progress, enforce
/// bounded metadata, stall, and total timeouts, observe `options.cancel_token`
/// across every phase, and shut down cleanly on completion or error.
///
/// Any failure, timeout, or cancellation automatically deletes the staging directory.
pub async fn download_torrent_files(
    candidate: &TorrentCandidate,
    options: &TorrentDownloadOptions,
) -> Result<TorrentDownloadResult> {
    let started = Instant::now();
    let deadline = options
        .total_timeout
        .filter(|d| !d.is_zero())
        .map(|d| started + d);
    let cancel_token = options.cancel_token.as_ref();

    // Fail fast for `.torrent` candidates (fetch metainfo, verify v1 infohash,
    // validate file safety, and resolve selected file indices) before creating a
    // staging directory or opening BitTorrent sockets / DHT bootstrap.
    let preloaded = match run_cancellable(
        load_torrent_bytes(candidate),
        cancel_token,
        deadline,
        Some(TORRENT_HTTP_TIMEOUT),
        "loading .torrent metainfo",
    )
    .await?
    {
        Some(torrent_bytes) => Some(prepare_from_torrent_bytes(
            candidate,
            torrent_bytes,
            Vec::new(),
            options,
        )?),
        None => None,
    };

    check_cancelled_or_expired(cancel_token, deadline, "creating staging directory")?;
    let staging_dir = prepare_staging_dir(&options.staging_root, candidate)?;
    let mut staging_guard = StagingDirGuard::new(staging_dir.clone());

    let session = run_cancellable(
        create_download_session(&staging_dir, options),
        cancel_token,
        deadline,
        Some(effective_metadata_timeout(options)),
        "initializing BitTorrent session",
    )
    .await?;
    let outcome = execute_download(
        &session,
        candidate,
        options,
        preloaded,
        &staging_dir,
        started,
        deadline,
    )
    .await;
    session.stop().await;

    let result = outcome?;
    staging_guard.disarm();
    Ok(result)
}

async fn execute_download(
    session: &Arc<Session>,
    candidate: &TorrentCandidate,
    options: &TorrentDownloadOptions,
    preloaded: Option<PreparedDownload>,
    staging_dir: &Path,
    started: Instant,
    deadline: Option<Instant>,
) -> Result<TorrentDownloadResult> {
    let cancel_token = options.cancel_token.as_ref();
    let prepared = match preloaded {
        Some(prepared) => prepared,
        None => {
            let (torrent_bytes, seen_peers) =
                resolve_magnet_metadata(session, candidate, options, deadline).await?;
            prepare_from_torrent_bytes(candidate, torrent_bytes, seen_peers, options)?
        }
    };
    let add_opts = build_download_add_options(candidate, options, &prepared, staging_dir);
    let timeout = effective_metadata_timeout(options);
    let response = run_cancellable(
        async {
            session
                .add_torrent(
                    AddTorrent::from_bytes(prepared.torrent_bytes),
                    Some(add_opts),
                )
                .await
                .context("add torrent to librqbit session")
        },
        cancel_token,
        deadline,
        Some(timeout),
        "adding torrent to BitTorrent session",
    )
    .await?;

    let handle = response
        .into_handle()
        .context("librqbit session did not return a managed torrent handle")?;

    wait_with_progress_and_stall_check(&handle, options, deadline).await?;
    collect_downloaded_files(
        &handle,
        candidate,
        prepared.only_files.as_deref(),
        &prepared.reported_paths,
        staging_dir,
        started.elapsed(),
    )
}

fn check_cancelled_or_expired(
    cancel_token: Option<&CancellationToken>,
    deadline: Option<Instant>,
    phase_label: &str,
) -> Result<()> {
    if cancel_token.is_some_and(CancellationToken::is_cancelled) {
        bail!("BitTorrent download cancelled while {phase_label}");
    }
    if let Some(limit) = deadline
        && Instant::now() >= limit
    {
        bail!("BitTorrent download exceeded total timeout while {phase_label}");
    }
    Ok(())
}

pub(crate) async fn run_cancellable<T, F>(
    fut: F,
    cancel_token: Option<&CancellationToken>,
    deadline: Option<Instant>,
    phase_timeout: Option<Duration>,
    phase_label: &str,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    check_cancelled_or_expired(cancel_token, deadline, phase_label)?;
    let remaining_total = deadline.map(|d| d.saturating_duration_since(Instant::now()));
    let effective_timeout = match (phase_timeout, remaining_total) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    tokio::select! {
        biased;
        _ = async {
            match cancel_token {
                Some(token) => token.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        } => {
            bail!("BitTorrent download cancelled while {phase_label}");
        }
        _ = async {
            match effective_timeout {
                Some(timeout) => tokio::time::sleep(timeout).await,
                None => std::future::pending::<()>().await,
            }
        } => {
            let secs = effective_timeout.map(|d| d.as_secs()).unwrap_or(0);
            bail!("timed out after {secs}s while {phase_label}");
        }
        result = fut => result,
    }
}

async fn create_download_session(
    staging_dir: &Path,
    options: &TorrentDownloadOptions,
) -> Result<Arc<Session>> {
    let mut session_opts = SessionOptions {
        dht: options.enable_dht.then_some(DhtSessionConfig {
            bootstrap_addrs: None,
            port: None,
            persistence: None,
        }),
        disable_trackers: options.disable_trackers,
        fastresume: false,
        persistence: None,
        listen: None,
        disable_local_service_discovery: !options.enable_lsd,
        client_name_and_version: Some("mesh-llm".to_string()),
        ..Default::default()
    };
    if options.max_upload_bytes_per_sec > 0 {
        let clamped = options.max_upload_bytes_per_sec.min(u64::from(u32::MAX)) as u32;
        session_opts.ratelimits.upload_bps = NonZeroU32::new(clamped);
    }
    Session::new_with_opts(staging_dir.to_path_buf(), session_opts)
        .await
        .context("initialize librqbit session")
}

fn prepare_from_torrent_bytes(
    candidate: &TorrentCandidate,
    torrent_bytes: Vec<u8>,
    seen_peers: Vec<SocketAddr>,
    options: &TorrentDownloadOptions,
) -> Result<PreparedDownload> {
    let (actual_v1, indexed_files) = parse_validated_torrent_info_checked(
        &torrent_bytes,
        !options.disable_trackers,
        options.allow_loopback_peers,
    )?;
    if let Some(expected_v1) = candidate.infohash_v1.as_deref() {
        anyhow::ensure!(
            actual_v1.eq_ignore_ascii_case(expected_v1),
            "torrent metainfo infohash {actual_v1} does not match expected {expected_v1}"
        );
    }

    let (only_files, reported_paths) = if !options.target_files.is_empty() {
        let (indices, overrides) =
            match_selected_file_indices_with_paths(&indexed_files, &options.target_files)?;
        (Some(indices), overrides)
    } else if let Some(selector) = options.file_selector.as_ref() {
        let real_files: Vec<TorrentFileEntry> = indexed_files
            .iter()
            .map(|(_, entry)| entry.clone())
            .collect();
        let selected_paths = selector(&real_files)?;
        let (indices, _) = match_selected_file_indices_with_paths(&indexed_files, &selected_paths)?;
        (Some(indices), HashMap::new())
    } else {
        (None, HashMap::new())
    };

    Ok(PreparedDownload {
        torrent_bytes,
        only_files,
        reported_paths,
        seen_peers,
    })
}

async fn resolve_magnet_metadata(
    session: &Arc<Session>,
    candidate: &TorrentCandidate,
    options: &TorrentDownloadOptions,
    deadline: Option<Instant>,
) -> Result<(Vec<u8>, Vec<SocketAddr>)> {
    let raw_magnet = candidate
        .magnet
        .clone()
        .or_else(|| {
            build_magnet_uri(
                candidate.infohash_v1.as_deref(),
                candidate.infohash_v2.as_deref(),
                &candidate.trackers,
            )
        })
        .context("torrent candidate has neither .torrent metadata nor magnet/infohash")?;
    // Strictly validate that `raw_magnet` is a `magnet:?` URI with a valid v1 `btih`
    // before passing it to `AddTorrent::from_url` (which otherwise accepts arbitrary `http(s)://` URLs).
    let parsed_magnet = parse_magnet_uri(&raw_magnet)
        .context("refusing non-magnet URL in BitTorrent metadata resolution")?;
    if let Some(expected_v1) = candidate.infohash_v1.as_deref() {
        anyhow::ensure!(
            parsed_magnet.infohash_v1.eq_ignore_ascii_case(expected_v1),
            "magnet infohash {} does not match candidate infohash {expected_v1}",
            parsed_magnet.infohash_v1
        );
    }
    let safe_trackers: Vec<String> = parsed_magnet
        .trackers
        .iter()
        .chain(candidate.trackers.iter())
        .filter(|tr| is_safe_tracker_url(tr, options.allow_loopback_peers))
        .cloned()
        .collect();
    let magnet = build_magnet_uri(
        Some(&parsed_magnet.infohash_v1),
        parsed_magnet.infohash_v2.as_deref(),
        &safe_trackers,
    )
    .context("rebuild sanitized magnet URI")?;
    let label = redact_torrent_label(&magnet);
    let initial_peers = merged_initial_peers(candidate, options, &[]);
    let trackers = (!safe_trackers.is_empty()).then_some(safe_trackers);
    let list_opts = AddTorrentOptions {
        list_only: true,
        disable_trackers: options.disable_trackers,
        initial_peers: (!initial_peers.is_empty()).then_some(initial_peers),
        trackers,
        ..Default::default()
    };

    let timeout = effective_metadata_timeout(options);
    let response = run_cancellable(
        async {
            session
                .add_torrent(AddTorrent::from_url(magnet), Some(list_opts))
                .await
                .with_context(|| format!("resolve BitTorrent metadata for {label}"))
        },
        options.cancel_token.as_ref(),
        deadline,
        Some(timeout),
        &format!("resolving BitTorrent metadata for {label}"),
    )
    .await?;

    let AddTorrentResponse::ListOnly(ListOnlyResponse {
        torrent_bytes,
        seen_peers,
        ..
    }) = response
    else {
        bail!("expected list-only metadata response for {label}");
    };
    anyhow::ensure!(
        torrent_bytes.len() <= MAX_TORRENT_METAINFO_BYTES,
        "resolved torrent metainfo for {label} exceeds {MAX_TORRENT_METAINFO_BYTES} byte limit"
    );
    Ok((torrent_bytes.to_vec(), seen_peers))
}

fn build_download_add_options(
    candidate: &TorrentCandidate,
    options: &TorrentDownloadOptions,
    prepared: &PreparedDownload,
    staging_dir: &Path,
) -> AddTorrentOptions {
    let initial_peers = merged_initial_peers(candidate, options, &prepared.seen_peers);
    let safe_trackers: Vec<String> = candidate
        .trackers
        .iter()
        .filter(|tr| is_safe_tracker_url(tr, options.allow_loopback_peers))
        .cloned()
        .collect();
    let trackers = (!safe_trackers.is_empty()).then_some(safe_trackers);
    AddTorrentOptions {
        overwrite: true,
        output_folder: Some(staging_dir.to_string_lossy().into_owned()),
        only_files: prepared.only_files.clone(),
        disable_trackers: options.disable_trackers,
        initial_peers: (!initial_peers.is_empty()).then_some(initial_peers),
        trackers,
        ..Default::default()
    }
}

fn merged_initial_peers(
    candidate: &TorrentCandidate,
    options: &TorrentDownloadOptions,
    seen_peers: &[SocketAddr],
) -> Vec<SocketAddr> {
    let mut peers = candidate.direct_peers.clone();
    for peer in options.initial_peers.iter().chain(seen_peers.iter()) {
        if !peers.contains(peer) {
            peers.push(*peer);
        }
    }
    peers
}

fn effective_metadata_timeout(options: &TorrentDownloadOptions) -> Duration {
    if options.stall_timeout.is_zero() {
        Duration::from_secs(DEFAULT_STALL_TIMEOUT_SECS)
    } else {
        options.stall_timeout
    }
}

pub(crate) async fn load_torrent_bytes(candidate: &TorrentCandidate) -> Result<Option<Vec<u8>>> {
    if let Some(bytes) = candidate.torrent_bytes.as_ref() {
        anyhow::ensure!(
            bytes.len() <= MAX_TORRENT_METAINFO_BYTES,
            "torrent metainfo exceeds {MAX_TORRENT_METAINFO_BYTES} bytes"
        );
        return Ok(Some(bytes.clone()));
    }
    let Some(url) = candidate.torrent_url.as_deref() else {
        return Ok(None);
    };
    anyhow::ensure!(
        url.starts_with("http://") || url.starts_with("https://"),
        "torrent_url must be an http:// or https:// URL"
    );
    match fetch_torrent_bytes_http(url).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if candidate.magnet.is_some() || candidate.infohash_v1.is_some() => {
            tracing::warn!(
                url = %redact_torrent_label(url),
                "failed to fetch .torrent over HTTP, falling back to magnet: {error:#}"
            );
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

async fn fetch_torrent_bytes_http(url: &str) -> Result<Vec<u8>> {
    let label = redact_torrent_label(url);
    let client = build_index_http_client(TORRENT_HTTP_TIMEOUT.as_secs())?;
    let response = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {label}"))?;
    read_bounded_response(response, MAX_TORRENT_METAINFO_BYTES, &label).await
}

pub(crate) fn parse_validated_file_entries(
    torrent_bytes: &[u8],
    check_trackers: bool,
    allow_loopback_peers: bool,
) -> Result<Vec<TorrentFileEntry>> {
    let (_, entries) =
        parse_validated_torrent_info_checked(torrent_bytes, check_trackers, allow_loopback_peers)?;
    Ok(entries.into_iter().map(|(_, entry)| entry).collect())
}

pub(crate) fn parse_validated_torrent_info_checked(
    torrent_bytes: &[u8],
    check_trackers: bool,
    allow_loopback_peers: bool,
) -> Result<(String, Vec<(usize, TorrentFileEntry)>)> {
    let parsed = librqbit::torrent_from_bytes(torrent_bytes).context("parse torrent metainfo")?;
    if check_trackers {
        validate_embedded_torrent_trackers(&parsed, allow_loopback_peers)?;
    }
    let infohash_v1 = hex::encode(parsed.info_hash.0);
    let validated = parsed
        .info
        .data
        .validate()
        .context("validate torrent info")?;
    let max_raw_entries = MAX_TORRENT_FILES.saturating_mul(2).saturating_add(1);
    let mut entries = Vec::new();
    for (idx, detail) in validated.iter_file_details().enumerate() {
        anyhow::ensure!(
            idx < max_raw_entries,
            "torrent exceeds maximum allowed metainfo file entries ({max_raw_entries})"
        );
        if detail.attrs().padding {
            continue;
        }
        anyhow::ensure!(
            entries.len() < MAX_TORRENT_FILES,
            "torrent exceeds maximum allowed file count ({MAX_TORRENT_FILES})"
        );
        let raw = detail.filename.to_pathbuf().to_string_lossy().into_owned();
        let safe = safe_relative_path(&raw)?;
        entries.push((
            idx,
            TorrentFileEntry {
                path: normalize_torrent_path(&safe.to_string_lossy()),
                size_bytes: Some(detail.len),
                sha256: None,
                merkle_root: None,
            },
        ));
    }
    Ok((infohash_v1, entries))
}

fn validate_embedded_torrent_trackers(
    parsed: &librqbit::TorrentMetaV1<librqbit::ByteBuf<'_>>,
    allow_loopback_peers: bool,
) -> Result<()> {
    let check_one = |bytes: &[u8], kind: &str| -> Result<()> {
        let raw =
            std::str::from_utf8(bytes).with_context(|| format!("torrent {kind} is not UTF-8"))?;
        let trimmed = raw.trim();
        // Skip schemes librqbit itself ignores (e.g. `wss://` WebTorrent trackers);
        // fail closed on any http/https/udp tracker targeting an unsafe host (L-2).
        if let Ok(url) = url::Url::parse(trimmed)
            && !matches!(url.scheme(), "http" | "https" | "udp")
        {
            return Ok(());
        }
        anyhow::ensure!(
            is_safe_tracker_url(trimmed, allow_loopback_peers),
            "torrent metainfo contains unsafe {kind} URL"
        );
        Ok(())
    };
    if let Some(announce) = parsed.announce.as_ref() {
        check_one(announce.as_ref(), "announce")?;
    }
    for tier in &parsed.announce_list {
        for tracker in tier {
            check_one(tracker.as_ref(), "announce-list")?;
        }
    }
    Ok(())
}

fn match_selected_file_indices_with_paths(
    discovered_files: &[(usize, TorrentFileEntry)],
    target_files: &[String],
) -> Result<(Vec<usize>, HashMap<usize, PathBuf>)> {
    let mut selected = Vec::new();
    let mut reported_paths = HashMap::new();
    for want in target_files {
        let safe_want = safe_relative_path(want)?;
        let want_norm = normalize_torrent_path(&safe_want.to_string_lossy());
        let matched = discovered_files
            .iter()
            .find(|(_, entry)| entry.path == want_norm)
            .map(|(idx, _)| *idx)
            .or_else(|| {
                discovered_files
                    .iter()
                    .find(|(_, entry)| entry.path.eq_ignore_ascii_case(&want_norm))
                    .map(|(idx, _)| *idx)
            })
            .or_else(|| unique_basename_index(discovered_files, &want_norm));
        let Some(idx) = matched else {
            bail!("requested file '{want_norm}' is not present in torrent metainfo");
        };
        if !selected.contains(&idx) {
            selected.push(idx);
        }
        reported_paths.insert(idx, safe_want);
    }
    Ok((selected, reported_paths))
}

fn unique_basename_index(files: &[(usize, TorrentFileEntry)], needle: &str) -> Option<usize> {
    let needle_name = Path::new(needle).file_name().and_then(|n| n.to_str())?;
    let mut matches = files.iter().filter(|(_, entry)| {
        Path::new(&entry.path)
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|name| name.eq_ignore_ascii_case(needle_name))
    });
    let (idx, _) = matches.next()?;
    matches.next().is_none().then_some(*idx)
}

async fn wait_with_progress_and_stall_check(
    handle: &Arc<ManagedTorrent>,
    options: &TorrentDownloadOptions,
    deadline: Option<Instant>,
) -> Result<()> {
    let mut completion = Box::pin(handle.wait_until_completed());
    let mut ticker = tokio::time::interval(Duration::from_millis(250));
    let mut entered_live = false;
    let mut last_bytes = 0u64;
    let mut last_progress = Instant::now();

    let cancel_token = options.cancel_token.clone();

    loop {
        let total_remaining = deadline.map(|d| d.saturating_duration_since(Instant::now()));
        if total_remaining.is_some_and(|d| d.is_zero()) {
            bail!("BitTorrent download exceeded total timeout");
        }
        tokio::select! {
            biased;
            _ = async {
                match cancel_token.as_ref() {
                    Some(token) => token.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                bail!("BitTorrent download cancelled");
            }
            _ = async {
                match total_remaining {
                    Some(rem) => tokio::time::sleep(rem).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                bail!("BitTorrent download exceeded total timeout");
            }
            done = &mut completion => {
                done.context("torrent download failed")?;
                emit_progress(handle, options);
                return Ok(());
            }
            _ = ticker.tick() => {
                let stats = handle.stats();
                if let Some(error) = stats.error.as_deref() {
                    bail!("torrent error: {error}");
                }
                emit_progress(handle, options);
                if matches!(stats.state, TorrentStatsState::Live) {
                    let current = live_progress_bytes(&stats);
                    if !entered_live {
                        // Reset baseline on first Live tick so Initializing's
                        // whole-torrent count cannot poison Live progress tracking.
                        entered_live = true;
                        last_bytes = current;
                        last_progress = Instant::now();
                    } else if current > last_bytes {
                        last_bytes = current;
                        last_progress = Instant::now();
                    }
                }
                if !options.stall_timeout.is_zero()
                    && last_progress.elapsed() >= options.stall_timeout
                {
                    let peers = stats
                        .live
                        .as_ref()
                        .map(|live| live.snapshot.peer_stats.live)
                        .unwrap_or(0);
                    bail!(
                        "BitTorrent download stalled after {}s ({} / {} bytes, {} live peers)",
                        options.stall_timeout.as_secs(),
                        stats.progress_bytes,
                        stats.total_bytes,
                        peers
                    );
                }
            }
        }
    }
}

fn live_progress_bytes(stats: &librqbit::TorrentStats) -> u64 {
    let fetched = stats
        .live
        .as_ref()
        .map(|live| live.snapshot.fetched_bytes)
        .unwrap_or(0);
    stats.progress_bytes.max(fetched)
}

fn emit_progress(handle: &Arc<ManagedTorrent>, options: &TorrentDownloadOptions) {
    let Some(callback) = options.on_progress.as_ref() else {
        return;
    };
    let stats = handle.stats();
    let (download_bytes_per_sec, live_peers) = stats
        .live
        .as_ref()
        .map(|live| {
            // librqbit's Speed.mbps is megabytes/sec (1_000_000 bytes/sec).
            (
                live.download_speed.mbps * 1_000_000.0,
                live.snapshot.peer_stats.live,
            )
        })
        .unwrap_or((0.0, 0));
    callback(&TorrentDownloadProgress {
        bytes_completed: stats.progress_bytes,
        total_bytes: stats.total_bytes,
        download_bytes_per_sec,
        live_peers: live_peers as usize,
    });
}

fn collect_downloaded_files(
    handle: &Arc<ManagedTorrent>,
    candidate: &TorrentCandidate,
    selected_indices: Option<&[usize]>,
    reported_paths: &HashMap<usize, PathBuf>,
    staging_dir: &Path,
    elapsed: Duration,
) -> Result<TorrentDownloadResult> {
    let infohash_v1 = hex::encode(handle.info_hash().0);
    if let Some(expected_v1) = candidate.infohash_v1.as_deref() {
        anyhow::ensure!(
            infohash_v1.eq_ignore_ascii_case(expected_v1),
            "downloaded torrent infohash {infohash_v1} does not match expected {expected_v1}"
        );
    }

    let files = handle
        .with_metadata(|meta| {
            let mut collected = Vec::new();
            for (idx, info) in meta.file_infos.iter().enumerate() {
                if info.attrs.padding {
                    continue;
                }
                if let Some(indices) = selected_indices
                    && !indices.contains(&idx)
                {
                    continue;
                }
                let raw = info.relative_filename.to_string_lossy();
                let safe_rel = safe_relative_path(&raw)?;
                let torrent_norm = normalize_torrent_path(&safe_rel.to_string_lossy());
                let staged_path = staging_dir.join(&safe_rel);
                anyhow::ensure!(
                    staged_path.is_file(),
                    "expected downloaded torrent file missing at {}",
                    staged_path.display()
                );
                let reported_rel = reported_paths
                    .get(&idx)
                    .cloned()
                    .unwrap_or_else(|| safe_rel.clone());
                let reported_norm = normalize_torrent_path(&reported_rel.to_string_lossy());
                let expected_sha256 = candidate
                    .find_file(&reported_norm)
                    .or_else(|| candidate.find_file(&torrent_norm))
                    .and_then(|entry| entry.sha256.clone());
                collected.push(DownloadedTorrentFile {
                    relative_path: reported_rel,
                    staged_path,
                    size_bytes: info.len,
                    expected_sha256,
                });
            }
            Ok::<_, anyhow::Error>(collected)
        })
        .context("read downloaded torrent metadata")??;

    anyhow::ensure!(
        !files.is_empty(),
        "BitTorrent download completed without any matching files"
    );
    let total_bytes = files.iter().map(|f| f.size_bytes).sum();
    Ok(TorrentDownloadResult {
        infohash_v1,
        infohash_v2: candidate.infohash_v2.clone(),
        staging_dir: staging_dir.to_path_buf(),
        files,
        total_bytes,
        elapsed,
    })
}

fn prepare_staging_dir(staging_root: &Path, candidate: &TorrentCandidate) -> Result<PathBuf> {
    let prefix = candidate
        .canonical_infohash()
        .map(|h| &h[..h.len().min(16)])
        .unwrap_or("torrent");
    let unique = format!(
        "{prefix}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let dir = staging_root.join(unique);
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("create torrent staging dir {}", dir.display()))?;
    Ok(dir)
}
