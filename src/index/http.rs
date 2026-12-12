use std::time::Duration;

use anyhow::{Context, Result, bail};
use url::Url;

use crate::reference::{build_magnet_uri, is_safe_tracker_url, parse_magnet_uri};

/// Validate an index-supplied `magnet` string, backfilling missing v1/v2 infohashes
/// from the parsed magnet URI, filtering all embedded `tr=` tracker URLs through
/// [`is_safe_tracker_url`], and rebuilding a sanitized magnet URI so no unsafe
/// trackers or web-seeds survive.
///
/// Non-magnet URLs (such as `http(s)://...`) are dropped to prevent SSRF via librqbit.
pub(crate) fn validate_index_magnet(
    raw: Option<&str>,
    infohash_v1: &mut Option<String>,
    infohash_v2: &mut Option<String>,
    allow_loopback_peers: bool,
) -> (Option<String>, Vec<String>) {
    let Some(raw) = raw else {
        return (None, Vec::new());
    };
    let Ok(parsed) = parse_magnet_uri(raw) else {
        return (None, Vec::new());
    };
    if infohash_v1.is_none() {
        *infohash_v1 = Some(parsed.infohash_v1.clone());
    }
    if infohash_v2.is_none() {
        *infohash_v2 = parsed.infohash_v2.clone();
    }
    let safe_trackers: Vec<String> = parsed
        .trackers
        .into_iter()
        .filter(|tr| is_safe_tracker_url(tr, allow_loopback_peers))
        .collect();
    let rebuilt = build_magnet_uri(
        Some(&parsed.infohash_v1),
        parsed.infohash_v2.as_deref(),
        &safe_trackers,
    );
    (rebuilt, safe_trackers)
}

/// Build an HTTP client with redirects disabled to prevent cross-origin SSRF.
pub(crate) fn build_index_http_client(timeout_secs: u64) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent("mesh-llm-torrent")
        .timeout(Duration::from_secs(timeout_secs))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build HTTP client for torrent index")
}

/// Ensure `target_url` is HTTP(S) and shares the exact same scheme, host, and
/// effective port as `base_url` (preventing blind SSRF from untrusted index responses).
pub(crate) fn ensure_same_origin(base_url: &str, target_url: &str) -> Result<Url> {
    let base = Url::parse(base_url).with_context(|| format!("invalid base URL '{base_url}'"))?;
    let target =
        Url::parse(target_url).with_context(|| format!("invalid target URL '{target_url}'"))?;
    anyhow::ensure!(
        matches!(target.scheme(), "http" | "https"),
        "unsupported torrent URL scheme '{}'",
        target.scheme()
    );
    anyhow::ensure!(
        base.scheme() == target.scheme()
            && base.host_str() == target.host_str()
            && base.port_or_known_default() == target.port_or_known_default(),
        "torrent URL host/origin does not match configured index origin"
    );
    Ok(target)
}

/// Read an HTTP response body up to `max_bytes`, failing closed on redirects,
/// non-2xx statuses, or payloads exceeding the cap.
pub(crate) async fn read_bounded_response(
    mut response: reqwest::Response,
    max_bytes: usize,
    label: &str,
) -> Result<Vec<u8>> {
    let status = response.status();
    if status.is_redirection() {
        bail!("{label} returned unexpected HTTP redirect ({status}); redirects are disabled");
    }
    if !status.is_success() {
        bail!("{label} returned non-success HTTP status {status}");
    }
    if let Some(len) = response.content_length()
        && len > max_bytes as u64
    {
        bail!("{label} response declares {len} bytes (max {max_bytes})");
    }
    let mut out = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .with_context(|| format!("read response chunk from {label}"))?
    {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            bail!("{label} response exceeded {max_bytes} byte limit");
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}
