use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::Deserialize;
use url::Url;

use crate::index::TorrentIndex;
use crate::index::http::{
    build_index_http_client, ensure_same_origin, read_bounded_response, validate_index_magnet,
};
use crate::reference::{
    normalize_torrent_path, parse_infohash_v1, parse_infohash_v2, safe_relative_path,
    validate_commit_sha, validate_sha256,
};
use crate::types::{MAX_INDEX_JSON_BYTES, TorrentCandidate, TorrentFileEntry};

pub const DEFAULT_PIRATEFACE_URL: &str = "https://pirateface.co";
const MAX_PIRATEFACE_QUANT_FETCHES: usize = 32;
const MAX_CONCURRENT_QUANT_FETCHES: usize = 4;

/// Optional [`TorrentIndex`] adapter for `pirateface.co` (and compatible mirrors).
///
/// Supports the Model Packing Standard v1.0 -> v1.1 dual-swarm transition by
/// reading `servedSpec`, `seedersBySpec`, and `v11Infohash` (from either the
/// listing response or `GET /api/torrents/<served_infohash>`) and emitting both
/// the active served swarm and its v1.1 twin sorted by reported seeder count.
#[derive(Clone, Debug)]
pub struct PirateFaceIndex {
    name: String,
    base_url: String,
    allow_loopback_peers: bool,
    client: reqwest::Client,
}

impl PirateFaceIndex {
    pub fn new(
        name: impl Into<String>,
        base_url: impl Into<String>,
        allow_loopback_peers: bool,
    ) -> Result<Self> {
        let client = build_index_http_client(15)?;
        Ok(Self {
            name: name.into(),
            base_url: base_url.into().trim_end_matches('/').to_string(),
            allow_loopback_peers,
            client,
        })
    }

    async fn fetch_torrent_entry(
        &self,
        repo: &str,
        quant: Option<&str>,
    ) -> Result<Option<PirateFaceTorrentResponse>> {
        let mut url = format!(
            "{}/api/torrents?repo={}",
            self.base_url,
            urlencoding::encode(repo)
        );
        if let Some(quant) = quant {
            url.push_str("&quant=");
            url.push_str(&urlencoding::encode(quant));
        }
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("request Pirate Face index '{}'", self.name))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            bail!(
                "Pirate Face index '{}' requires authentication or an account key for '{}' (HTTP 401)",
                self.name,
                repo
            );
        }
        let response = response
            .error_for_status()
            .with_context(|| format!("Pirate Face index '{}' returned error", self.name))?;
        let bytes = read_bounded_response(response, MAX_INDEX_JSON_BYTES, &self.name).await?;
        let parsed: PirateFaceTorrentResponse = serde_json::from_slice(&bytes)
            .with_context(|| format!("parse Pirate Face response from '{}'", self.name))?;
        Ok(Some(parsed))
    }

    async fn fetch_torrent_detail(
        &self,
        infohash_v1: &str,
    ) -> Result<Option<PirateFaceTorrentDetail>> {
        let url = format!("{}/api/torrents/{}", self.base_url, infohash_v1);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("request Pirate Face torrent detail '{}'", self.name))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Ok(None);
        }
        let bytes = read_bounded_response(response, MAX_INDEX_JSON_BYTES, &self.name).await?;
        let parsed: PirateFaceTorrentDetail = serde_json::from_slice(&bytes)
            .with_context(|| format!("parse Pirate Face torrent detail from '{}'", self.name))?;
        Ok(Some(parsed))
    }

    fn resolve_same_origin_url(&self, raw: &str) -> Option<String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        let resolved = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            trimmed.to_string()
        } else {
            format!("{}/{}", self.base_url, trimmed.trim_start_matches('/'))
        };
        match ensure_pirateface_origin(&self.base_url, &resolved) {
            Ok(url) => Some(url.to_string()),
            Err(error) => {
                tracing::warn!(
                    index = %self.name,
                    "ignoring cross-origin or invalid torrent URL from Pirate Face: {error:#}"
                );
                None
            }
        }
    }

    fn to_candidate(&self, entry: &PirateFaceTorrentResponse) -> Option<TorrentCandidate> {
        if entry.terms.is_some()
            && entry.magnet.is_none()
            && entry.torrent.is_none()
            && entry.infohash.is_none()
        {
            tracing::warn!(
                index = %self.name,
                "Pirate Face listing requires accepting license terms (accept_terms) before a torrent can be fetched"
            );
            return None;
        }
        if entry.status.as_deref() != Some("approved") {
            return None;
        }
        let mut infohash_v1 = entry
            .infohash
            .as_deref()
            .and_then(|value| parse_infohash_v1(value).ok());
        let mut infohash_v2 = entry
            .infohash_v2
            .as_deref()
            .and_then(|value| parse_infohash_v2(value).ok());
        let revision = entry
            .revision
            .as_deref()
            .and_then(|rev| validate_commit_sha(rev).ok());
        let (validated_magnet, trackers) = validate_index_magnet(
            entry.magnet.as_deref(),
            &mut infohash_v1,
            &mut infohash_v2,
            self.allow_loopback_peers,
        );
        let torrent_url = entry
            .torrent
            .as_deref()
            .and_then(|path| self.resolve_same_origin_url(path));
        if infohash_v1.is_none() && validated_magnet.is_none() && torrent_url.is_none() {
            return None;
        }
        let files = convert_pf_files(&entry.files);
        let trusted_manifest = !files.is_empty() && files.iter().all(|f| f.sha256.is_some());
        let packing_spec = entry
            .served_spec
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let seeders = entry.seeders.or_else(|| {
            packing_spec
                .as_deref()
                .and_then(|spec| entry.seeders_by_spec.get(spec).copied())
        });
        Some(TorrentCandidate {
            source_index: self.name.clone(),
            infohash_v1,
            infohash_v2,
            magnet: validated_magnet,
            torrent_url,
            torrent_bytes: None,
            revision,
            files,
            trackers,
            direct_peers: Vec::new(),
            seeders,
            packing_spec,
            attested_branches: Vec::new(),
            trusted_manifest,
        })
    }

    async fn expand_with_v11_twin(
        &self,
        entry: &PirateFaceTorrentResponse,
        served: TorrentCandidate,
    ) -> Vec<TorrentCandidate> {
        let served_v1 = served.infohash_v1.clone();
        let mut v11_hash = entry
            .v11_infohash
            .as_deref()
            .and_then(|value| parse_infohash_v1(value).ok());
        let mut seeders_by_spec = entry.seeders_by_spec.clone();

        if v11_hash.is_none()
            && served.packing_spec.as_deref() != Some("v1.1")
            && let Some(ref infohash) = served_v1
            && let Ok(Some(detail)) = self.fetch_torrent_detail(infohash).await
        {
            v11_hash = detail
                .v11_infohash
                .as_deref()
                .and_then(|value| parse_infohash_v1(value).ok());
            for (spec, count) in detail.seeders_by_spec {
                seeders_by_spec.entry(spec).or_insert(count);
            }
        }

        let mut candidates = vec![served.clone()];
        if let Some(v11_infohash) = v11_hash
            && served_v1.as_deref() != Some(v11_infohash.as_str())
            && let Some(twin_torrent_url) =
                self.resolve_same_origin_url(&format!("/api/torrents/{v11_infohash}.torrent"))
        {
            candidates.push(TorrentCandidate {
                source_index: self.name.clone(),
                infohash_v1: Some(v11_infohash),
                infohash_v2: None,
                magnet: None,
                torrent_url: Some(twin_torrent_url),
                torrent_bytes: None,
                revision: served.revision,
                files: served.files,
                trackers: served.trackers,
                direct_peers: Vec::new(),
                seeders: seeders_by_spec.get("v1.1").copied(),
                packing_spec: Some("v1.1".to_string()),
                attested_branches: Vec::new(),
                trusted_manifest: served.trusted_manifest,
            });
        }
        candidates
    }
}

/// Allow exact same origin, plus the official Pirate Face API host pair
/// (`pirateface.co` <-> `api.pirateface.co` on matching scheme and port) so an
/// absolute `https://api.pirateface.co/api/torrents/...` URL is accepted when
/// `pirateface_url` is `https://pirateface.co`.
fn ensure_pirateface_origin(base_url: &str, target_url: &str) -> Result<Url> {
    if let Ok(url) = ensure_same_origin(base_url, target_url) {
        return Ok(url);
    }
    let base = Url::parse(base_url).with_context(|| format!("invalid base URL '{base_url}'"))?;
    let target =
        Url::parse(target_url).with_context(|| format!("invalid target URL '{target_url}'"))?;
    let is_official_pair = matches!(
        (base.host_str(), target.host_str()),
        (Some("pirateface.co"), Some("api.pirateface.co"))
            | (Some("api.pirateface.co"), Some("pirateface.co"))
    );
    anyhow::ensure!(
        is_official_pair
            && matches!(target.scheme(), "http" | "https")
            && base.scheme() == target.scheme()
            && base.port_or_known_default() == target.port_or_known_default(),
        "torrent URL host/origin does not match configured index origin"
    );
    Ok(target)
}

fn convert_pf_files(raw_files: &[PirateFaceFile]) -> Vec<TorrentFileEntry> {
    raw_files
        .iter()
        .filter_map(|file| {
            let safe = safe_relative_path(&file.path).ok()?;
            let sha256 = file
                .sha256
                .as_deref()
                .and_then(|value| validate_sha256(value).ok());
            Some(TorrentFileEntry {
                path: normalize_torrent_path(&safe.to_string_lossy()),
                size_bytes: file.size,
                sha256,
                merkle_root: None,
            })
        })
        .collect()
}

#[derive(Debug, Deserialize)]
struct PirateFaceTorrentResponse {
    #[serde(default)]
    revision: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    seeders: Option<u32>,
    #[serde(rename = "servedSpec", alias = "served_spec", default)]
    served_spec: Option<String>,
    #[serde(rename = "seedersBySpec", alias = "seeders_by_spec", default)]
    seeders_by_spec: BTreeMap<String, u32>,
    #[serde(default)]
    infohash: Option<String>,
    #[serde(rename = "infohashV2", alias = "infohash_v2", default)]
    infohash_v2: Option<String>,
    #[serde(rename = "v11Infohash", alias = "v11_infohash", default)]
    v11_infohash: Option<String>,
    #[serde(default)]
    magnet: Option<String>,
    #[serde(default)]
    torrent: Option<String>,
    #[serde(default)]
    quant: Option<String>,
    #[serde(default)]
    terms: Option<serde_json::Value>,
    #[serde(default)]
    files: Vec<PirateFaceFile>,
    #[serde(default)]
    quants: Vec<PirateFaceQuantSummary>,
}

#[derive(Debug, Deserialize)]
struct PirateFaceTorrentDetail {
    #[serde(rename = "v11Infohash", alias = "v11_infohash", default)]
    v11_infohash: Option<String>,
    #[serde(rename = "seedersBySpec", alias = "seeders_by_spec", default)]
    seeders_by_spec: BTreeMap<String, u32>,
}

#[derive(Debug, Deserialize)]
struct PirateFaceQuantSummary {
    quant: String,
    #[serde(default)]
    revision: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PirateFaceFile {
    path: String,
    #[serde(default)]
    sha256: Option<String>,
    #[serde(default)]
    size: Option<u64>,
}

#[async_trait]
impl TorrentIndex for PirateFaceIndex {
    fn name(&self) -> &str {
        &self.name
    }

    async fn resolve_repo(
        &self,
        repo: &str,
        revision: Option<&str>,
    ) -> Result<Vec<TorrentCandidate>> {
        let Some(primary) = self.fetch_torrent_entry(repo, None).await? else {
            return Ok(Vec::new());
        };
        let pinned_revision = revision.filter(|rev| !rev.eq_ignore_ascii_case("main"));
        let mut out = Vec::new();
        let primary_quant = primary.quant.clone();

        let primary_matches = pinned_revision.is_none_or(|wanted| {
            primary
                .revision
                .as_deref()
                .is_some_and(|rev| rev.eq_ignore_ascii_case(wanted))
        });
        if primary_matches && let Some(candidate) = self.to_candidate(&primary) {
            out.extend(self.expand_with_v11_twin(&primary, candidate).await);
        }

        // Pirate Face may list multiple approved revisions/file-sets under `quants[]`.
        // Filter out the primary quant and non-matching pinned revisions BEFORE capping
        // follow-up fetches, then fetch in bounded concurrent batches.
        let followup_quants: Vec<String> = primary
            .quants
            .iter()
            .filter(|summary| primary_quant.as_deref() != Some(summary.quant.as_str()))
            .filter(|summary| {
                pinned_revision.is_none_or(|wanted| {
                    summary
                        .revision
                        .as_deref()
                        .is_some_and(|rev| rev.eq_ignore_ascii_case(wanted))
                })
            })
            .take(MAX_PIRATEFACE_QUANT_FETCHES)
            .map(|summary| summary.quant.clone())
            .collect();

        let mut in_flight = tokio::task::JoinSet::new();
        let mut iter = followup_quants.into_iter();
        loop {
            while in_flight.len() < MAX_CONCURRENT_QUANT_FETCHES {
                let Some(quant) = iter.next() else {
                    break;
                };
                let index = self.clone();
                let repo_owned = repo.to_string();
                in_flight.spawn(async move {
                    let result = index.fetch_torrent_entry(&repo_owned, Some(&quant)).await;
                    (quant, result)
                });
            }
            let Some(joined) = in_flight.join_next().await else {
                break;
            };
            match joined {
                Ok((_, Ok(Some(extra)))) => {
                    if let Some(candidate) = self.to_candidate(&extra) {
                        out.extend(self.expand_with_v11_twin(&extra, candidate).await);
                    }
                }
                Ok((_, Ok(None))) => {}
                Ok((quant, Err(error))) => {
                    tracing::warn!(
                        index = %self.name,
                        repo,
                        quant = %quant,
                        "failed to fetch additional Pirate Face quant swarm: {error:#}"
                    );
                }
                Err(join_err) => {
                    tracing::warn!(
                        index = %self.name,
                        repo,
                        "Pirate Face quant fetch task failed: {join_err}"
                    );
                }
            }
        }

        // Deduplicate by v1 infohash (preserving the first/highest-seeder entry).
        out.sort_by_key(|candidate| std::cmp::Reverse(candidate.seeders.unwrap_or(0)));
        let mut seen_hashes = BTreeSet::new();
        out.retain(|candidate| match candidate.infohash_v1.as_deref() {
            Some(ih) => seen_hashes.insert(ih.to_string()),
            None => true,
        });
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[test]
    fn official_pirateface_api_subdomain_is_allowed_same_origin() {
        let index = PirateFaceIndex::new("pirateface", "https://pirateface.co", false).unwrap();
        assert_eq!(
            index.resolve_same_origin_url(
                "https://api.pirateface.co/api/torrents/1049f55cea4442bc4af91911b3b0c22bc374913e.torrent"
            ),
            Some(
                "https://api.pirateface.co/api/torrents/1049f55cea4442bc4af91911b3b0c22bc374913e.torrent"
                    .to_string()
            )
        );
        assert_eq!(
            index.resolve_same_origin_url("https://evil.example/api/torrents/x.torrent"),
            None
        );
        assert_eq!(
            index.resolve_same_origin_url("http://api.pirateface.co/api/torrents/x.torrent"),
            None
        );
    }

    #[tokio::test]
    async fn resolve_repo_discovers_v11_twin_and_prefers_active_seeder_spec() {
        let v10_ih = "1b5b00e511111111111111111111111111111111";
        let v11_ih = "1049f55cea4442bc4af91911b3b0c22bc374913e";
        let commit = "3260a77d6f04ad2a5b227b1915b6a1d148140fad";
        let sha = "a".repeat(64);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let listing_body = serde_json::json!({
            "status": "approved",
            "revision": commit,
            "seeders": 127,
            "servedSpec": "v1.0",
            "seedersBySpec": { "v1.0": 127, "v1.1": 0 },
            "infohash": v10_ih,
            "torrent": format!("/api/torrents/{v10_ih}.torrent"),
            "files": [{ "path": "model.gguf", "sha256": sha }]
        })
        .to_string();
        let detail_body = serde_json::json!({
            "v11Infohash": v11_ih,
            "seedersBySpec": { "v1.0": 127, "v1.1": 0 }
        })
        .to_string();

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let body = if req.contains("/api/torrents?repo=") {
                    &listing_body
                } else {
                    &detail_body
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                socket.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let index = PirateFaceIndex::new("pirateface", format!("http://{addr}"), true).unwrap();
        let candidates = index
            .resolve_repo("unsloth/Qwen4-35B-A3B-GGUF", None)
            .await
            .unwrap();
        server.await.unwrap();

        assert_eq!(candidates.len(), 2);
        // Served v1.0 swarm stays first while it has more seeders (127 vs 0).
        assert_eq!(candidates[0].infohash_v1.as_deref(), Some(v10_ih));
        assert_eq!(candidates[0].packing_spec.as_deref(), Some("v1.0"));
        assert_eq!(candidates[0].seeders, Some(127));
        // v1.1 twin is included as a verified candidate with its .torrent URL.
        assert_eq!(candidates[1].infohash_v1.as_deref(), Some(v11_ih));
        assert_eq!(candidates[1].packing_spec.as_deref(), Some("v1.1"));
        assert_eq!(candidates[1].seeders, Some(0));
        assert_eq!(
            candidates[1].torrent_url.as_deref(),
            Some(format!("http://{addr}/api/torrents/{v11_ih}.torrent").as_str())
        );
        assert!(candidates[1].trusted_manifest);
    }

    #[tokio::test]
    async fn unauthorized_response_errors_instead_of_silently_returning_unlisted() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = socket.read(&mut buf).await;
            socket
                .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .await
                .unwrap();
        });

        let index = PirateFaceIndex::new("pirateface", format!("http://{addr}"), true).unwrap();
        let err = index
            .resolve_repo("gated/model", None)
            .await
            .expect_err("HTTP 401 must surface an explicit auth error");
        server.await.unwrap();
        assert!(err.to_string().contains("401"), "{err:#}");
    }
}
