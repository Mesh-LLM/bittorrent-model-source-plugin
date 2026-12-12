pub mod direct;
pub(crate) mod http;
pub mod json_index;
pub mod pirateface;

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;

use crate::types::TorrentCandidate;

/// Pluggable torrent index resolver mapping a repository `(owner/repo, optional revision)`
/// to zero or more candidate torrents.
#[async_trait]
pub trait TorrentIndex: Send + Sync {
    /// Human-readable identifier of this index (e.g. `"pirateface"`, `"json_index"`, `"gossip"`).
    fn name(&self) -> &str;

    /// Resolve available torrents for `repo` (and optional pinned `revision`).
    async fn resolve_repo(
        &self,
        repo: &str,
        revision: Option<&str>,
    ) -> Result<Vec<TorrentCandidate>>;
}

/// Ordered registry of configured [`TorrentIndex`] resolvers.
#[derive(Clone, Default)]
pub struct IndexRegistry {
    indexes: Vec<Arc<dyn TorrentIndex>>,
}

impl IndexRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, index: Arc<dyn TorrentIndex>) {
        self.indexes.push(index);
    }

    pub fn is_empty(&self) -> bool {
        self.indexes.is_empty()
    }

    pub fn names(&self) -> Vec<&str> {
        self.indexes.iter().map(|idx| idx.name()).collect()
    }

    /// Query every configured index concurrently, preserving configured index
    /// priority order while logging and skipping transient errors from
    /// individual indexes.
    pub async fn resolve_repo(&self, repo: &str, revision: Option<&str>) -> Vec<TorrentCandidate> {
        let mut tasks = tokio::task::JoinSet::new();
        for (idx, index) in self.indexes.iter().cloned().enumerate() {
            let repo = repo.to_string();
            let revision = revision.map(str::to_string);
            tasks.spawn(async move {
                let res = index.resolve_repo(&repo, revision.as_deref()).await;
                (idx, index.name().to_string(), res)
            });
        }

        let mut per_index: Vec<Vec<TorrentCandidate>> = vec![Vec::new(); self.indexes.len()];
        while let Some(joined) = tasks.join_next().await {
            if let Ok((idx, name, outcome)) = joined {
                match outcome {
                    Ok(found) => per_index[idx] = found,
                    Err(error) => {
                        tracing::warn!(
                            index = %name,
                            repo,
                            revision = revision.unwrap_or(""),
                            "torrent index resolution failed: {error:#}"
                        );
                    }
                }
            }
        }
        per_index.into_iter().flatten().collect()
    }
}
