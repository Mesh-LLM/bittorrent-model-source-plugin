//! Standalone executable entrypoint for the MeshLLM BitTorrent `model_source.v1` plugin.

use anyhow::{Context, Result};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();

    let name = std::env::var("MESH_LLM_PLUGIN_NAME")
        .context("Launch this executable through mesh-llm plugins, not directly")?;
    mesh_llm_bittorrent::run_plugin(name).await
}
