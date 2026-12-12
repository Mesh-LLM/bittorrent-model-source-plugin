//! Plugin configuration schema and parsing for the BitTorrent `model_source.v1` plugin.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use mesh_llm_plugin::{
    ManifestEntry, config_array, config_boolean, config_enum, config_integer, config_schema,
    config_setting, config_string, config_url, constraint_non_empty,
};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::gossip::GossipTorrentIndex;
use crate::index::IndexRegistry;
use crate::index::json_index::GenericJsonTorrentIndex;
use crate::index::pirateface::{DEFAULT_PIRATEFACE_URL, PirateFaceIndex};
use crate::types::DEFAULT_STALL_TIMEOUT_SECS;

/// Controls whether this node seeds cached models to mesh peers over BitTorrent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MeshSeedingMode {
    /// Never seed after download completes (default).
    #[default]
    Disabled,
    /// Seed verified cached models over BitTorrent and advertise `announce_addr`
    /// to peers in the mesh over `mesh_channel("torrent-hints")`.
    Mesh,
}

/// Typed plugin configuration parsed from `[[plugin]]` `[plugin.settings]` in
/// `~/.mesh-llm/config.toml`. Unknown fields are rejected so config typos fail
/// fast at initialization.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BitTorrentPluginConfig {
    /// Enable Mainline DHT peer discovery.
    pub enable_dht: bool,
    /// Disable HTTP/UDP tracker announces (useful for strictly LAN/mesh swarms).
    pub disable_trackers: bool,
    /// Enable Local Service Discovery (LSD) LAN multicast.
    pub enable_lsd: bool,
    /// Maximum upload rate in bytes/sec during active downloads/seeding (`0` = unlimited).
    pub max_upload_bytes_per_sec: u64,
    /// Seconds of zero progress before aborting a stalled torrent (so host can fall back).
    pub stall_timeout_secs: u64,
    /// Bind IP address for mesh-local seeding (default `"0.0.0.0"`).
    pub listen_addr: String,
    /// Optional TCP listen port for mesh-local seeding (`0` = OS-assigned ephemeral port).
    pub listen_port: u16,
    /// Explicit `"ip:port"` advertised to mesh peers when `mesh_seeding = "mesh"`.
    /// Required for cross-host mesh seeding so unspecified or loopback IPs are never advertised.
    pub announce_addr: Option<String>,
    /// Allow loopback (`127.0.0.1` / `::1`) peer addresses in gossip hints and JSON
    /// indexes (defaults to `false`; enable only for local multi-node testing).
    pub allow_loopback_peers: bool,
    /// Mesh-local seeding mode (`"disabled"` or `"mesh"`).
    pub mesh_seeding: MeshSeedingMode,
    /// Enable receiving and broadcasting torrent hints over `mesh_channel("torrent-hints")`.
    pub gossip_enabled: bool,
    /// Whether gossiped hints from mesh peers may act as manifest trust roots.
    /// Permitted ONLY on private meshes (`MeshVisibility::Private`); rejected on public meshes.
    pub trust_mesh_gossip: bool,
    /// Opt-in to the third-party Pirate Face HTTP index adapter (defaults to `false` so
    /// no external index receives repository names or acts as a digest root unless opted in).
    pub pirateface_enabled: bool,
    /// Base URL for the Pirate Face index adapter (must be `https://`, or loopback `http://`).
    pub pirateface_url: String,
    /// Additional generic open-JSON torrent index base URLs (queried concurrently; must be
    /// `https://`, or loopback `http://` for local mirrors/tests).
    pub json_index_urls: Vec<String>,
}

impl Default for BitTorrentPluginConfig {
    fn default() -> Self {
        Self {
            enable_dht: true,
            disable_trackers: false,
            enable_lsd: false,
            max_upload_bytes_per_sec: 0,
            stall_timeout_secs: DEFAULT_STALL_TIMEOUT_SECS,
            listen_addr: "0.0.0.0".to_string(),
            listen_port: 0,
            announce_addr: None,
            allow_loopback_peers: false,
            mesh_seeding: MeshSeedingMode::Disabled,
            gossip_enabled: true,
            trust_mesh_gossip: false,
            pirateface_enabled: false,
            pirateface_url: DEFAULT_PIRATEFACE_URL.to_string(),
            json_index_urls: Vec::new(),
        }
    }
}

impl BitTorrentPluginConfig {
    /// Parse and validate plugin configuration from `InitializeRequest.settings_json`.
    pub fn from_settings_json(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let value: serde_json::Value = if trimmed.is_empty() {
            serde_json::json!({})
        } else {
            serde_json::from_str(trimmed).context("parse bittorrent settings_json")?
        };
        Self::from_json(&value)
    }

    /// Parse and validate plugin configuration from a JSON value.
    pub fn from_json(value: &serde_json::Value) -> Result<Self> {
        let config: Self =
            if value.is_null() || value.as_object().is_some_and(serde_json::Map::is_empty) {
                Self::default()
            } else {
                serde_json::from_value(value.clone())
                    .context("invalid bittorrent plugin configuration")?
            };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        if self.pirateface_enabled {
            validate_index_url(&self.pirateface_url, "pirateface_url")?;
        }
        for (idx, url) in self.json_index_urls.iter().enumerate() {
            validate_index_url(url, &format!("json_index_urls[{idx}]"))?;
        }
        self.listen_addr.trim().parse::<IpAddr>().with_context(|| {
            format!(
                "listen_addr must be a valid IP address, got {:?}",
                self.listen_addr
            )
        })?;
        if let Some(addr) = self.announce_addr.as_deref() {
            let trimmed = addr.trim();
            if !trimmed.is_empty() {
                let parsed: SocketAddr = trimmed.parse().map_err(|_| {
                    anyhow::anyhow!(
                        "announce_addr must be a valid ip:port socket address, got {addr:?}"
                    )
                })?;
                anyhow::ensure!(
                    crate::reference::is_safe_peer_addr(parsed, self.allow_loopback_peers),
                    "announce_addr {addr:?} must be a routable ip:port (not unspecified/link-local/multicast)"
                );
                anyhow::ensure!(
                    self.listen_port != 0,
                    "announce_addr {addr:?} requires an explicit non-zero listen_port so the bound port matches"
                );
            }
        }
        Ok(())
    }

    pub fn stall_timeout(&self) -> Duration {
        Duration::from_secs(self.stall_timeout_secs)
    }

    pub fn parsed_listen_ip(&self) -> IpAddr {
        self.listen_addr
            .trim()
            .parse()
            .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED))
    }

    pub fn parsed_announce_addr(&self) -> Option<SocketAddr> {
        self.announce_addr
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| s.parse().ok())
    }

    /// Build the ordered pluggable [`IndexRegistry`] from this configuration.
    pub fn build_index_registry(
        &self,
        gossip_index: Arc<GossipTorrentIndex>,
    ) -> Result<IndexRegistry> {
        let mut registry = IndexRegistry::new();
        for (idx, url) in self.json_index_urls.iter().enumerate() {
            let trimmed = url.trim();
            if trimmed.is_empty() {
                continue;
            }
            let adapter = GenericJsonTorrentIndex::new(
                format!("json-index-{}", idx + 1),
                trimmed,
                self.allow_loopback_peers,
            )?;
            registry.push(Arc::new(adapter));
        }
        if self.pirateface_enabled {
            let adapter = PirateFaceIndex::new(
                "pirateface",
                &self.pirateface_url,
                self.allow_loopback_peers,
            )?;
            registry.push(Arc::new(adapter));
        }
        if self.gossip_enabled {
            registry.push(gossip_index);
        }
        Ok(registry)
    }
}

fn validate_index_url(raw: &str, field: &str) -> Result<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{field} must not be empty");
    }
    let parsed = Url::parse(trimmed).with_context(|| format!("invalid URL in {field}: {raw:?}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("{field} must include a host, got {raw:?}"))?;
    let is_loopback = matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]");
    match parsed.scheme() {
        "https" => Ok(()),
        "http" if is_loopback => Ok(()),
        "http" => bail!(
            "{field} must use https:// for non-loopback hosts (plain http:// is allowed only for localhost/127.0.0.1): {raw:?}"
        ),
        other => bail!("{field} has unsupported URL scheme {other:?}: {raw:?}"),
    }
}

/// Declare the plugin's configuration schema for MeshLLM validation and UI projection.
pub fn plugin_config_schema(plugin_name: &str) -> ManifestEntry {
    let empty_urls: Vec<String> = Vec::new();
    config_schema(plugin_name)
        .setting(
            config_setting("enable_dht", config_boolean())
                .description("Use public Mainline DHT for peer discovery.")
                .default_value(&true),
        )
        .setting(
            config_setting("disable_trackers", config_boolean())
                .description("Skip HTTP/UDP tracker announces (useful for strictly LAN/mesh-only swarms).")
                .default_value(&false),
        )
        .setting(
            config_setting("enable_lsd", config_boolean())
                .description("Discover LAN BitTorrent peers via multicast LSD.")
                .default_value(&false),
        )
        .setting(
            config_setting("max_upload_bytes_per_sec", config_integer())
                .description("Upload bandwidth limit during active downloads and seeding (0 = unlimited).")
                .default_value(&0u64),
        )
        .setting(
            config_setting("stall_timeout_secs", config_integer())
                .description("Abort a stalled torrent after this many seconds of zero progress so MeshLLM can fall back.")
                .default_value(&DEFAULT_STALL_TIMEOUT_SECS),
        )
        .setting(
            config_setting("mesh_seeding", config_enum(["disabled", "mesh"]))
                .description("Seed verified cached models to mesh peers over BitTorrent (`disabled` or `mesh`).")
                .default_value(&"disabled"),
        )
        .setting(
            config_setting("listen_addr", config_string())
                .description("Bind IP address for mesh-local BitTorrent seeding.")
                .default_value(&"0.0.0.0"),
        )
        .setting(
            config_setting("listen_port", config_integer())
                .description("TCP port for mesh-local BitTorrent seeding (0 = OS-assigned).")
                .default_value(&0u16),
        )
        .setting(
            config_setting("announce_addr", config_string())
                .description("Explicit routable ip:port advertised to mesh peers when mesh_seeding = \"mesh\"."),
        )
        .setting(
            config_setting("allow_loopback_peers", config_boolean())
                .description("Allow loopback peer addresses in gossip hints and JSON indexes (local testing only).")
                .default_value(&false),
        )
        .setting(
            config_setting("gossip_enabled", config_boolean())
                .description("Exchange verified torrent infohashes and direct peer addresses over mesh_channel(\"torrent-hints\").")
                .default_value(&true),
        )
        .setting(
            config_setting("trust_mesh_gossip", config_boolean())
                .description("Treat gossiped peer SHA-256 manifests as trusted (private meshes only; refused on public meshes).")
                .default_value(&false),
        )
        .setting(
            config_setting("pirateface_enabled", config_boolean())
                .description("Opt in to querying the third-party Pirate Face index adapter.")
                .default_value(&false),
        )
        .setting(
            config_setting("pirateface_url", config_url())
                .description("Base HTTPS URL of the Pirate Face index API.")
                .default_value(&DEFAULT_PIRATEFACE_URL)
                .constraint(constraint_non_empty()),
        )
        .setting(
            config_setting("json_index_urls", config_array(config_url()))
                .description("Ordered list of open-JSON HTTPS torrent index base URLs (competitors or self-hosted mirrors).")
                .default_value(&empty_urls),
        )
        .into()
}
