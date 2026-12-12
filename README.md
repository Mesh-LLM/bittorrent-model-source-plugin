# bittorrent-model-source-plugin

Vendor-neutral BitTorrent `model_source.v1` plugin for [MeshLLM](https://github.com/Mesh-LLM/mesh-llm).

Acquires model weights over pure-Rust BitTorrent (`librqbit`) with pluggable
torrent indexes, mesh-native magnet hint gossip, opt-in LAN/mesh swarming, and
piece-selective byte-range reads — keeping BitTorrent protocols and
dependencies completely outside MeshLLM core.

## Capabilities

- **Phase 1 — Pure-Rust BitTorrent + Pluggable Indexes**
  - Selective file downloads (`only_files`) so multi-quant 200+ GiB repo
    torrents fetch only the requested quant and required sidecars
  - Direct URI support (`bt://<infohash>/<path>` and `magnet:?...`) with
    `resolve` and automatic primary GGUF selection on bare magnets
  - Pluggable `TorrentIndex` chain:
    - `gossip` — mesh-native peer-advertised swarm hints
    - `json_index` — open static-hostable JSON schema for any competitor or
      self-hosted mirror (`GET {base_url}/v1/repos/{owner}/{repo}.json`)
    - `pirateface` — optional reference adapter for `pirateface.co`
  - Direct `.torrent` HTTP fetch (same-origin checked, 32 MiB cap) to avoid
    slow BEP-9 magnet metadata stalls, configurable stall timeout, BEP-19
    web-seed stripping, and live cooperative `cancel(fetch_id)`
- **Phase 2 — Mesh Gossip & Opt-In Cluster Swarming**
  - Exchanges validated `GossipTorrentHint` messages over
    `mesh_channel("torrent-hints")` with automatic `peer_up` sync and
    `peer_down` pruning
  - Pools direct peer socket addresses (`bt_peer_addr`) into `initial_peers`
    for zero-DHT LAN/cluster rollouts
  - Opt-in `mesh_seeding = "mesh"` (disabled by default) seeds verified cached
    files directly to mesh peers over BitTorrent
- **Phase 3 — Piece-Selective Byte-Range Reads (`read_range`)**
  - Serves sparse `[offset, offset + length)` reads via `librqbit`'s
    `ManagedTorrent::stream` (`AsyncSeek` + `AsyncRead`) backed by a bounded
    2-slot LRU session pool (10-minute idle TTL), downloading only the
    overlapping pieces (ready for Skippy sparse audit integration with zero
    Skippy changes required)
- **Observability & Control**
  - Publishes live status snapshots to `GET /api/status` via `plugin_status.v1`
  - Exposes `mesh-llm plugins call bittorrent status | hints | cancel`

## Configuration (`~/.mesh-llm/config.toml`)

BitTorrent is strictly **opt-in**: install the plugin and add `"bittorrent"` to
`[downloads].sources` (or per-model `[[models]].download_sources`, or
`--download-source bittorrent`).

```toml
[downloads]
# Examples:
#   ["huggingface", "bittorrent"]   # HF primary, BitTorrent fallback
#   ["bittorrent", "huggingface"]   # BitTorrent primary, HF fallback
#   ["bittorrent"]                  # BitTorrent only (zero HF traffic)
sources = ["huggingface", "bittorrent"]

[[plugin]]
name = "bittorrent"
command = "/path/to/bittorrent"

[plugin.config]
enable_dht = true
allow_web_seeds = true
disable_trackers = false
max_upload_bytes_per_sec = 0
stall_timeout_secs = 30

# Phase 2: mesh gossip + opt-in LAN/cluster seeding ("disabled" | "mesh")
gossip_enabled = true
trust_mesh_gossip = false
mesh_seeding = "disabled"
listen_port = 0
# announce_addr = "10.0.0.12:6881"

# Pluggable indexes (Pirate Face optional; add any open-JSON mirrors)
pirateface_enabled = true
pirateface_url = "https://pirateface.co"
json_index_urls = []
```

## Usage

```sh
# Repo-addressed models use the configured [downloads].sources chain transparently
mesh-llm download unsloth/Qwen3-8B-GGUF:Q4_K_M
mesh-llm serve --model unsloth/Qwen3-8B-GGUF:Q4_K_M --download-source bittorrent

# BitTorrent-native direct URIs (zero external index needed)
mesh-llm download "bt://<40-hex-infohash>/model-Q4_K_M.gguf" --download-source bittorrent
mesh-llm download "magnet:?xt=urn:btih:<40-hex>" --file Q4_K_M --download-source bittorrent

# Inspect live status and mesh-gossiped hints
mesh-llm plugins call bittorrent status
mesh-llm plugins call bittorrent hints
```

## Development

```sh
just check     # cargo fmt --check, cargo check, cargo clippy -D warnings
just test      # offline loopback BitTorrent + mock index + gossip + range tests
just package   # release binary and installable plugin archive in dist/
just ci        # check + test + package
```
