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
    `resolve`, quant selectors (`--file Q4_K_M`), and automatic primary GGUF
    + split-shard selection on bare magnets
  - Pluggable `TorrentIndex` chain (queried concurrently; ordered by priority):
    - `json_index` — open static-hostable JSON schema for any competitor or
      self-hosted mirror (`GET {base_url}/v1/repos/{owner}/{repo}.json`)
    - `pirateface` — optional opt-in adapter for `pirateface.co` (including
      `api.pirateface.co`, `servedSpec`/`seedersBySpec`, and `v11Infohash`
      v1.0 -> v1.1 dual-swarm twin discovery)
    - `gossip` — mesh-native peer-advertised swarm hints
  - Direct `.torrent` HTTP fetch (same-origin checked, redirects disabled,
    32 MiB cap) to avoid slow BEP-9 magnet metadata stalls, configurable stall
    and total timeouts, automatic BEP-19 web-seed stripping, and cooperative
    `cancel(fetch_id)` across every download phase
- **Phase 2 — Mesh Gossip & Opt-In Cluster Swarming**
  - Exchanges validated `GossipTorrentHint` messages over
    `mesh_channel("torrent-hints")` with automatic `peer_up` sync and
    `peer_down` pruning
  - Pools safe direct peer socket addresses (`bt_peer_addr`) into
    `initial_peers` for zero-DHT LAN/cluster rollouts
  - Opt-in `mesh_seeding = "mesh"` (disabled by default) packs verified cached
    files into canonical hybrid (v1 + v2, BEP 47 + BEP 52) torrents conforming
    to the **Model Packing Standard v1.1** (`PACKING_SPEC.md`: `<org>--<repo>@<commit_12>`
    root naming with local-folder basename fallback, byte-identical `btih` +
    `btmh` infohashes, per-component UTF-8 sort order, canonical piece length,
    BEP 47 piece-boundary padding, standard skip filters, and BEP 52 Merkle
    roots) from a private hardlinked view (never writing into the Hugging Face
    `blobs/` cache) and waits for 100% piece verification before announcing
- **Phase 3 — Piece-Selective Byte-Range Reads (`read_range`)**
  - Serves sparse `[offset, offset + length)` reads via `librqbit`'s
    `ManagedTorrent::stream` (`AsyncSeek` + `AsyncRead`) on torrents added
    with `only_files: Some(vec![])` (parking the single active stream at EOF
    after each read — at most 1 trailing piece on non-piece-aligned files),
    backed by a bounded 2-slot LRU session pool (10-minute idle TTL, 8 MiB
    per-read cap) and `(repo, revision)` candidate cache
- **Observability & Control**
  - Publishes live status snapshots to `GET /api/status` via `plugin_status.v1`
  - Exposes `mesh-llm plugins call bittorrent status | hints | cancel`

## Installation

Build and package locally (requires Rust 1.88+ and `just`):

```sh
just package
mesh-llm plugins install dist/bittorrent-v0.1.0-<target>.tar.gz
```

Or build from source and point `[[plugin]].command` at `target/release/bittorrent`.

## Configuration (`~/.mesh-llm/config.toml`)

BitTorrent is strictly **opt-in**: install the plugin and add `"bittorrent"` to
`[downloads].sources` (or per-model `[[models]].download_sources`, or
`--download-source bittorrent`). Third-party HTTP indexes (`pirateface_enabled`)
also default to `false` so no repository names leave the node until you opt in.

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

[plugin.settings]
enable_dht = true
disable_trackers = false
enable_lsd = false
max_upload_bytes_per_sec = 0
stall_timeout_secs = 30

# Phase 2: mesh gossip + opt-in LAN/cluster seeding ("disabled" | "mesh")
gossip_enabled = true
trust_mesh_gossip = false
mesh_seeding = "disabled"
listen_addr = "0.0.0.0"
listen_port = 0
# announce_addr = "10.0.0.12:6881"   # requires non-zero listen_port
allow_loopback_peers = false

# Pluggable indexes (HTTPS required for non-loopback URLs)
pirateface_enabled = false
pirateface_url = "https://pirateface.co"
json_index_urls = []
```

## Trust Model & Security

- **Digest & revision provenance:** Untrusted mesh gossip (`trust_mesh_gossip = false`)
  never supplies SHA-256 digests or commit revisions for `describe` or repo
  `fetch`. Gossip peers can only accelerate transport (`direct_peers`) for
  swarms already pinned by a trusted HTTPS index or by host-supplied
  `expected_files[].expected_sha256`.
- **Private-mesh-only trusted gossip:** Setting `trust_mesh_gossip = true` is
  rejected at initialization on public meshes (`MeshVisibility::Public`).
- **Branch membership:** `describe` returns `branch_contains_commit = Some(true)`
  only when a non-gossip index explicitly attests that branch in its `branches`
  list for the requested commit SHA.
- **No default third-party index:** `pirateface_enabled` defaults to `false`.
  All non-loopback index URLs must use `https://`, redirects are disabled, and
  unsafe peer and literal-IP tracker addresses (loopback, link-local/IMDS
  `169.254.169.254`, multicast, unspecified) are rejected across JSON indexes,
  magnets, `.torrent` announce lists, and gossip hints.
- **Mesh seeding exposure:** When `mesh_seeding = "mesh"` is enabled, the
  seeder listens on `listen_addr:listen_port` and serves pieces to any peer
  that knows a seeded torrent's infohash. Set `announce_addr` explicitly for
  cross-host seeding and firewall the port to your private mesh or LAN.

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
just package   # release binary and reproducible plugin archive in dist/
just ci        # check + test + package
```
