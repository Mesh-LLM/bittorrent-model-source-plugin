//! Vendor-neutral BitTorrent `model_source.v1` plugin for MeshLLM.
//!
//! Combines:
//! - **Phase 1:** Pure-Rust `librqbit` selective file downloads, `bt://` and
//!   `magnet:?` direct URIs, and pluggable [`index::TorrentIndex`] adapters
//!   (generic open-JSON indexes + optional Pirate Face adapter).
//! - **Phase 2:** Mesh-native torrent hint gossip over
//!   `mesh_channel("torrent-hints")` ([`gossip::GossipTorrentIndex`]) and
//!   opt-in mesh-local seeding ([`seeding::MeshSeeder`]) with direct peer
//!   injection for zero-DHT cluster rollouts.
//! - **Phase 3:** Piece-selective BitTorrent byte-range reads
//!   ([`range_reader::TorrentRangeReaderPool`]) backing `model_source.v1`
//!   `read_range` without touching Skippy.

pub mod config;
pub mod engine;
pub mod gossip;
pub mod handler;
pub mod index;
pub mod packer;
pub mod plugin;
pub mod range_reader;
pub mod reference;
pub mod seeding;
pub mod types;

pub use config::{BitTorrentPluginConfig, MeshSeedingMode};
pub use plugin::{build_bittorrent_plugin, run_plugin};
