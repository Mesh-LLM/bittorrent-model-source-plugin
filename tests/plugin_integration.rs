//! Offline end-to-end integration tests covering all three phases of the
//! BitTorrent `model_source.v1` plugin using real loopback `librqbit` seeders
//! and local HTTP mock indexes (zero internet / zero public DHT).

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;

use base64::Engine as _;
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions,
};
use mesh_llm_bittorrent::config::{BitTorrentPluginConfig, MeshSeedingMode};
use mesh_llm_bittorrent::gossip::{GossipTorrentHint, TORRENT_HINTS_CHANNEL, TorrentHintMessage};
use mesh_llm_bittorrent::handler::PluginState;
use mesh_llm_bittorrent::plugin::build_bittorrent_plugin;
use mesh_llm_bittorrent::types::TorrentFileEntry;
use mesh_llm_plugin::model_source::{
    ModelSourceExpectedFile, ModelSourceFetchRequest, ModelSourceRequest, ModelSourceResponse,
};
use mesh_llm_plugin::{
    LocalStream, PROTOCOL_VERSION, PluginRuntime, proto, read_envelope, write_envelope,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TEST_COMMIT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

struct LoopbackSeeder {
    session: Arc<Session>,
    addr: SocketAddr,
    infohash_v1: String,
    torrent_bytes: Vec<u8>,
}

async fn start_loopback_seeder(root_dir: &Path, name: &str) -> LoopbackSeeder {
    let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
    let created = librqbit::create_torrent(
        root_dir,
        CreateTorrentOptions {
            name: Some(name),
            piece_length: Some(16 * 1024),
            trackers: Vec::new(),
        },
        &spawner,
    )
    .await
    .expect("create test torrent");
    let infohash_v1 = hex::encode(created.info_hash().0);
    let torrent_bytes = created.as_bytes().expect("encode test torrent").to_vec();

    let session = Session::new_with_opts(
        root_dir.to_path_buf(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            persistence: None,
            fastresume: false,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                ipv4_only: true,
                enable_upnp_port_forwarding: false,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .expect("start loopback seeder");

    let addr = session
        .listen_addr()
        .expect("seeder must bind a TCP listen addr");

    let parent = if root_dir.is_dir() {
        root_dir.parent().unwrap_or(root_dir).to_path_buf()
    } else {
        root_dir.parent().unwrap().to_path_buf()
    };
    let output_folder = if root_dir.is_dir() {
        root_dir.to_path_buf()
    } else {
        parent
    };

    let response = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(output_folder.display().to_string()),
                overwrite: true,
                disable_trackers: true,
                ..Default::default()
            }),
        )
        .await
        .expect("add torrent to seeder");
    let handle = response.into_handle().expect("seeder handle");
    handle
        .wait_until_completed()
        .await
        .expect("seeder verify completed");

    LoopbackSeeder {
        session,
        addr,
        infohash_v1,
        torrent_bytes,
    }
}

async fn spawn_mock_json_index(
    index_json: String,
    torrent_bytes: Vec<u8>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock json index");
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let index_json = index_json.clone();
            let torrent_bytes = torrent_bytes.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = req
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/");
                if path.ends_with(".torrent") {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/x-bittorrent\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        torrent_bytes.len()
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(&torrent_bytes).await;
                } else if path.ends_with(".json") {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        index_json.len()
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(index_json.as_bytes()).await;
                } else {
                    let _ = socket
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
                let _ = socket.shutdown().await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

struct TestHostHarness {
    stream: LocalStream,
    next_id: u64,
    plugin_task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl TestHostHarness {
    async fn start(state: PluginState, config_json: serde_json::Value) -> Self {
        let (host_stream, plugin_stream) = tokio::io::duplex(256 * 1024);
        let plugin = build_bittorrent_plugin("bittorrent", state);
        let plugin_task = tokio::spawn(async move {
            PluginRuntime::run_with_stream(plugin, LocalStream::Memory(plugin_stream)).await
        });

        let mut harness = Self {
            stream: LocalStream::Memory(host_stream),
            next_id: 1,
            plugin_task,
        };
        harness.initialize(config_json).await;
        harness
    }

    async fn initialize(&mut self, config_json: serde_json::Value) {
        let init_id = self.alloc_id();
        write_envelope(
            &mut self.stream,
            &proto::Envelope {
                protocol_version: PROTOCOL_VERSION,
                request_id: init_id,
                plugin_id: "bittorrent".into(),
                payload: Some(proto::envelope::Payload::InitializeRequest(
                    proto::InitializeRequest {
                        host_protocol_version: PROTOCOL_VERSION,
                        host_version: "0.81.0".into(),
                        settings_json: config_json.to_string(),
                        mesh_visibility: proto::MeshVisibility::Private as i32,
                        host_capabilities: vec![
                            mesh_llm_plugin::host_capabilities::MODEL_SOURCE.into(),
                        ],
                        ..Default::default()
                    },
                )),
            },
        )
        .await
        .expect("send InitializeRequest");

        let resp = self.read_response(init_id).await;
        match resp.payload {
            Some(proto::envelope::Payload::InitializeResponse(init)) => {
                let manifest = init.manifest.expect("plugin manifest");
                let ms = manifest.model_source.expect("model_source manifest");
                assert!(ms.supports_describe);
                assert!(ms.supports_notify_cached);
                assert!(ms.supports_resolve);
                assert!(ms.supports_search);
                assert!(ms.supports_range_read);
                assert_eq!(ms.uri_schemes, vec!["bt".to_string(), "magnet".to_string()]);
            }
            other => panic!("expected InitializeResponse, got {other:?}"),
        }
    }

    fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    async fn read_response(&mut self, expected_id: u64) -> proto::Envelope {
        loop {
            let env = read_envelope(&mut self.stream)
                .await
                .expect("read envelope");
            if env.request_id == expected_id {
                return env;
            }
        }
    }

    async fn invoke_model_source(&mut self, request: &ModelSourceRequest) -> ModelSourceResponse {
        let req_id = self.alloc_id();
        write_envelope(
            &mut self.stream,
            &proto::Envelope {
                protocol_version: PROTOCOL_VERSION,
                request_id: req_id,
                plugin_id: "bittorrent".into(),
                payload: Some(proto::envelope::Payload::InvokeServiceRequest(
                    proto::InvokeServiceRequest {
                        kind: proto::ServiceKind::ModelSource as i32,
                        service_name: "model_source".into(),
                        input_json: serde_json::to_string(request).unwrap(),
                        ..Default::default()
                    },
                )),
            },
        )
        .await
        .expect("send model_source request");

        let resp = self.read_response(req_id).await;
        match resp.payload {
            Some(proto::envelope::Payload::InvokeServiceResponse(out)) => {
                assert!(
                    !out.is_error,
                    "unexpected model_source error: {}",
                    out.output_json
                );
                serde_json::from_str(&out.output_json).expect("decode ModelSourceResponse")
            }
            other => panic!("expected InvokeServiceResponse, got {other:?}"),
        }
    }

    async fn send_mesh_event(&mut self, event: proto::MeshEvent) {
        write_envelope(
            &mut self.stream,
            &proto::Envelope {
                protocol_version: PROTOCOL_VERSION,
                request_id: 0,
                plugin_id: "bittorrent".into(),
                payload: Some(proto::envelope::Payload::MeshEvent(event)),
            },
        )
        .await
        .expect("send MeshEvent");
    }

    async fn send_channel_message(&mut self, message: proto::ChannelMessage) {
        write_envelope(
            &mut self.stream,
            &proto::Envelope {
                protocol_version: PROTOCOL_VERSION,
                request_id: 0,
                plugin_id: "bittorrent".into(),
                payload: Some(proto::envelope::Payload::ChannelMessage(message)),
            },
        )
        .await
        .expect("send ChannelMessage");
    }

    async fn shutdown(self) {
        drop(self.stream);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.plugin_task).await;
    }
}

#[tokio::test]
async fn phase1_and_phase3_json_index_selective_fetch_and_piece_range_read() {
    let tmp = tempfile::tempdir().unwrap();
    let seed_dir = tmp.path().join("demo-model");
    std::fs::create_dir_all(&seed_dir).unwrap();

    // Two quants inside one multi-file torrent (128 KiB each across 8 pieces).
    let q4_bytes: Vec<u8> = (0..(128 * 1024)).map(|i| (i % 251) as u8).collect();
    let q8_bytes: Vec<u8> = (0..(128 * 1024)).map(|i| ((i * 7) % 251) as u8).collect();
    std::fs::write(seed_dir.join("model-Q4_K_M.gguf"), &q4_bytes).unwrap();
    std::fs::write(seed_dir.join("model-Q8_0.gguf"), &q8_bytes).unwrap();

    let seeder = start_loopback_seeder(&seed_dir, "demo-model").await;
    let q4_sha = sha256_hex(&q4_bytes);
    let q8_sha = sha256_hex(&q8_bytes);

    let index_json = serde_json::json!({
        "torrents": [
            {
                "revision": TEST_COMMIT,
                "infohash_v1": seeder.infohash_v1,
                "torrent_url": "/demo.torrent",
                "seeders": 3,
                "direct_peers": [seeder.addr.to_string()],
                "files": [
                    { "path": "model-Q4_K_M.gguf", "size_bytes": q4_bytes.len(), "sha256": q4_sha },
                    { "path": "model-Q8_0.gguf", "size_bytes": q8_bytes.len(), "sha256": q8_sha }
                ]
            }
        ]
    })
    .to_string();
    let (index_url, index_server) =
        spawn_mock_json_index(index_json, seeder.torrent_bytes.clone()).await;

    let state = PluginState::new();
    let cfg = serde_json::json!({
        "enable_dht": false,
        "disable_trackers": true,
        "pirateface_enabled": false,
        "gossip_enabled": true,
        "json_index_urls": [index_url],
        "stall_timeout_secs": 15
    });
    let mut host = TestHostHarness::start(state.clone(), cfg).await;

    assert_phase1_resolve_and_describe(&mut host, &seeder.infohash_v1, q4_bytes.len() as u64).await;

    // 3. Selective Phase 1 fetch: request ONLY model-Q4_K_M.gguf (skip Q8_0).
    let staging = tmp.path().join("host-staging");
    std::fs::create_dir_all(&staging).unwrap();
    match host
        .invoke_model_source(&ModelSourceRequest::Fetch(ModelSourceFetchRequest {
            fetch_id: Some("fetch-1".into()),
            repo: Some("org/demo".into()),
            revision: Some(TEST_COMMIT.into()),
            file: Some("model-Q4_K_M.gguf".into()),
            direct_uri: None,
            dest_dir: staging.display().to_string(),
            expected_sha256: Some(q4_sha.clone()),
            expected_files: vec![ModelSourceExpectedFile {
                path: "model-Q4_K_M.gguf".into(),
                expected_sha256: Some(q4_sha.clone()),
                size_bytes: Some(q4_bytes.len() as u64),
            }],
            timeout_ms: Some(15_000),
        }))
        .await
    {
        ModelSourceResponse::Fetch(res) => {
            assert_eq!(res.content_id.as_deref(), Some(seeder.infohash_v1.as_str()));
            assert_eq!(res.files.len(), 1);
            assert_eq!(res.files[0].relative_path, "model-Q4_K_M.gguf");
            let fetched_path = staging.join(&res.files[0].staged_path);
            assert_eq!(std::fs::read(&fetched_path).unwrap(), q4_bytes);
        }
        other => panic!("unexpected Fetch response: {other:?}"),
    }

    assert_phase3_range_reads(&mut host, &state, &q4_bytes).await;

    state.range_pool.shutdown().await;
    host.shutdown().await;
    seeder.session.stop().await;
    index_server.abort();
}

async fn assert_phase1_resolve_and_describe(
    host: &mut TestHostHarness,
    infohash_v1: &str,
    expected_len: u64,
) {
    match host
        .invoke_model_source(&ModelSourceRequest::Resolve {
            uri: format!("bt://{infohash_v1}/model-Q4_K_M.gguf"),
            file: None,
        })
        .await
    {
        ModelSourceResponse::Resolve(res) => {
            assert_eq!(res.content_id, infohash_v1);
            assert_eq!(
                res.primary_relative_path.as_deref(),
                Some("model-Q4_K_M.gguf")
            );
        }
        other => panic!("unexpected Resolve response: {other:?}"),
    }

    match host
        .invoke_model_source(&ModelSourceRequest::Availability {
            repo: "org/demo".into(),
            revision: Some(TEST_COMMIT.into()),
            file: Some("model-Q4_K_M.gguf".into()),
        })
        .await
    {
        ModelSourceResponse::Availability(avail) => {
            assert!(avail.listed);
            assert_eq!(avail.content_id.as_deref(), Some(infohash_v1));
            assert_eq!(avail.size_bytes, Some(expected_len));
        }
        other => panic!("unexpected Availability response: {other:?}"),
    }

    match host
        .invoke_model_source(&ModelSourceRequest::Describe {
            repo: "org/demo".into(),
            revision: Some(TEST_COMMIT.into()),
            branch: Some("main".into()),
        })
        .await
    {
        ModelSourceResponse::Describe(desc) => {
            assert_eq!(desc.revision.as_deref(), Some(TEST_COMMIT));
            assert_eq!(desc.branch_contains_commit, Some(true));
            assert_eq!(desc.files.len(), 2);
        }
        other => panic!("unexpected Describe response: {other:?}"),
    }
}

async fn assert_phase3_range_reads(
    host: &mut TestHostHarness,
    state: &PluginState,
    q4_bytes: &[u8],
) {
    for (offset, length) in [(0u64, 1024u64), (70_000u64, 4096u64)] {
        match host
            .invoke_model_source(&ModelSourceRequest::ReadRange {
                repo: "org/demo".into(),
                revision: TEST_COMMIT.into(),
                file: "model-Q4_K_M.gguf".into(),
                offset,
                length,
            })
            .await
        {
            ModelSourceResponse::ReadRange(range) => {
                assert_eq!(range.total_size, Some(q4_bytes.len() as u64));
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(&range.data_base64)
                    .unwrap();
                assert_eq!(
                    decoded,
                    q4_bytes[offset as usize..(offset + length) as usize]
                );
            }
            other => panic!("unexpected ReadRange response: {other:?}"),
        }
    }
    assert_eq!(state.range_pool.open_count().await, 1);
}

#[tokio::test]
async fn phase2_mesh_gossip_swarming_peer_down_pruning_and_opt_in_seeding() {
    let tmp = tempfile::tempdir().unwrap();
    let model_file = tmp.path().join("cluster-model-Q4_K_M.gguf");
    let model_bytes: Vec<u8> = (0..(64 * 1024)).map(|i| ((i * 3) % 253) as u8).collect();
    std::fs::write(&model_file, &model_bytes).unwrap();
    let model_sha = sha256_hex(&model_bytes);

    // Peer A seeds the verified cached file using opt-in `mesh_seeding = "mesh"`.
    let seeder_a = mesh_llm_bittorrent::seeding::MeshSeeder::new();
    let seed_cfg = BitTorrentPluginConfig {
        enable_dht: false,
        disable_trackers: true,
        pirateface_enabled: false,
        mesh_seeding: MeshSeedingMode::Mesh,
        listen_port: 0,
        ..Default::default()
    };
    let seeded_hint = seeder_a
        .seed_cached_file(
            &seed_cfg,
            Some("corp/cluster-model"),
            Some(TEST_COMMIT),
            "cluster-model-Q4_K_M.gguf",
            &model_file,
            Some(model_sha.clone()),
        )
        .await
        .expect("seed cached file")
        .expect("mesh_seeding=mesh returns a GossipTorrentHint");
    assert!(seeded_hint.bt_peer_addr.is_some());

    // Peer B runs with ZERO external indexes (no Pirate Face, no JSON index, no DHT, no trackers)
    // and learns about Peer A purely via `mesh_channel("torrent-hints")`!
    let state_b = PluginState::new();
    let cfg_b = serde_json::json!({
        "enable_dht": false,
        "disable_trackers": true,
        "pirateface_enabled": false,
        "gossip_enabled": true,
        "trust_mesh_gossip": false,
        "stall_timeout_secs": 15
    });
    let mut host_b = TestHostHarness::start(state_b.clone(), cfg_b).await;

    host_b
        .send_mesh_event(proto::MeshEvent {
            kind: proto::mesh_event::Kind::PeerUp as i32,
            peer: Some(proto::MeshPeer {
                peer_id: "peer-a".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await;
    let announce = TorrentHintMessage::Announce {
        hint: seeded_hint.clone(),
    };
    host_b
        .send_channel_message(proto::ChannelMessage {
            channel: TORRENT_HINTS_CHANNEL.into(),
            source_peer_id: "peer-a".into(),
            content_type: "application/json".into(),
            body: serde_json::to_vec(&announce).unwrap(),
            message_kind: "announce".into(),
            ..Default::default()
        })
        .await;

    // Wait briefly for the async channel message to land in Peer B's gossip store.
    for _ in 0..40 {
        if state_b.gossip.snapshot().total_hints > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(state_b.gossip.snapshot().total_hints, 1);

    assert_gossip_search_describe_and_fetch(&mut host_b, tmp.path(), &model_sha, &model_bytes)
        .await;

    // PeerDown prunes Peer A's hints cleanly.
    host_b
        .send_mesh_event(proto::MeshEvent {
            kind: proto::mesh_event::Kind::PeerDown as i32,
            peer: Some(proto::MeshPeer {
                peer_id: "peer-a".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await;
    for _ in 0..40 {
        if state_b.gossip.snapshot().total_hints == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(state_b.gossip.snapshot().total_hints, 0);

    // Verify invalid gossip hints (path traversal, bad infohash) are rejected.
    let bad_hint = GossipTorrentHint {
        repo: Some("evil/repo".into()),
        revision: None,
        infohash_v1: "a".repeat(40),
        infohash_v2: None,
        files: vec![TorrentFileEntry {
            path: "../escape.gguf".into(),
            size_bytes: Some(10),
            sha256: None,
            merkle_root: None,
        }],
        trackers: Vec::new(),
        bt_peer_addr: None,
        announced_at_unix_ms: 1,
    };
    assert!(
        state_b
            .gossip
            .record_peer_hint("evil-peer", bad_hint)
            .is_err()
    );

    host_b.shutdown().await;
    seeder_a.shutdown().await;
}

async fn assert_gossip_search_describe_and_fetch(
    host_b: &mut TestHostHarness,
    tmp_root: &Path,
    model_sha: &str,
    model_bytes: &[u8],
) {
    match host_b
        .invoke_model_source(&ModelSourceRequest::Search {
            query: "cluster-model".into(),
            limit: 5,
        })
        .await
    {
        ModelSourceResponse::Search(results) => {
            assert_eq!(results.hits.len(), 1);
            assert_eq!(
                results.hits[0].model_ref,
                "corp/cluster-model/cluster-model-Q4_K_M.gguf"
            );
        }
        other => panic!("unexpected Search response: {other:?}"),
    }

    // Untrusted gossip (`trust_mesh_gossip = false`) NEVER vouches for branch membership!
    match host_b
        .invoke_model_source(&ModelSourceRequest::Describe {
            repo: "corp/cluster-model".into(),
            revision: Some(TEST_COMMIT.into()),
            branch: Some("main".into()),
        })
        .await
    {
        ModelSourceResponse::Describe(desc) => {
            assert_eq!(desc.branch_contains_commit, None);
            assert_eq!(desc.files.len(), 1);
        }
        other => panic!("unexpected Describe response: {other:?}"),
    }

    // Peer B downloads directly from Peer A's gossiped `bt_peer_addr` with ZERO DHT/trackers!
    let staging_b = tmp_root.join("peer-b-staging");
    std::fs::create_dir_all(&staging_b).unwrap();
    match host_b
        .invoke_model_source(&ModelSourceRequest::Fetch(ModelSourceFetchRequest {
            fetch_id: Some("cluster-fetch-1".into()),
            repo: Some("corp/cluster-model".into()),
            revision: Some(TEST_COMMIT.into()),
            file: Some("cluster-model-Q4_K_M.gguf".into()),
            direct_uri: None,
            dest_dir: staging_b.display().to_string(),
            expected_sha256: Some(model_sha.to_string()),
            expected_files: vec![ModelSourceExpectedFile {
                path: "cluster-model-Q4_K_M.gguf".into(),
                expected_sha256: Some(model_sha.to_string()),
                size_bytes: Some(model_bytes.len() as u64),
            }],
            timeout_ms: Some(15_000),
        }))
        .await
    {
        ModelSourceResponse::Fetch(res) => {
            assert_eq!(res.files.len(), 1);
            let fetched = staging_b.join(&res.files[0].staged_path);
            assert_eq!(std::fs::read(&fetched).unwrap(), model_bytes);
        }
        other => panic!("unexpected Fetch response: {other:?}"),
    }
}
