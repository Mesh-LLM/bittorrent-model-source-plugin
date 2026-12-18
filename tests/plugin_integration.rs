//! Offline end-to-end integration tests covering all three phases of the
//! BitTorrent `model_source.v1` plugin using real loopback `librqbit` seeders
//! and local HTTP mock indexes (zero internet / zero public DHT).

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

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
    ModelSourceCachedFile, ModelSourceExpectedFile, ModelSourceFetchRequest, ModelSourceRequest,
    ModelSourceResponse,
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

    let output_folder = if root_dir.is_dir() {
        root_dir.to_path_buf()
    } else {
        root_dir.parent().unwrap().to_path_buf()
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
        Self::start_with_visibility(state, config_json, proto::MeshVisibility::Private)
            .await
            .expect("initialize plugin")
    }

    async fn start_with_visibility(
        state: PluginState,
        config_json: serde_json::Value,
        visibility: proto::MeshVisibility,
    ) -> Result<Self, String> {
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
        harness.initialize(config_json, visibility).await?;
        Ok(harness)
    }

    async fn initialize(
        &mut self,
        config_json: serde_json::Value,
        visibility: proto::MeshVisibility,
    ) -> Result<(), String> {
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
                        mesh_visibility: visibility as i32,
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
                Ok(())
            }
            Some(proto::envelope::Payload::ErrorResponse(err)) => Err(err.message),
            other => panic!("expected InitializeResponse or ErrorResponse, got {other:?}"),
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

    async fn try_invoke_model_source(
        &mut self,
        request: &ModelSourceRequest,
    ) -> Result<ModelSourceResponse, String> {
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
                if out.is_error {
                    Err(out.output_json)
                } else {
                    Ok(serde_json::from_str(&out.output_json).expect("decode ModelSourceResponse"))
                }
            }
            Some(proto::envelope::Payload::ErrorResponse(err)) => Err(err.message),
            other => panic!("expected InvokeServiceResponse, got {other:?}"),
        }
    }

    async fn invoke_model_source(&mut self, request: &ModelSourceRequest) -> ModelSourceResponse {
        self.try_invoke_model_source(request)
            .await
            .expect("unexpected model_source error")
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
        let _ = tokio::time::timeout(Duration::from_secs(5), self.plugin_task).await;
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
                "branches": ["main"],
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
        "allow_loopback_peers": true,
        "json_index_urls": [index_url],
        "stall_timeout_secs": 15
    });
    let mut host = TestHostHarness::start(state.clone(), cfg).await;

    assert_phase1_resolve_and_describe(&mut host, &seeder.infohash_v1, q4_bytes.len() as u64).await;

    // Selective Phase 1 fetch: request ONLY model-Q4_K_M.gguf (skip Q8_0).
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

    // M5: Direct-URI `--file Q4_K_M` selector resolves to `model-Q4_K_M.gguf`
    // using the gossiped/known direct peer!
    state
        .gossip
        .record_peer_hint(
            "seeder-peer",
            GossipTorrentHint {
                repo: None,
                revision: None,
                infohash_v1: seeder.infohash_v1.clone(),
                infohash_v2: None,
                files: Vec::new(),
                trackers: Vec::new(),
                bt_peer_addr: Some(seeder.addr.to_string()),
                announced_at_unix_ms: 1,
            },
            true,
        )
        .unwrap();
    let direct_staging = tmp.path().join("direct-quant-staging");
    std::fs::create_dir_all(&direct_staging).unwrap();
    match host
        .invoke_model_source(&ModelSourceRequest::Fetch(ModelSourceFetchRequest {
            fetch_id: Some("direct-quant-1".into()),
            repo: None,
            revision: None,
            file: Some("Q4_K_M".into()),
            direct_uri: Some(format!("bt://{}", seeder.infohash_v1)),
            dest_dir: direct_staging.display().to_string(),
            expected_sha256: None,
            expected_files: Vec::new(),
            timeout_ms: Some(15_000),
        }))
        .await
    {
        ModelSourceResponse::Fetch(res) => {
            assert_eq!(res.files.len(), 1);
            assert_eq!(res.files[0].relative_path, "model-Q4_K_M.gguf");
            let fetched = direct_staging.join(&res.files[0].staged_path);
            assert_eq!(std::fs::read(&fetched).unwrap(), q4_bytes);
        }
        other => panic!("unexpected direct-URI quant Fetch response: {other:?}"),
    }

    assert_phase3_range_reads(&mut host, &state, &seeder, &q4_bytes, tmp.path()).await;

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
            assert_eq!(avail.license_gate, None);
            assert_eq!(avail.content_id.as_deref(), Some(infohash_v1));
            assert_eq!(avail.size_bytes, Some(expected_len));
        }
        other => panic!("unexpected Availability response: {other:?}"),
    }

    // H4: attested branch `main` returns Some(true), unattested branch returns None.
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

    match host
        .invoke_model_source(&ModelSourceRequest::Describe {
            repo: "org/demo".into(),
            revision: Some(TEST_COMMIT.into()),
            branch: Some("unattested-branch".into()),
        })
        .await
    {
        ModelSourceResponse::Describe(desc) => {
            assert_eq!(desc.branch_contains_commit, None);
        }
        other => panic!("unexpected Describe response: {other:?}"),
    }
}

async fn assert_phase3_range_reads(
    host: &mut TestHostHarness,
    state: &PluginState,
    seeder: &LoopbackSeeder,
    q4_bytes: &[u8],
    tmp_root: &Path,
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

    // M3: concurrent cold range reads on the same torrent open exactly 1 session!
    let fresh_pool = mesh_llm_bittorrent::range_reader::TorrentRangeReaderPool::new();
    let cand = mesh_llm_bittorrent::types::TorrentCandidate {
        source_index: "test".into(),
        infohash_v1: Some(seeder.infohash_v1.clone()),
        infohash_v2: None,
        magnet: None,
        torrent_url: None,
        torrent_bytes: Some(seeder.torrent_bytes.clone()),
        revision: Some(TEST_COMMIT.into()),
        files: Vec::new(),
        trackers: Vec::new(),
        direct_peers: vec![seeder.addr],
        seeders: Some(1),
        packing_spec: None,
        attested_branches: Vec::new(),
        trusted_manifest: true,
    };
    let mut range_opts =
        mesh_llm_bittorrent::types::TorrentDownloadOptions::new(tmp_root.join("unused"));
    range_opts.enable_dht = false;
    range_opts.disable_trackers = true;
    range_opts.stall_timeout = Duration::from_secs(15);
    let (r1, r2, r3) = tokio::join!(
        fresh_pool.read_range(&cand, "model-Q4_K_M.gguf", 0, 512, &range_opts),
        fresh_pool.read_range(&cand, "model-Q4_K_M.gguf", 32_768, 512, &range_opts),
        fresh_pool.read_range(&cand, "model-Q4_K_M.gguf", 96_000, 512, &range_opts),
    );
    assert_eq!(r1.unwrap().0, q4_bytes[..512]);
    assert_eq!(r2.unwrap().0, q4_bytes[32_768..32_768 + 512]);
    assert_eq!(r3.unwrap().0, q4_bytes[96_000..96_000 + 512]);
    assert_eq!(fresh_pool.open_count().await, 1);

    // M4: reads larger than MAX_RANGE_READ_BYTES (8 MiB) are rejected.
    assert!(
        fresh_pool
            .read_range(
                &cand,
                "model-Q4_K_M.gguf",
                0,
                mesh_llm_bittorrent::range_reader::MAX_RANGE_READ_BYTES + 1,
                &range_opts,
            )
            .await
            .is_err()
    );
    fresh_pool.shutdown().await;
}

#[tokio::test]
async fn phase2_hf_symlink_seeding_and_untrusted_gossip_trust_boundary() {
    let tmp = tempfile::tempdir().unwrap();

    // Real Hugging Face cache layout: snapshots/<commit>/<file> -> ../../blobs/<sha256>
    let model_bytes: Vec<u8> = (0..(64 * 1024)).map(|i| ((i * 3) % 253) as u8).collect();
    let model_sha = sha256_hex(&model_bytes);
    let blobs_dir = tmp.path().join("hf-cache/blobs");
    let snap_dir = tmp.path().join(format!("hf-cache/snapshots/{TEST_COMMIT}"));
    std::fs::create_dir_all(&blobs_dir).unwrap();
    std::fs::create_dir_all(&snap_dir).unwrap();
    let blob_path = blobs_dir.join(&model_sha);
    std::fs::write(&blob_path, &model_bytes).unwrap();
    let snapshot_link = snap_dir.join("cluster-model-Q4_K_M.gguf");
    #[cfg(unix)]
    std::os::unix::fs::symlink(format!("../../blobs/{model_sha}"), &snapshot_link).unwrap();
    #[cfg(not(unix))]
    std::fs::copy(&blob_path, &snapshot_link).unwrap();

    // H1 + H2: Seed from HF symlink layout; verify blobs/ has ZERO stray files created!
    let seeder_a = mesh_llm_bittorrent::seeding::MeshSeeder::new();
    let seed_cfg = BitTorrentPluginConfig {
        enable_dht: false,
        disable_trackers: true,
        pirateface_enabled: false,
        mesh_seeding: MeshSeedingMode::Mesh,
        listen_addr: "127.0.0.1".into(),
        listen_port: 0,
        allow_loopback_peers: true,
        ..Default::default()
    };
    let seeded_hint = seeder_a
        .seed_cached_file(
            &seed_cfg,
            Some("corp/cluster-model"),
            Some(TEST_COMMIT),
            "cluster-model-Q4_K_M.gguf",
            &snapshot_link,
            Some(model_sha.clone()),
        )
        .await
        .expect("seed cached HF symlink file")
        .expect("mesh_seeding=mesh returns a GossipTorrentHint");
    assert!(seeded_hint.bt_peer_addr.is_some());

    // Blobs directory must still contain ONLY the original sha256 blob!
    let blob_entries: Vec<String> = std::fs::read_dir(&blobs_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(blob_entries, vec![model_sha.clone()]);

    // Peer B has `trust_mesh_gossip = false`: untrusted gossip CANNOT poison
    // `describe` or unpinned repo `fetch` (C1), but CAN accelerate a fetch when
    // the host pins both the commit and expected SHA-256!
    let state_b = PluginState::new();
    let cfg_b = serde_json::json!({
        "enable_dht": false,
        "disable_trackers": true,
        "pirateface_enabled": false,
        "gossip_enabled": true,
        "trust_mesh_gossip": false,
        "allow_loopback_peers": true,
        "stall_timeout_secs": 15
    });
    let mut host_b = TestHostHarness::start(state_b.clone(), cfg_b).await;

    send_peer_announcement(&mut host_b, &state_b, "peer-a", seeded_hint.clone()).await;

    // C1: `describe` MUST reject untrusted gossip!
    assert!(
        host_b
            .try_invoke_model_source(&ModelSourceRequest::Describe {
                repo: "corp/cluster-model".into(),
                revision: Some(TEST_COMMIT.into()),
                branch: Some("main".into()),
            })
            .await
            .is_err()
    );

    // C1: `fetch` WITHOUT host-pinned expected_sha256 MUST fail closed!
    let unpinned_staging = tmp.path().join("unpinned-staging");
    std::fs::create_dir_all(&unpinned_staging).unwrap();
    assert!(
        host_b
            .try_invoke_model_source(&ModelSourceRequest::Fetch(ModelSourceFetchRequest {
                fetch_id: Some("poison-attempt".into()),
                repo: Some("corp/cluster-model".into()),
                revision: Some(TEST_COMMIT.into()),
                file: Some("cluster-model-Q4_K_M.gguf".into()),
                direct_uri: None,
                dest_dir: unpinned_staging.display().to_string(),
                expected_sha256: None,
                expected_files: Vec::new(),
                timeout_ms: Some(15_000),
            }))
            .await
            .is_err()
    );

    // C1: `fetch` WITH host-pinned commit + expected_sha256 uses gossip purely
    // as transport acceleration and returns the host-verified bytes!
    assert_pinned_gossip_fetch_and_guards(
        &mut host_b,
        &state_b,
        tmp.path(),
        &snapshot_link,
        &model_sha,
        &model_bytes,
    )
    .await;

    host_b.shutdown().await;
    seeder_a.shutdown().await;
}

async fn assert_pinned_gossip_fetch_and_guards(
    host_b: &mut TestHostHarness,
    state_b: &PluginState,
    tmp_root: &Path,
    snapshot_link: &Path,
    model_sha: &str,
    model_bytes: &[u8],
) {
    let pinned_staging = tmp_root.join("peer-b-staging");
    std::fs::create_dir_all(&pinned_staging).unwrap();
    match host_b
        .invoke_model_source(&ModelSourceRequest::Fetch(ModelSourceFetchRequest {
            fetch_id: Some("cluster-fetch-1".into()),
            repo: Some("corp/cluster-model".into()),
            revision: Some(TEST_COMMIT.into()),
            file: Some("cluster-model-Q4_K_M.gguf".into()),
            direct_uri: None,
            dest_dir: pinned_staging.display().to_string(),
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
            assert_eq!(res.files[0].sha256.as_deref(), Some(model_sha));
            let fetched = pinned_staging.join(&res.files[0].staged_path);
            assert_eq!(std::fs::read(&fetched).unwrap(), model_bytes);
        }
        other => panic!("unexpected Fetch response: {other:?}"),
    }

    // M2: `notify_cached` with a mismatched SHA-256 must NOT record/broadcast a stale hint!
    let before_local = state_b.gossip.snapshot().local_hints;
    let _ = host_b
        .invoke_model_source(&ModelSourceRequest::NotifyCached {
            repo: Some("corp/cluster-model".into()),
            revision: Some(TEST_COMMIT.into()),
            direct_uri: None,
            files: vec![ModelSourceCachedFile {
                relative_path: "cluster-model-Q4_K_M.gguf".into(),
                cached_path: snapshot_link.display().to_string(),
                sha256: Some("f".repeat(64)),
                size_bytes: Some(model_bytes.len() as u64),
            }],
        })
        .await;
    assert_eq!(state_b.gossip.snapshot().local_hints, before_local);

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
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(state_b.gossip.snapshot().total_hints, 0);

    // H5: Unsafe link-local IMDS `bt_peer_addr` and path traversal are rejected.
    let bad_path_hint = GossipTorrentHint {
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
            .record_peer_hint("evil-peer", bad_path_hint, true)
            .is_err()
    );

    let ssrf_hint = GossipTorrentHint {
        repo: Some("evil/ssrf".into()),
        revision: None,
        infohash_v1: "b".repeat(40),
        infohash_v2: None,
        files: Vec::new(),
        trackers: vec!["http://169.254.169.254/announce".into()],
        bt_peer_addr: Some("169.254.169.254:6881".into()),
        announced_at_unix_ms: 1,
    };
    assert!(
        state_b
            .gossip
            .record_peer_hint("evil-peer", ssrf_hint, false)
            .is_err()
    );
}

async fn send_peer_announcement(
    host: &mut TestHostHarness,
    state: &PluginState,
    peer_id: &str,
    hint: GossipTorrentHint,
) {
    host.send_mesh_event(proto::MeshEvent {
        kind: proto::mesh_event::Kind::PeerUp as i32,
        peer: Some(proto::MeshPeer {
            peer_id: peer_id.into(),
            ..Default::default()
        }),
        ..Default::default()
    })
    .await;
    let announce = TorrentHintMessage::Announce { hint };
    host.send_channel_message(proto::ChannelMessage {
        channel: TORRENT_HINTS_CHANNEL.into(),
        source_peer_id: peer_id.into(),
        content_type: "application/json".into(),
        body: serde_json::to_vec(&announce).unwrap(),
        message_kind: "announce".into(),
        ..Default::default()
    })
    .await;
    for _ in 0..40 {
        if state.gossip.snapshot().total_hints > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(state.gossip.snapshot().total_hints, 1);
}

#[tokio::test]
async fn security_config_guards_and_cancel_in_flight() {
    // C1: `trust_mesh_gossip = true` MUST be rejected on public meshes!
    let pub_err = TestHostHarness::start_with_visibility(
        PluginState::new(),
        serde_json::json!({ "trust_mesh_gossip": true }),
        proto::MeshVisibility::Public,
    )
    .await
    .err()
    .expect("public mesh must reject trust_mesh_gossip = true");
    assert!(pub_err.contains("public meshes"));

    // Low: unknown config keys MUST be rejected!
    assert!(
        BitTorrentPluginConfig::from_json(&serde_json::json!({ "not_a_real_setting": 1 })).is_err()
    );

    // L2: `announce_addr` with `listen_port = 0` MUST be rejected!
    assert!(
        BitTorrentPluginConfig::from_json(&serde_json::json!({
            "announce_addr": "10.0.0.5:6881",
            "listen_port": 0
        }))
        .is_err()
    );

    // M8: non-loopback plain http:// index URLs MUST be rejected!
    assert!(
        BitTorrentPluginConfig::from_json(&serde_json::json!({
            "json_index_urls": ["http://mirror.example.com"]
        }))
        .is_err()
    );

    // M8: default config disables third-party Pirate Face index!
    let defaults = BitTorrentPluginConfig::default();
    assert!(!defaults.pirateface_enabled);
    assert!(!defaults.trust_mesh_gossip);
    assert!(!defaults.allow_loopback_peers);

    // M1: cancelling an in-flight download during metadata resolution terminates promptly!
    let silent_peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_addr = silent_peer.local_addr().unwrap();
    let silent_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = silent_peer.accept().await {
            held.push(sock);
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let staging = tmp.path().join("cancel-staging");
    std::fs::create_dir_all(&staging).unwrap();
    let state = PluginState::new();
    let cfg = serde_json::json!({
        "enable_dht": false,
        "disable_trackers": true,
        "pirateface_enabled": false,
        "allow_loopback_peers": true,
        "stall_timeout_secs": 30
    });
    let mut host = TestHostHarness::start(state.clone(), cfg).await;
    state
        .gossip
        .record_peer_hint(
            "silent-peer",
            GossipTorrentHint {
                repo: None,
                revision: None,
                infohash_v1: "c".repeat(40),
                infohash_v2: None,
                files: Vec::new(),
                trackers: Vec::new(),
                bt_peer_addr: Some(silent_addr.to_string()),
                announced_at_unix_ms: 1,
            },
            true,
        )
        .unwrap();

    let cancel_state = state.clone();
    let cancel_task = tokio::spawn(async move {
        for _ in 0..80 {
            if cancel_state.cancel_fetch("cancel-me-1").await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        false
    });

    let started = std::time::Instant::now();
    let err = host
        .try_invoke_model_source(&ModelSourceRequest::Fetch(ModelSourceFetchRequest {
            fetch_id: Some("cancel-me-1".into()),
            repo: None,
            revision: None,
            file: None,
            direct_uri: Some(format!("bt://{}", "c".repeat(40))),
            dest_dir: staging.display().to_string(),
            expected_sha256: None,
            expected_files: Vec::new(),
            timeout_ms: Some(30_000),
        }))
        .await
        .expect_err("cancelled fetch must fail");
    assert!(cancel_task.await.unwrap(), "cancel token must have fired");
    assert!(
        err.to_ascii_lowercase().contains("cancel"),
        "expected cancellation error, got: {err}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "cancellation took too long: {:?}",
        started.elapsed()
    );

    host.shutdown().await;
    silent_task.abort();
}

#[tokio::test]
async fn bare_magnet_selects_all_split_gguf_shards() {
    let tmp = tempfile::tempdir().unwrap();
    let seed_dir = tmp.path().join("split-model");
    std::fs::create_dir_all(&seed_dir).unwrap();

    let shard1: Vec<u8> = (0..(32 * 1024)).map(|i| (i % 199) as u8).collect();
    let shard2: Vec<u8> = (0..(32 * 1024)).map(|i| ((i * 5) % 199) as u8).collect();
    std::fs::write(seed_dir.join("demo-Q4_K_M-00001-of-00002.gguf"), &shard1).unwrap();
    std::fs::write(seed_dir.join("demo-Q4_K_M-00002-of-00002.gguf"), &shard2).unwrap();
    std::fs::write(seed_dir.join("README.md"), b"readme").unwrap();

    let seeder = start_loopback_seeder(&seed_dir, "split-model").await;

    let state = PluginState::new();
    let cfg = serde_json::json!({
        "enable_dht": false,
        "disable_trackers": true,
        "pirateface_enabled": false,
        "allow_loopback_peers": true,
        "stall_timeout_secs": 15
    });
    let mut host = TestHostHarness::start(state.clone(), cfg).await;
    state
        .gossip
        .record_peer_hint(
            "split-seeder",
            GossipTorrentHint {
                repo: None,
                revision: None,
                infohash_v1: seeder.infohash_v1.clone(),
                infohash_v2: None,
                files: Vec::new(),
                trackers: Vec::new(),
                bt_peer_addr: Some(seeder.addr.to_string()),
                announced_at_unix_ms: 1,
            },
            true,
        )
        .unwrap();

    let staging = tmp.path().join("split-staging");
    std::fs::create_dir_all(&staging).unwrap();
    match host
        .invoke_model_source(&ModelSourceRequest::Fetch(ModelSourceFetchRequest {
            fetch_id: Some("split-bare-magnet".into()),
            repo: None,
            revision: None,
            file: None,
            direct_uri: Some(format!("bt://{}", seeder.infohash_v1)),
            dest_dir: staging.display().to_string(),
            expected_sha256: None,
            expected_files: Vec::new(),
            timeout_ms: Some(15_000),
        }))
        .await
    {
        ModelSourceResponse::Fetch(res) => {
            let mut paths: Vec<&str> = res.files.iter().map(|f| f.relative_path.as_str()).collect();
            paths.sort();
            assert_eq!(
                paths,
                vec![
                    "demo-Q4_K_M-00001-of-00002.gguf",
                    "demo-Q4_K_M-00002-of-00002.gguf",
                ]
            );
        }
        other => panic!("unexpected split Fetch response: {other:?}"),
    }

    host.shutdown().await;
    seeder.session.stop().await;
}

#[tokio::test]
async fn range_read_across_ten_files_never_deadlocks_and_seeder_lru_evicts() {
    // N1: Reading ranges across >8 distinct files in one torrent must never
    // exhaust librqbit's 8-permit BlockingSpawner semaphore or deadlock!
    let tmp = tempfile::tempdir().unwrap();
    let seed_dir = tmp.path().join("ten-shards");
    std::fs::create_dir_all(&seed_dir).unwrap();
    let mut payloads = Vec::new();
    for i in 0..10usize {
        let name = format!("shard-{i:02}.gguf");
        let bytes: Vec<u8> = (0..(32 * 1024))
            .map(|b| ((b + i * 17) % 251) as u8)
            .collect();
        std::fs::write(seed_dir.join(&name), &bytes).unwrap();
        payloads.push((name, bytes));
    }

    let seeder = start_loopback_seeder(&seed_dir, "ten-shards").await;
    let pool = mesh_llm_bittorrent::range_reader::TorrentRangeReaderPool::new();
    let cand = mesh_llm_bittorrent::types::TorrentCandidate {
        source_index: "test".into(),
        infohash_v1: Some(seeder.infohash_v1.clone()),
        infohash_v2: None,
        magnet: None,
        torrent_url: None,
        torrent_bytes: Some(seeder.torrent_bytes.clone()),
        revision: Some(TEST_COMMIT.into()),
        files: Vec::new(),
        trackers: Vec::new(),
        direct_peers: vec![seeder.addr],
        seeders: Some(1),
        packing_spec: None,
        attested_branches: Vec::new(),
        trusted_manifest: true,
    };
    let mut range_opts =
        mesh_llm_bittorrent::types::TorrentDownloadOptions::new(tmp.path().join("unused"));
    range_opts.enable_dht = false;
    range_opts.disable_trackers = true;
    range_opts.stall_timeout = Duration::from_secs(10);

    for (name, bytes) in &payloads {
        let (got, total) = pool
            .read_range(&cand, name, 1024, 512, &range_opts)
            .await
            .expect("range read across 10 files must succeed");
        assert_eq!(total, bytes.len() as u64);
        assert_eq!(got, bytes[1024..1536]);
    }
    // Re-reading file 0 after switching through all 10 files still succeeds.
    let (again, _) = pool
        .read_range(&cand, &payloads[0].0, 20_000, 256, &range_opts)
        .await
        .expect("re-read shard 0");
    assert_eq!(again, payloads[0].1[20_000..20_256]);
    assert_eq!(pool.open_count().await, 1);

    pool.shutdown().await;
    seeder.session.stop().await;

    // M4: Seeder LRU eviction removes old torrent from session & records evicted infohash.
    let lru_seeder = mesh_llm_bittorrent::seeding::MeshSeeder::with_max_torrents(1);
    let seed_cfg = BitTorrentPluginConfig {
        enable_dht: false,
        disable_trackers: true,
        pirateface_enabled: false,
        mesh_seeding: MeshSeedingMode::Mesh,
        listen_addr: "127.0.0.1".into(),
        listen_port: 0,
        allow_loopback_peers: true,
        ..Default::default()
    };
    let f1 = tmp.path().join("evict-a.gguf");
    let f2 = tmp.path().join("evict-b.gguf");
    std::fs::write(&f1, vec![1u8; 32 * 1024]).unwrap();
    std::fs::write(&f2, vec![2u8; 32 * 1024]).unwrap();
    let h1 = lru_seeder
        .seed_cached_file(
            &seed_cfg,
            Some("org/a"),
            Some(TEST_COMMIT),
            "evict-a.gguf",
            &f1,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let h2 = lru_seeder
        .seed_cached_file(
            &seed_cfg,
            Some("org/b"),
            Some(TEST_COMMIT),
            "evict-b.gguf",
            &f2,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_ne!(h1.infohash_v1, h2.infohash_v1);
    assert_eq!(lru_seeder.seeding_count().await, 1);
    let evicted = lru_seeder.take_evicted_infohashes().await;
    assert_eq!(evicted, vec![h1.infohash_v1]);
    lru_seeder.shutdown().await;
}

#[tokio::test]
async fn canonical_hybrid_packing_seeds_downloads_selectively_and_reads_ranges_across_bep47_pads() {
    let tmp = tempfile::tempdir().unwrap();
    let file_ab_bytes = vec![b'x'; 16_385];
    let file_txt_bytes = b"hello".to_vec();
    let file_ab_path = tmp.path().join("blob-ab");
    let file_txt_path = tmp.path().join("blob-txt");
    std::fs::write(&file_ab_path, &file_ab_bytes).unwrap();
    std::fs::write(&file_txt_path, &file_txt_bytes).unwrap();

    // Seed the exact PACKING_SPEC.md §6 golden vector files via MeshSeeder (passing
    // them out of order to prove canonical component-wise sorting in seeding).
    let seeder = mesh_llm_bittorrent::seeding::MeshSeeder::new();
    let seed_cfg = BitTorrentPluginConfig {
        enable_dht: false,
        disable_trackers: true,
        pirateface_enabled: false,
        mesh_seeding: MeshSeedingMode::Mesh,
        listen_addr: "127.0.0.1".into(),
        listen_port: 0,
        allow_loopback_peers: true,
        ..Default::default()
    };
    let v11_commit = "3ef64303abd0e81681d257437fc35d1ab0d49519";
    let hint = seeder
        .seed_cached_files(
            &seed_cfg,
            Some("unsloth/Qwen4-35B-A3B-GGUF"),
            Some(v11_commit),
            &[
                mesh_llm_bittorrent::seeding::SeedFileInput {
                    relative_path: "a.txt".into(),
                    cached_path: file_txt_path,
                    sha256: Some(sha256_hex(&file_txt_bytes)),
                },
                mesh_llm_bittorrent::seeding::SeedFileInput {
                    relative_path: "a/b".into(),
                    cached_path: file_ab_path,
                    sha256: Some(sha256_hex(&file_ab_bytes)),
                },
            ],
        )
        .await
        .expect("seed canonical Model Packing Standard v1.1 multi-file hybrid torrent")
        .expect("mesh_seeding=mesh returns a GossipTorrentHint");

    // Must match the exact Model Packing Standard v1.1 (`PACKING_SPEC.md` §6) golden infohashes!
    assert_eq!(hint.infohash_v1, "74315edc8eadb7c1473b4d10134190175f932a36");
    assert_eq!(
        hint.infohash_v2.as_deref(),
        Some("d0ec013e7d72f63c5e181f81e1d0defffdb2a0343fb1d72621c678af412d0815")
    );
    assert_eq!(hint.files.len(), 2);
    assert_eq!(hint.files[0].path, "a/b");
    assert!(hint.files[0].merkle_root.is_some());
    assert_eq!(hint.files[1].path, "a.txt");
    assert!(hint.files[1].merkle_root.is_some());

    let peer_addr: SocketAddr = hint
        .bt_peer_addr
        .as_deref()
        .expect("loopback seeder advertises peer addr")
        .parse()
        .unwrap();

    // Download ONLY the second real file (`a.txt`), which sits AFTER `.pad/1-245759`
    // in `info.files` (index 2 in librqbit, index 1 in real-file list).
    let dl_staging = tmp.path().join("selective-dl");
    let candidate = mesh_llm_bittorrent::types::TorrentCandidate {
        source_index: "gossip".into(),
        infohash_v1: Some(hint.infohash_v1.clone()),
        infohash_v2: hint.infohash_v2.clone(),
        magnet: Some(format!("magnet:?xt=urn:btih:{}", hint.infohash_v1)),
        torrent_url: None,
        torrent_bytes: None,
        revision: Some(TEST_COMMIT.into()),
        files: hint.files.clone(),
        trackers: Vec::new(),
        direct_peers: vec![peer_addr],
        seeders: Some(1),
        packing_spec: None,
        attested_branches: Vec::new(),
        trusted_manifest: true,
    };
    let mut dl_opts = mesh_llm_bittorrent::types::TorrentDownloadOptions::new(dl_staging);
    dl_opts.target_files = vec!["a.txt".into()];
    dl_opts.enable_dht = false;
    dl_opts.disable_trackers = true;
    dl_opts.enable_lsd = false;
    dl_opts.allow_loopback_peers = true;
    dl_opts.stall_timeout = Duration::from_secs(15);
    dl_opts.total_timeout = Some(Duration::from_secs(30));

    let downloaded = mesh_llm_bittorrent::engine::download_torrent_files(&candidate, &dl_opts)
        .await
        .expect("selective download past BEP 47 padding must succeed");
    assert_eq!(downloaded.files.len(), 1);
    assert_eq!(
        downloaded.files[0].relative_path,
        std::path::PathBuf::from("a.txt")
    );
    assert_eq!(
        std::fs::read(&downloaded.files[0].staged_path).unwrap(),
        file_txt_bytes
    );

    // Range-read BOTH files (crossing the 16 KiB block boundary in `a/b` and
    // reading `a.txt` after the BEP 47 pad entry).
    let pool = mesh_llm_bittorrent::range_reader::TorrentRangeReaderPool::new();
    let mut range_opts =
        mesh_llm_bittorrent::types::TorrentDownloadOptions::new(tmp.path().join("range-dl"));
    range_opts.enable_dht = false;
    range_opts.disable_trackers = true;
    range_opts.enable_lsd = false;
    range_opts.allow_loopback_peers = true;
    range_opts.stall_timeout = Duration::from_secs(15);
    range_opts.total_timeout = Some(Duration::from_secs(30));

    let (tail_ab, size_ab) = pool
        .read_range(&candidate, "a/b", 16_380, 5, &range_opts)
        .await
        .expect("range read across 16 KiB boundary in hybrid torrent");
    assert_eq!(size_ab, 16_385);
    assert_eq!(tail_ab, b"xxxxx");

    let (full_txt, size_txt) = pool
        .read_range(&candidate, "a.txt", 0, 5, &range_opts)
        .await
        .expect("range read of file after BEP 47 pad entry");
    assert_eq!(size_txt, 5);
    assert_eq!(full_txt, b"hello");

    pool.shutdown().await;
    seeder.shutdown().await;
}
