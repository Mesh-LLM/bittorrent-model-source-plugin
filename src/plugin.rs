//! MeshLLM plugin wiring (`SimplePlugin`) connecting `model_source.v1`,
//! `mesh_channel("torrent-hints")`, `plugin_status.v1`, `config_schema`, and
//! CLI control operations (`status`, `hints`, `cancel`).

use std::time::Duration;

use anyhow::Result;
use mesh_llm_plugin::model_source::model_source;
use mesh_llm_plugin::plugin_status::plugin_status;
use mesh_llm_plugin::proto::{self, mesh_event};
use mesh_llm_plugin::{
    OperationRouter, PluginContext, PluginError, PluginInitializeRequest, PluginMetadata,
    PluginRuntime, SimplePlugin, empty_object_schema, mesh_channel, mesh_event_peer_down,
    mesh_event_peer_up, operation, operation_with_schema, plugin_manifest, plugin_server_info,
};
use serde::Deserialize;

use crate::config::BitTorrentPluginConfig;
use crate::gossip::{TORRENT_HINTS_CHANNEL, TorrentHintMessage};
use crate::handler::{
    PluginState, STATUS_FRESH_FOR, handle_model_source_request, manifest_config_schema,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const STATUS_PUBLISH_INTERVAL: Duration = Duration::from_secs(30);

/// Run the standalone BitTorrent `model_source.v1` plugin over the host-provided
/// plugin transport until the host disconnects.
pub async fn run_plugin(name: String) -> Result<()> {
    let state = PluginState::new();
    let plugin = build_bittorrent_plugin(name, state.clone());
    let result = PluginRuntime::run(plugin).await;
    state.range_pool.shutdown().await;
    state.seeder.shutdown().await;
    result
}

/// Construct the configured [`SimplePlugin`] instance (also usable directly in
/// in-process integration tests).
pub fn build_bittorrent_plugin(name: impl Into<String>, state: PluginState) -> SimplePlugin {
    let plugin_name = name.into();
    let manifest = plugin_manifest![
        model_source()
            .uri_schemes(["bt", "magnet"])
            .supports_describe(true)
            .supports_notify_cached(true)
            .supports_resolve(true)
            .supports_search(true)
            .supports_range_read(true),
        plugin_status(1),
        mesh_channel(TORRENT_HINTS_CHANNEL),
        mesh_event_peer_up(),
        mesh_event_peer_down(),
        manifest_config_schema(&plugin_name),
        operation::<serde_json::Value>(
            "status",
            "Return BitTorrent plugin transfer, gossip, and seeding status",
        ),
        operation::<serde_json::Value>(
            "hints",
            "List torrent hints currently learned over mesh gossip",
        ),
        operation::<serde_json::Value>(
            "cancel",
            "Cancel an active BitTorrent download by fetch_id"
        ),
    ];

    let init_state = state.clone();
    let initialized_state = state.clone();
    let source_state = state.clone();
    let channel_state = state.clone();
    let event_state = state.clone();

    SimplePlugin::new(PluginMetadata::new(
        plugin_name.clone(),
        VERSION,
        plugin_server_info(
            &plugin_name,
            VERSION,
            "BitTorrent Model Source",
            "Vendor-neutral BitTorrent model_source.v1 plugin with pluggable indexes, mesh gossip swarming, and piece-selective range reads",
            None::<String>,
        ),
    ))
    .with_manifest(manifest)
    .with_operation_router(build_control_router(state))
    .on_initialize(move |req: PluginInitializeRequest, _ctx| {
        let state = init_state.clone();
        Box::pin(async move {
            let parsed = BitTorrentPluginConfig::from_settings_json(&req.settings_json)
                .map_err(|err| PluginError::invalid_params(format!("{err:#}")))?;
            state
                .apply_config(parsed)
                .await
                .map_err(|err| PluginError::internal(format!("{err:#}")))?;
            Ok(())
        })
    })
    .on_initialized(move |ctx| {
        let state = initialized_state.clone();
        Box::pin(async move {
            if ctx.host_supports(mesh_llm_plugin::host_capabilities::PLUGIN_STATUS) {
                let snapshot = state.status_snapshot().await;
                let _ = ctx.publish_status(&snapshot, STATUS_FRESH_FOR).await;

                // Periodically refresh the status snapshot in the background.
                let mut bg_ctx = ctx.owned();
                let bg_state = state.clone();
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(STATUS_PUBLISH_INTERVAL);
                    interval.tick().await;
                    loop {
                        interval.tick().await;
                        let snapshot = bg_state.status_snapshot().await;
                        if bg_ctx.publish_status(&snapshot, STATUS_FRESH_FOR).await.is_err() {
                            break;
                        }
                    }
                });
            }
            Ok(())
        })
    })
    .with_model_source(move |request, ctx| {
        let state = source_state.clone();
        Box::pin(async move {
            handle_model_source_request(&state, request, ctx)
                .await
                .map_err(|err| PluginError::internal(format!("{err:#}")))
        })
    })
    .on_channel_message(move |message, ctx| {
        let state = channel_state.clone();
        Box::pin(async move {
            handle_channel_message(&state, message, ctx).await;
            Ok(())
        })
    })
    .on_mesh_event(move |event, ctx| {
        let state = event_state.clone();
        Box::pin(async move {
            handle_mesh_event(&state, event, ctx).await;
            Ok(())
        })
    })
}

#[derive(Debug, Default, Deserialize)]
struct CancelArgs {
    fetch_id: String,
}

fn build_control_router(state: PluginState) -> OperationRouter {
    let mut router = OperationRouter::new();

    let status_state = state.clone();
    router.add_json(
        operation_with_schema(
            "status",
            "Return live BitTorrent transfer, gossip, and seeding status",
            empty_object_schema(),
        ),
        move |_args: serde_json::Value, _ctx| {
            let state = status_state.clone();
            Box::pin(async move { Ok(state.status_snapshot().await) })
        },
    );

    let hints_state = state.clone();
    router.add_json(
        operation_with_schema(
            "hints",
            "List verified torrent hints received from mesh peers",
            empty_object_schema(),
        ),
        move |_args: serde_json::Value, _ctx| {
            let state = hints_state.clone();
            Box::pin(async move {
                let hints = state.gossip.list_all_hints();
                Ok(serde_json::json!({ "hints": hints }))
            })
        },
    );

    let cancel_state = state;
    router.add_json(
        operation_with_schema(
            "cancel",
            "Cancel an active BitTorrent download by fetch_id",
            serde_json::json!({
                "type": "object",
                "required": ["fetch_id"],
                "properties": {
                    "fetch_id": { "type": "string", "description": "Active fetch_id to cancel" }
                }
            })
            .as_object()
            .cloned()
            .unwrap_or_default(),
        ),
        move |args: CancelArgs, _ctx| {
            let state = cancel_state.clone();
            Box::pin(async move {
                let accepted = state.cancel_fetch(&args.fetch_id).await;
                Ok(serde_json::json!({ "fetch_id": args.fetch_id, "cancelled": accepted }))
            })
        },
    );

    router
}

async fn handle_channel_message(
    state: &PluginState,
    message: proto::ChannelMessage,
    ctx: &mut PluginContext<'_>,
) {
    if message.channel != TORRENT_HINTS_CHANNEL {
        return;
    }
    let cfg = state.config.read().await.clone();
    if !cfg.gossip_enabled {
        return;
    }
    let Ok(parsed) = serde_json::from_slice::<TorrentHintMessage>(&message.body) else {
        tracing::debug!(
            peer = %message.source_peer_id,
            "ignoring malformed torrent-hints channel payload"
        );
        return;
    };

    match parsed {
        TorrentHintMessage::Announce { hint } => {
            if let Err(err) = state.gossip.record_peer_hint(&message.source_peer_id, hint) {
                tracing::debug!(
                    peer = %message.source_peer_id,
                    error = %err,
                    "rejected invalid gossiped torrent hint"
                );
            }
        }
        TorrentHintMessage::RequestHints { repo } => {
            let hints = state.gossip.local_hints_for_repo(repo.as_deref());
            for hint in hints {
                let reply = TorrentHintMessage::Announce { hint };
                let _ = ctx
                    .send_json_channel(
                        TORRENT_HINTS_CHANNEL,
                        &message.source_peer_id,
                        "announce",
                        &reply,
                    )
                    .await;
            }
        }
    }
}

async fn handle_mesh_event(
    state: &PluginState,
    event: proto::MeshEvent,
    ctx: &mut PluginContext<'_>,
) {
    let Some(peer) = event.peer else {
        return;
    };
    let peer_id = peer.peer_id;
    if peer_id.is_empty() {
        return;
    }
    let kind = mesh_event::Kind::try_from(event.kind).unwrap_or(mesh_event::Kind::Unspecified);
    match kind {
        mesh_event::Kind::PeerUp => {
            state.known_peers.write().await.insert(peer_id.clone());
            let cfg = state.config.read().await.clone();
            if cfg.gossip_enabled {
                // Ask the new peer for its known hints and share our local ones.
                let req = TorrentHintMessage::RequestHints { repo: None };
                let _ = ctx
                    .send_json_channel(TORRENT_HINTS_CHANNEL, &peer_id, "request_hints", &req)
                    .await;
                for hint in state.gossip.local_hints_for_repo(None) {
                    let msg = TorrentHintMessage::Announce { hint };
                    let _ = ctx
                        .send_json_channel(TORRENT_HINTS_CHANNEL, &peer_id, "announce", &msg)
                        .await;
                }
            }
        }
        mesh_event::Kind::PeerDown => {
            state.known_peers.write().await.remove(&peer_id);
            state.gossip.remove_peer(&peer_id);
        }
        _ => {}
    }
}
