//! Boot-time cloud-tunnel supervisor.
//!
//! Reads `cloud_enrollment` once, and if present spawns a long-running
//! task that maintains the WSS+mTLS tunnel to `edge-gateway`. On
//! connect, the task sends a `Heartbeat` envelope every 30s. On
//! disconnect (any error or close frame), it backs off exponentially
//! and reconnects. The engine continues to serve locally even if the
//! tunnel never connects — Hard Rule 5 (fail-open).
//!
//! Phase 1.8 ships heartbeats only. RPC dispatch lands in the next
//! slice once `nexus-engine` has handlers.
//!
//! Phase 1.14 — this supervisor also owns the trace-uploader consumer
//! task: when the engine boots, `main.rs` calls
//! [`nexus_cloud_client::trace_uploader::TraceUploader::channel`] to
//! get the producer half (handed to the tracing subscriber) and the
//! receiver half (passed in here). Once `cloud_enrollment` is read,
//! the receiver is drained by a [`TraceUploader::run_with_mtls`] task
//! that reuses the same cert / key / CA chain as the tunnel itself.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use ed25519_dalek::pkcs8::DecodePublicKey;
use ed25519_dalek::VerifyingKey;
use futures::StreamExt;
use nexus_bus::{topic, Bus, BusExt};
use nexus_cloud_client::trace_uploader::{
    Span, TraceUploader, TraceUploaderConfig, DEFAULT_BATCH_SIZE, DEFAULT_FLUSH_INTERVAL,
    DEFAULT_QUEUE_CAPACITY,
};
use nexus_cloud_client::{
    EnvelopeContext, RpcDispatcher, RpcResponseCache, SystemMethodPolicy, TrustedKey, TunnelClient,
    TunnelHandle, VerifiedActor, VerifierBuilder,
};
use nexus_cloud_protocol::v1::{
    BusEventPayload, CameraDecodeCounts, CameraDecodeHealthPayload, EdgeDegradation, EdgeHealth,
    Envelope, EnvelopeBody, EnvelopeMeta, HeartbeatPayload, SinkDeliveryCounts,
    SinkDeliveryHealthPayload, StorageEvictionAggressivePayload, StorageWatermarkPayload,
};
use nexus_storage::Registry;
use nexus_storage_cloud::{AzureBlobBackend, GatewaySasIssuer};
use nexus_store::cloud::CloudEnrollment;
use nexus_store::Store;
use tokio::sync::{mpsc, oneshot, Notify};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::engine_rpc::{
    build_rpc_response_envelope, engine_rpc_response, EngineAuditSink, EngineRpcHandler,
};
use crate::storage_safety::WatermarkSignal;

/// Heartbeat cadence. Matches the cloud edge-gateway's `liveness_timeout / 2`
/// expectation.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// How often the wait-for-enrollment loop re-reads `cloud_enrollment`.
///
/// The timer only runs while this core is unenrolled: the loop returns on
/// the first successful read, so an enrolled engine never polls.
const ENROLLMENT_POLL_INTERVAL: Duration = Duration::from_secs(15);

/// Reconnect backoff bounds.
const BACKOFF_MIN: Duration = Duration::from_secs(2);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// ADR-075 Tier 2 — everything [`pump_storage_events`] needs to publish the
/// edge's storage watermark level over the new `bus_event` kind.
///
/// Deliberately NOT a bespoke rate limiter or backoff: `bus_event` rides the
/// existing `nexus_cloud_client::tunnel::tier_of()` default (`Tier::Control`)
/// backpressure classification like any other low-volume kind (WIRE_PROTOCOL
/// §6) — the edge's own `WatermarkController` FSM (5-point hysteresis) is
/// already the anti-flap control, so no second one is layered on top here.
#[derive(Clone)]
pub struct StorageWatermarkHandle {
    pub signal: WatermarkSignal,
    pub bus: Arc<dyn Bus>,
    pub low_watermark_pct: u8,
    pub panic_watermark_pct: u8,
}

/// Spawn the tunnel supervisor. The task probes
/// `cloud_enrollment`; if the row is missing it parks on
/// `enrollment_changed` and re-probes on every notification, so a
/// post-boot admin enrollment (`POST /v1/admin/cloud/enroll`) activates
/// the WSS tunnel within seconds — no engine restart required. It also
/// re-probes on an [`ENROLLMENT_POLL_INTERVAL`] timer, because the
/// `nexus-engine enroll` CLI writes the row from a separate process and
/// so cannot signal an in-process `Notify` (BUG-201). The
/// task only exits when the shutdown signal fires.
///
/// Note: re-enrollment *while the tunnel is already running* still
/// requires a restart to swap the live cert/key material. The
/// notification path is only consulted while the supervisor is in
/// the "no enrollment yet" wait state. Switching cloud hosts /
/// rotating an enrollment is a deliberate operation today; first-
/// time enrollment is the hot path.
///
/// Returns the shutdown sender + join handle pair so the engine
/// shutdown sequence can clean it up the same way it cleans up the
/// other long-running tasks.
///
/// `trace_rx`, when provided, is the consumer half of the
/// boot-time-allocated trace-uploader channel. After enrollment is
/// successfully read, a [`TraceUploader::run_with_mtls`] task is
/// spawned to drain the channel and ship batches to the edge-gateway.
/// While the supervisor is waiting for enrollment the receiver is
/// held but not drained: the bounded channel fills at
/// `queue_capacity` and further pushes from the `TraceLayer` fail
/// silently per the fail-open posture in Hard Rule 5. Once
/// enrollment lands, the drain task takes over and ships any spans
/// the channel could still hold.
///
/// `registry` and `replicator_kick` are wired by Phase 2 Step 2.1b:
/// post-enrollment we construct a [`GatewaySasIssuer`] + [`AzureBlobBackend`]
/// using the same mTLS cert material as the WSS tunnel, install it
/// in the registry under the reserved handle `"cloud"`, upsert a
/// matching `storage_backends` row (so the admin UI lists it), bind
/// `storage_cold_replica.backend_handle = "cloud"` if the singleton
/// is still NULL (first-enrollment default), and `notify_one()` the
/// replicator kick so any pre-enrollment clip backlog drains
/// immediately instead of waiting up to 5 min for the polling
/// backstop. Any error in this block is logged and the supervisor
/// continues — the engine remains fully functional locally (Hard
/// Rule 5 / fail-open).
#[allow(clippy::too_many_arguments)]
pub fn spawn_tunnel(
    store: Arc<Store>,
    registry: Registry,
    replicator_kick: Arc<Notify>,
    enrollment_changed: Arc<Notify>,
    cloud_outbox: Arc<nexus_cloud_client::TunnelOutbox>,
    entitlement_cache: Arc<nexus_cloud_client::entitlements::EntitlementCache>,
    pending_acks: Arc<crate::cloud_alert_sink::PendingAckRegistry>,
    snapshot_uploader_slot: crate::cloud_alert_sink::SnapshotUploaderSlot,
    stills_uploader_slot: crate::cold_replicator::StillsUploaderSlot,
    live_view: Arc<crate::live_view::LiveViewManager>,
    frame_stats: Arc<nexus_pipeline::FrameStatsRegistry>,
    engine_health: Arc<EngineHealth>,
    decode_health: Arc<nexus_pipeline::DecodeHealthRegistry>,
    webrtc: Arc<crate::webrtc_bridge::WebRtcBridge>,
    trace_rx: Option<mpsc::Receiver<Span>>,
    loopback_admin_base: Arc<arc_swap::ArcSwap<String>>,
    admin_secret: Option<Arc<String>>,
    remote_access: Arc<crate::remote_shell::RemoteAccess>,
    liveness: Arc<crate::cloud_liveness::TunnelLiveness>,
    watermark: StorageWatermarkHandle,
    alpr: crate::alpr_worker::AlprHandle,
    plate_key: Arc<crate::plate_key::PlateKeyStore>,
    plate_lists: Arc<crate::plate_list_store::PlateListStore>,
    plate_uplink: Arc<crate::plate_uplink::PlateUplink>,
    field_crops: Arc<crate::field_crops::FieldCrops>,
) -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    ALPR_AVAILABLE.store(
        alpr.available().is_ok(),
        std::sync::atomic::Ordering::Relaxed,
    );
    let (tx, mut rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        // Shared HTTP client for the admin-passthrough RPC handler.
        // Cheap to clone (internal `Arc`); reusing one client keeps
        // the connection pool alive across every cloud→edge admin
        // call so we're not re-establishing a TCP socket per
        // envelope.
        let admin_http_client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .unwrap_or_else(|e| {
                warn!(
                    error = %e,
                    "failed to build admin-passthrough http client; using default",
                );
                reqwest::Client::new()
            });
        // Outer wait-for-enrollment loop. The Phase 1.8 supervisor
        // exited immediately when no row was present, forcing the
        // operator to restart the engine after enrolling. Phase 1.16:
        // park on `enrollment_changed` so a post-boot admin POST
        // hot-activates the tunnel within seconds. BUG-201 added the
        // poll arm so a CLI enroll — a separate process, which cannot
        // signal this one's Notify — hot-activates it too.
        let Some(enrollment) = wait_for_enrollment(
            &store,
            &enrollment_changed,
            &plate_key,
            &plate_lists,
            &mut rx,
            ENROLLMENT_POLL_INTERVAL,
        )
        .await
        else {
            return;
        };
        info!(
            core_id = %enrollment.core_id,
            gateway_url = %enrollment.gateway_url,
            "starting cloud tunnel supervisor",
        );
        install_cloud_blob_backend(
            &enrollment,
            &store,
            &registry,
            &replicator_kick,
            &snapshot_uploader_slot,
            &stills_uploader_slot,
            &field_crops,
        )
        .await;
        if let Some(trace_rx) = trace_rx {
            spawn_trace_uploader(&enrollment, trace_rx);
        }
        let dispatcher = build_rpc_dispatcher(
            &enrollment,
            &store,
            &replicator_kick,
            &loopback_admin_base,
            &admin_http_client,
            admin_secret.as_ref(),
            &remote_access,
            &alpr,
            &watermark.bus,
            &frame_stats,
        );
        run(
            enrollment,
            dispatcher,
            cloud_outbox,
            entitlement_cache,
            pending_acks,
            live_view,
            frame_stats,
            engine_health,
            decode_health,
            webrtc,
            store,
            remote_access,
            liveness,
            watermark,
            plate_key,
            plate_lists,
            plate_uplink,
            rx,
        )
        .await;
    });
    (tx, handle)
}

/// Build the inbound `rpc_call` dispatcher from the
/// enrollment-bundled Ed25519 trusted-key PEM. Returns `None` (the
/// supervisor falls back to heartbeat-only mode) when:
///   * the enrollment artefact does not carry a `signing_key_pem`
///     (legacy enrollments minted before Phase 1.7 — should never
///     happen in practice because re-enrollment is a forced
///     migration, but the supervisor is fail-open per Hard Rule 5),
///   * the PEM does not parse as SPKI Ed25519 (corrupted artefact;
///     log + skip and let the operator re-enroll),
///   * `signing_kid` is missing (the cloud always emits one;
///     defensive).
#[allow(clippy::too_many_arguments)]
fn build_rpc_dispatcher(
    enrollment: &CloudEnrollment,
    store: &Arc<Store>,
    replicator_kick: &Arc<Notify>,
    loopback_admin_base: &Arc<arc_swap::ArcSwap<String>>,
    http_client: &reqwest::Client,
    admin_secret: Option<&Arc<String>>,
    remote_access: &Arc<crate::remote_shell::RemoteAccess>,
    alpr: &crate::alpr_worker::AlprHandle,
    bus: &Arc<dyn Bus>,
    frame_stats: &Arc<nexus_pipeline::FrameStatsRegistry>,
) -> Option<Arc<RpcDispatcher<EngineRpcHandler>>> {
    let signing_pem = enrollment.signing_key_pem.as_deref().or_else(|| {
        warn!(
            core_id = %enrollment.core_id,
            "enrollment artefact missing signing_key_pem; inbound RPC dispatch disabled (heartbeat-only mode)",
        );
        None
    })?;
    let kid = enrollment.signing_kid.as_deref().or_else(|| {
        warn!(
            core_id = %enrollment.core_id,
            "enrollment artefact missing signing_kid; inbound RPC dispatch disabled (heartbeat-only mode)",
        );
        None
    })?;
    let key = match VerifyingKey::from_public_key_pem(signing_pem) {
        Ok(k) => k,
        Err(e) => {
            warn!(
                core_id = %enrollment.core_id,
                error = %e,
                "enrollment signing_key_pem failed to parse as Ed25519 SPKI; inbound RPC dispatch disabled",
            );
            return None;
        }
    };
    let trusted = TrustedKey {
        kid: kid.to_string(),
        key,
    };
    let Some(verifier) = VerifierBuilder::new(enrollment.core_id.clone())
        .trusted_key(trusted)
        .build()
    else {
        warn!(
            core_id = %enrollment.core_id,
            "verifier construction returned None despite a trusted_key present; bug?",
        );
        return None;
    };

    // System-sub policy: `entitlement_update` (existing) plus the Phase 9
    // OTA control verbs the orchestrator issues as
    // `system:update-orchestrator` — auto-halt rollback fan-out and
    // orchestrator-issued forced downgrades (WIRE_PROTOCOL §11.4). The
    // logical path each token binds to (`update_assignment` /
    // `update_cancel` / `update_rollback`) doubles as the whitelist key,
    // consulted out-of-band in `pump_rpc_dispatch` (the OTA handlers are
    // fire-and-forget and outlive the token TTL, so they never travel the
    // reply-bound `RpcCall` dispatch path). Human-actor forced assignments
    // and cancels ride the owner/admin/operator lane and skip this gate.
    let mut policy = SystemMethodPolicy::default();
    // API autoapply uses owner metadata but a narrowly bound system identity.
    // Both lists are the ones `VerifiedActor::allows_system_action` enforces.
    for method in nexus_cloud_client::actor_token::UPDATE_ORCHESTRATOR_ACTIONS
        .iter()
        .chain(nexus_cloud_client::actor_token::FLEET_CATEGORIES)
    {
        policy.permit(*method);
    }
    // SPEC-252 — the method name of the gateway's `POST /admin/alpr/modes`
    // (the path's last segment); `allows_system_action` binds the exact path.
    policy.permit("modes");
    let handler = EngineRpcHandler {
        store: store.clone(),
        replicator_kick: replicator_kick.clone(),
        loopback_admin_base: loopback_admin_base.clone(),
        http_client: http_client.clone(),
        admin_secret: admin_secret.cloned(),
        remote_access: Arc::clone(remote_access),
        alpr: alpr.clone(),
        bus: Arc::clone(bus),
        frame_stats: Arc::clone(frame_stats),
    };
    let dispatcher = RpcDispatcher::new(verifier, policy, handler)
        .with_audit_sink(Arc::new(EngineAuditSink {
            store: store.clone(),
        }))
        .with_response_cache(Arc::new(RpcResponseCache::new()));
    info!(
        core_id = %enrollment.core_id,
        kid = %kid,
        "inbound RPC dispatcher ready (Ed25519 verifier + replay cache wired)",
    );
    Some(Arc::new(dispatcher))
}

/// [`SnapshotUploader`](crate::cloud_alert_sink::SnapshotUploader) backed by
/// the gateway SAS issuer: mints a snapshot **write** SAS then PUTs the JPEG
/// straight to blob storage (never through the tunnel — Hard Rule 7).
/// Installed into the shared slot post-enrollment by
/// [`install_cloud_blob_backend`].
#[derive(Debug)]
struct GatewaySnapshotUploader {
    issuer: GatewaySasIssuer,
}

#[async_trait]
impl crate::cloud_alert_sink::SnapshotUploader for GatewaySnapshotUploader {
    async fn upload(&self, event_id: &str, jpeg: Vec<u8>) -> Result<String, String> {
        let sas = self
            .issuer
            .issue_snapshot_put(event_id)
            .await
            .map_err(|e| format!("snapshot SAS issuance: {e}"))?;
        crate::discovery::onvif_snapshot::put_snapshot_to_sas(&sas.url, &jpeg).await?;
        Ok(sas.blob_url_unsigned)
    }
}

/// Build the cloud `AzureBlobBackend` from the enrollment artefact
/// (mTLS cert chain for the SAS-issuance hop, plain HTTPS for direct
/// Azure Blob PUT/GET) and install it into the registry under the
/// reserved handle `"cloud"`. Idempotent — safe to call on every
/// supervisor boot.
///
/// Errors in this block are logged and swallowed (Hard Rule 5):
///   * SAS-issuer HTTP client construction failure → no cloud
///     replication this boot; engine continues serving locally.
///   * `upsert_storage_backend` SQL failure → ditto.
///   * `write_cold_replica` SQL failure → the existing binding (if
///     any) is left as-is; on next boot we try again.
async fn install_cloud_blob_backend(
    enrollment: &CloudEnrollment,
    store: &Arc<Store>,
    registry: &Registry,
    replicator_kick: &Arc<Notify>,
    snapshot_uploader_slot: &crate::cloud_alert_sink::SnapshotUploaderSlot,
    stills_uploader_slot: &crate::cold_replicator::StillsUploaderSlot,
    field_crops: &crate::field_crops::FieldCrops,
) {
    // Reuse the trace-uploader's mTLS recipe verbatim for the SAS
    // issuance hop; the gateway authenticates the edge by client
    // cert just like for traces.
    let mtls_http = match build_mtls_http_client(
        enrollment.cert_pem.as_bytes(),
        enrollment.private_key_pem.as_bytes(),
        enrollment.ca_chain_pem.as_bytes(),
    ) {
        Ok(c) => c,
        Err(e) => {
            warn!(
                error = %e,
                "cloud blob backend: mTLS client build failed; cloud replication disabled this boot",
            );
            return;
        }
    };
    // Direct-to-Azure client. SAS URL carries its own auth; no
    // cert material needed here. We deliberately do NOT pin a tight
    // whole-request timeout: a single Put Blob of a large (but
    // in-bounds) clip over a slow edge uplink can legitimately run
    // for many minutes, and a fixed 5-min ceiling used to abort
    // every such PUT and wedge the cold queue. The per-PUT deadline
    // is now set size-proportionally at the call site
    // (`AzureBlobBackend::put` → `put_timeout_for`); the
    // client-level `timeout` here is only a coarse 2 h backstop so a
    // truly hung socket can't leak a task forever, while
    // `connect_timeout` still fails fast when the box is offline.
    let azure_http = match reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(2 * 60 * 60))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            warn!(
                error = %e,
                "cloud blob backend: Azure direct HTTP client build failed; cloud replication disabled this boot",
            );
            return;
        }
    };
    let gateway_url = derive_https_base(&enrollment.gateway_url);
    let issuer = Arc::new(GatewaySasIssuer::new(mtls_http, gateway_url.clone()));
    // Install the alert-snapshot uploader now that we have an
    // mTLS-authenticated SAS path. The cloud alert sink reads this slot
    // per delivery to PUT the rule-fire thumbnail before sending the alert.
    snapshot_uploader_slot
        .write()
        .replace(Arc::new(GatewaySnapshotUploader {
            issuer: (*issuer).clone(),
        })
            as Arc<dyn crate::cloud_alert_sink::SnapshotUploader>);
    // SPEC-253 — field crops ask for their upload URLs the same way.
    field_crops.install((*issuer).clone());
    let azure = Arc::new(AzureBlobBackend::new(
        crate::cold_replicator::CLOUD_HANDLE,
        issuer,
        azure_http,
    ));
    // SPEC-211 — the same backend uploads held clips' preview stills.
    stills_uploader_slot
        .write()
        .replace(azure.clone() as Arc<dyn crate::cold_replicator::StillsUploader>);
    let backend: Arc<dyn nexus_storage::ColdBackend> = azure;

    // Persist a `storage_backends` row so the admin UI surfaces
    // the cloud backend. `build_any_backend` refuses to (re)build
    // this kind from the row (the cloud-tunnel supervisor owns
    // the live impl); `rebuild_registry` skips it with a warn.
    let config_json = format!(r#"{{"gateway_url":"{gateway_url}"}}"#);
    if let Err(e) = store
        .upsert_storage_backend(
            crate::cold_replicator::CLOUD_HANDLE,
            crate::cold_replicator::CLOUD_KIND,
            &config_json,
        )
        .await
    {
        warn!(
            error = %e,
            "cloud blob backend: upsert_storage_backend(\"cloud\") failed; admin listing will not show it",
        );
        // Continue anyway — the in-memory registry entry below is
        // what the cold replicator actually consumes.
    }

    // Auto-bind cold replication to the cloud backend on first
    // enrollment so the operator does not have to flip a switch
    // for clips to start uploading. If the operator has already
    // configured a LAN/USB/Drive backend, leave their choice
    // alone — they can switch to "cloud" via the admin UI.
    match store.read_cold_replica().await {
        Ok(cur) => {
            if cur.backend_handle.is_none() {
                if let Err(e) = store
                    .write_cold_replica(
                        Some("cloud"),
                        cur.throttle_bps,
                        // Leave the selection: writing back `cur`'s could undo a concurrent switch.
                        None,
                        chrono::Utc::now(),
                    )
                    .await
                {
                    warn!(
                        error = %e,
                        "cloud blob backend: write_cold_replica(\"cloud\") failed; replication will stay disabled until operator picks one",
                    );
                } else {
                    info!(
                        gateway_url = %gateway_url,
                        "cloud blob backend: auto-bound storage_cold_replica → \"cloud\" (was NULL)",
                    );
                }
            } else {
                info!(
                    current = ?cur.backend_handle,
                    "cloud blob backend: storage_cold_replica already bound; leaving operator choice intact",
                );
            }
        }
        Err(e) => {
            warn!(
                error = %e,
                "cloud blob backend: read_cold_replica failed; cannot auto-bind",
            );
        }
    }

    registry.insert_reserved(backend);
    replicator_kick.notify_one();
    info!(
        gateway_url = %gateway_url,
        "cloud blob backend installed under reserved handle \"cloud\"; cold replicator kicked",
    );
}

/// Mirror of [`nexus_cloud_client::trace_uploader::build_mtls_transport`]
/// minus the `BatchTransport` wrapper — we just need the bare
/// `reqwest::Client` for the SAS-issuance POST.
fn build_mtls_http_client(
    cert_pem: &[u8],
    key_pem: &[u8],
    ca_chain_pem: &[u8],
) -> Result<reqwest::Client, String> {
    let identity = reqwest::Identity::from_pem(&[cert_pem, key_pem].concat())
        .map_err(|e| format!("reqwest identity from PEM: {e}"))?;
    let ca = reqwest::Certificate::from_pem(ca_chain_pem)
        .map_err(|e| format!("reqwest ca from PEM: {e}"))?;
    reqwest::Client::builder()
        .use_rustls_tls()
        .identity(identity)
        .add_root_certificate(ca)
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| format!("reqwest build: {e}"))
}

/// Derive the HTTPS base for cloud APIs from the tunnel URL
/// (`wss://host/v1/tunnel` → `https://host`). Matches the same
/// transform [`derive_trace_endpoint`] does but stops before
/// appending the per-API suffix.
fn derive_https_base(wss_url: &str) -> String {
    let base = wss_url
        .strip_prefix("wss://")
        .map(|s| format!("https://{s}"))
        .or_else(|| wss_url.strip_prefix("ws://").map(|s| format!("http://{s}")))
        .unwrap_or_else(|| wss_url.to_string());
    let trimmed = base.trim_end_matches('/');
    trimmed
        .strip_suffix("/v1/tunnel")
        .unwrap_or(trimmed)
        .to_string()
}

/// Derive the HTTP(S) base URL for cloud APIs from the websocket
/// tunnel URL: replace `wss://` with `https://` (or `ws://` with
/// `http://`), strip any trailing `/v1/tunnel` path, and append
/// `/v1/edge/traces`.
fn derive_trace_endpoint(wss_url: &str) -> String {
    let base = wss_url
        .strip_prefix("wss://")
        .map(|s| format!("https://{s}"))
        .or_else(|| wss_url.strip_prefix("ws://").map(|s| format!("http://{s}")))
        .unwrap_or_else(|| wss_url.to_string());
    let trimmed = base.trim_end_matches('/');
    let stripped = trimmed.strip_suffix("/v1/tunnel").unwrap_or(trimmed);
    format!("{stripped}/v1/edge/traces")
}

fn spawn_trace_uploader(enrollment: &CloudEnrollment, rx: mpsc::Receiver<Span>) {
    let core_id = match Uuid::parse_str(&enrollment.core_id) {
        Ok(id) => id,
        Err(e) => {
            warn!(
                core_id = %enrollment.core_id,
                error = %e,
                "cloud enrollment core_id is not a valid UUID; trace uploader disabled",
            );
            return;
        }
    };
    let endpoint_url = derive_trace_endpoint(&enrollment.gateway_url);
    let cfg = TraceUploaderConfig {
        endpoint_url,
        core_id,
        batch_size: DEFAULT_BATCH_SIZE,
        flush_interval: DEFAULT_FLUSH_INTERVAL,
        queue_capacity: DEFAULT_QUEUE_CAPACITY,
    };
    match TraceUploader::run_with_mtls(
        rx,
        cfg,
        enrollment.cert_pem.as_bytes(),
        enrollment.private_key_pem.as_bytes(),
        enrollment.ca_chain_pem.as_bytes(),
    ) {
        Ok(_join) => {
            info!(
                core_id = %enrollment.core_id,
                "trace uploader spawned; engine spans will ship to edge-gateway",
            );
        }
        Err(e) => {
            warn!(
                error = %e,
                "trace uploader spawn failed; engine spans will not ship",
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    enrollment: CloudEnrollment,
    dispatcher: Option<Arc<RpcDispatcher<EngineRpcHandler>>>,
    cloud_outbox: Arc<nexus_cloud_client::TunnelOutbox>,
    entitlement_cache: Arc<nexus_cloud_client::entitlements::EntitlementCache>,
    pending_acks: Arc<crate::cloud_alert_sink::PendingAckRegistry>,
    live_view: Arc<crate::live_view::LiveViewManager>,
    frame_stats: Arc<nexus_pipeline::FrameStatsRegistry>,
    engine_health: Arc<EngineHealth>,
    decode_health: Arc<nexus_pipeline::DecodeHealthRegistry>,
    webrtc: Arc<crate::webrtc_bridge::WebRtcBridge>,
    store: Arc<Store>,
    remote_access: Arc<crate::remote_shell::RemoteAccess>,
    liveness: Arc<crate::cloud_liveness::TunnelLiveness>,
    watermark: StorageWatermarkHandle,
    plate_key: Arc<crate::plate_key::PlateKeyStore>,
    plate_lists: Arc<crate::plate_list_store::PlateListStore>,
    plate_uplink: Arc<crate::plate_uplink::PlateUplink>,
    mut shutdown: oneshot::Receiver<()>,
) {
    let client = TunnelClient::new(
        enrollment.gateway_url.clone(),
        enrollment.cert_pem.clone(),
        enrollment.private_key_pem.clone(),
        enrollment.ca_chain_pem.clone(),
    );
    // Remote shell. Built once per engine, not per reconnect: sessions
    // ride their own socket, so a control-tunnel blip does not have to
    // kill an operator's shell mid-keystroke. A real disconnect does
    // — see the `close_all` on the reconnect path below — because a
    // session the console can no longer revoke has no business running.
    let remote_shell = Arc::new(crate::remote_shell::RemoteShellManager::new(
        Arc::clone(&remote_access),
        client.clone(),
        dispatcher.as_ref().map(|d| d.verifier().clone()),
        Arc::clone(&cloud_outbox),
    ));
    // Hand the manager and the enrollment's SSH CA to the shared switch.
    // When remote access is already on this adopts the CA now (idempotent,
    // fire-and-forget — see `RemoteShellManager::adopt_ssh_ca`); a later live
    // enable from the cloud adopts it then. A core with remote access off
    // never installs `TrustedUserCAKeys`.
    remote_access.attach(&remote_shell, enrollment.ssh_ca_public_key.clone());
    let mut backoff = BACKOFF_MIN;
    let core_id = enrollment.core_id.clone();
    // Outlives the connection on purpose: this is the decode-health
    // baseline, and rebuilding it per connection would make the census sent
    // on reconnect all-zero (see `pump_camera_decode_health`).
    let mut decode_window = DecodeHealthWindow::default();
    // Same reason, different failure: rebuilding this per connection would
    // reset both the counts and the window deadline, so a core reconnecting
    // faster than `EVICTION_WINDOW` would never reach a boundary and never
    // report (see `pump_eviction_events`).
    let mut eviction_window = EvictionWindow::new();
    loop {
        // Check for shutdown before each connect attempt.
        if shutdown.try_recv().is_ok() {
            info!(core_id = %core_id, "cloud tunnel shutdown requested");
            cloud_outbox.set_handle(None);
            return;
        }
        match client.connect().await {
            Ok(mut conn) => {
                backoff = BACKOFF_MIN;
                // Take the inbound receiver BEFORE Arc-wrapping the
                // Connection — `take_inbound` is `&mut self` so it
                // needs unique access.
                let inbound = conn.take_inbound();
                let conn = Arc::new(conn);
                // Phase 2 · Step 2.8 — publish the live handle into
                // the shared outbox so the cold replicator (and any
                // future publisher) can fire envelopes through this
                // session. Cleared on every disconnect path below.
                cloud_outbox.set_handle(Some(
                    conn.clone() as Arc<dyn nexus_cloud_client::TunnelHandle>
                ));
                let pump = pump_heartbeats(
                    &*conn,
                    &core_id,
                    store.clone(),
                    &liveness,
                    &frame_stats,
                    &engine_health,
                    &webrtc,
                    &cloud_outbox,
                    &plate_key,
                    &plate_lists,
                );
                let dispatch = pump_rpc_dispatch(
                    &*conn,
                    inbound,
                    dispatcher.as_deref(),
                    &core_id,
                    &cloud_outbox,
                    &entitlement_cache,
                    &pending_acks,
                    &store,
                    &live_view,
                    &webrtc,
                    &remote_shell,
                    &liveness,
                    &plate_key,
                    &plate_lists,
                    &plate_uplink,
                );
                let storage_events = pump_storage_events(&*conn, &watermark);
                let eviction_events =
                    pump_eviction_events(&*conn, &watermark.bus, &mut eviction_window);
                let sink_health = pump_sink_delivery_health(&*conn, &watermark.bus, &store);
                let decode_events =
                    pump_camera_decode_health(&*conn, &decode_health, &mut decode_window);
                tokio::select! {
                    biased;
                    _ = &mut shutdown => {
                        info!(core_id = %core_id, "cloud tunnel shutdown requested");
                        cloud_outbox.set_handle(None);
                        return;
                    }
                    _ = pump => {
                        // pump returns when send fails -> tunnel down -> reconnect.
                        warn!(core_id = %core_id, "cloud tunnel heartbeat pump exited; will reconnect");
                    }
                    _ = dispatch => {
                        // Inbound channel closed (reader task ended) -> tunnel down.
                        // A peer that vanishes without a reset reaches this arm via
                        // the socket's TCP_USER_TIMEOUT (BUG-133), not on its own.
                        warn!(core_id = %core_id, "cloud tunnel inbound dispatch ended; will reconnect");
                    }
                    _ = storage_events => {
                        // ADR-075 Tier 2 — send failure means the tunnel is
                        // down; reconnect (the initial republish on the new
                        // connection is what recovers the sticky level).
                        warn!(core_id = %core_id, "cloud tunnel storage watermark pump exited; will reconnect");
                    }
                    _ = eviction_events => {
                        warn!(core_id = %core_id, "cloud tunnel eviction pump exited; will reconnect");
                    }
                    _ = sink_health => {
                        warn!(core_id = %core_id, "cloud tunnel sink delivery-health pump exited; will reconnect");
                    }
                    _ = decode_events => {
                        warn!(core_id = %core_id, "cloud tunnel camera decode-health pump exited; will reconnect");
                    }
                }
                cloud_outbox.set_handle(None);
                live_view.clear_all();
                webrtc.clear_all();
                remote_shell.close_all();
            }
            Err(e) => {
                warn!(
                    core_id = %core_id,
                    error = %e,
                    backoff_secs = backoff.as_secs(),
                    "cloud tunnel connect failed; backing off",
                );
            }
        }
        tokio::select! {
            biased;
            _ = &mut shutdown => {
                info!(core_id = %core_id, "cloud tunnel shutdown requested");
                cloud_outbox.set_handle(None);
                return;
            }
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = std::cmp::min(backoff * 2, BACKOFF_MAX);
    }
}

/// Verify the `actor_token` on a Phase 9 OTA control envelope out-of-band.
///
/// The OTA update handlers are fire-and-forget and outlive the token TTL, so
/// they never travel the reply-bound [`RpcDispatcher::dispatch`] path. This
/// mirrors the `diag_collect` gate: verify the signature + claims against a
/// LOGICAL RPC path (there is no HTTP path on an update payload — the cloud
/// binds `path=update_assignment` / `update_cancel` / `update_rollback`),
/// then require the action's signed permission, falling back to privileged
/// human roles for legacy tokens. System subjects additionally require the
/// dispatcher's method allowlist, just as on an inbound `rpc_call`.
fn verify_update_actor(
    disp: &RpcDispatcher<EngineRpcHandler>,
    token: Option<&str>,
    logical_path: &str,
) -> Result<VerifiedActor, String> {
    let token = token.ok_or_else(|| "actor_token missing".to_string())?;
    let actor = disp
        .verifier()
        .verify(
            token,
            EnvelopeContext {
                method: "POST",
                path: logical_path,
            },
        )
        .map_err(|reason| format!("actor_token invalid: {reason}"))?;
    if !tunnel_actor_allowed(&actor, disp.policy(), logical_path) {
        return Err("actor lacks the requested capability".to_string());
    }
    Ok(actor)
}

/// Both logical-envelope paths keep the system allowlist as an independent
/// requirement; a signed capability never promotes a system subject.
fn tunnel_actor_allowed(actor: &VerifiedActor, policy: &SystemMethodPolicy, path: &str) -> bool {
    let system = actor.sub.starts_with("system:");
    if system && !policy.allows(path) {
        return false;
    }
    actor.allows_rpc(
        EnvelopeContext {
            method: "POST",
            path,
        },
        None,
        system || crate::engine_rpc::is_priviledged_role(&actor.role),
    )
}

/// ADR-095 — store the cloud's allowance for automatic talk-down plays when
/// the ack carries it. An ack without it changes nothing, so a core keeps
/// what it last heard (and one that never heard `true` plays nothing).
async fn record_talkdown_allowance(
    store: &Store,
    ack: &nexus_cloud_protocol::v1::HeartbeatAckPayload,
) {
    if let Some(allowed) = ack.talkdown_auto_allowed {
        if let Err(e) = store.set_talkdown_core_cloud_allowed(allowed).await {
            warn!(error = %e, "heartbeat_ack: could not store the talk-down allowance");
        }
    }
}

/// #759 — apply a `clip_replicated_ack` to the clip whose
/// `clip_replicated` it answers (`in_reply_to`), ending the cold
/// replicator's re-announce loop for it. `permanent_failure` records
/// the cloud's reason; any other status means the cloud stored the
/// clip. (A transient cloud failure sends no ack, so the clip stays
/// pending and is re-sent.)
async fn record_clip_replicated_ack(
    store: &Store,
    in_reply_to: Option<&str>,
    ack: &nexus_cloud_protocol::v1::ClipReplicatedAckPayload,
) {
    let Some(reply_id) = in_reply_to else {
        warn!(status = %ack.status, "clip_replicated_ack missing in_reply_to; cannot correlate");
        return;
    };
    let rejection = (ack.status == "permanent_failure")
        .then(|| ack.reason.as_deref().unwrap_or("permanent_failure"));
    if let Some(reason) = rejection {
        warn!(in_reply_to = %reply_id, reason, "cloud permanently rejected clip_replicated");
    }
    match store
        .record_clip_announce_ack(reply_id, chrono::Utc::now(), rejection)
        .await
    {
        Ok(matched) => {
            debug!(in_reply_to = %reply_id, status = %ack.status, matched, "clip_replicated_ack recorded");
        }
        Err(e) => {
            warn!(in_reply_to = %reply_id, error = %e, "clip_replicated_ack: store update failed")
        }
    }
}

/// Drain inbound frames until the reader or writer disconnects. Keep the
/// RPC workers inside this pump so reconnect and shutdown cancel pending work.
#[allow(clippy::too_many_arguments)]
async fn pump_rpc_dispatch<H: TunnelHandle>(
    handle: &H,
    inbound: Option<mpsc::Receiver<Envelope>>,
    dispatcher: Option<&RpcDispatcher<EngineRpcHandler>>,
    core_id: &str,
    outbox: &Arc<nexus_cloud_client::TunnelOutbox>,
    entitlement_cache: &Arc<nexus_cloud_client::entitlements::EntitlementCache>,
    pending_acks: &Arc<crate::cloud_alert_sink::PendingAckRegistry>,
    store: &Arc<Store>,
    live_view: &Arc<crate::live_view::LiveViewManager>,
    webrtc: &Arc<crate::webrtc_bridge::WebRtcBridge>,
    remote_shell: &Arc<crate::remote_shell::RemoteShellManager>,
    liveness: &crate::cloud_liveness::TunnelLiveness,
    plate_key: &crate::plate_key::PlateKeyStore,
    plate_lists: &Arc<crate::plate_list_store::PlateListStore>,
    plate_uplink: &crate::plate_uplink::PlateUplink,
) {
    let Some(mut rx) = inbound else {
        debug!(core_id = %core_id, "no inbound channel on this connection; pump idle");
        // Park forever so the supervisor's tokio::select! arm
        // doesn't fire spuriously. The select dropping the future
        // on shutdown is fine.
        std::future::pending::<()>().await;
        return;
    };

    // BUG-427: let safe reads and heartbeat acks pass a slow DELETE. One
    // worker preserves mutation order, including retries with the same ID.
    use futures::TryStreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_stream::wrappers::ReceiverStream;
    let (reads, read_rx) = mpsc::channel(8);
    let (mutations, mutation_rx) = mpsc::channel(8);
    let send = |resp| async move {
        handle.send(resp).await.inspect_err(|e| {
            warn!(%core_id, error = %e, "rpc dispatch send failed; tunnel writer down");
        })
    };
    // Count accepted policy PUTs through completion, including those queued
    // behind another mutation. Only this pump polls the two workers.
    let pending_policy = &AtomicUsize::new(0);
    let dispatch = move |(env, policy): (Envelope, bool)| async move {
        let payload = match dispatcher {
            Some(disp) => engine_rpc_response(disp, &env).await,
            None => nexus_cloud_protocol::v1::RpcResponsePayload {
                body: serde_json::json!({
                    "error": "rpc_disabled",
                    "message": "inbound RPC dispatch disabled on this engine (missing enrollment signing key)",
                }),
                status: 503,
            },
        };
        if policy {
            pending_policy.fetch_sub(1, Ordering::Relaxed);
        }
        send(build_rpc_response_envelope(&env, payload)).await
    };
    let read_worker = ReceiverStream::new(read_rx)
        .map(Ok)
        .try_for_each_concurrent(4, dispatch);
    let mutation_worker = ReceiverStream::new(mutation_rx)
        .map(Ok)
        .try_for_each(dispatch);

    // Persist acks in arrival order. A busy SQLite writer must not stop
    // the pump from polling RPCs or observing the next heartbeat.
    let (acks, ack_rx) = mpsc::channel::<Envelope>(rx.max_capacity());
    let ack_worker = ReceiverStream::new(ack_rx).for_each(|env| async move {
        match &env.body {
            EnvelopeBody::HeartbeatAck(ack) => record_talkdown_allowance(store, ack).await,
            EnvelopeBody::ClipReplicatedAck(ack) => {
                record_clip_replicated_ack(store, env.meta.in_reply_to.as_deref(), ack).await;
            }
            _ => {}
        }
    });
    tokio::pin!(read_worker, mutation_worker, ack_worker);
    let mut pending_ack = None;
    while let Some(env) = tokio::select! {
        biased;
        _ = &mut mutation_worker => return,
        _ = &mut read_worker => return,
        _ = &mut ack_worker => return,
        env = async {
            // At capacity, backpressure only intake. The workers above
            // keep running until there is space for this ack.
            if let Some(ack) = pending_ack.take() {
                acks.send(ack).await.ok()?;
            }
            rx.recv().await
        } => env,
    } {
        match &env.body {
            EnvelopeBody::RpcCall(call) => {
                // Match the dispatcher's safe-method set. Never wait for a
                // queue slot here: the next frame may be a heartbeat ack.
                let queue = match call.method.to_ascii_uppercase().as_str() {
                    "GET" | "HEAD" | "OPTIONS" => &reads,
                    _ => &mutations,
                };
                let policy = call.method.eq_ignore_ascii_case("PUT")
                    && crate::engine_rpc::is_remote_access_path(&call.path);
                if let Err(full) = queue.try_send((env, policy)) {
                    let busy = nexus_cloud_protocol::v1::RpcResponsePayload {
                        status: 503,
                        body: serde_json::json!({"error":"rpc_busy", "message":"RPC queue full"}),
                    };
                    if send(build_rpc_response_envelope(&full.into_inner().0, busy))
                        .await
                        .is_err()
                    {
                        return;
                    }
                } else if policy {
                    pending_policy.fetch_add(1, Ordering::Relaxed);
                }
            }
            EnvelopeBody::EntitlementUpdate(payload) => {
                // Phase 3 / cloud ARCHITECTURE §12.4 — cache the latest
                // entitlement JWT so the M7 `CloudAwarePolicy` can suppress
                // the always-on `cloud:console` audit sink when the org is
                // suspended for non-payment. Claims are re-decoded
                // (unverified) on each read; we just store the compact JWS.
                let previous = entitlement_cache.store(payload.jwt.clone());
                if previous.as_deref() != Some(payload.jwt.as_str()) {
                    debug!(
                        core_id = %core_id,
                        suspended = entitlement_cache.is_suspended(),
                        "entitlement_update cached",
                    );
                }
            }
            EnvelopeBody::AlertAck(ack) => {
                // Cloud confirmation for an alert we forwarded. Correlate it
                // back to the waiting `deliver()` via `in_reply_to` (the sent
                // envelope's meta.id) and fire the outcome so the M7 outbox
                // row transitions correctly: stored → sent, permanent_failure
                // → dead. (No ack → deliver() times out → transient retry.)
                let outcome = match ack.status.as_str() {
                    "stored" | "received" => crate::cloud_alert_sink::AckOutcome::Stored,
                    "permanent_failure" => {
                        crate::cloud_alert_sink::AckOutcome::PermanentFailure(ack.reason.clone())
                    }
                    other => {
                        debug!(core_id = %core_id, status = %other, "alert_ack: unknown status, treating as stored");
                        crate::cloud_alert_sink::AckOutcome::Stored
                    }
                };
                match &env.meta.in_reply_to {
                    Some(reply_id) => {
                        let fired = pending_acks.fire(reply_id, outcome);
                        debug!(core_id = %core_id, in_reply_to = %reply_id, status = %ack.status, fired, "alert_ack correlated");
                    }
                    None => {
                        warn!(core_id = %core_id, status = %ack.status, "alert_ack missing in_reply_to; cannot correlate");
                    }
                }
            }
            EnvelopeBody::ClipReplicatedAck(_) => pending_ack = Some(env),
            EnvelopeBody::CameraRosterAck(ack) => {
                // The roster publisher re-sends until the cloud acks
                // (BUG-315). `permanent_failure` means "stop retrying this
                // revision", so it settles the revision like `received`.
                match ack.status.as_str() {
                    "received" => {
                        debug!(core_id = %core_id, roster_revision = ack.accepted_revision, "camera_roster_ack received");
                    }
                    "permanent_failure" => {
                        warn!(core_id = %core_id, roster_revision = ack.accepted_revision, reason = ?ack.reason, "camera_roster permanently rejected by the cloud; not retrying this revision");
                    }
                    other => {
                        debug!(core_id = %core_id, roster_revision = ack.accepted_revision, status = %other, "camera_roster_ack: unknown status, treating as received");
                    }
                }
                outbox.record_roster_ack(ack.accepted_revision);
            }
            EnvelopeBody::DiagCollect(payload) => {
                // Phase 7.0a — verified out-of-band here (NOT through the
                // RpcCall dispatch path, which is reply-bound) because the
                // collector outlives the request: tarball assembly + upload
                // routinely exceed the actor_token TTL, so we spawn a
                // detached task and confirm later via a `diag_ready`.
                let Some(disp) = dispatcher else {
                    // Heartbeat-only mode: no signing key, so we cannot
                    // authenticate the actor_token. Drop — the cloud sees
                    // the run stay non-terminal and the operator re-collects.
                    warn!(
                        core_id = %core_id,
                        "diag_collect received but inbound dispatch is disabled (missing enrollment signing key); dropping",
                    );
                    continue;
                };
                match disp.verifier().verify(
                    &payload.actor_token,
                    EnvelopeContext {
                        method: "POST",
                        path: "diag_collect",
                    },
                ) {
                    Ok(actor) if tunnel_actor_allowed(&actor, disp.policy(), "diag_collect") => {
                        disp.handler()
                            .spawn_diag_collect(payload.clone(), Arc::clone(outbox));
                    }
                    Ok(actor) => {
                        warn!(
                            core_id = %core_id,
                            role = %actor.role,
                            "diag_collect actor lacks the requested capability; dropping",
                        );
                    }
                    Err(reason) => {
                        warn!(
                            core_id = %core_id,
                            reason = %reason,
                            "diag_collect actor_token verification failed; dropping",
                        );
                    }
                }
            }
            // Phase 10 Live View — LBR pump lifecycle. The cloud LiveHub
            // ref-counts browser subscribers and sends exactly one subscribe
            // per (core, camera) (re-sent on tile/tier change) and one
            // unsubscribe when the last viewer leaves; the manager keeps a
            // single encode task per camera (encode-once fan-out).
            EnvelopeBody::LbrSubscribe(payload) => {
                live_view.on_subscribe(payload);
            }
            EnvelopeBody::LbrUnsubscribe(payload) => {
                live_view.on_unsubscribe(payload);
            }
            // Phase 2 dual-transport — SFU HD publish signalling. The cloud
            // sends live_hd_start for the single expanded camera; the bridge
            // builds a send-only publisher webrtcbin, gathers ICE, and emits
            // live_hd_offer. live_hd_answer carries the SFU's answer;
            // live_hd_stop tears the publisher down. No-op (logged) without
            // the gstreamer-webrtc feature — a bridge that cannot publish
            // never has `hd_sfu` advertised for it, so this is defence in depth.
            EnvelopeBody::LiveHdStart(payload) => {
                webrtc.on_live_hd_start(payload, outbox);
            }
            EnvelopeBody::LiveHdAnswer(payload) => {
                webrtc.on_live_hd_answer(payload);
            }
            EnvelopeBody::LiveHdStop(payload) => {
                webrtc.on_live_hd_stop(payload);
            }
            // Cloud-computed downlink hint: clamp the running publisher's
            // encoder to the slowest browser viewer's measured receive path.
            // Closes the end-to-end congestion loop the raw SFU doesn't relay.
            EnvelopeBody::LiveHdBitrate(payload) => {
                webrtc.on_live_hd_bitrate(payload);
            }
            // Remote shell. Verified out-of-band here rather than on the
            // reply-bound RpcCall path for the same reason `diag_collect`
            // is: a session outlives by orders of magnitude the 30-second
            // token that authorised opening it.
            EnvelopeBody::ShellSessionOpen(payload) => {
                if pending_policy.load(Ordering::Relaxed) != 0 {
                    remote_shell.refuse_pending_policy(&payload.session_id);
                } else {
                    remote_shell.on_open(payload.clone());
                }
            }
            EnvelopeBody::ShellSessionClose(payload) => {
                remote_shell.on_close(payload);
            }
            // Never log the payload: it holds the key.
            EnvelopeBody::PlateKeyUpdate(p) => match plate_key.install(p) {
                Ok(()) => info!(core_id = %core_id, version = p.key_version, "plate key installed"),
                Err(e) => warn!(core_id = %core_id, error = %e, "plate key update refused"),
            },
            // Never log the payload: its URL is a credential. A cloud whose
            // enrolment has ended has no say in the lists any more.
            EnvelopeBody::PlateListSync(p) => {
                if plate_key.takes_keys() {
                    tokio::spawn(plate_lists.apply(p));
                }
            }
            EnvelopeBody::PlateSightingBatchAck(ack) => {
                let matched = env
                    .meta
                    .in_reply_to
                    .as_deref()
                    .is_some_and(|id| plate_uplink.ack(id, ack.clone()));
                if !matched {
                    debug!(core_id = %core_id, "plate_sighting_batch_ack: no batch waits for it; dropped");
                }
            }
            other => {
                if let EnvelopeBody::HeartbeatAck(ack) = other {
                    // The only proof the cloud is still on the other end of
                    // this socket. Everything else the engine can observe
                    // stays healthy across a half-open connection.
                    liveness.mark_ack();
                    outbox.update_caps(ack.cloud_capabilities.as_deref());
                    debug!(
                        core_id = %core_id,
                        cap_count = ack.cloud_capabilities.as_ref().map_or(0, Vec::len),
                        "cloud heartbeat_ack capabilities refreshed",
                    );
                    if ack.talkdown_auto_allowed.is_some() {
                        pending_ack = Some(env);
                    }
                    continue;
                }
                // Phase 9 (M_OTA) — OTA update envelopes. Dispatch is
                // fire-and-forget: the handlers persist state + emit
                // `update_progress` asynchronously, never a sync reply.
                // Every state-mutating verb re-verifies its `actor_token`
                // out-of-band here (REPO_BOUNDARY R4c) — the same posture
                // as `diag_collect` — because the apply outlives the token
                // TTL and never travels the reply-bound RpcCall path.
                match other {
                    EnvelopeBody::UpdateAssignment(p) => {
                        // Legacy routine assignments use the signed manifest.
                        // Every supplied actor token is authoritative and must
                        // pass before the handler can persist state or emit progress.
                        // Force and downgrades still require a token: a
                        // tokenless assignment may only move to a newer
                        // version (or re-ack the running one).
                        let forced = p.force.unwrap_or(false) || p.allow_downgrade.unwrap_or(false);
                        if forced || p.actor_token.is_some() {
                            let Some(disp) = dispatcher else {
                                warn!(
                                    core_id = %core_id,
                                    "update_assignment received but inbound dispatch is disabled (missing enrollment signing key); dropping",
                                );
                                continue;
                            };
                            match verify_update_actor(
                                disp,
                                p.actor_token.as_deref(),
                                "update_assignment",
                            ) {
                                Ok(actor) => {
                                    info!(
                                        core_id = %core_id,
                                        sub = %actor.sub,
                                        assignment_id = %p.assignment_id,
                                        "update_assignment actor_token verified",
                                    );
                                }
                                Err(reason) => {
                                    warn!(
                                        core_id = %core_id,
                                        reason = %reason,
                                        "update_assignment actor_token rejected; dropping",
                                    );
                                    continue;
                                }
                            }
                        } else if !crate::cloud_update::tokenless_target_allowed(&p.target_version)
                        {
                            // The manifest signature does not cover the force or
                            // downgrade flags, so clearing them must not let an
                            // older signed manifest install without a token.
                            warn!(
                                core_id = %core_id,
                                assignment_id = %p.assignment_id,
                                target_version = %p.target_version,
                                "tokenless update_assignment target is not a strictly newer plain version; dropping",
                            );
                            continue;
                        }
                        crate::cloud_update::handle_assignment(
                            Arc::clone(store),
                            Arc::clone(outbox),
                            p.clone(),
                        )
                        .await;
                        continue;
                    }
                    EnvelopeBody::UpdateRollback(p) => {
                        // Rollback ALWAYS carries a verified actor_token
                        // (system:update-orchestrator on auto-halt, or a
                        // human operator token) — there is no manifest to
                        // anchor trust, so the token is the only gate.
                        let Some(disp) = dispatcher else {
                            warn!(
                                core_id = %core_id,
                                "update_rollback received but inbound dispatch is disabled (missing enrollment signing key); dropping",
                            );
                            continue;
                        };
                        match verify_update_actor(disp, p.actor_token.as_deref(), "update_rollback")
                        {
                            Ok(actor) => {
                                info!(
                                    core_id = %core_id,
                                    sub = %actor.sub,
                                    reason = %p.reason,
                                    "update_rollback actor_token verified",
                                );
                                crate::cloud_update::handle_rollback(
                                    Arc::clone(store),
                                    Arc::clone(outbox),
                                    p.clone(),
                                )
                                .await;
                            }
                            Err(reason) => {
                                warn!(
                                    core_id = %core_id,
                                    reason = %reason,
                                    "update_rollback actor_token rejected; dropping",
                                );
                            }
                        }
                        continue;
                    }
                    EnvelopeBody::UpdateCancel(p) => {
                        // Cancel is honoured only before the restart is
                        // committed; once the symlink flip + restart
                        // fires the new version simply heartbeats and the
                        // orchestrator reconciles. The apply task runs
                        // detached, so a best-effort log is the contract
                        // here — mid-flight cancellation of an in-process
                        // download is a post-v1 refinement. We still
                        // verify the actor_token so a spoofed cancel
                        // cannot even reach that best-effort path.
                        let Some(disp) = dispatcher else {
                            warn!(
                                core_id = %core_id,
                                "update_cancel received but inbound dispatch is disabled (missing enrollment signing key); dropping",
                            );
                            continue;
                        };
                        match verify_update_actor(disp, p.actor_token.as_deref(), "update_cancel") {
                            Ok(actor) => {
                                debug!(
                                    core_id = %core_id,
                                    sub = %actor.sub,
                                    assignment_id = %p.assignment_id,
                                    "update_cancel verified (best-effort; ignored once restart committed)",
                                );
                            }
                            Err(reason) => {
                                warn!(
                                    core_id = %core_id,
                                    reason = %reason,
                                    "update_cancel actor_token rejected; dropping",
                                );
                            }
                        }
                        continue;
                    }
                    EnvelopeBody::UpdateProgress(_) => {
                        warn!(
                            core_id = %core_id,
                            "refused inbound update_progress (edge→cloud only)",
                        );
                        continue;
                    }
                    _ => {}
                }
                debug!(
                    core_id = %core_id,
                    kind = ?std::mem::discriminant(other),
                    "inbound envelope is not rpc_call; no engine consumer wired",
                );
            }
        }
    }
    // Drain accepted acks on EOF. Supervisor cancellation drops all workers.
    drop(acks);
    ack_worker.await;
    debug!(core_id = %core_id, "inbound channel closed; dispatch pump exiting");
}

/// The heartbeat `caps` tags this engine advertises.
///
/// Dual-transport live view: the always-on LBR pump (`live_view`) plus the
/// per-core configured HD transport (`hd_sfu` / `hd_moq`), so the cloud routes
/// an expanding operator to the matching client adapter. No back-compat — the
/// old single `webrtc` tag is gone. Additive on wire `v=1`.
///
/// `hd_transport` is `None` when the WebRTC bridge cannot publish on the
/// configured transport ([`crate::webrtc_bridge::WebRtcBridge::can_publish`]):
/// the stub recorder, a build without `gstreamer-webrtc`, or MoQ without the
/// `moqsink` plugin. Such a core drops every HD start on that transport, so it
/// advertises no HD transport (BUG-225).
///
/// `talkdown_webrtc` is deliberately **not** advertised. It used to be pushed
/// whenever `feature = "gstreamer-webrtc"` was on, but that feature gates the
/// HD *publish* bridge ([`crate::webrtc_bridge`]); this engine has no
/// receive-side talk-down sub-pipeline at all, so the tag claimed a capability
/// nothing implements. Nothing cloud-side routes on it today, which is the only
/// reason that was latent rather than an operator holding a dead mic. Restore
/// it in the same change that lands the sub-pipeline (webrtcbin recvonly →
/// Opus decode → PCMU/PCMA → the camera's RTSP backchannel, whose URL and codec
/// [`nexus_types::CameraTalkDown`] already discovers), gated on the camera
/// actually having one.
///
/// `talkdown_stored` says this engine plays talk-down audio from its own
/// library by `audio_uid` and syncs that library through the
/// `talkdown_audio` fleet category (cloud D13: no fetch-by-URL mode).
/// `talkdown_hw_volume` is advertised once any speaker's own level is set over
/// ONVIF (`hw_volume`), so the cloud only offers a device volume where one works.
/// `talkdown_tts` says startup found the text-to-speech helper and a voice.
/// `talkdown_rules` says this engine plays a rule's talk-down audio
/// automatically (ADR-095) and reads `HeartbeatAckPayload.talkdown_auto_allowed`;
/// the cloud sends that field only to cores advertising it.
/// `camera_config_snapshot_v1` says this engine serves
/// `GET /admin/cameras/{id}/config-snapshot` (SPEC-088) and maps it to a
/// camera `settings.read`; both ship in every build, so it is unconditional.
/// `recording_activity_v1` says this engine reports and compare-and-sets a
/// camera's `recording_policy` with its `recording_policy_revision`, and
/// reports the revision it runs in the camera's stats (SPEC-089); every build
/// does, so it is unconditional too. `recording_policy_write_v1` says this
/// engine serves `PUT /admin/cameras/{id}/recording-policy`, the policy-only
/// write (SPEC-089); also unconditional.
/// `parking_policy_v2` says this engine takes `ZoneKind::Parking` zones and a
/// camera's `parking_policy_v2`, restarts the camera when that policy changes,
/// and reports the tuple it runs as `parking_runtime` in the camera's stats and
/// `parking_revision` in its config snapshot (SPEC-077); every build does.
/// `rule_local_time_v1` says rules read `now.local_hour` and
/// `now.local_day_of_week` in the delivery settings' timezone (SPEC-221);
/// every build does.
/// `rule_alert_scope_v1` says this engine evaluates a rule's `alert_scope` and
/// `realert_after_ms` (SPEC-218); every build does.
/// `rule_zone_report_v1` says the rules read (`GET /admin/rules`) lists each
/// rule's `unresolved_zones`, the camera and zone ids it names that the camera
/// does not have (SPEC-223); every build does.
/// `detector_size_v1` says this engine reads a detector config's `size`
/// (SPEC-227) and refuses, with the reason, a size it cannot run (missing
/// model file, Hailo or NPU backend); every build does.
/// `delivery_override_v1` says the delivery settings take an `override`
/// (`deliver` until a UTC `until`) in place of the weekly grid, and the
/// `delivery_settings` hash covers it (SPEC-229); every build does.
pub(crate) fn heartbeat_caps(
    hd_transport: Option<nexus_types::HdTransport>,
    talkdown_hw_volume: bool,
    talkdown_tts: bool,
) -> Vec<String> {
    let mut caps = vec![
        "live_view".to_string(),
        "actor_perm_v1".to_string(),
        "talkdown_stored".to_string(),
        "talkdown_rules".to_string(),
        "camera_config_snapshot_v1".to_string(),
        "recording_activity_v1".to_string(),
        "recording_policy_write_v1".to_string(),
        "parking_policy_v2".to_string(),
        "rule_local_time_v1".to_string(),
        "rule_alert_scope_v1".to_string(),
        "rule_zone_report_v1".to_string(),
        "detector_size_v1".to_string(),
        "delivery_override_v1".to_string(),
    ];
    caps.extend(hd_transport.map(|t| t.cap_tag().to_string()));
    caps.extend(talkdown_hw_volume.then(|| "talkdown_hw_volume".to_string()));
    caps.extend(talkdown_tts.then(|| "talkdown_tts".to_string()));
    caps
}

/// [`heartbeat_caps`] and `alpr`, which says the plate pipeline runs: both
/// plate models loaded and not a Hailo profile (SPEC-252), and with it
/// `alpr_live`, which says the core can spool live sightings (SPEC-253), and
/// `plate_list_sync`, which says it takes plate lists (SPEC-255).
/// `detector_small_v1` says this core can run the small detector at its
/// default shape (SPEC-289).
fn heartbeat_caps_with_runtime(
    hd_transport: Option<nexus_types::HdTransport>,
    talkdown_hw_volume: bool,
    talkdown_tts: bool,
    alpr: bool,
    detector_small: bool,
) -> Vec<String> {
    let mut caps = heartbeat_caps(hd_transport, talkdown_hw_volume, talkdown_tts);
    if alpr {
        let plate_list_sync = nexus_cloud_client::outbox::caps::PLATE_LIST_SYNC;
        caps.extend(["alpr", "alpr_live", plate_list_sync].map(String::from));
    }
    caps.extend(detector_small.then(|| "detector_small_v1".to_string()));
    caps
}

/// Whether the plate pipeline runs (SPEC-252); fixed at engine start.
static ALPR_AVAILABLE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether this core can run the small detector at its default shape
/// (SPEC-289); fixed at engine start.
static DETECTOR_SMALL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Record what the inference router says; call once it is built.
pub fn set_detector_small(can_run: bool) {
    DETECTOR_SMALL.store(can_run, std::sync::atomic::Ordering::Relaxed);
}

/// Start of this engine image, forced first thing in `main` (which runs again
/// after the console's self-`execv`, so a restart resets it and a tunnel
/// reconnect does not; sysinfo's PID start time would survive `execv`).
static ENGINE_START: std::sync::LazyLock<std::time::Instant> =
    std::sync::LazyLock::new(std::time::Instant::now);

/// Force the engine-image start clock; call first thing in `main`.
pub fn mark_engine_start() {
    std::sync::LazyLock::force(&ENGINE_START);
}

/// Seconds since this engine image started. The cloud reads any decrease in
/// `uptime_s` as a core restart (BUG-339), so it must not reset on reconnect.
fn process_uptime_secs() -> u64 {
    ENGINE_START.elapsed().as_secs()
}

/// The probed capability profile, reported in every heartbeat (BUG-340).
static CAPABILITY_PROFILE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Record the probed profile once at engine start; later calls are ignored.
pub fn set_capability_profile(profile: String) {
    let _ = CAPABILITY_PROFILE.set(profile);
}

#[allow(clippy::too_many_arguments)]
async fn pump_heartbeats<H: TunnelHandle>(
    handle: &H,
    _core_id: &str,
    store: Arc<Store>,
    liveness: &crate::cloud_liveness::TunnelLiveness,
    frame_stats: &nexus_pipeline::FrameStatsRegistry,
    engine_health: &EngineHealth,
    webrtc: &crate::webrtc_bridge::WebRtcBridge,
    outbox: &nexus_cloud_client::TunnelOutbox,
    plate_key: &crate::plate_key::PlateKeyStore,
    plate_lists: &crate::plate_list_store::PlateListStore,
) {
    // Reaching this function at all means the WSS handshake and the mTLS
    // client-certificate check both succeeded.
    liveness.mark_authenticated();
    let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut seq: u64 = 0;
    loop {
        interval.tick().await;
        seq = seq.wrapping_add(1);
        // Phase C: stamp the operator-set display name on every
        // heartbeat so the cloud gateway can refresh its
        // `cores.name` cache. Read on each tick — operators can
        // change the name in the local UI and the cloud sees it
        // within ~30 s with no engine restart. A failure here is
        // logged but never blocks the heartbeat itself.
        let name = crate::admin_runtime::read_display_name(&store).await;
        // Dual-transport live view — read the per-core configured HD transport
        // each tick so a cloud fleet flip is reflected in the advertised caps
        // within one heartbeat, no restart.
        let hd_transport = crate::admin_runtime::read_hd_transport(&store).await;
        // A failed read advertises nothing: a cap is a claim, not a guess.
        let talkdown_hw_volume = store.any_hw_volume().await.unwrap_or(false);
        // Phase 9 (M_OTA) — report the OTA status block so the
        // orchestrator can drive its rollout state machine + reconcile
        // committed versions. `recording_active` is best-effort false
        // here; the SIGTERM drain is the real recording-safety guarantee.
        let release = Some(crate::cloud_update::release_status_for_heartbeat(&store, false).await);
        // Fail-loud health roll-up. A detector that could not load its
        // model leaves the engine fully "online" from the tunnel's point
        // of view — it records, streams, and answers RPC — while
        // producing zero detections. Without this field the cloud sees a
        // green core and an operator sees only silence, which is
        // indistinguishable from a genuinely quiet site. Recomputed each
        // tick so a repaired detector clears within one heartbeat.
        let health = Some(engine_health.rollup().await);
        // Camera-liveness rollup — same `FrameStatsRegistry` source of
        // truth as `roster::build_envelope`'s per-camera `online` field,
        // so the two can never disagree. Deliberately NOT
        // `live_view.stalled_cameras()`: that registry only tracks
        // cameras with an active live-view subscriber, which would
        // misreport every unwatched camera as offline. Cheap: an
        // in-memory map read, safe at the 30s heartbeat cadence.
        let now = std::time::Instant::now();
        let online_cameras = frame_stats
            .snapshot_all()
            .values()
            .filter(|s| s.is_online(now))
            .count() as u64;
        let cloud_takes_plates =
            outbox.supports(nexus_cloud_client::outbox::caps::PLATE_SIGHTING_BATCH);
        let alpr_modes: Vec<nexus_config::AlprMode> = if cloud_takes_plates {
            store
                .list_cameras()
                .await
                .map(|cams| cams.iter().map(|c| c.behavior.alpr_mode).collect())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        // Durable outbox depth — rows still pending delivery, not the
        // count ever enqueued. A query failure is logged and reported
        // as 0 rather than blocking the heartbeat; a transient DB hiccup
        // should not stall the tunnel's only liveness signal.
        let queued_alerts = match store.outbox_queued_count().await {
            Ok(n) => n.try_into().unwrap_or(0),
            Err(e) => {
                warn!(error = %e, "heartbeat: outbox queued-count query failed");
                0
            }
        };
        let env = Envelope {
            meta: EnvelopeMeta {
                id: uuid::Uuid::now_v7().to_string(),
                in_reply_to: None,
                seq: Some(seq),
                trace: None,
                ts: chrono::Utc::now().to_rfc3339(),
                v: 1,
            },
            body: EnvelopeBody::Heartbeat(HeartbeatPayload {
                edge_ts_unix_ms: Some(now_unix_ms()),
                name,
                caps: Some(heartbeat_caps_with_runtime(
                    webrtc.can_publish(hd_transport).then_some(hd_transport),
                    talkdown_hw_volume,
                    crate::talkdown::tts::AVAILABLE.load(std::sync::atomic::Ordering::Relaxed),
                    ALPR_AVAILABLE.load(std::sync::atomic::Ordering::Relaxed),
                    DETECTOR_SMALL.load(std::sync::atomic::Ordering::Relaxed),
                )),
                online_cameras,
                plate_key_version: heartbeat_plate_key_version(
                    cloud_takes_plates,
                    &alpr_modes,
                    plate_key,
                ),
                // SPEC-255: only to a cloud that reads it, in this session;
                // `Some(0)` asks for the list. Nothing once the tunnel's
                // enrolment has ended.
                plate_list_version: (outbox
                    .supports(nexus_cloud_client::outbox::caps::PLATE_LIST_SYNC)
                    && plate_key.takes_keys())
                .then(|| plate_lists.version()),
                queued_alerts,
                release,
                health,
                // Probed once at engine start (BUG-340); `None` only until
                // that probe finishes, which the cloud reads as "unknown".
                capability_profile: CAPABILITY_PROFILE.get().cloned(),
                uptime_s: process_uptime_secs(),
                // See `build.rs` — release-tag at CI build-time, falls
                // back to `CARGO_PKG_VERSION` for local dev builds.
                version: env!("NEXUS_BUILD_VERSION").to_string(),
            }),
        };
        if let Err(e) = handle.send(env).await {
            warn!(error = %e, "heartbeat send failed; pump exiting");
            return;
        }
        // Deliberately no liveness update here. `send` resolving means the
        // uplink queue accepted the frame, which a half-open socket does
        // forever; only an inbound `heartbeat_ack` proves the cloud is
        // there, and `pump_rpc_dispatch` records that (BUG-133).
    }
}

/// `plate_key_version` for the heartbeat (SPEC-253): sent only to a cloud
/// that advertised `plate_sighting_batch` while a camera is in live mode;
/// `Some(0)` there means "send me the key". Nothing once the tunnel's
/// enrolment has ended.
fn heartbeat_plate_key_version(
    cloud_takes_plates: bool,
    alpr_modes: &[nexus_config::AlprMode],
    plate_key: &crate::plate_key::PlateKeyStore,
) -> Option<u64> {
    (cloud_takes_plates
        && plate_key.takes_keys()
        && alpr_modes.contains(&nexus_config::AlprMode::Live))
    .then(|| plate_key.version().into())
}

/// ADR-075 Tier 2 — publish the edge's storage watermark level over the new
/// `bus_event` kind.
///
/// # Stickiness / reconnect self-heal
/// Sends the CURRENT level immediately on entry — i.e. on every fresh
/// connection, not only on a threshold crossing. This is the property that
/// makes Tier 2 acceptable for a lossy tunnel per ADR-075: `TunnelOutbox`
/// does not persist envelopes, so anything in flight during a disconnect is
/// gone, but because the level is a sticky STATE rather than a one-shot
/// EDGE, the very next publish (this one, right after reconnect) always
/// carries the box's true current level regardless of what was lost. A
/// duplicate publish of the same level the cloud already knows about is
/// harmless by construction — the cloud does not key anything off
/// occurrence count, only the level value (see `edge-gateway::bus_event`'s
/// module doc for the cloud-side idempotency argument).
///
/// After the initial publish, subscribes fresh to `topic::STORAGE_PANIC`
/// and forwards every subsequent transition for the life of this
/// connection. `BroadcastBus` subscribers only see FUTURE messages — a
/// transition that happened while this pump wasn't running (i.e. while
/// disconnected) is NOT replayed by the bus itself; it is instead covered
/// by the initial `signal`-read publish on the NEXT connection, which is
/// exactly the reconnect-recovers-a-dropped-transition property this
/// function exists to provide.
///
/// Returns (letting the supervisor reconnect) on send failure, exactly like
/// [`pump_heartbeats`], or if the `storage.panic` subscription itself
/// fails (extremely unlikely — the in-process bus channel is created
/// lazily and never errs in practice, but fail-open here rather than
/// panic: no more storage updates this connection, next reconnect retries).
async fn pump_storage_events<H: TunnelHandle>(handle: &H, watermark: &StorageWatermarkHandle) {
    // Subscribe *before* reading the current level. `BroadcastBus` only
    // delivers messages published after a subscription is installed, so if
    // we read-then-subscribed, a transition landing in the gap would be
    // missed for the rest of this connection (the whole point of Tier 2's
    // sticky-republish guarantee). Subscribing first means any transition
    // is captured either by the immediate snapshot below (if it already
    // happened) or by the bus stream (if it happens afterward) — the two
    // can race and double-publish, which is fine because duplicate
    // publishes of the same level are harmless on the cloud side.
    let mut events = match watermark
        .bus
        .subscribe::<crate::storage_safety::StoragePanicEvent>(topic::STORAGE_PANIC)
        .await
    {
        Ok(s) => s,
        Err(e) => {
            warn!(error = %e, "failed to subscribe to storage.panic; no further watermark updates will be sent on this connection");
            std::future::pending::<()>().await;
            return;
        }
    };

    let env = storage_watermark_envelope(
        watermark.signal.level(),
        watermark.signal.free_pct(),
        watermark.low_watermark_pct,
        watermark.panic_watermark_pct,
    );
    if let Err(e) = handle.send(env).await {
        warn!(error = %e, "storage watermark republish failed; pump exiting");
        return;
    }

    while let Some(msg) = events.next().await {
        match msg {
            Ok(event) => {
                let env = storage_watermark_envelope(
                    event.level,
                    event.free_pct,
                    event.low_pct,
                    event.panic_pct,
                );
                if let Err(e) = handle.send(env).await {
                    warn!(error = %e, "storage watermark send failed; pump exiting");
                    return;
                }
            }
            Err(e) => {
                debug!(error = %e, "storage.panic bus stream error; skipping this message");
            }
        }
    }
    // Stream ended (bus dropped, which happens only on process shutdown) —
    // park so the outer `select!` keeps waiting on the other pumps instead
    // of spinning.
    std::future::pending::<()>().await;
}

fn storage_watermark_envelope(
    level: crate::storage_safety::WatermarkLevel,
    free_pct: f32,
    low_watermark_pct: u8,
    panic_watermark_pct: u8,
) -> Envelope {
    use crate::storage_safety::WatermarkLevel;
    let level_str = match level {
        WatermarkLevel::Ok => "ok",
        WatermarkLevel::Low => "low",
        WatermarkLevel::Panic => "panic",
    };
    Envelope {
        meta: EnvelopeMeta {
            id: uuid::Uuid::now_v7().to_string(),
            in_reply_to: None,
            seq: None,
            trace: None,
            ts: chrono::Utc::now().to_rfc3339(),
            v: 1,
        },
        body: EnvelopeBody::BusEvent(BusEventPayload {
            topic: "storage.watermark".to_string(),
            core_id: None,
            payload: serde_json::json!(StorageWatermarkPayload {
                level: level_str.to_string(),
                free_pct: free_pct as f64,
                low_watermark_pct: u64::from(low_watermark_pct),
                panic_watermark_pct: u64::from(panic_watermark_pct),
            }),
        }),
    }
}

/// Rolling window the eviction counts below are accumulated over.
const EVICTION_WINDOW: Duration = Duration::from_secs(300);

/// Multiple of the window's clip closures that evictions must exceed for
/// eviction to count as "aggressive".
///
/// The verdict is a RATIO rather than a count, and that is the whole point.
/// Eviction only runs at Low or Panic
/// ([`storage_safety`](crate::storage_safety) gates the reclaim ladder on
/// the watermark level), which is exactly where a healthy retention-limited
/// recorder permanently lives once the disk has filled — so an absolute
/// count of evictions per window measures how many cameras the site has,
/// not whether anything is wrong. A 4-camera site never reaches any
/// count-based threshold and a 32-camera site clears it continuously, and
/// both are fine. What is *not* fine at either size is deleting footage
/// materially faster than it is being written: at steady state a full disk
/// evicts roughly one clip per clip closed, so a ratio above two means
/// retention depth is collapsing rather than holding.
const EVICTION_AGGRESSIVE_RATIO: u64 = 2;

/// Evictions below which a window is too small to draw a ratio from.
///
/// Only the degenerate end needs suppressing: with zero clips closed *any*
/// eviction count beats the ratio, so a near-idle box that tidied up three
/// clips would report. One full reclaim batch
/// ([`MAX_RECLAIM_STEPS_PER_TICK`](crate::storage_safety::MAX_RECLAIM_STEPS_PER_TICK))
/// is the floor because it is a real statement about the mechanism — at
/// least one tick spent its entire reclaim budget — rather than an invented
/// number. It costs sensitivity on a small site evicting less than a batch
/// per window, which is the right way round for a warning nobody can act on
/// twice.
const EVICTION_MIN_SAMPLE: u64 = crate::storage_safety::MAX_RECLAIM_STEPS_PER_TICK as u64;

/// Eviction and clip-closure counts for the window currently being filled.
///
/// Unlike a lazily-advanced window, this one is closed by a timer (see
/// [`pump_eviction_events`]) so that both counts cover the same interval.
/// Judging on eviction arrival instead would compare a full reclaim batch —
/// which lands all at once, on a watermark tick — against however few clips
/// happened to close before it, and report a healthy site every window.
#[derive(Debug)]
struct EvictionWindow {
    evictions: u64,
    hard_evictions: u64,
    clips_closed: u64,
    freed_bytes: u64,
    /// False while an episode is already being reported. One sustained
    /// episode notifies once; a window that does not trip re-arms it.
    armed: bool,
    /// When the window currently being filled closes. Owned by the window
    /// rather than by the pump because the window outlives the connection:
    /// a core reconnecting faster than [`EVICTION_WINDOW`] — a core under
    /// duress, which is the population this report exists for — would never
    /// reach a boundary if the deadline restarted on every connect.
    deadline: tokio::time::Instant,
}

impl EvictionWindow {
    fn new() -> Self {
        Self {
            evictions: 0,
            hard_evictions: 0,
            clips_closed: 0,
            freed_bytes: 0,
            armed: true,
            deadline: tokio::time::Instant::now() + EVICTION_WINDOW,
        }
    }

    /// Fold one eviction into the open window.
    fn observe_eviction(&mut self, event: &serde_json::Value, is_hard: bool) {
        self.evictions += 1;
        if is_hard {
            self.hard_evictions += 1;
        }
        // Only `freed_bytes` is read off the bus payload: the sibling fields
        // (`clip_id`, `camera_id`, `cold_handle`, and above all `cold_path`,
        // a local filesystem path) stay on the box.
        self.freed_bytes += event
            .get("freed_bytes")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
    }

    /// Fold one finished recording into the open window — the denominator.
    fn observe_clip_closed(&mut self) {
        self.clips_closed += 1;
    }

    /// True when this window's counts describe eviction outrunning
    /// recording, independent of how many cameras the site runs.
    fn is_aggressive(&self) -> bool {
        self.evictions >= EVICTION_MIN_SAMPLE
            && self.evictions > EVICTION_AGGRESSIVE_RATIO.saturating_mul(self.clips_closed)
    }

    /// Close the window: return a payload iff it tripped *and* this is the
    /// first window of the episode, then reset for the next one.
    fn close(&mut self) -> Option<StorageEvictionAggressivePayload> {
        let tripped = self.is_aggressive();
        let payload = (tripped && self.armed).then(|| StorageEvictionAggressivePayload {
            window_secs: EVICTION_WINDOW.as_secs(),
            evictions: self.evictions,
            hard_evictions: self.hard_evictions,
            clips_closed: Some(self.clips_closed),
            freed_bytes: self.freed_bytes,
        });
        // Re-arm only once pressure has actually let up, so a core that
        // stays aggressive for an hour reports at the start of the episode
        // and then stays quiet.
        self.armed = !tripped;
        self.evictions = 0;
        self.hard_evictions = 0;
        self.clips_closed = 0;
        self.freed_bytes = 0;
        self.deadline = tokio::time::Instant::now() + EVICTION_WINDOW;
        payload
    }
}

/// ADR-075 Tier 2 — publish `storage.eviction.aggressive` when the reclaim
/// ladder is deleting footage faster than the recorder is writing it.
///
/// Unlike [`pump_storage_events`] this carries a one-shot EDGE, not a sticky
/// STATE, so there is deliberately no republish-on-entry: there is no
/// "current value" to resync, and an envelope lost to the tunnel is simply
/// lost. That is acceptable because the catalogue types it
/// `is_stateful = false`, so the cloud never leaves a condition open on the
/// strength of one that got dropped, and a still-worsening episode
/// re-detects after the next window that does not trip.
///
/// Windows are closed by a timer rather than on eviction arrival so that
/// evictions and clip closures cover the same interval — see
/// [`EvictionWindow`] for why judging per-eviction reports healthy sites.
///
/// Best-effort like every other pump: returns on send failure so the
/// supervisor reconnects, and parks (rather than spinning) if any
/// subscription fails.
///
/// `window` is owned by the supervisor and outlives the connection, so a
/// tunnel that flaps inside one [`EVICTION_WINDOW`] still accumulates
/// towards a verdict instead of resetting its counts and its deadline on
/// every connect.
async fn pump_eviction_events<H: TunnelHandle>(
    handle: &H,
    bus: &Arc<dyn Bus>,
    window: &mut EvictionWindow,
) {
    let (mut hot, mut hard, mut closed) = match (
        bus.subscribe::<serde_json::Value>(topic::CLIP_HOT_EVICTED)
            .await,
        bus.subscribe::<serde_json::Value>(topic::CLIP_HARD_EVICTED)
            .await,
        bus.subscribe::<serde_json::Value>(topic::CLIP_CLOSED).await,
    ) {
        (Ok(hot), Ok(hard), Ok(closed)) => (hot, hard, closed),
        _ => {
            warn!("failed to subscribe to clip eviction topics; no aggressive-eviction reports on this connection");
            std::future::pending::<()>().await;
            return;
        }
    };

    loop {
        // Read the deadline out before the `select!` so the sleep future
        // does not hold a borrow the observe arms need.
        let deadline = window.deadline;
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => {
                if let Some(payload) = window.close() {
                    if let Err(e) = handle.send(eviction_aggressive_envelope(&payload)).await {
                        warn!(error = %e, "aggressive eviction send failed; pump exiting");
                        return;
                    }
                }
            }
            Some(msg) = hot.next() => match msg {
                Ok(event) => window.observe_eviction(&event, false),
                Err(e) => debug!(error = %e, "clip eviction bus stream error; skipping this message"),
            },
            Some(msg) = hard.next() => match msg {
                Ok(event) => window.observe_eviction(&event, true),
                Err(e) => debug!(error = %e, "clip eviction bus stream error; skipping this message"),
            },
            Some(msg) = closed.next() => match msg {
                Ok(_) => window.observe_clip_closed(),
                Err(e) => debug!(error = %e, "clip closed bus stream error; skipping this message"),
            },
        }
    }
}

fn eviction_aggressive_envelope(payload: &StorageEvictionAggressivePayload) -> Envelope {
    Envelope {
        meta: EnvelopeMeta {
            id: uuid::Uuid::now_v7().to_string(),
            in_reply_to: None,
            seq: None,
            trace: None,
            ts: chrono::Utc::now().to_rfc3339(),
            v: 1,
        },
        body: EnvelopeBody::BusEvent(BusEventPayload {
            topic: "storage.eviction.aggressive".to_string(),
            core_id: None,
            payload: serde_json::json!(payload),
        }),
    }
}

/// How often the delivery-health sample below is taken and sent.
const SINK_HEALTH_WINDOW: Duration = Duration::from_secs(60);

/// Most sinks reported in one sample. `BusEventPayload.payload` is capped
/// at 4 KiB by the gateway and the schema caps `sinks` at 32; a site with
/// more configured sinks than this reports the busiest ones and drops the
/// tail rather than having the whole envelope rejected.
const SINK_HEALTH_MAX_SINKS: usize = 32;

/// Rolling per-sink delivery counters between two samples.
#[derive(Debug, Default)]
struct SinkHealthWindow {
    /// `sink_id` → (first failures, dead-letters) since the last send.
    counts: std::collections::BTreeMap<String, (u64, u64)>,
}

impl SinkHealthWindow {
    fn observe(&mut self, event: &nexus_sinks::dispatcher::SinkDeliveryOutcomeEvent) {
        let entry = self.counts.entry(event.sink_id.clone()).or_default();
        match event.outcome {
            nexus_sinks::dispatcher::SinkDeliveryOutcome::FirstFailure => entry.0 += 1,
            nexus_sinks::dispatcher::SinkDeliveryOutcome::Dead => entry.1 += 1,
        }
    }

    /// Drain the window into a wire payload. Sinks are ordered busiest
    /// first so the `SINK_HEALTH_MAX_SINKS` truncation drops the quietest.
    fn drain(&mut self, queued: u64) -> SinkDeliveryHealthPayload {
        let mut sinks: Vec<SinkDeliveryCounts> = std::mem::take(&mut self.counts)
            .into_iter()
            .map(|(sink_id, (first_failures, dead))| SinkDeliveryCounts {
                sink_id,
                first_failures,
                dead,
            })
            .collect();
        sinks.sort_by_key(|s| std::cmp::Reverse(s.first_failures + s.dead));
        let truncated = sinks.len() > SINK_HEALTH_MAX_SINKS;
        sinks.truncate(SINK_HEALTH_MAX_SINKS);
        SinkDeliveryHealthPayload {
            window_secs: SINK_HEALTH_WINDOW.as_secs(),
            queued,
            queue_threshold: nexus_sinks::dispatcher::BATCH_SIZE.max(1) as u64,
            // The cloud resolves `sink.delivery.dead` on a sample with no
            // dead-lettering sink. Say so when that absence is the cap
            // rather than health, so it can decline to.
            truncated: truncated.then_some(true),
            sinks,
        }
    }

    /// The gauge-only sample sent immediately on connect.
    ///
    /// `queued` is a live point-in-time read of the outbox and is the whole
    /// value of this sample: it resyncs `sink.outbox.backlogged`, which
    /// otherwise stays open on the cloud for a full window after every
    /// reconnect — or forever, on a tunnel that keeps flapping before the
    /// first tick lands.
    ///
    /// The per-sink counters deliberately ride empty and `window_secs` is
    /// ZERO to say so. They come off a bus subscription that only exists
    /// while connected, so at t=0 nothing has been observed — and an empty
    /// `sinks` array read as "no sink dead-lettered" would resolve a
    /// condition this pump has no evidence about, which is the one thing a
    /// resync must not do.
    fn gauge_only(queued: u64) -> SinkDeliveryHealthPayload {
        SinkDeliveryHealthPayload {
            window_secs: 0,
            queued,
            queue_threshold: nexus_sinks::dispatcher::BATCH_SIZE.max(1) as u64,
            truncated: None,
            sinks: Vec::new(),
        }
    }
}

/// True when a sample says nothing an operator would act on: the queue is
/// under one sweep's worth and no sink failed or dead-lettered.
fn sink_health_is_quiet(p: &SinkDeliveryHealthPayload) -> bool {
    p.queued <= p.queue_threshold && p.sinks.iter().all(|s| s.first_failures == 0 && s.dead == 0)
}

/// ADR-075 Tier 2 — publish a periodic sample of the alert-delivery
/// outbox, feeding `sink.outbox.backlogged`, `sink.delivery.dead` and
/// `sink.delivery.failed`.
///
/// Sticky like [`pump_storage_events`], not one-shot like
/// [`pump_eviction_events`]: two of the three types it feeds are
/// `is_stateful`, so an envelope lost to the tunnel must not be able to
/// strand an open condition. Two mechanisms guarantee the resolve is
/// always reachable — a gauge-only sample goes out IMMEDIATELY on entry,
/// before the first window has elapsed, and afterwards a clean sample is
/// still sent whenever the previous one was not, which is the transition
/// back to healthy.
///
/// The immediate sample matters most on a flapping tunnel, which is
/// precisely when the cloud is out of date: a connection that dies inside
/// 60 s used to send nothing at all, so an outbox that had already drained
/// stayed backlogged on the console indefinitely. It carries only the
/// `queued` gauge and says so with `window_secs = 0` — see
/// [`SinkHealthWindow::gauge_only`] for why the counters cannot honestly
/// ride along with it.
///
/// The counters come off the bus rather than out of `alert_sink_outbox`
/// because neither transition survives sampling: `outbox_mark_failed`
/// writes a retrying row back as `pending`, and `outbox_counts_since`
/// buckets on `created_at` rather than on when a row died. `queued` is a
/// point-in-time gauge, so it is read from the store at each sample.
///
/// Best-effort like every other pump: returns on send failure so the
/// supervisor reconnects, and parks (rather than spinning) if the
/// subscription fails.
async fn pump_sink_delivery_health<H: TunnelHandle>(
    handle: &H,
    bus: &Arc<dyn Bus>,
    store: &Arc<Store>,
) {
    let mut outcomes = match bus
        .subscribe::<nexus_sinks::dispatcher::SinkDeliveryOutcomeEvent>(
            topic::SINK_DELIVERY_OUTCOME,
        )
        .await
    {
        Ok(s) => s,
        Err(e) => {
            warn!(error = %e, "failed to subscribe to sink delivery outcomes; no delivery-health reports on this connection");
            std::future::pending::<()>().await;
            return;
        }
    };

    // Resync the outbox depth before waiting on anything. The counters have
    // to wait a window, but this gauge does not, and it is the one the cloud
    // can be stale about for as long as the tunnel keeps flapping.
    match store.outbox_queued_count().await {
        Ok(n) => {
            let payload = SinkHealthWindow::gauge_only(u64::try_from(n).unwrap_or(0));
            if let Err(e) = handle.send(sink_delivery_health_envelope(&payload)).await {
                warn!(error = %e, "sink delivery health resync failed; pump exiting");
                return;
            }
        }
        Err(e) => {
            warn!(error = %e, "sink delivery health: outbox depth query failed; skipping the connect resync");
        }
    }

    let mut window = SinkHealthWindow::default();
    let mut ticker = tokio::time::interval(SINK_HEALTH_WINDOW);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Consume the immediate first tick (tokio fires `interval` at t=0). The
    // resync above has already gone out; a second sample here would report a
    // counter window that has observed nothing and resolve conditions that
    // are still true.
    ticker.tick().await;
    // Starts `false` so the first real sample always goes out, however
    // healthy: that is this connection's resync of the sticky state.
    let mut last_was_quiet = false;
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let queued = match store.outbox_queued_count().await {
                    Ok(n) => u64::try_from(n).unwrap_or(0),
                    Err(e) => {
                        warn!(error = %e, "sink delivery health: outbox depth query failed; skipping this sample");
                        continue;
                    }
                };
                let payload = window.drain(queued);
                let quiet = sink_health_is_quiet(&payload);
                if quiet && last_was_quiet {
                    continue;
                }
                last_was_quiet = quiet;
                if let Err(e) = handle.send(sink_delivery_health_envelope(&payload)).await {
                    warn!(error = %e, "sink delivery health send failed; pump exiting");
                    return;
                }
            }
            msg = outcomes.next() => {
                match msg {
                    Some(Ok(event)) => window.observe(&event),
                    Some(Err(e)) => {
                        debug!(error = %e, "sink delivery outcome bus stream error; skipping this message");
                    }
                    // Stream ended (bus dropped, i.e. process shutdown) — park
                    // so the outer `select!` keeps waiting on the other pumps.
                    None => {
                        std::future::pending::<()>().await;
                        return;
                    }
                }
            }
        }
    }
}

fn sink_delivery_health_envelope(payload: &SinkDeliveryHealthPayload) -> Envelope {
    Envelope {
        meta: EnvelopeMeta {
            id: uuid::Uuid::now_v7().to_string(),
            in_reply_to: None,
            seq: None,
            trace: None,
            ts: chrono::Utc::now().to_rfc3339(),
            v: 1,
        },
        body: EnvelopeBody::BusEvent(BusEventPayload {
            topic: "sink.delivery.health".to_string(),
            core_id: None,
            payload: serde_json::json!(payload),
        }),
    }
}

/// How often the decode-health census below is taken and sent.
const DECODE_HEALTH_WINDOW: Duration = Duration::from_secs(60);

/// Most cameras reported in one census. Matches the schema's `maxItems` on
/// `CameraDecodeHealthPayload.cameras`; a core with more cameras than this
/// reports the worst offenders and drops the tail rather than having the
/// whole envelope rejected for size.
const DECODE_HEALTH_MAX_CAMERAS: usize = 64;

/// Access-unit drops inside one window above which a camera's stream counts
/// as degraded. Zero (i.e. any loss at all) rather than an invented number,
/// because [`crate::decode_verdict::compute_decode_verdict`] already treats
/// a non-zero `decoder_input_drops` as `over`: one lost access unit corrupts
/// every picture until the next IDR.
const DECODE_HEALTH_DROP_THRESHOLD: u64 = 0;

/// Last census's cumulative `decoder_input_drops` per camera, so the wire
/// can carry a per-window delta. The registry's counters only ever climb,
/// and a condition that can only climb can never be seen to end.
#[derive(Debug, Default)]
struct DecodeHealthWindow {
    previous: std::collections::BTreeMap<nexus_types::CameraId, u64>,
}

impl DecodeHealthWindow {
    /// Take one census from the registry, folding each camera's cumulative
    /// counter into this window's delta.
    ///
    /// A camera whose counter went *backwards* has been cleared and
    /// respawned (`DecodeHealthRegistry::clear`, called by the reconciler on
    /// every camera restart, REMOVES the entry so the next spawn counts up
    /// from zero), so its running total restarts: the new absolute value IS
    /// the window's delta. Subtracting the stale baseline would saturate to
    /// zero and report a camera that has just been restarted *because it was
    /// failing* as clean — resolving `camera.stream.degraded` on the strength
    /// of a window whose drops were all discarded.
    fn census(
        &mut self,
        health: &nexus_pipeline::DecodeHealthRegistry,
    ) -> CameraDecodeHealthPayload {
        let observed = health.snapshot_all();
        let mut cameras: Vec<CameraDecodeCounts> = observed
            .iter()
            // The schema's `edge_camera_id` is unsigned; a camera id that
            // will not convert cannot be named on the wire, so it is left
            // out of the census and the cloud resolves it rather than
            // reporting it under someone else's id.
            .filter_map(|(&camera_id, snap)| {
                let edge_camera_id = u64::try_from(camera_id).ok()?;
                let previous = self.previous.get(&camera_id).copied().unwrap_or(0);
                Some(CameraDecodeCounts {
                    edge_camera_id,
                    input_drops: if snap.decoder_input_drops < previous {
                        snap.decoder_input_drops
                    } else {
                        snap.decoder_input_drops - previous
                    },
                })
            })
            .collect();
        self.previous = observed
            .iter()
            .map(|(&camera_id, snap)| (camera_id, snap.decoder_input_drops))
            .collect();
        // Worst-first, so the truncation below drops the least-degraded
        // cameras. Not truncating is not an option — the census would
        // exceed the schema's `maxItems` and be rejected whole, closing
        // nothing — but the cloud resolves any camera a census omits, so a
        // truncated census that stayed silent about it would assert health
        // about cameras this core never reported on. `truncated` says the
        // omission is the cap, and the cloud skips its resolve sweep.
        cameras.sort_by_key(|c| std::cmp::Reverse(c.input_drops));
        let truncated = cameras.len() > DECODE_HEALTH_MAX_CAMERAS;
        cameras.truncate(DECODE_HEALTH_MAX_CAMERAS);
        CameraDecodeHealthPayload {
            window_secs: DECODE_HEALTH_WINDOW.as_secs(),
            drop_threshold: DECODE_HEALTH_DROP_THRESHOLD,
            truncated: truncated.then_some(true),
            cameras,
        }
    }
}

/// True when a census says nothing an operator would act on: no camera lost
/// an access unit inside the window.
fn decode_health_is_quiet(p: &CameraDecodeHealthPayload) -> bool {
    p.cameras.iter().all(|c| c.input_drops <= p.drop_threshold)
}

/// ADR-075 Tier 2 — publish a periodic census of every camera's decode
/// health, feeding `camera.stream.degraded`.
///
/// Sticky like [`pump_sink_delivery_health`], not one-shot like
/// [`pump_eviction_events`]: the type it feeds is `is_stateful`, so an
/// envelope lost to the tunnel must not be able to strand an open
/// condition. The same two mechanisms guarantee the resolve is reachable —
/// a census goes out IMMEDIATELY on entry, before the first window has
/// elapsed, and afterwards a clean census is still sent whenever the
/// previous one was not, which is the transition back to healthy.
///
/// The on-entry census is a real measurement, not an empty one, because
/// `window` is owned by the supervisor and outlives the connection: its
/// per-camera baseline is whatever the last census read, so the deltas it
/// reports on connect cover the disconnect gap. Rebuilding the baseline per
/// connection would make that census all-zero and resolve every degraded
/// camera on the strength of a window nobody measured.
///
/// The census is COMPLETE, not a list of offenders: every camera the
/// registry knows rides in it, including those at zero. That is what lets
/// the cloud resolve a camera which drops out of the registry entirely
/// (pipeline torn down, camera removed) instead of leaving it degraded
/// forever — except when `truncated` says the census hit its cap, where
/// absence means nothing and the cloud declines to resolve.
///
/// Reads the registry directly rather than subscribing to a bus topic,
/// unlike the two pumps above: `decoder_input_drops` is already a shared
/// gauge written by the ingester threads, so a bus topic would only be a
/// second copy of it.
///
/// Best-effort like every other pump: returns on send failure so the
/// supervisor reconnects.
async fn pump_camera_decode_health<H: TunnelHandle>(
    handle: &H,
    health: &Arc<nexus_pipeline::DecodeHealthRegistry>,
    window: &mut DecodeHealthWindow,
) {
    let mut ticker = tokio::time::interval(DECODE_HEALTH_WINDOW);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // The immediate first tick (tokio fires `interval` at t=0) is kept, not
    // consumed: it IS this connection's resync.
    // Starts `false` so the first real census always goes out, however
    // healthy: that is this connection's resync of the sticky state.
    let mut last_was_quiet = false;
    loop {
        ticker.tick().await;
        let payload = window.census(health);
        let quiet = decode_health_is_quiet(&payload);
        if quiet && last_was_quiet {
            continue;
        }
        last_was_quiet = quiet;
        if let Err(e) = handle.send(camera_decode_health_envelope(&payload)).await {
            warn!(error = %e, "camera decode health send failed; pump exiting");
            return;
        }
    }
}

fn camera_decode_health_envelope(payload: &CameraDecodeHealthPayload) -> Envelope {
    Envelope {
        meta: EnvelopeMeta {
            id: uuid::Uuid::now_v7().to_string(),
            in_reply_to: None,
            seq: None,
            trace: None,
            ts: chrono::Utc::now().to_rfc3339(),
            v: 1,
        },
        body: EnvelopeBody::BusEvent(BusEventPayload {
            topic: "camera.decode.health".to_string(),
            core_id: None,
            payload: serde_json::json!(payload),
        }),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Wire cap on `EdgeDegradation.detail` (`proto/v1.json`). Resolver
/// diagnostics name every shape present in the model pack and can run long,
/// so truncate here rather than letting the gateway reject the envelope.
const HEALTH_DETAIL_MAX: usize = 512;

/// Wire cap on `EdgeHealth.issues` (`proto/v1.json`). The registry holds
/// distinct conditions, not per-occurrence events, so overflow is not
/// expected; the clamp exists so a future subsystem that registers many
/// conditions cannot make the heartbeat unserialisable.
const HEALTH_ISSUES_MAX: usize = 16;

/// The engine's health roll-up: the one issue set both health surfaces
/// report, the heartbeat's [`EdgeHealth`] and the local `GET /api/v1/health`.
/// `main` builds one and hands the same `Arc` to the API state and the tunnel,
/// so the two surfaces cannot disagree. They used to build their issue lists
/// apart, and every source added after the detector's went into the heartbeat
/// only.
pub struct EngineHealth {
    real_recorder_available: bool,
    recorder: Arc<dyn nexus_pipeline::ClipRecorder>,
    store: Arc<Store>,
    live_view: Arc<crate::live_view::LiveViewManager>,
    /// The running supervisors, as the reconciler keeps them.
    supervisors: crate::reconciler::HandleMap,
    /// The camera rows boot's or the reconciler's last read could not decode.
    unreadable_cameras: Arc<parking_lot::Mutex<Vec<nexus_types::CameraId>>>,
    /// What the store reads [`recorder_issue`] makes have returned.
    last_read: parking_lot::Mutex<LastRead>,
    /// The talk-down speakers' probe results, which `talkdown::health::run` fills.
    speaker_health: crate::talkdown::health::SpeakerHealthMap,
    /// What the rule responder did, which `talkdown::responder::run` fills.
    talkdown_activity: crate::talkdown::responder::Activity,
}

/// [`recorder_issue`]'s memory of its store reads.
#[derive(Default)]
struct LastRead {
    /// The last enabled-camera count a read returned, which a failed read
    /// reuses for up to [`UNREAD_REPORTED_AFTER`]. `None` until a read
    /// succeeds.
    enabled: Option<usize>,
    /// When the reads started failing, while the latest one has failed. On
    /// tokio's clock, so a test can move it on past the bound.
    failing_since: Option<tokio::time::Instant>,
}

impl EngineHealth {
    /// The roll-up over what the reconciler runs the cameras with: its
    /// recorder, store, live-view manager and supervisor map, so `main`
    /// cannot hand it a copy of any of them. A real recorder was available
    /// iff this is a `gstreamer` build (see [`recorder_issue`]).
    pub(crate) fn new(reconciler: &crate::reconciler::ReconcilerArgs) -> Self {
        Self {
            real_recorder_available: cfg!(feature = "gstreamer"),
            recorder: reconciler.recorder.clone(),
            store: reconciler.store.clone(),
            live_view: reconciler.live_view.clone(),
            supervisors: reconciler.handles.clone(),
            unreadable_cameras: reconciler.unreadable_cameras.clone(),
            last_read: parking_lot::Mutex::default(),
            speaker_health: Default::default(),
            talkdown_activity: Default::default(),
        }
    }

    /// [`Self::new`] with the build's feature as an argument, so a test can
    /// run the recorder issue's raising branch on any build. Test-only, so
    /// `main` cannot build the roll-up with a literal gate.
    #[cfg(test)]
    pub(crate) fn with_real_recorder(
        real_recorder_available: bool,
        recorder: Arc<dyn nexus_pipeline::ClipRecorder>,
        store: Arc<Store>,
        live_view: Arc<crate::live_view::LiveViewManager>,
        supervisors: crate::reconciler::HandleMap,
    ) -> Self {
        Self {
            real_recorder_available,
            recorder,
            store,
            live_view,
            supervisors,
            unreadable_cameras: Arc::default(),
            last_read: parking_lot::Mutex::default(),
            speaker_health: Default::default(),
            talkdown_activity: Default::default(),
        }
    }

    /// The map the speaker prober fills and this roll-up reads.
    pub(crate) fn speaker_health(&self) -> crate::talkdown::health::SpeakerHealthMap {
        self.speaker_health.clone()
    }

    /// What the rule responder records and this roll-up and the talk-down
    /// status read.
    pub(crate) fn talkdown_activity(&self) -> crate::talkdown::responder::Activity {
        self.talkdown_activity.clone()
    }

    /// `(uid, name)` of each library item whose download or render failed;
    /// none when the store does not answer within [`HEALTH_STORE_READ_TIMEOUT`].
    async fn failed_audio(&self) -> Vec<(String, String)> {
        tokio::time::timeout(HEALTH_STORE_READ_TIMEOUT, self.store.list_talkdown_audio())
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default()
            .into_iter()
            .filter(|a| a.status == nexus_store::AudioStatus::Failed)
            .map(|a| (a.uid, a.name))
            .collect()
    }

    /// `(id, name)` of each speaker whose last probe got no answer.
    async fn offline_speakers(&self) -> Vec<(nexus_config::SpeakerId, String)> {
        let ids = self.speaker_health.offline();
        if ids.is_empty() {
            return Vec::new();
        }
        let known = self.store.list_speakers().await.unwrap_or_default();
        ids.into_iter()
            .map(|id| {
                let name = known
                    .iter()
                    .find(|sp| sp.id == id)
                    .map(|sp| sp.name.clone());
                (id, name.unwrap_or_else(|| "unnamed".into()))
            })
            .collect()
    }

    /// The current roll-up. Recomputed on every call, so a repaired
    /// condition clears on the next heartbeat or probe.
    pub(crate) async fn rollup(&self) -> EdgeHealth {
        // Side by side, so a stalled store costs one read timeout, not two.
        let (recorder, failed_audio) = tokio::join!(recorder_issue(self), self.failed_audio());
        let unreadable = self.unreadable_cameras.lock().clone();
        let offline_speakers = self.offline_speakers().await;
        let failing_rules = self.talkdown_activity.failing(chrono::Utc::now());
        edge_health(
            &self.live_view.stalled_cameras(),
            crate::system_metrics::snapshot().decode_capacity.as_ref(),
            recorder
                .into_iter()
                .chain(exited_supervisors_issue(&self.exited_supervisors()))
                .chain(unreadable_cameras_issue(&unreadable))
                .chain(speaker_offline_issue(&offline_speakers))
                .chain(talkdown_rule_failing_issue(&failing_rules))
                .chain(talkdown_audio_failed_issue(&failed_audio))
                .chain(recording_issues(self.recorder.recording_degradations())),
        )
    }

    /// Cameras whose supervisor task has finished while the reconciler
    /// still holds it. `stop_camera` keeps an entry in the map while it stops
    /// the task, so a finished task alone is not enough: one the reconciler
    /// asked to stop is on its way out, not a crash. Shutdown drains the map
    /// before aborting. What remains ended on its own
    /// ([`crate::reconciler::RunningCameraEntry::exited_on_its_own`]): its frame source returned
    /// (the `PIPELINE_STATUS` `Stopped` nothing subscribes to) or it panicked.
    fn exited_supervisors(&self) -> Vec<nexus_types::CameraId> {
        let mut exited: Vec<_> = self
            .supervisors
            .lock()
            .iter()
            .filter(|(_, entry)| entry.exited_on_its_own())
            .map(|(&camera_id, _)| camera_id)
            .collect();
        exited.sort_unstable();
        exited
    }
}

/// The cameras [`EngineHealth::exited_supervisors`] finds, as one issue. The
/// reconciler restarts each on its next pass that reads the camera list;
/// until then nothing on the camera is detected, alerted on or saved as a
/// motion clip, and without this issue it reads only as offline, like a
/// camera that is unreachable.
fn exited_supervisors_issue(exited: &[nexus_types::CameraId]) -> Option<EdgeDegradation> {
    if exited.is_empty() {
        return None;
    }
    let ids = exited
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    Some(EdgeDegradation {
        component: "pipeline".to_string(),
        code: "camera_pipeline_stopped".to_string(),
        detail: truncate_detail(&format!(
            "the analysis pipeline of {} camera(s) exited without being stopped, so nothing \
             on them is detected, alerted on or saved as a motion clip until it is restarted: \
             {ids}",
            exited.len(),
        )),
    })
}

/// The rules whose last talk-down attempt in 24 h failed for a reason an
/// admin must fix (no speaker, missing audio, an unreachable speaker), as
/// one issue (`talkdown`/`talkdown_rule_failing`).
fn talkdown_rule_failing_issue(failing: &[(String, String)]) -> Option<EdgeDegradation> {
    if failing.is_empty() {
        return None;
    }
    let list = failing
        .iter()
        .map(|(rule, reason)| format!("{rule} ({reason})"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(EdgeDegradation {
        component: "talkdown".to_string(),
        code: "talkdown_rule_failing".to_string(),
        detail: truncate_detail(&format!(
            "{} rule(s) could not play their talk-down audio on their last attempt in 24 h: {list}",
            failing.len(),
        )),
    })
}

/// The library items whose download or render failed, as one issue
/// (`talkdown`/`talkdown_audio_failed`); a re-push retries them.
fn talkdown_audio_failed_issue(failed: &[(String, String)]) -> Option<EdgeDegradation> {
    if failed.is_empty() {
        return None;
    }
    let list = failed
        .iter()
        .map(|(uid, name)| format!("{name} ({uid})"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(EdgeDegradation {
        component: "talkdown".to_string(),
        code: "talkdown_audio_failed".to_string(),
        detail: truncate_detail(&format!(
            "{} talk-down audio item(s) failed to download or render and cannot play: {list}",
            failed.len(),
        )),
    })
}

/// The talk-down speakers that did not answer their last probe, as one issue
/// (`talkdown`/`speaker_offline`; none when every speaker answers).
fn speaker_offline_issue(offline: &[(nexus_config::SpeakerId, String)]) -> Option<EdgeDegradation> {
    if offline.is_empty() {
        return None;
    }
    let list = offline
        .iter()
        .map(|(id, name)| format!("{name} (#{id})"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(EdgeDegradation {
        component: "talkdown".to_string(),
        code: "speaker_offline".to_string(),
        detail: truncate_detail(&format!(
            "{} talk-down speaker(s) did not answer the last SIP probe, so talk-down on them \
             will fail until they are back: {list}",
            offline.len(),
        )),
    })
}

/// The camera rows boot or the reconciler could not read
/// ([`crate::reconciler::ReconcilerArgs::unreadable_cameras`]), as one issue.
/// Such a camera does not run, and no other issue names it: the read that
/// skips its row succeeds. The reads that need every row fail meanwhile (the
/// console's camera list, the cloud roster, fleet apply and its hash, the
/// reprobe, ONVIF device control, setup status and rule preview), and the
/// LAN proxy's allowlist leaves out every configured camera, so the detail
/// names the calls that clear it.
fn unreadable_cameras_issue(ids: &[nexus_types::CameraId]) -> Option<EdgeDegradation> {
    if ids.is_empty() {
        return None;
    }
    let list = ids
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    Some(EdgeDegradation {
        component: "store".to_string(),
        code: "camera_config_unreadable".to_string(),
        detail: truncate_detail(&format!(
            "this engine build cannot read the stored configuration of {} camera(s), so they \
             do not run and nothing on them is detected, alerted on or recorded until each is \
             deleted (DELETE /api/v1/cameras/{{id}}) or saved again with its whole configuration \
             (PUT /api/v1/cameras/{{id}}): {list}",
            ids.len(),
        )),
    })
}

/// Build the health roll-up from the process-wide degradation registry,
/// plus any live-view sources that have stopped producing frames, an
/// oversubscribed video engine, and the issues [`EngineHealth`] derives
/// itself (`others`: a stub recorder behind enabled cameras, exited
/// supervisors, unreadable camera rows).
///
/// `status` is `degraded` iff at least one issue is open, matching the
/// schema's stated invariant. The cloud renders unknown `code`s verbatim, so
/// new subsystems append here without a wire change.
///
/// Live-view coverage is limited to *subscribed* cameras by construction —
/// only a camera someone is watching has a pump — but that is exactly the
/// population whose staleness an operator can see, and the case BUG-057 was
/// filed against.
fn edge_health(
    stalled_cameras: &[nexus_types::CameraId],
    decode_capacity: Option<&crate::system_metrics::DecodeCapacity>,
    others: impl IntoIterator<Item = EdgeDegradation>,
) -> EdgeHealth {
    edge_health_from(
        nexus_inference::health::degradations(),
        stalled_cameras,
        decode_capacity,
        others,
    )
}

/// [`edge_health`] over a given detector list, so a test can fill the issue
/// list to [`HEALTH_ISSUES_MAX`] without writing the process-global registry
/// that sibling tests read (BUG-159).
fn edge_health_from(
    detector: Vec<nexus_inference::health::DetectorDegradation>,
    stalled_cameras: &[nexus_types::CameraId],
    decode_capacity: Option<&crate::system_metrics::DecodeCapacity>,
    others: impl IntoIterator<Item = EdgeDegradation>,
) -> EdgeHealth {
    let mut issues: Vec<EdgeDegradation> = detector
        .into_iter()
        .map(|d| EdgeDegradation {
            component: "detector".to_string(),
            code: "detector_unavailable".to_string(),
            detail: truncate_detail(&format!(
                "{}: {}",
                d.layer.as_deref().unwrap_or(&d.kind),
                d.reason
            )),
        })
        .collect();
    if !stalled_cameras.is_empty() {
        let ids = stalled_cameras
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",");
        issues.push(EdgeDegradation {
            component: "live_view".to_string(),
            code: "camera_source_stalled".to_string(),
            detail: truncate_detail(&format!(
                "{} subscribed camera(s) have produced no new frame for >{}s: {ids}",
                stalled_cameras.len(),
                crate::live_view::STALL_AFTER.as_secs(),
            )),
        });
    }
    // SPEC-069 Phase 1 — a fixed-function video engine oversubscribed is a
    // fleet-visible degradation in its own right: it explains a core that
    // looks otherwise healthy (still recording, still streaming) but is
    // quietly dropping/duplicating frames across every camera sharing that
    // engine, which is exactly the state a 53-camera Radeon 680M / Intel
    // iHD box is in before this instrumentation existed.
    if let Some(cap) = decode_capacity {
        if cap.oversubscribed {
            issues.push(EdgeDegradation {
                component: "decode".to_string(),
                code: "decode_oversubscribed".to_string(),
                detail: truncate_detail(&format!(
                    "{} at {:.1}% \u{2014} this fixed-function video engine is oversubscribed \
                     and shared by every camera decoding on it",
                    cap.binding_engine, cap.binding_engine_pct,
                )),
            });
        }
    }
    issues.extend(others);
    issues.truncate(HEALTH_ISSUES_MAX);
    EdgeHealth {
        status: if issues.is_empty() { "ok" } else { "degraded" }.to_string(),
        issues: Some(issues),
    }
}

fn recording_issues(
    failures: Vec<nexus_pipeline::recording_health::RecordingDegradation>,
) -> impl Iterator<Item = EdgeDegradation> {
    use nexus_pipeline::recording_health::RecordingKind;
    use std::collections::{BTreeMap, BTreeSet};

    let mut groups: BTreeMap<RecordingKind, BTreeMap<String, BTreeSet<nexus_types::CameraId>>> =
        BTreeMap::new();
    for failure in failures {
        groups
            .entry(failure.kind)
            .or_default()
            .entry(failure.reason)
            .or_default()
            .insert(failure.camera_id);
    }
    // Group by code before the wire's 16-issue cap, retaining each reason's cameras.
    groups.into_iter().map(|(kind, reasons)| EdgeDegradation {
        component: "recorder".into(),
        code: match kind {
            RecordingKind::Motion => "recording_unavailable",
            RecordingKind::Alert => "alert_clip_unavailable",
            RecordingKind::Codec => "recording_codec_mismatch",
        }
        .into(),
        detail: {
            let count: usize = reasons.values().map(BTreeSet::len).sum();
            let descriptions = reasons
                .into_iter()
                .map(|(reason, cameras)| {
                    let noun = if cameras.len() == 1 {
                        "camera"
                    } else {
                        "cameras"
                    };
                    let ids = cameras
                        .into_iter()
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    format!("{noun} {ids}: {reason}")
                })
                .collect::<Vec<_>>()
                .join("; ");
            let full = format!("{count} camera(s) affected; {descriptions}");
            let mut detail = truncate_detail(&full);
            if detail.len() < full.len() {
                while detail.len() + 3 > HEALTH_DETAIL_MAX {
                    detail.pop();
                }
                detail.push_str("...");
            }
            detail
        },
    })
}

/// The clip recorder's contribution to [`EngineHealth`].
///
/// Raised when the running recorder is the stub and the store has at least
/// one enabled camera. The stub writes a 0-byte placeholder for every clip,
/// so such a box detects, alerts and streams low-bitrate live view but keeps
/// no video, and without this issue every health surface calls it healthy.
///
/// The population is the store's enabled cameras, the set the reconciler
/// runs. It exists from boot and does not move with the cameras, and it must
/// not: every flip of this issue is a default-on `core.health.degraded`
/// customer notification, for a recorder that was never fixed.
/// - Not cameras that have delivered a frame. That set is empty at boot and
///   the first heartbeat goes out on connect, so every restart or OTA would
///   report ok and then degraded one tick later.
/// - Not online cameras. A site-wide outage longer than the 90 s online
///   window would clear the issue, and the cameras' return would raise it
///   again.
///
/// So camera liveness is deliberately not an input: this takes only the
/// recorder's kind and the store, and neither a first frame nor an outage
/// can reach the issue.
///
/// A camera list that could not be read is not an empty one, so it fails
/// closed. Before any read has succeeded, a stub on a build with a real
/// recorder is reported, with a detail that says the list could not be read.
/// After one has, a failed read reuses its count for up to
/// [`UNREAD_REPORTED_AFTER`], so a read that fails on and off (a pool held
/// past [`HEALTH_STORE_READ_TIMEOUT`], a transient SQLite error) cannot flip
/// the issue, and a list that stays unread past that is reported as unread,
/// as before the first good read. Reads fail for good on a damaged
/// database. A camera row this build cannot decode does not fail them: like
/// the reconciler, the read leaves it out, since it does not run, and the
/// roll-up reports it apart ([`unreadable_cameras_issue`]).
///
/// Only a `gstreamer` build raises it ([`EngineHealth::new`]). Release
/// binaries always carry that feature, so it is the build where a real
/// recorder was available and the stub is a misconfiguration. A build without
/// it has no other recorder, and an RTSP camera there already fails loudly at
/// its source.
///
/// An explicit `recorder = "stub"` on a `gstreamer` build raises it too. That
/// departs on purpose from the detector's precedent, where asking for the mock
/// detector by name stays healthy: however the stub was chosen, behind running
/// cameras it keeps no evidence.
async fn recorder_issue(health: &EngineHealth) -> Option<EdgeDegradation> {
    // The count cannot change the answer for a real recorder, so only a
    // stub on a build with a real recorder waits on the store.
    if !health.real_recorder_available || health.recorder.kind() != "stub" {
        return None;
    }
    let read = enabled_camera_count(&health.store).await;
    let enabled = {
        let mut last = health.last_read.lock();
        if read.is_some() {
            last.enabled = read;
            last.failing_since = None;
            read
        } else if last
            .failing_since
            .get_or_insert_with(tokio::time::Instant::now)
            .elapsed()
            < UNREAD_REPORTED_AFTER
        {
            last.enabled
        } else {
            None
        }
    };
    recorder_issue_for(
        health.real_recorder_available,
        health.recorder.kind(),
        enabled,
    )
}

/// How long the camera-list reads [`recorder_issue`] makes may fail before it
/// stops reusing the last good count and reports the list as unread. Two
/// heartbeat intervals: one or two failed beats between good reads do not
/// change the answer, and a failure that lasts 60 s from the first failed
/// read is reported by the next beat, the third or fourth failed one in a
/// row. A time, not a count of failures, because the two surfaces read at
/// their callers' pace: the heartbeat every 30 s, and each open console tab
/// every 10 s.
const UNREAD_REPORTED_AFTER: Duration = Duration::from_secs(60);

/// How long [`enabled_camera_count`] waits for the store. A pool acquire
/// alone waits up to 30 s, and `GET /api/v1/health` has to answer inside
/// the installer's 2 s probe (`curl -m 2` in `wait_for_health`).
const HEALTH_STORE_READ_TIMEOUT: Duration = Duration::from_secs(1);

/// The cameras [`recorder_issue`] counts: the store's enabled ones that this
/// build can read, or `None` when the camera list could not be read in
/// [`HEALTH_STORE_READ_TIMEOUT`].
async fn enabled_camera_count(store: &Store) -> Option<usize> {
    match tokio::time::timeout(HEALTH_STORE_READ_TIMEOUT, store.list_readable_cameras()).await {
        Ok(Ok((cameras, _))) => Some(cameras.iter().filter(|c| c.ingest.enabled).count()),
        Ok(Err(e)) => {
            warn!(error = %e, "health: camera list query failed");
            None
        }
        Err(_) => {
            warn!(
                timeout_ms = HEALTH_STORE_READ_TIMEOUT.as_millis() as u64,
                "health: camera list query timed out"
            );
            None
        }
    }
}

/// The rule [`recorder_issue`] applies, over the count of enabled cameras,
/// `None` when it is not known.
fn recorder_issue_for(
    real_recorder_available: bool,
    recorder_kind: &str,
    enabled_cameras: Option<usize>,
) -> Option<EdgeDegradation> {
    if !real_recorder_available || recorder_kind != "stub" {
        return None;
    }
    let detail = match enabled_cameras {
        Some(0) => return None,
        Some(_) => {
            "the clip recorder is the stub, so running cameras are detected but nothing is \
             recorded; set [runtime.clips] recorder = \"gstreamer\" in /etc/nexus/nexus.toml \
             (or re-run install.sh without --keep-config) and restart nexus-engine. This needs \
             shell or remote-shell access to the box."
        }
        None => {
            "the clip recorder is the stub, which records nothing, and the camera list could \
             not be read to tell whether any camera is enabled; set [runtime.clips] recorder = \
             \"gstreamer\" in /etc/nexus/nexus.toml (or re-run install.sh without \
             --keep-config) and restart nexus-engine. This needs shell or remote-shell access \
             to the box."
        }
    };
    Some(EdgeDegradation {
        component: "recorder".to_string(),
        code: "recorder_stub".to_string(),
        detail: truncate_detail(detail),
    })
}

/// Truncate to at most [`HEALTH_DETAIL_MAX`] **bytes** without splitting a
/// UTF-8 code point. `String::truncate` panics on a non-boundary index, and
/// resolver diagnostics can contain non-ASCII (operator-set model paths), so
/// walk back to the nearest boundary first.
fn truncate_detail(s: &str) -> String {
    if s.len() <= HEALTH_DETAIL_MAX {
        return s.to_string();
    }
    let mut end = HEALTH_DETAIL_MAX;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

#[cfg(test)]
mod health_tests {
    use super::*;
    use nexus_pipeline::StubClipRecorder;

    #[test]
    fn logical_actions_require_their_capability_and_keep_the_system_allowlist() {
        let mut policy = SystemMethodPolicy::default();
        policy.permit("update_assignment");
        let mut actor = VerifiedActor {
            sub: "human".into(),
            role: "viewer".into(),
            perm: Some("diagnostics.collect".into()),
            jti: "test".into(),
            org_id: "org".into(),
            actor_org_id: None,
        };
        assert!(tunnel_actor_allowed(&actor, &policy, "diag_collect"));
        assert!(!tunnel_actor_allowed(&actor, &policy, "update_assignment"));
        actor.perm = Some("fleet.apply".into());
        assert!(tunnel_actor_allowed(&actor, &policy, "update_assignment"));
        actor.sub = "system:update-orchestrator".into();
        assert!(tunnel_actor_allowed(&actor, &policy, "update_assignment"));
        assert!(!tunnel_actor_allowed(&actor, &policy, "update_cancel"));
        actor.perm = Some("diagnostics.collect".into());
        assert!(!tunnel_actor_allowed(&actor, &policy, "diag_collect"));
        actor.sub = "human".into();
        actor.perm = None;
        assert!(!tunnel_actor_allowed(&actor, &policy, "diag_collect"));
        actor.role = "owner".into();
        assert!(tunnel_actor_allowed(&actor, &policy, "diag_collect"));
        actor.perm = Some("settings.write".into());
        assert!(!tunnel_actor_allowed(&actor, &policy, "diag_collect"));
    }

    /// The engine must not advertise a capability it cannot perform. Talk-down
    /// audio has no receive-side pipeline here, so no transport may leak the
    /// `talkdown_webrtc` tag onto the heartbeat — a cloud that routed an
    /// operator on it would hand them a mic wired to nothing.
    #[test]
    fn no_transport_advertises_talk_down() {
        for t in nexus_types::HdTransport::all() {
            let caps = heartbeat_caps(Some(t), false, false);
            assert!(
                caps.contains(&"live_view".to_string()),
                "{t} must still advertise the LBR pump: {caps:?}"
            );
            assert!(
                !caps.iter().any(|c| c == "talkdown_webrtc"),
                "{t} advertised talk-down with no sub-pipeline behind it: {caps:?}"
            );
        }
    }

    /// A bridge that can publish advertises its configured transport; one
    /// that cannot advertises none (BUG-225).
    #[test]
    fn the_hd_transport_is_advertised_only_when_the_bridge_can_publish() {
        assert_eq!(
            heartbeat_caps(None, false, false),
            [
                "live_view",
                "actor_perm_v1",
                "talkdown_stored",
                "talkdown_rules",
                "camera_config_snapshot_v1",
                "recording_activity_v1",
                "recording_policy_write_v1",
                "parking_policy_v2",
                "rule_local_time_v1",
                "rule_alert_scope_v1",
                "rule_zone_report_v1",
                "detector_size_v1",
                "delivery_override_v1"
            ]
        );
        for t in nexus_types::HdTransport::all() {
            assert_eq!(
                heartbeat_caps(Some(t), false, false),
                [
                    "live_view",
                    "actor_perm_v1",
                    "talkdown_stored",
                    "talkdown_rules",
                    "camera_config_snapshot_v1",
                    "recording_activity_v1",
                    "recording_policy_write_v1",
                    "parking_policy_v2",
                    "rule_local_time_v1",
                    "rule_alert_scope_v1",
                    "rule_zone_report_v1",
                    "detector_size_v1",
                    "delivery_override_v1",
                    t.cap_tag()
                ]
            );
        }
    }

    /// SPEC-218 — every build evaluates `alert_scope: object`, so the cloud
    /// may send it to any core that reports this.
    #[test]
    fn rule_alert_scope_is_advertised_unconditionally() {
        for (hw, tts) in [(false, false), (true, true)] {
            assert!(heartbeat_caps(None, hw, tts).contains(&"rule_alert_scope_v1".to_string()));
        }
    }

    /// SPEC-252 — `alpr` only while the plate pipeline runs.
    #[test]
    fn alpr_is_advertised_only_when_the_plate_pipeline_runs() {
        assert!(heartbeat_caps_with_runtime(None, false, false, true, false)
            .contains(&"alpr".to_string()));
        assert!(
            !heartbeat_caps_with_runtime(None, false, false, false, false)
                .contains(&"alpr".to_string())
        );
    }

    /// SPEC-253 — `alpr_live` exactly when `alpr`: the cloud allows live
    /// only on a core that reports it. SPEC-255 — `plate_list_sync` with it.
    #[test]
    fn alpr_live_and_plate_list_sync_are_advertised_exactly_when_alpr_is() {
        for alpr in [true, false] {
            let caps = heartbeat_caps_with_runtime(None, false, false, alpr, false);
            let has = |tag: &str| caps.contains(&tag.to_string());
            assert_eq!((has("alpr"), has("alpr_live")), (alpr, alpr));
            assert_eq!(has("plate_list_sync"), alpr);
        }
    }

    /// SPEC-289 — `detector_small_v1` only from a core that can run it.
    #[test]
    fn detector_small_is_advertised_only_when_the_core_can_run_it() {
        for small in [true, false] {
            let caps = heartbeat_caps_with_runtime(None, false, false, false, small);
            assert_eq!(caps.contains(&"detector_small_v1".to_string()), small);
        }
    }

    /// `talkdown_tts` only when startup found the helper and a voice.
    #[test]
    fn talkdown_tts_is_advertised_only_when_available() {
        assert!(!heartbeat_caps(None, false, false).contains(&"talkdown_tts".to_string()));
        assert_eq!(
            heartbeat_caps(None, false, true),
            [
                "live_view",
                "actor_perm_v1",
                "talkdown_stored",
                "talkdown_rules",
                "camera_config_snapshot_v1",
                "recording_activity_v1",
                "recording_policy_write_v1",
                "parking_policy_v2",
                "rule_local_time_v1",
                "rule_alert_scope_v1",
                "rule_zone_report_v1",
                "detector_size_v1",
                "delivery_override_v1",
                "talkdown_tts"
            ]
        );
    }

    #[test]
    fn short_detail_is_passed_through_unchanged() {
        assert_eq!(truncate_detail("boom"), "boom");
    }

    #[test]
    fn long_detail_is_clamped_to_the_wire_cap() {
        let long = "x".repeat(HEALTH_DETAIL_MAX * 2);
        assert_eq!(truncate_detail(&long).len(), HEALTH_DETAIL_MAX);
    }

    /// A multi-byte code point straddling the cap must not panic and must
    /// not produce invalid UTF-8. Resolver diagnostics echo operator-set
    /// model paths, which are not guaranteed ASCII.
    #[test]
    fn truncation_never_splits_a_code_point() {
        // 'é' is 2 bytes, so the 512-byte boundary lands mid-character.
        let s = format!("{}é", "x".repeat(HEALTH_DETAIL_MAX - 1));
        let out = truncate_detail(&s);
        assert_eq!(out.len(), HEALTH_DETAIL_MAX - 1);
        assert!(out.chars().all(|c| c == 'x'));
    }

    /// The registry is process-global, so assert on presence of our own
    /// kind rather than on an exact issue count — a sibling test in the
    /// same binary may have registered its own degradation.
    #[test]
    fn degradations_map_to_wire_issues_and_flip_the_status() {
        let kind = "cloud_tunnel_health_test";
        let _failure =
            nexus_inference::health::degraded_detector(kind, "model pack has no 640x640 export");

        let health = edge_health(&[], None, None);
        assert_eq!(health.status, "degraded");
        let issue = health
            .issues
            .as_ref()
            .expect("issues present when degraded")
            .iter()
            .find(|i| i.detail.starts_with(kind))
            .expect("our degradation is on the wire");
        assert_eq!(issue.component, "detector");
        assert_eq!(issue.code, "detector_unavailable");
        assert!(issue.detail.contains("no 640x640 export"));
    }

    /// BUG-057 — a stalled live-view source must reach the cloud. It rides
    /// the existing `EdgeHealth.issues` shape, so no wire bump is needed.
    #[test]
    fn stalled_live_view_sources_become_a_wire_issue() {
        let health = edge_health(&[4, 11], None, None);
        assert_eq!(health.status, "degraded");
        let issue = health
            .issues
            .as_ref()
            .expect("issues present when degraded")
            .iter()
            .find(|i| i.component == "live_view")
            .expect("the stall is on the wire");
        assert_eq!(issue.code, "camera_source_stalled");
        assert!(issue.detail.contains("4,11"), "detail: {}", issue.detail);
    }

    /// SPEC-069 Phase 1 — a fixed-function engine oversubscribed must
    /// surface as its own wire issue, naming the binding engine.
    #[test]
    fn oversubscribed_decode_capacity_becomes_a_wire_issue() {
        let cap = crate::system_metrics::DecodeCapacity {
            binding_engine: "video-enhance".to_string(),
            binding_engine_pct: 99.1,
            oversubscribed: true,
        };
        let health = edge_health(&[], Some(&cap), None);
        assert_eq!(health.status, "degraded");
        let issue = health
            .issues
            .as_ref()
            .expect("issues present when degraded")
            .iter()
            .find(|i| i.component == "decode")
            .expect("oversubscription is on the wire");
        assert_eq!(issue.code, "decode_oversubscribed");
        assert!(issue.detail.contains("video-enhance"), "{}", issue.detail);
        assert!(issue.detail.contains("99.1"), "{}", issue.detail);
    }

    /// A binding engine below the threshold must not raise an issue —
    /// otherwise every core with any GPU decode load at all would read
    /// permanently degraded.
    ///
    /// Asserts the absence of a `decode` issue rather than
    /// `status == "ok"`: status folds in the process-global detector
    /// registry, which a sibling test in this binary writes and never
    /// clears, so the stronger assertion only passed by winning a race
    /// (BUG-159).
    #[test]
    fn healthy_decode_capacity_does_not_raise_an_issue() {
        let cap = crate::system_metrics::DecodeCapacity {
            binding_engine: "video-decode".to_string(),
            binding_engine_pct: 12.0,
            oversubscribed: false,
        };
        let health = edge_health(&[], Some(&cap), None);
        assert!(
            !health
                .issues
                .unwrap_or_default()
                .iter()
                .any(|i| i.component == "decode"),
            "an under-threshold binding engine must not be reported",
        );
    }

    #[test]
    fn recording_failures_group_all_51_cameras_before_the_wire_issue_cap() {
        use nexus_pipeline::recording_health::{RecordingDegradation, RecordingKind};
        let failures = (1..=51)
            .map(|camera_id| RecordingDegradation {
                camera_id,
                kind: RecordingKind::Motion,
                reason: "motion clip open refused by disk policy".into(),
            })
            .collect();
        let health = edge_health_from(vec![], &[], None, recording_issues(failures));
        let issues = health.issues.unwrap();
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].code, "recording_unavailable");
        let ids = (1..=51)
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(",");
        assert!(issues[0].detail.contains(&ids), "{}", issues[0].detail);
        assert!(issues[0]
            .detail
            .contains("motion clip open refused by disk policy"));
        assert!(issues[0].detail.len() <= HEALTH_DETAIL_MAX);
    }

    #[test]
    fn grouped_recording_health_keeps_reason_ownership_and_partial_recovery() {
        use nexus_pipeline::recording_health::{RecordingDegradation, RecordingKind};
        let failure = |camera_id, kind, reason: &str| RecordingDegradation {
            camera_id,
            kind,
            reason: reason.into(),
        };
        let first = failure(7, RecordingKind::Motion, "file missing");
        let second = failure(8, RecordingKind::Motion, "disk policy");
        let alert = failure(7, RecordingKind::Alert, "encoder failed");
        let issues: Vec<_> = recording_issues(vec![first, second.clone(), alert.clone()]).collect();
        assert_eq!(issues.len(), 2);
        assert_eq!(
            issues[0].detail,
            "2 camera(s) affected; camera 8: disk policy; camera 7: file missing"
        );
        let recovered: Vec<_> = recording_issues(vec![second, alert]).collect();
        assert_eq!(recovered.len(), 2);
        assert_eq!(
            recovered[0].detail,
            "1 camera(s) affected; camera 8: disk policy"
        );
        assert_eq!(recovered[1].code, "alert_clip_unavailable");
    }

    #[test]
    fn grouped_recording_health_marks_truncated_detail_and_keeps_total_count() {
        use nexus_pipeline::recording_health::{RecordingDegradation, RecordingKind};
        let failures = (1..=51)
            .map(|id| RecordingDegradation {
                camera_id: 1_000_000_000_000 + id,
                kind: RecordingKind::Motion,
                reason: "é".repeat(HEALTH_DETAIL_MAX),
            })
            .collect();
        let issues: Vec<_> = recording_issues(failures).collect();
        assert_eq!(issues.len(), 1);
        assert!(issues[0].detail.starts_with("51 camera(s) affected;"));
        assert!(issues[0].detail.ends_with("..."));
        assert!(issues[0].detail.len() <= HEALTH_DETAIL_MAX);
    }

    #[test]
    fn recording_and_layer_failures_reach_local_and_cloud_health() {
        use nexus_pipeline::recording_health::{RecordingDegradation, RecordingKind};
        let failures = vec![
            RecordingDegradation {
                camera_id: 7,
                kind: RecordingKind::Motion,
                reason: "file missing".into(),
            },
            RecordingDegradation {
                camera_id: 8,
                kind: RecordingKind::Alert,
                reason: "build refused".into(),
            },
            RecordingDegradation {
                camera_id: 9,
                kind: RecordingKind::Codec,
                reason: "configured h264, negotiated h265".into(),
            },
        ];
        let health = edge_health_from(
            vec![nexus_inference::health::DetectorDegradation {
                kind: "yolo".into(),
                layer: Some("yolo@1024x576#test".into()),
                reason: "model unavailable".into(),
            }],
            &[],
            None,
            recording_issues(failures),
        );
        assert_eq!(health.status, "degraded");
        let local = crate::api::health_body(health.clone(), true);
        let issues = local["issues"].as_array().unwrap();
        assert_eq!(issues.len(), 4);
        assert!(issues
            .iter()
            .any(|issue| issue["code"] == "recording_unavailable"
                && issue["detail"].as_str().unwrap().contains("camera 7")));
        assert!(issues
            .iter()
            .any(|issue| issue["code"] == "alert_clip_unavailable"));
        assert!(issues
            .iter()
            .any(|issue| issue["code"] == "recording_codec_mismatch"));
        assert!(issues.iter().any(|issue| issue["detail"]
            .as_str()
            .unwrap()
            .contains("yolo@1024x576#test")));
        let anonymous = crate::api::health_body(health, false);
        assert!(anonymous["issues"]
            .as_array()
            .unwrap()
            .iter()
            .all(|issue| issue.get("detail").is_none()));
        assert_eq!(
            edge_health_from(vec![], &[], None, recording_issues(vec![])).status,
            "ok"
        );
    }

    /// The answers the local UI's tests render (`ui/src/lib/
    /// engineHealth.fixture.json`) are the ones `GET /api/v1/health` gives:
    /// one issue of every code the roll-up raises, for a signed-in caller and
    /// for anyone else. The UI's issue type was first written against the
    /// body from before the roll-up, where a detector issue carried its kind
    /// apart from a detail that did not name it; this fails when the file
    /// and the engine disagree, so the UI cannot keep rendering a shape the
    /// engine no longer sends.
    #[test]
    fn the_ui_renders_the_health_answers_the_engine_gives() {
        let cap = crate::system_metrics::DecodeCapacity {
            binding_engine: "video-enhance".to_string(),
            binding_engine_pct: 99.1,
            oversubscribed: true,
        };
        let health = edge_health_from(
            vec![nexus_inference::health::DetectorDegradation {
                layer: None,
                kind: "ppe".to_string(),
                reason: "no detector implementation ships for this model kind".to_string(),
            }],
            &[4],
            Some(&cap),
            recorder_issue_for(true, "stub", Some(1))
                .into_iter()
                .chain(exited_supervisors_issue(&[5]))
                .chain(unreadable_cameras_issue(&[2, 3])),
        );
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../ui/src/lib/engineHealth.fixture.json");
        let fixture: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(&path).expect("read the UI's health fixture"),
        )
        .expect("the UI's health fixture is JSON");
        for (caller, signed_in) in [("signed_in", true), ("anonymous", false)] {
            let mut body = crate::api::health_body(health.clone(), signed_in);
            body.as_object_mut()
                .expect("the health body is an object")
                .remove("version");
            assert_eq!(
                body,
                fixture[caller],
                "{caller}: {} must hold what the engine answers: {body}",
                path.display(),
            );
        }
    }

    /// A store seeded as boot seeds it, from the engine's default config,
    /// with every camera's `ingest.enabled` set to `enabled`. No frame has
    /// arrived, which is the state of the first heartbeat after a restart.
    async fn default_config_store(enabled: bool) -> (Store, tempfile::TempDir) {
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut cfg = nexus_config::Config::load(repo_root.join(crate::DEFAULT_CONFIG))
            .expect("load the engine's default config");
        assert_eq!(
            cfg.runtime.clips.recorder,
            nexus_config::RecorderKind::Stub,
            "fixture: the default config has no `recorder` key",
        );
        assert!(
            !cfg.cameras.is_empty(),
            "fixture: the default config has a camera"
        );
        for camera in &mut cfg.cameras {
            camera.ingest.enabled = enabled;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Store::open(&nexus_config::StoreConfig {
            url: format!(
                "sqlite://{}?mode=rwc",
                dir.path().join("nexus.db").display()
            ),
            ..nexus_config::StoreConfig::default()
        })
        .await
        .expect("open store");
        store
            .seed_from_config_if_empty(&cfg)
            .await
            .expect("seed the store as boot does");
        (store, dir)
    }

    /// The roll-up a `gstreamer` build makes over `store`, for the
    /// `StubClipRecorder` that `build_recorder` makes for `Stub`.
    fn stub_health(store: Arc<Store>, dir: &tempfile::TempDir) -> EngineHealth {
        EngineHealth::with_real_recorder(
            true,
            Arc::new(StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store,
            crate::live_view::LiveViewManager::new(
                Arc::new(nexus_pipeline::LatestFrameCache::new()),
                Arc::new(nexus_cloud_client::TunnelOutbox::new()),
            ),
            crate::reconciler::HandleMap::default(),
        )
    }

    /// A stub recorder behind an enabled camera must reach the cloud, from
    /// the first heartbeat after boot. The engine's own default config boots
    /// exactly that: no `recorder` key, so `RecorderKind`'s `#[default]
    /// Stub`, and an enabled camera. Such a box detects and alerts but keeps
    /// no video, and this roll-up is the cloud's only view of edge health.
    /// No frame has arrived here; a population that waited for one would
    /// report ok and then degraded one tick later on every restart. The kind
    /// comes from a `StubClipRecorder`, what `build_recorder` makes for
    /// `Stub`, so a renamed `kind()` cannot silently disarm it.
    ///
    /// Computed as a `gstreamer` build computes it
    /// ([`EngineHealth::with_real_recorder`] given `true`), so it runs in
    /// default-feature CI; the feature gate has its own test. Asserts on the
    /// recorder issue, never on `status == "ok"` (BUG-159).
    #[tokio::test]
    async fn the_heartbeat_health_reports_a_stub_recorder() {
        let (store, dir) = default_config_store(true).await;
        let health = stub_health(Arc::new(store), &dir).rollup().await;
        let issue = health
            .issues
            .as_ref()
            .and_then(|issues| issues.iter().find(|i| i.component == "recorder"))
            .unwrap_or_else(|| {
                panic!("a stub behind an enabled camera must be reported: {health:?}")
            });
        assert_eq!(health.status, "degraded");
        assert_eq!(issue.code, "recorder_stub");
        // The remedy is the last thing in the detail, so this also
        // proves the wire clamp did not cut it off.
        assert!(
            issue.detail.contains(r#"recorder = "gstreamer""#)
                && issue.detail.contains("/etc/nexus/nexus.toml")
                && issue.detail.contains("restart nexus-engine")
                && issue.detail.contains("remote-shell access"),
            "the detail must name the fix and what it needs: {}",
            issue.detail,
        );
    }

    /// Give camera `id` a codec this build has no variant for, the row a
    /// rollback past a release that wrote a newer codec leaves, so this
    /// build cannot read it and `list_cameras` fails on it.
    async fn store_a_codec_this_build_cannot_read(store: &Store, id: nexus_types::CameraId) {
        sqlx::query(
            "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'av1') WHERE id = ?",
        )
        .bind(id)
        .execute(store.pool())
        .await
        .expect("rewrite the camera row");
        assert!(
            store.list_cameras().await.is_err(),
            "fixture: the camera list can no longer be read in one piece",
        );
    }

    /// Rename the camera table away, so every camera-list read fails with a
    /// SQL error, as a read of a damaged database would, until
    /// [`restore_the_camera_list`] puts it back.
    pub(super) async fn make_the_camera_list_unreadable(store: &Store) {
        sqlx::query("ALTER TABLE cameras RENAME TO cameras_away")
            .execute(store.pool())
            .await
            .expect("rename the camera table");
        assert!(
            store.list_cameras().await.is_err(),
            "fixture: the camera list can no longer be read",
        );
    }

    async fn restore_the_camera_list(store: &Store) {
        sqlx::query("ALTER TABLE cameras_away RENAME TO cameras")
            .execute(store.pool())
            .await
            .expect("restore the camera table");
    }

    /// The last good count must not stand in for a list that stays unread.
    /// Once the reads have failed for 60 s ([`UNREAD_REPORTED_AFTER`]), the
    /// stub is reported with the detail that says the list could not be
    /// read, even though the last good read found no enabled camera and the
    /// box was ok; at 59 s it is not yet. The reconciler's own read fails the
    /// same way, so no camera change is applied meanwhile. A good read
    /// restarts the clock.
    #[tokio::test]
    async fn a_camera_list_that_stays_unread_is_reported_after_the_bound() {
        let (store, dir) = default_config_store(false).await;
        let store = Arc::new(store);
        let health = stub_health(store.clone(), &dir);
        let recorder_stub = |h: EdgeHealth| {
            h.issues
                .into_iter()
                .flatten()
                .find(|i| i.code == "recorder_stub")
        };
        // Moves the runtime's clock on while the reads keep failing, so the
        // bound is pinned at a literal 59 s and 60 s. Real time still counts
        // too, so the clock starts, and is read at 59 s, in `recorder_issue`
        // alone: one failed read, not the rest of the roll-up.
        async fn fail_for(secs: u64) {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(secs)).await;
            tokio::time::resume();
        }
        assert_eq!(
            recorder_stub(health.rollup().await),
            None,
            "fixture: a good read of no enabled camera",
        );

        make_the_camera_list_unreadable(&store).await;
        assert_eq!(
            recorder_issue(&health).await,
            None,
            "a failed read inside the bound keeps the last good answer",
        );
        fail_for(59).await;
        assert_eq!(
            recorder_issue(&health).await,
            None,
            "reads failing for 59 s are still inside the bound",
        );
        fail_for(1).await;
        let issue = recorder_stub(health.rollup().await)
            .expect("a camera list unread for 60 s must be reported");
        assert!(
            issue.detail.contains("could not be read"),
            "the detail must say the list was not read: {}",
            issue.detail,
        );

        restore_the_camera_list(&store).await;
        assert_eq!(
            recorder_stub(health.rollup().await),
            None,
            "a good read decides the answer again",
        );
        make_the_camera_list_unreadable(&store).await;
        assert_eq!(
            recorder_stub(health.rollup().await),
            None,
            "the good read restarted the clock",
        );
    }

    /// A camera list nobody could read is not an empty one. A stub on a
    /// build with a real recorder must stay reported when the read fails,
    /// and the detail must say the list could not be read rather than
    /// claim cameras it never saw.
    #[tokio::test]
    async fn an_unreadable_camera_list_keeps_the_stub_reported() {
        let (store, dir) = default_config_store(true).await;
        make_the_camera_list_unreadable(&store).await;

        let issue = recorder_issue(&stub_health(Arc::new(store), &dir))
            .await
            .expect("a stub whose camera list could not be read must be reported");
        assert_eq!(issue.component, "recorder");
        assert_eq!(issue.code, "recorder_stub");
        assert!(
            issue.detail.contains("could not be read") && !issue.detail.contains("running cameras"),
            "the detail must say the camera list was not read, not claim cameras: {}",
            issue.detail,
        );
        assert!(
            issue.detail.contains("restart nexus-engine")
                && issue.detail.contains("remote-shell access"),
            "the wire clamp must not cut off the remedy: {}",
            issue.detail,
        );
    }

    /// A read that fails on and off must not flip the issue. Every flip is
    /// a `core.health.degraded` open or resolve for the cloud, so a failed
    /// read after a good one keeps the good one's answer, inside
    /// [`UNREAD_REPORTED_AFTER`], for a box that is reported and for one
    /// that is not.
    #[tokio::test]
    async fn a_failed_read_after_a_good_one_keeps_its_answer() {
        for enabled in [true, false] {
            let (store, dir) = default_config_store(enabled).await;
            let store = Arc::new(store);
            let health = stub_health(store.clone(), &dir);
            let read = recorder_issue(&health).await;
            assert_eq!(read.is_some(), enabled, "fixture: the good read's answer");

            make_the_camera_list_unreadable(&store).await;
            for _ in 0..3 {
                assert_eq!(
                    recorder_issue(&health).await,
                    read,
                    "a failed read must not change the answer (enabled: {enabled})",
                );
            }
        }
    }

    /// A good read replaces the count a failed read would reuse, so the
    /// issue follows the cameras in both directions: enabling the first
    /// camera behind the stub raises it, and disabling the last clears it.
    #[tokio::test]
    async fn a_good_read_replaces_the_last_known_count() {
        for enabled in [false, true] {
            let (store, dir) = default_config_store(enabled).await;
            let store = Arc::new(store);
            let health = stub_health(store.clone(), &dir);
            assert_eq!(
                recorder_issue(&health).await.is_some(),
                enabled,
                "fixture: the first read's answer",
            );

            for mut camera in store.list_cameras().await.expect("list cameras") {
                camera.ingest.enabled = !enabled;
                store.upsert_camera(&camera).await.expect("flip the camera");
            }
            assert_eq!(
                recorder_issue(&health).await.is_some(),
                !enabled,
                "the next good read must decide the answer (enabled: {})",
                !enabled,
            );
        }
    }

    /// The recorder issue counts the cameras the reconciler runs. A camera
    /// row this build cannot read does not run, so it is left out of the
    /// count rather than failing the read: the stub behind the other,
    /// enabled camera is reported as recording nothing, not as a camera list
    /// that could not be read.
    #[tokio::test]
    async fn a_camera_row_this_build_cannot_read_leaves_the_rest_counted() {
        let (store, dir) = default_config_store(true).await;
        let mut second = store.list_cameras().await.expect("list cameras")[0].clone();
        second.id += 1;
        store
            .upsert_camera(&second)
            .await
            .expect("store a second camera");
        store_a_codec_this_build_cannot_read(&store, second.id).await;

        let issue = recorder_issue(&stub_health(Arc::new(store), &dir))
            .await
            .expect("a stub behind the readable enabled camera must be reported");
        assert!(
            issue.detail.contains("running cameras"),
            "the readable camera was counted: {}",
            issue.detail,
        );
    }

    /// A recorder that is not the stub, as a release box runs the
    /// `gstreamer` one. The roll-up reads only its kind.
    struct RealRecorder;

    #[async_trait::async_trait]
    impl nexus_pipeline::ClipRecorder for RealRecorder {
        async fn open(
            &self,
            _args: nexus_pipeline::OpenClip,
        ) -> Result<nexus_pipeline::ClipHandle, nexus_pipeline::RecorderError> {
            Err(nexus_pipeline::RecorderError::Refused)
        }
        async fn close(
            &self,
            _handle: nexus_pipeline::ClipHandle,
            _args: nexus_pipeline::ClipFinal,
        ) -> Result<nexus_pipeline::ClipMeta, nexus_pipeline::RecorderError> {
            Err(nexus_pipeline::RecorderError::Refused)
        }
        fn set_panic(&self, _panic: bool) {}
        fn is_panic(&self) -> bool {
            false
        }
        fn kind(&self) -> &'static str {
            "gstreamer"
        }
    }

    /// Only a stub on a build with a real recorder reads the store, so every
    /// other box answers both surfaces without waiting on the pool: a build
    /// without a real recorder, and a release box running the real one.
    #[tokio::test]
    async fn a_box_that_cannot_raise_the_recorder_issue_does_not_wait_on_the_store() {
        let (store, dir) = default_config_store(true).await;
        let store = Arc::new(store);
        let mut held = Vec::new();
        for _ in 0..store.pool().options().get_max_connections() {
            held.push(
                store
                    .pool()
                    .acquire()
                    .await
                    .expect("hold a pool connection"),
            );
        }
        let stub: Arc<dyn nexus_pipeline::ClipRecorder> = Arc::new(StubClipRecorder::new(
            store.clone(),
            dir.path().join("clips"),
        ));
        let real: Arc<dyn nexus_pipeline::ClipRecorder> = Arc::new(RealRecorder);
        for (real_recorder_available, recorder) in [(false, stub), (true, real)] {
            let kind = recorder.kind();
            let health = EngineHealth::with_real_recorder(
                real_recorder_available,
                recorder,
                store.clone(),
                crate::live_view::LiveViewManager::new(
                    Arc::new(nexus_pipeline::LatestFrameCache::new()),
                    Arc::new(nexus_cloud_client::TunnelOutbox::new()),
                ),
                crate::reconciler::HandleMap::default(),
            );

            let started = std::time::Instant::now();
            assert_eq!(recorder_issue(&health).await, None);
            assert!(
                started.elapsed() < HEALTH_STORE_READ_TIMEOUT,
                "no store read was needed, but the answer took {:?} \
                 (real recorder available: {real_recorder_available}, kind: {kind})",
                started.elapsed(),
            );
        }
        drop(held);
    }

    /// A real recorder behind an enabled camera is the healthy case.
    #[test]
    fn a_gstreamer_recorder_with_enabled_cameras_raises_no_recorder_issue() {
        assert_eq!(recorder_issue_for(true, "gstreamer", Some(1)), None);
    }

    /// A stub with nothing to record loses nothing: the reconciler runs no
    /// disabled camera. A box with no cameras at all, such as the
    /// Playwright harness, is the empty case of the same count.
    #[tokio::test]
    async fn a_stub_with_only_disabled_cameras_raises_no_recorder_issue() {
        let (store, dir) = default_config_store(false).await;
        assert!(
            !store.list_cameras().await.expect("list cameras").is_empty(),
            "fixture: the disabled camera is in the store",
        );
        assert_eq!(
            recorder_issue(&stub_health(Arc::new(store), &dir)).await,
            None
        );
    }

    /// On a list already at the wire cap, the recorder issue must not carry
    /// the heartbeat past it, or the envelope is unserialisable (see
    /// [`HEALTH_ISSUES_MAX`]).
    #[test]
    fn the_recorder_issue_cannot_carry_the_heartbeat_past_the_wire_cap() {
        let detector = (0..HEALTH_ISSUES_MAX)
            .map(|n| nexus_inference::health::DetectorDegradation {
                layer: None,
                kind: format!("cap_{n}"),
                reason: "unavailable".to_string(),
            })
            .collect();
        let health = edge_health_from(
            detector,
            &[],
            None,
            recorder_issue_for(true, "stub", Some(1)),
        );
        let issues = health.issues.expect("issues present when degraded");
        assert!(
            issues.len() <= HEALTH_ISSUES_MAX,
            "{} issues exceed the wire cap of {HEALTH_ISSUES_MAX}",
            issues.len(),
        );
    }
}

#[cfg(test)]
mod storage_watermark_tests {
    use std::time::Duration;

    use async_trait::async_trait;
    use nexus_bus::{topic, BroadcastBus, BusExt};
    use nexus_cloud_client::tunnel::{TunnelError, TunnelHandle};
    use nexus_cloud_protocol::v1::EnvelopeBody;

    use super::*;
    use crate::storage_safety::{StoragePanicEvent, WatermarkLevel};

    /// Captures every envelope handed to `send` into a shared list. Mirrors
    /// the `CapturingTunnel` convention used by `cloud_sighting.rs` /
    /// `outbox.rs` tests. `fail_after` optionally makes the Nth-and-later
    /// send fail with `TunnelError::Disconnected`, simulating the tunnel
    /// going down mid-pump so the reconnect-republish path can be exercised.
    struct CapturingTunnel {
        sent: parking_lot::Mutex<Vec<Envelope>>,
        fail_after: Option<usize>,
    }

    impl CapturingTunnel {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                sent: parking_lot::Mutex::new(Vec::new()),
                fail_after: None,
            })
        }

        fn failing_after(n: usize) -> Arc<Self> {
            Arc::new(Self {
                sent: parking_lot::Mutex::new(Vec::new()),
                fail_after: Some(n),
            })
        }

        fn watermark_payloads(&self) -> Vec<StorageWatermarkPayload> {
            self.sent
                .lock()
                .iter()
                .filter_map(|env| match &env.body {
                    EnvelopeBody::BusEvent(p) => {
                        serde_json::from_value::<StorageWatermarkPayload>(p.payload.clone()).ok()
                    }
                    _ => None,
                })
                .collect()
        }

        /// Every `bus_event` envelope under `topic`, with its inner payload
        /// still typed — so a test can assert on the WIRE topic name, not
        /// just on a shape that happens to deserialize.
        fn bus_events_on(&self, topic: &str) -> Vec<serde_json::Value> {
            self.sent
                .lock()
                .iter()
                .filter_map(|env| match &env.body {
                    EnvelopeBody::BusEvent(p) if p.topic == topic => Some(p.payload.clone()),
                    _ => None,
                })
                .collect()
        }
    }

    #[async_trait]
    impl TunnelHandle for CapturingTunnel {
        async fn send(&self, envelope: Envelope) -> Result<(), TunnelError> {
            let mut sent = self.sent.lock();
            if let Some(n) = self.fail_after {
                if sent.len() >= n {
                    return Err(TunnelError::Disconnected);
                }
            }
            sent.push(envelope);
            Ok(())
        }
    }

    fn handle_with(signal: WatermarkSignal, bus: Arc<dyn Bus>) -> StorageWatermarkHandle {
        StorageWatermarkHandle {
            signal,
            bus,
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
        }
    }

    /// Core stickiness property: connecting (or reconnecting) sends the
    /// CURRENT level immediately, before any bus transition arrives. This
    /// is what makes a dropped transition self-heal on the very next
    /// publish per ADR-075's Tier 2 durability argument.
    #[tokio::test]
    async fn publishes_current_state_immediately_on_entry() {
        let signal = WatermarkSignal::new();
        signal.set(WatermarkLevel::Low);
        signal.set_free_pct(12.5);
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(16));
        let watermark = handle_with(signal, bus);
        let tunnel = CapturingTunnel::failing_after(1);

        // pump_storage_events never returns on its own once the initial
        // send succeeds (it then awaits the bus stream), so race it
        // against a short timeout: by the time the timeout fires the
        // initial republish must already be captured.
        let _ = tokio::time::timeout(
            Duration::from_millis(50),
            pump_storage_events(&*tunnel, &watermark),
        )
        .await;

        let payloads = tunnel.watermark_payloads();
        assert_eq!(payloads.len(), 1, "exactly the initial republish, no more");
        assert_eq!(payloads[0].level, "low");
        assert!((payloads[0].free_pct - 12.5).abs() < 1e-3);
        assert_eq!(payloads[0].low_watermark_pct, 15);
        assert_eq!(payloads[0].panic_watermark_pct, 5);
    }

    /// The regression this whole feature exists to prevent: a transition
    /// that occurs while the tunnel is down (no pump running to observe the
    /// bus) is NOT lost — it is recovered because the NEXT connection's
    /// pump reads the CURRENT signal state on entry, not just future bus
    /// messages (which `BroadcastBus` never replays anyway).
    #[tokio::test]
    async fn reconnect_recovers_a_transition_missed_while_disconnected() {
        let signal = WatermarkSignal::new();
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(16));

        // "Connection 1": starts Ok. Race the pump against a short timeout
        // so we observe the initial republish without hanging forever on
        // the (never-arriving, in this test) bus subscription.
        let watermark1 = handle_with(signal.clone(), bus.clone());
        let tunnel1 = CapturingTunnel::new();
        let _ = tokio::time::timeout(
            Duration::from_millis(50),
            pump_storage_events(&*tunnel1, &watermark1),
        )
        .await;
        assert_eq!(tunnel1.watermark_payloads()[0].level, "ok");

        // Tunnel drops. While it is down, the FSM crosses to Panic — but
        // there is no pump running to see it on `topic::STORAGE_PANIC`,
        // exactly like a real disconnect. Only the shared signal is
        // updated (as `run_storage_safety` does on every tick regardless
        // of tunnel state).
        signal.set(WatermarkLevel::Panic);
        signal.set_free_pct(2.0);

        // "Reconnect": a fresh pump on a fresh connection must publish the
        // CURRENT level (Panic) immediately, recovering the missed
        // transition from the signal alone.
        let watermark2 = handle_with(signal.clone(), bus.clone());
        let tunnel2 = CapturingTunnel::new();
        let _ = tokio::time::timeout(
            Duration::from_millis(50),
            pump_storage_events(&*tunnel2, &watermark2),
        )
        .await;
        let payloads2 = tunnel2.watermark_payloads();
        assert_eq!(payloads2.len(), 1);
        assert_eq!(payloads2[0].level, "panic");
        assert!((payloads2[0].free_pct - 2.0).abs() < 1e-3);
    }

    /// Publishing the same level twice in a row (e.g. two consecutive
    /// reconnects with no real change in between) must be harmless — the
    /// edge never suppresses the republish, and the resulting envelopes
    /// are structurally identical modulo `meta.id`/`meta.ts`, which is what
    /// makes the cloud side's duplicate-tolerant handling ("nothing keyed
    /// off occurrence count") safe.
    #[tokio::test]
    async fn duplicate_republish_of_the_same_level_is_harmless() {
        let signal = WatermarkSignal::new();
        signal.set(WatermarkLevel::Low);
        signal.set_free_pct(11.0);
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(16));

        for _ in 0..2 {
            let watermark = handle_with(signal.clone(), bus.clone());
            let tunnel = CapturingTunnel::new();
            let _ = tokio::time::timeout(
                Duration::from_millis(50),
                pump_storage_events(&*tunnel, &watermark),
            )
            .await;
            let payloads = tunnel.watermark_payloads();
            assert_eq!(payloads.len(), 1);
            assert_eq!(payloads[0].level, "low");
            assert!((payloads[0].free_pct - 11.0).abs() < 1e-3);
        }
    }

    /// A live transition published on `topic::STORAGE_PANIC` while the
    /// pump is connected must be forwarded (not just the initial
    /// republish), proving the second half of `pump_storage_events` — the
    /// bus-forwarding loop — actually works end-to-end.
    #[tokio::test]
    async fn live_transition_on_the_bus_is_forwarded_while_connected() {
        let signal = WatermarkSignal::new();
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(16));
        let watermark = handle_with(signal, bus.clone());
        let tunnel = CapturingTunnel::new();

        let pump = tokio::spawn(async move {
            let _ = tokio::time::timeout(
                Duration::from_millis(200),
                pump_storage_events(&*tunnel, &watermark),
            )
            .await;
            tunnel
        });
        // Give the pump time to send its initial republish and subscribe.
        tokio::time::sleep(Duration::from_millis(20)).await;
        bus.publish(
            topic::STORAGE_PANIC,
            &StoragePanicEvent {
                level: WatermarkLevel::Panic,
                free_pct: 1.0,
                low_pct: 15,
                panic_pct: 5,
                clips_dir: std::path::PathBuf::from("/clips"),
            },
        )
        .await
        .expect("publish storage.panic");

        let tunnel = pump.await.expect("pump task join");
        let payloads = tunnel.watermark_payloads();
        assert_eq!(
            payloads.len(),
            2,
            "initial republish + forwarded transition"
        );
        assert_eq!(payloads[0].level, "ok");
        assert_eq!(payloads[1].level, "panic");
    }

    /// Publish `n` clip closures, the denominator of the eviction ratio.
    async fn publish_clip_closures(bus: &Arc<dyn Bus>, n: u64) {
        for _ in 0..n {
            bus.publish(topic::CLIP_CLOSED, &serde_json::json!({ "clip_id": 1 }))
                .await
                .expect("publish");
        }
    }

    /// Publish `n` evictions on `topic` and wait for the pump to drain them.
    async fn publish_evictions(bus: &Arc<dyn Bus>, topic: &str, n: u64, freed_bytes: u64) {
        for _ in 0..n {
            bus.publish(
                topic,
                &serde_json::json!({
                    "clip_id": 1,
                    "camera_id": 1,
                    "cold_path": "usb/NEXUS_ACME_HQ/cam1/clip.mp4",
                    "freed_bytes": freed_bytes,
                }),
            )
            .await
            .expect("publish");
        }
    }

    /// A full disk at steady state evicts roughly one clip per clip closed,
    /// and that is a healthy retention-limited recorder — at four cameras or
    /// at thirty-two. The volume here is deliberately far above any absolute
    /// floor: if the verdict were a count rather than a ratio, this is the
    /// site that would notify forever.
    #[tokio::test(start_paused = true)]
    async fn steady_state_eviction_is_not_aggressive_at_any_site_size() {
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(256));
        let tunnel = CapturingTunnel::new();
        let mut window = EvictionWindow::new();
        let pump = pump_eviction_events(&*tunnel, &bus, &mut window);
        let drive = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let busy = EVICTION_MIN_SAMPLE * 8;
            publish_clip_closures(&bus, busy).await;
            publish_evictions(&bus, topic::CLIP_HOT_EVICTED, busy, 1).await;
            // The verdict lands on the window ticker, not on the eviction.
            tokio::time::sleep(EVICTION_WINDOW + Duration::from_secs(1)).await;
        };
        tokio::select! {
            () = pump => {}
            () = drive => {}
        }

        assert!(
            tunnel
                .bus_events_on("storage.eviction.aggressive")
                .is_empty(),
            "evicting one clip per clip written is retention working, not failing",
        );
    }

    /// Deleting materially faster than recording IS the condition: evictions
    /// past twice the clips closed in the same window means retention depth is
    /// collapsing rather than holding. It must reach the cloud as a
    /// `bus_event` on the wire topic the gateway allow-lists.
    #[tokio::test(start_paused = true)]
    async fn eviction_outrunning_recording_reports_on_the_wire_topic() {
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(256));
        let tunnel = CapturingTunnel::new();
        let mut window = EvictionWindow::new();
        let pump = pump_eviction_events(&*tunnel, &bus, &mut window);
        let drive = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            // Two clips written, five deleted: past the 2x ratio and above the
            // small-sample floor.
            publish_clip_closures(&bus, 2).await;
            let hot = (EVICTION_MIN_SAMPLE.max(5)) - 1;
            publish_evictions(&bus, topic::CLIP_HOT_EVICTED, hot, 1024).await;
            // The one that tips it over, and the only hard eviction.
            publish_evictions(&bus, topic::CLIP_HARD_EVICTED, 1, 2048).await;
            // The verdict lands on the window ticker, not on the eviction.
            tokio::time::sleep(EVICTION_WINDOW + Duration::from_secs(1)).await;
        };
        tokio::select! {
            () = pump => {}
            () = drive => {}
        }

        let sent = tunnel.bus_events_on("storage.eviction.aggressive");
        assert_eq!(
            sent.len(),
            1,
            "the window resets on report, so sustained pressure sends once per window",
        );
        let ev: StorageEvictionAggressivePayload =
            serde_json::from_value(sent[0].clone()).expect("payload matches the wire schema");
        let hot = (EVICTION_MIN_SAMPLE.max(5)) - 1;
        assert_eq!(ev.evictions, hot + 1);
        assert_eq!(ev.hard_evictions, 1);
        assert_eq!(ev.freed_bytes, hot * 1024 + 2048);
        assert_eq!(ev.window_secs, EVICTION_WINDOW.as_secs());

        // AGENTS.md payload hygiene: the bus payload carries `cold_path`, a
        // local filesystem path that can embed a customer's name. It must
        // not survive the bridge.
        let serialized = serde_json::to_string(&sent[0]).expect("serialize");
        assert!(
            !serialized.contains("cold_path") && !serialized.contains("NEXUS_ACME_HQ"),
            "no filesystem paths on the wire, got {serialized}",
        );
    }

    /// A core under duress is a core whose tunnel flaps, and it is exactly
    /// the core this report exists for. The window (counts, `armed` and the
    /// boundary deadline) therefore has to outlive the connection: rebuilt
    /// per connect, a core reconnecting inside one `EVICTION_WINDOW` would
    /// restart the clock every time and never reach a boundary.
    #[tokio::test(start_paused = true)]
    async fn a_tunnel_flapping_inside_one_window_still_reaches_a_boundary() {
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(256));
        let tunnel = CapturingTunnel::new();
        let mut window = EvictionWindow::new();
        let per_connection = EVICTION_MIN_SAMPLE.max(5);

        // Two connections, each barely over half a window: neither is long
        // enough to close a window of its own.
        for _ in 0..2 {
            let pump = pump_eviction_events(&*tunnel, &bus, &mut window);
            let drive = async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                publish_clip_closures(&bus, 1).await;
                publish_evictions(&bus, topic::CLIP_HOT_EVICTED, per_connection, 512).await;
                tokio::time::sleep(EVICTION_WINDOW / 2 + Duration::from_secs(1)).await;
            };
            tokio::select! {
                () = pump => {}
                () = drive => {}
            }
        }

        let sent = tunnel.bus_events_on("storage.eviction.aggressive");
        assert_eq!(
            sent.len(),
            1,
            "a window that survives the reconnect reports; one rebuilt per \
             connection never would",
        );
        let ev: StorageEvictionAggressivePayload =
            serde_json::from_value(sent[0].clone()).expect("payload matches the wire schema");
        assert_eq!(
            ev.evictions,
            per_connection * 2,
            "the counts span both connections",
        );
    }

    /// One sample's worth of outcomes is reported once each, under the
    /// sink's id — the counters the cloud turns into `sink.delivery.failed`
    /// and `sink.delivery.dead`.
    #[test]
    fn a_window_reports_each_outcome_once_per_sink() {
        let mut window = SinkHealthWindow::default();
        for outcome in [
            nexus_sinks::dispatcher::SinkDeliveryOutcome::FirstFailure,
            nexus_sinks::dispatcher::SinkDeliveryOutcome::FirstFailure,
            nexus_sinks::dispatcher::SinkDeliveryOutcome::Dead,
        ] {
            window.observe(&nexus_sinks::dispatcher::SinkDeliveryOutcomeEvent {
                sink_id: "webhook:primary".to_string(),
                outcome,
            });
        }
        window.observe(&nexus_sinks::dispatcher::SinkDeliveryOutcomeEvent {
            sink_id: "sureview:b".to_string(),
            outcome: nexus_sinks::dispatcher::SinkDeliveryOutcome::Dead,
        });

        let payload = window.drain(0);
        assert_eq!(payload.sinks.len(), 2, "one entry per sink");
        let primary = payload
            .sinks
            .iter()
            .find(|s| s.sink_id == "webhook:primary")
            .expect("the busy sink is reported");
        assert_eq!(primary.first_failures, 2);
        assert_eq!(primary.dead, 1);

        // Draining is what bounds the report: the next window starts empty,
        // so one outage is not re-reported every minute for as long as it
        // lasts.
        assert!(
            window.drain(0).sinks.is_empty(),
            "the window resets on drain"
        );
    }

    /// The edge, not the cloud, decides what "backlogged" means, because
    /// the threshold is the dispatcher's own sweep size.
    #[test]
    fn the_queue_threshold_is_the_dispatcher_batch_size() {
        let payload = SinkHealthWindow::default().drain(0);
        assert_eq!(
            payload.queue_threshold,
            nexus_sinks::dispatcher::BATCH_SIZE as u64,
        );
        assert_eq!(payload.window_secs, SINK_HEALTH_WINDOW.as_secs());
    }

    /// `sink_health_is_quiet` is what stops a healthy core sending a sample
    /// a minute forever — and, paired with the pump's `last_was_quiet`,
    /// what guarantees the ONE sample that resolves a stateful condition
    /// still goes out. A depth exactly at the threshold is under one
    /// sweep's work and must not count as backlogged.
    #[test]
    fn quiet_means_nothing_failed_and_the_queue_is_within_one_sweep() {
        let threshold = SinkHealthWindow::default().drain(0).queue_threshold;
        assert!(sink_health_is_quiet(
            &SinkHealthWindow::default().drain(threshold)
        ));
        assert!(!sink_health_is_quiet(
            &SinkHealthWindow::default().drain(threshold + 1)
        ));

        let mut window = SinkHealthWindow::default();
        window.observe(&nexus_sinks::dispatcher::SinkDeliveryOutcomeEvent {
            sink_id: "webhook:primary".to_string(),
            outcome: nexus_sinks::dispatcher::SinkDeliveryOutcome::Dead,
        });
        assert!(
            !sink_health_is_quiet(&window.drain(0)),
            "a dead-lettering sink is never quiet, however short the queue",
        );
    }

    /// The bridge is only useful if the cloud recognises the topic, and the
    /// payload must carry ids and counts — never the sink's endpoint.
    #[test]
    fn the_sample_rides_its_own_wire_topic_and_carries_ids_only() {
        let mut window = SinkHealthWindow::default();
        window.observe(&nexus_sinks::dispatcher::SinkDeliveryOutcomeEvent {
            sink_id: "webhook:primary".to_string(),
            outcome: nexus_sinks::dispatcher::SinkDeliveryOutcome::Dead,
        });
        let env = sink_delivery_health_envelope(&window.drain(9));
        let EnvelopeBody::BusEvent(body) = &env.body else {
            panic!("expected a bus_event envelope, got {:?}", env.body);
        };
        assert_eq!(body.topic, "sink.delivery.health");
        assert_eq!(body.core_id, None, "scope comes from the cert, not here");
        assert_eq!(body.payload["sinks"][0]["sink_id"], "webhook:primary");

        let serialized = serde_json::to_string(&env).expect("serialize");
        for forbidden in ["last_error", "http", "@"] {
            assert!(
                !serialized.contains(forbidden),
                "{forbidden:?} must not reach the wire, got {serialized}",
            );
        }
    }

    /// The connect-time resync is the whole reason a flapping tunnel does
    /// not strand `sink.outbox.backlogged` open forever, so it has to go out
    /// BEFORE the first window elapses — and it has to say, with
    /// `window_secs = 0`, that its empty `sinks` array is silence rather
    /// than a clean window. A consumer that read that array as "no sink
    /// dead-lettered" would resolve a condition on every reconnect.
    #[tokio::test]
    async fn the_connect_resync_is_gauge_only_and_precedes_the_first_window() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.path().join("n.db").display()),
                ..nexus_config::StoreConfig::default()
            })
            .await
            .expect("open store"),
        );
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(16));
        let tunnel = CapturingTunnel::new();

        // Real clock (the pump reads SQLite), and far short of one window.
        let _ = tokio::time::timeout(
            Duration::from_millis(250),
            pump_sink_delivery_health(&*tunnel, &bus, &store),
        )
        .await;

        let sent = tunnel.bus_events_on("sink.delivery.health");
        assert_eq!(
            sent.len(),
            1,
            "exactly one sample before the first window closes: the resync",
        );
        let sh: SinkDeliveryHealthPayload =
            serde_json::from_value(sent[0].clone()).expect("payload matches the wire schema");
        assert_eq!(
            sh.window_secs, 0,
            "a zero window is how the resync says its counters observed nothing",
        );
        assert!(
            sh.sinks.is_empty(),
            "the resync carries the gauge only, got {:?}",
            sh.sinks,
        );
        assert!(sh.queue_threshold > 0, "the threshold must stay meaningful");
    }

    /// The registry's counters only ever climb, so the wire has to carry a
    /// per-window delta: a cumulative total can never be seen to fall back
    /// under the threshold, which would strand the stateful condition the
    /// cloud opens from it.
    #[test]
    fn a_census_reports_the_windows_drops_not_the_running_total() {
        let registry = nexus_pipeline::DecodeHealthRegistry::new();
        let mut window = DecodeHealthWindow::default();

        for _ in 0..3 {
            registry.observe_decoder_input_drop(7);
        }
        let first = window.census(&registry);
        assert_eq!(drops_for(&first, 7), 3, "first window sees all three");

        // Two more drops on a cumulative total of five.
        for _ in 0..2 {
            registry.observe_decoder_input_drop(7);
        }
        let second = window.census(&registry);
        assert_eq!(drops_for(&second, 7), 2, "second window sees only its own");

        // A window with no new drops is what resolves the condition.
        let third = window.census(&registry);
        assert_eq!(drops_for(&third, 7), 0, "a clean window reports zero");
        assert!(decode_health_is_quiet(&third));
    }

    /// A camera restarted mid-window must report the drops it took SINCE the
    /// restart, not zero.
    ///
    /// `DecodeHealthRegistry::clear` removes the entry (the reconciler calls
    /// it on every camera teardown), so the next spawn counts up from zero
    /// while this window still holds the pre-restart baseline. Subtracting
    /// that baseline saturates to zero, and a zero census is exactly what
    /// resolves `camera.stream.degraded` — so a camera restarted *because it
    /// is failing* would report clean on the very window that proves it is
    /// not.
    #[test]
    fn a_census_after_a_camera_restart_reports_the_new_totals_drops() {
        let registry = nexus_pipeline::DecodeHealthRegistry::new();
        let mut window = DecodeHealthWindow::default();

        for _ in 0..500 {
            registry.observe_decoder_input_drop(7);
        }
        let first = window.census(&registry);
        assert_eq!(drops_for(&first, 7), 500, "baseline window sees all 500");

        // The reconciler tears the camera down and respawns it; the counter
        // restarts at zero while `window.previous` still holds 500.
        registry.clear(7);
        registry.begin_session(7);
        for _ in 0..30 {
            registry.observe_decoder_input_drop(7);
        }

        let second = window.census(&registry);
        assert_eq!(
            drops_for(&second, 7),
            30,
            "the post-restart total IS the window's delta",
        );
        assert!(
            !decode_health_is_quiet(&second),
            "a camera still dropping after a restart is not healthy",
        );

        // And the new baseline is the post-restart total, not the old one:
        // the next clean window must still resolve.
        let third = window.census(&registry);
        assert_eq!(drops_for(&third, 7), 0, "a clean window still reports zero");
        assert!(decode_health_is_quiet(&third));
    }

    /// The census sent on reconnect is a real measurement of the gap, not an
    /// empty one: the baseline is owned by the supervisor and survives the
    /// connection. Rebuilt per connection it would report all-zero and
    /// resolve every degraded camera on the strength of a window nobody
    /// measured.
    #[tokio::test]
    async fn a_reconnect_census_reports_the_drops_taken_while_disconnected() {
        let registry = Arc::new(nexus_pipeline::DecodeHealthRegistry::new());
        let tunnel = CapturingTunnel::new();
        let mut window = DecodeHealthWindow::default();

        registry.observe_decoder_output(5);
        // First connection: establishes the baseline and disconnects.
        let _ = tokio::time::timeout(
            Duration::from_millis(100),
            pump_camera_decode_health(&*tunnel, &registry, &mut window),
        )
        .await;

        // Four access units lost while the tunnel was down.
        for _ in 0..4 {
            registry.observe_decoder_input_drop(5);
        }
        let _ = tokio::time::timeout(
            Duration::from_millis(100),
            pump_camera_decode_health(&*tunnel, &registry, &mut window),
        )
        .await;

        let sent = tunnel.bus_events_on("camera.decode.health");
        assert_eq!(sent.len(), 2, "one census per connection");
        let first: CameraDecodeHealthPayload =
            serde_json::from_value(sent[0].clone()).expect("payload matches the wire schema");
        let second: CameraDecodeHealthPayload =
            serde_json::from_value(sent[1].clone()).expect("payload matches the wire schema");
        assert_eq!(drops_for(&first, 5), 0, "nothing lost before the baseline");
        assert_eq!(
            drops_for(&second, 5),
            4,
            "the reconnect census covers the disconnect gap",
        );
    }

    /// The census is what makes the cloud's resolve total, so it must name
    /// every camera the registry knows — including the healthy ones, whose
    /// absence the cloud would otherwise be unable to tell apart from a
    /// camera that stopped being decoded.
    #[test]
    fn a_census_names_healthy_cameras_too() {
        let registry = nexus_pipeline::DecodeHealthRegistry::new();
        registry.observe_decoder_output(1);
        registry.observe_decoder_output(2);
        registry.observe_decoder_input_drop(2);

        let census = DecodeHealthWindow::default().census(&registry);
        assert_eq!(census.cameras.len(), 2, "both cameras are in the census");
        assert_eq!(drops_for(&census, 1), 0, "the healthy camera rides at zero");
        assert_eq!(drops_for(&census, 2), 1);
        assert!(
            !decode_health_is_quiet(&census),
            "one losing camera makes the whole census worth sending",
        );
    }

    /// The threshold is the edge's call and is deliberately zero — it is the
    /// same rule `decode_verdict` already applies, not an invented number.
    #[test]
    fn any_lost_access_unit_clears_the_threshold() {
        let registry = nexus_pipeline::DecodeHealthRegistry::new();
        registry.observe_decoder_output(4);
        let clean = DecodeHealthWindow::default().census(&registry);
        assert_eq!(clean.drop_threshold, 0);
        assert_eq!(clean.window_secs, DECODE_HEALTH_WINDOW.as_secs());
        assert!(decode_health_is_quiet(&clean));

        registry.observe_decoder_input_drop(4);
        assert!(
            !decode_health_is_quiet(&DecodeHealthWindow::default().census(&registry)),
            "a single dropped access unit is already damage",
        );
    }

    /// The bridge is only useful if the cloud recognises the topic. The
    /// hygiene half is asserted on an envelope built from a REAL registry
    /// census rather than a hand-written payload: a test that constructs
    /// the thing it inspects cannot catch a publisher that starts copying
    /// a URL or an error string into it.
    #[test]
    fn the_census_rides_its_own_wire_topic_and_carries_counts_only() {
        let registry = nexus_pipeline::DecodeHealthRegistry::new();
        registry.observe_decoder_geometry(3, 1920, 1080);
        registry.observe_decoder_input_drop(3);

        let census = DecodeHealthWindow::default().census(&registry);
        let env = camera_decode_health_envelope(&census);
        let EnvelopeBody::BusEvent(body) = &env.body else {
            panic!("expected a bus_event envelope, got {:?}", env.body);
        };
        assert_eq!(body.topic, "camera.decode.health");
        assert_eq!(body.core_id, None, "scope comes from the cert, not here");
        assert_eq!(body.payload["cameras"][0]["edge_camera_id"], 3);
        assert_eq!(body.payload["cameras"][0]["input_drops"], 1);

        let keys: Vec<&str> = body.payload["cameras"][0]
            .as_object()
            .expect("a camera entry is an object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            ["edge_camera_id", "input_drops"],
            "a camera entry carries an id and a count, nothing else",
        );
    }

    fn drops_for(payload: &CameraDecodeHealthPayload, edge_camera_id: u64) -> u64 {
        payload
            .cameras
            .iter()
            .find(|c| c.edge_camera_id == edge_camera_id)
            .unwrap_or_else(|| panic!("camera {edge_camera_id} missing from the census"))
            .input_drops
    }
}

/// BUG-133 — a half-open tunnel accepts heartbeats forever, so "the send
/// succeeded" cannot stand in for "the cloud is still there".
#[cfg(test)]
mod heartbeat_ack_tests {
    use chrono::Utc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use nexus_cloud_client::tunnel::{TunnelError, TunnelHandle};
    use nexus_cloud_client::TunnelOutbox;
    use nexus_config::StoreConfig;
    use nexus_pipeline::{FrameStatsRegistry, LatestFrameCache};

    use super::*;
    use crate::cloud_liveness::TunnelLiveness;
    use crate::live_view::LiveViewManager;

    /// Accepts every frame and never fails — what the engine sees when the
    /// peer is gone but the kernel still holds the socket open. The box
    /// that prompted BUG-133 sat here for 29 minutes with 29 KB queued.
    #[derive(Default)]
    struct HalfOpenTunnel {
        sent: AtomicUsize,
    }

    #[async_trait]
    impl TunnelHandle for HalfOpenTunnel {
        async fn send(&self, _envelope: Envelope) -> Result<(), TunnelError> {
            self.sent.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    async fn test_store() -> (Arc<Store>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("nexus.db");
        let store = Store::open(&StoreConfig {
            url: format!("sqlite://{}?mode=rwc", db_path.display()),
            ..StoreConfig::default()
        })
        .await
        .expect("open store");
        (Arc::new(store), dir)
    }

    fn no_plate_key() -> crate::plate_key::PlateKeyStore {
        crate::plate_key::PlateKeyStore::load(std::path::Path::new("/nonexistent-state-dir"))
    }

    fn no_plate_lists() -> Arc<crate::plate_list_store::PlateListStore> {
        Arc::new(crate::plate_list_store::PlateListStore::new(
            std::path::Path::new("/nonexistent-state-dir"),
        ))
    }

    fn no_plate_uplink() -> crate::plate_uplink::PlateUplink {
        crate::plate_uplink::PlateUplink::default()
    }

    fn live_view_manager() -> Arc<LiveViewManager> {
        LiveViewManager::new(
            Arc::new(LatestFrameCache::new()),
            Arc::new(TunnelOutbox::new()),
        )
    }

    /// Keeps the first envelope, then reports the socket gone, which makes
    /// `pump_heartbeats` return after exactly one heartbeat.
    #[derive(Default)]
    struct FirstEnvelopeTunnel {
        sent: parking_lot::Mutex<Vec<Envelope>>,
    }

    #[async_trait]
    impl TunnelHandle for FirstEnvelopeTunnel {
        async fn send(&self, envelope: Envelope) -> Result<(), TunnelError> {
            self.sent.lock().push(envelope);
            Err(TunnelError::Disconnected)
        }
    }

    /// The `caps` of the first heartbeat `pump_heartbeats` sends over
    /// `webrtc` from a core configured for `hd_transport`.
    async fn first_heartbeat_caps(
        webrtc: &crate::webrtc_bridge::WebRtcBridge,
        hd_transport: nexus_types::HdTransport,
    ) -> Vec<String> {
        let (store, dir) = test_store().await;
        store
            .write_runtime_setting(
                crate::admin_runtime::KEY_HD_TRANSPORT,
                Some(&hd_transport.to_string()),
            )
            .await
            .expect("configure the HD transport");
        let health = EngineHealth::with_real_recorder(
            false,
            Arc::new(nexus_pipeline::StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store.clone(),
            live_view_manager(),
            crate::reconciler::HandleMap::default(),
        );
        let tunnel = FirstEnvelopeTunnel::default();
        pump_heartbeats(
            &tunnel,
            "core-1",
            store,
            &TunnelLiveness::new(),
            &FrameStatsRegistry::new(),
            &health,
            webrtc,
            &TunnelOutbox::new(),
            &no_plate_key(),
            &no_plate_lists(),
        )
        .await;
        let sent = tunnel.sent.lock();
        match &sent[0].body {
            EnvelopeBody::Heartbeat(h) => h.caps.clone().expect("the heartbeat carries caps"),
            other => panic!("expected a heartbeat, got {other:?}"),
        }
    }

    /// BUG-339: `uptime_s` is time since the engine process started, not since
    /// this tunnel session's handshake. The cloud reads any decrease as a
    /// restart, so a per-session clock raises "Core restarted unexpectedly" on
    /// every reconnect. A session that has just begun in a process that is
    /// already over six seconds old must not report 0.
    #[tokio::test]
    async fn heartbeat_uptime_is_process_uptime_not_session_uptime() {
        mark_engine_start();
        tokio::time::sleep(Duration::from_secs(6)).await;
        let (store, dir) = test_store().await;
        let health = EngineHealth::with_real_recorder(
            false,
            Arc::new(nexus_pipeline::StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store.clone(),
            live_view_manager(),
            crate::reconciler::HandleMap::default(),
        );
        let tunnel = FirstEnvelopeTunnel::default();
        pump_heartbeats(
            &tunnel,
            "core-1",
            store,
            &TunnelLiveness::new(),
            &FrameStatsRegistry::new(),
            &health,
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            &TunnelOutbox::new(),
            &no_plate_key(),
            &no_plate_lists(),
        )
        .await;
        let sent = tunnel.sent.lock();
        match &sent[0].body {
            EnvelopeBody::Heartbeat(h) => assert!(h.uptime_s >= 6, "uptime_s = {}", h.uptime_s),
            other => panic!("expected a heartbeat, got {other:?}"),
        }
    }

    /// BUG-340: the heartbeat reported `capability_profile: None`, so the
    /// console showed "profile: unknown" for every core.
    #[tokio::test]
    async fn heartbeat_carries_the_probed_capability_profile() {
        set_capability_profile("hailo".into());
        let (store, dir) = test_store().await;
        let health = EngineHealth::with_real_recorder(
            false,
            Arc::new(nexus_pipeline::StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store.clone(),
            live_view_manager(),
            crate::reconciler::HandleMap::default(),
        );
        let tunnel = FirstEnvelopeTunnel::default();
        pump_heartbeats(
            &tunnel,
            "core-1",
            store,
            &TunnelLiveness::new(),
            &FrameStatsRegistry::new(),
            &health,
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            &TunnelOutbox::new(),
            &no_plate_key(),
            &no_plate_lists(),
        )
        .await;
        let sent = tunnel.sent.lock();
        match &sent[0].body {
            EnvelopeBody::Heartbeat(h) => {
                assert_eq!(h.capability_profile.as_deref(), Some("hailo"));
            }
            other => panic!("expected a heartbeat, got {other:?}"),
        }
    }

    /// The first heartbeat's `caps` and talk-down issues, for a store holding
    /// `speakers` (name, hw_volume) whose health map marks `offline` offline.
    async fn heartbeat_with_speakers(
        speakers: &[(&str, bool)],
        offline: &[usize],
    ) -> (Vec<String>, Vec<EdgeDegradation>) {
        let (store, dir) = test_store().await;
        let mut ids = Vec::new();
        for (name, hw) in speakers {
            let mut sp: nexus_config::SpeakerConfig =
                serde_json::from_value(serde_json::json!({ "name": name, "host": "192.0.2.10" }))
                    .unwrap();
            let mut tx = store.begin_tx().await.unwrap();
            store.create_speaker_tx(&mut tx, &mut sp).await.unwrap();
            Store::commit_tx(tx).await.unwrap();
            let mut out = store.speaker_output(sp.id).await.unwrap();
            out.hw_volume = *hw;
            let mut tx = store.begin_tx().await.unwrap();
            store
                .set_speaker_output_tx(&mut tx, sp.id, &out)
                .await
                .unwrap();
            Store::commit_tx(tx).await.unwrap();
            ids.push(sp.id);
        }
        let health = EngineHealth::with_real_recorder(
            false,
            Arc::new(nexus_pipeline::StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store.clone(),
            live_view_manager(),
            crate::reconciler::HandleMap::default(),
        );
        for &i in offline {
            health.speaker_health().mark_offline_for_test(ids[i]);
        }
        let tunnel = FirstEnvelopeTunnel::default();
        pump_heartbeats(
            &tunnel,
            "core-1",
            store,
            &TunnelLiveness::new(),
            &FrameStatsRegistry::new(),
            &health,
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            &TunnelOutbox::new(),
            &no_plate_key(),
            &no_plate_lists(),
        )
        .await;
        let sent = tunnel.sent.lock();
        match &sent[0].body {
            EnvelopeBody::Heartbeat(h) => (
                h.caps.clone().expect("caps"),
                h.health
                    .as_ref()
                    .and_then(|h| h.issues.clone())
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|i| i.component == "talkdown")
                    .collect(),
            ),
            other => panic!("expected a heartbeat, got {other:?}"),
        }
    }

    /// ADR-095: a failed library item and a rule whose last attempt failed
    /// for a reason an admin must fix each surface as one `talkdown` issue.
    #[tokio::test]
    async fn failed_talkdown_audio_and_failing_rules_are_heartbeat_issues() {
        let (store, dir) = test_store().await;
        let health = EngineHealth::with_real_recorder(
            false,
            Arc::new(nexus_pipeline::StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store.clone(),
            live_view_manager(),
            crate::reconciler::HandleMap::default(),
        );
        let talkdown = |h: EdgeHealth| -> Vec<EdgeDegradation> {
            h.issues
                .unwrap_or_default()
                .into_iter()
                .filter(|i| i.component == "talkdown")
                .collect()
        };
        assert!(talkdown(health.rollup().await).is_empty());
        store
            .upsert_talkdown_pending(&nexus_store::NewAudio {
                uid: "u-dock".into(),
                name: "Dock warning".into(),
                description: None,
                kind: nexus_store::AudioKind::Clip,
                tts_text: None,
                tts_voice: None,
                version_token: None,
            })
            .await
            .unwrap();
        store
            .set_talkdown_failed("u-dock", "download failed")
            .await
            .unwrap();
        let activity = health.talkdown_activity();
        activity.failed_for_test("r-yard", "audio_missing");
        activity.failed_for_test("r-busy", "busy");
        let issues = talkdown(health.rollup().await);
        let codes: Vec<_> = issues.iter().map(|i| i.code.as_str()).collect();
        assert_eq!(codes, ["talkdown_rule_failing", "talkdown_audio_failed"]);
        assert!(
            issues[0].detail.contains("r-yard (audio_missing)"),
            "{}",
            issues[0].detail
        );
        assert!(
            !issues[0].detail.contains("r-busy"),
            "a busy speaker is not a fault"
        );
        assert!(
            issues[1].detail.contains("Dock warning"),
            "{}",
            issues[1].detail
        );
    }

    /// ADR-095: the ack's allowance is stored and survives a restart; an ack
    /// without it changes nothing.
    #[tokio::test]
    async fn the_heartbeat_ack_allowance_is_stored_kept_when_omitted_and_survives_a_restart() {
        let ack = |allowed| nexus_cloud_protocol::v1::HeartbeatAckPayload {
            talkdown_auto_allowed: allowed,
            ..serde_json::from_value(serde_json::json!({ "server_ts": "2026-11-07T00:00:00Z" }))
                .unwrap()
        };
        let (store, dir) = test_store().await;
        let allowed = |s: Arc<Store>| async move { s.talkdown_core().await.unwrap().cloud_allowed };
        assert!(
            !allowed(store.clone()).await,
            "never heard true: disallowed"
        );
        record_talkdown_allowance(&store, &ack(Some(true))).await;
        assert!(allowed(store.clone()).await);
        record_talkdown_allowance(&store, &ack(None)).await;
        assert!(allowed(store.clone()).await, "omitted keeps the last value");
        record_talkdown_allowance(&store, &ack(Some(false))).await;
        drop(store);
        let reopened = Arc::new(
            Store::open(&StoreConfig {
                url: format!(
                    "sqlite://{}?mode=rwc",
                    dir.path().join("nexus.db").display()
                ),
                ..StoreConfig::default()
            })
            .await
            .unwrap(),
        );
        assert!(!allowed(reopened).await, "false survives a restart");
    }

    /// `talkdown_hw_volume` only once a speaker has `hw_volume = 1`.
    #[tokio::test]
    async fn the_heartbeat_advertises_hw_volume_only_once_a_speaker_has_it() {
        let (caps, _) = heartbeat_with_speakers(&[], &[]).await;
        assert!(
            !caps.contains(&"talkdown_hw_volume".to_string()),
            "{caps:?}"
        );
        let (caps, _) = heartbeat_with_speakers(&[("a", false), ("b", false)], &[]).await;
        assert!(
            !caps.contains(&"talkdown_hw_volume".to_string()),
            "{caps:?}"
        );
        let (caps, _) = heartbeat_with_speakers(&[("a", false), ("b", true)], &[]).await;
        assert!(caps.contains(&"talkdown_hw_volume".to_string()), "{caps:?}");
    }

    /// One `talkdown/speaker_offline` issue names every offline speaker, and
    /// there is none while they all answer.
    #[tokio::test]
    async fn the_heartbeat_carries_one_speaker_offline_issue_naming_every_offline_speaker() {
        let (_, issues) =
            heartbeat_with_speakers(&[("lobby", false), ("dock", false), ("yard", false)], &[])
                .await;
        assert!(issues.is_empty(), "{issues:?}");
        let (_, issues) = heartbeat_with_speakers(
            &[("lobby", false), ("dock", false), ("yard", false)],
            &[0, 2],
        )
        .await;
        assert_eq!(issues.len(), 1, "{issues:?}");
        assert_eq!(issues[0].code, "speaker_offline");
        let detail = &issues[0].detail;
        assert!(
            detail.contains("lobby") && detail.contains("yard"),
            "{detail}"
        );
        assert!(!detail.contains("dock"), "{detail}");
    }

    /// BUG-225: a stub recorder's WebRTC bridge is disabled, as is every
    /// bridge on a build without `gstreamer-webrtc`, and a disabled bridge
    /// drops every HD start. The heartbeat must not offer HD from it.
    #[tokio::test]
    async fn a_bridge_that_cannot_publish_puts_no_hd_transport_on_the_heartbeat() {
        let bridge = crate::webrtc_bridge::WebRtcBridge::disabled();
        for t in nexus_types::HdTransport::all() {
            assert_eq!(
                first_heartbeat_caps(&bridge, t).await,
                [
                    "live_view",
                    "actor_perm_v1",
                    "talkdown_stored",
                    "talkdown_rules",
                    "camera_config_snapshot_v1",
                    "recording_activity_v1",
                    "recording_policy_write_v1",
                    "parking_policy_v2",
                    "rule_local_time_v1",
                    "rule_alert_scope_v1",
                    "rule_zone_report_v1",
                    "detector_size_v1",
                    "delivery_override_v1"
                ],
                "{t}"
            );
        }
    }

    /// The bridge a gstreamer recorder builds publishes, so its heartbeat
    /// offers the configured transport (`sfu` until the store says otherwise).
    #[cfg(feature = "gstreamer-webrtc")]
    #[tokio::test]
    async fn a_bridge_that_can_publish_puts_its_hd_transport_on_the_heartbeat() {
        let bridge = crate::webrtc_bridge::WebRtcBridge::new(Arc::new(parking_lot::RwLock::new(
            std::collections::HashMap::new(),
        )));
        assert_eq!(
            first_heartbeat_caps(&bridge, nexus_types::HdTransport::Sfu).await,
            [
                "live_view",
                "actor_perm_v1",
                "talkdown_stored",
                "talkdown_rules",
                "camera_config_snapshot_v1",
                "recording_activity_v1",
                "recording_policy_write_v1",
                "parking_policy_v2",
                "rule_local_time_v1",
                "rule_alert_scope_v1",
                "rule_zone_report_v1",
                "detector_size_v1",
                "delivery_override_v1",
                "hd_sfu"
            ]
        );
    }

    /// MoQ publishes through `moqsink`, which no installer ships. A core
    /// without it refuses every MoQ start with `PluginMissing`, so it must not
    /// advertise `hd_moq`; one that has it does.
    #[cfg(feature = "gstreamer-webrtc")]
    #[tokio::test]
    async fn a_core_advertises_moq_only_when_moqsink_is_installed() {
        let bridge = crate::webrtc_bridge::WebRtcBridge::new(Arc::new(parking_lot::RwLock::new(
            std::collections::HashMap::new(),
        )));
        let expected: &[&str] = if nexus_pipeline::MoqSession::plugin_available() {
            &[
                "live_view",
                "actor_perm_v1",
                "talkdown_stored",
                "talkdown_rules",
                "camera_config_snapshot_v1",
                "recording_activity_v1",
                "recording_policy_write_v1",
                "parking_policy_v2",
                "rule_local_time_v1",
                "rule_alert_scope_v1",
                "rule_zone_report_v1",
                "detector_size_v1",
                "delivery_override_v1",
                "hd_moq",
            ]
        } else {
            &[
                "live_view",
                "actor_perm_v1",
                "talkdown_stored",
                "talkdown_rules",
                "camera_config_snapshot_v1",
                "recording_activity_v1",
                "recording_policy_write_v1",
                "parking_policy_v2",
                "rule_local_time_v1",
                "rule_alert_scope_v1",
                "rule_zone_report_v1",
                "detector_size_v1",
                "delivery_override_v1",
            ]
        };
        assert_eq!(
            first_heartbeat_caps(&bridge, nexus_types::HdTransport::Moq).await,
            expected
        );
    }

    /// The go-dark watchdog reflips an appliance to its previous release
    /// on this signal. Enqueueing a heartbeat onto a local channel proves
    /// the channel had room, not that the cloud is reachable — a half-open
    /// socket accepts every one of them.
    ///
    /// Real clock, not a paused one: the pump reads SQLite every tick and
    /// a virtual clock races sqlx's own acquire timeout. One heartbeat is
    /// enough, and `tokio::interval` fires its first tick immediately.
    #[tokio::test]
    async fn sending_a_heartbeat_is_not_proof_the_cloud_received_it() {
        let (store, dir) = test_store().await;
        let health = EngineHealth::with_real_recorder(
            false,
            Arc::new(nexus_pipeline::StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store.clone(),
            live_view_manager(),
            crate::reconciler::HandleMap::default(),
        );
        let frame_stats = FrameStatsRegistry::new();
        let liveness = TunnelLiveness::new();
        let tunnel = HalfOpenTunnel::default();
        let webrtc = crate::webrtc_bridge::WebRtcBridge::disabled();

        let outbox = TunnelOutbox::new();
        let plate_key = no_plate_key();
        let plate_lists = no_plate_lists();
        let pump = pump_heartbeats(
            &tunnel,
            "core-1",
            store,
            &liveness,
            &frame_stats,
            &health,
            &webrtc,
            &outbox,
            &plate_key,
            &plate_lists,
        );
        tokio::pin!(pump);
        // Poll for the condition rather than paying a fixed wait: the pump
        // never returns on its own, which is the point.
        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    () = &mut pump => return,
                    () = tokio::time::sleep(Duration::from_millis(10)) => {
                        if tunnel.sent.load(Ordering::Relaxed) > 0 {
                            return;
                        }
                    }
                }
            }
        })
        .await;

        assert!(observed.is_ok(), "fixture never sent a heartbeat");
        assert!(tunnel.sent.load(Ordering::Relaxed) > 0);
        assert!(
            !liveness.heartbeat_since_boot(),
            "no heartbeat was ever acknowledged, so nothing proved this \
             binary can reach the cloud",
        );
    }

    /// Keeps every envelope handed to `send`.
    #[derive(Default)]
    struct CapturingTunnel {
        sent: parking_lot::Mutex<Vec<Envelope>>,
    }

    #[async_trait]
    impl TunnelHandle for CapturingTunnel {
        async fn send(&self, envelope: Envelope) -> Result<(), TunnelError> {
            self.sent.lock().push(envelope);
            Ok(())
        }
    }

    /// The heartbeat carries the roll-up it shares with `GET /api/v1/health`,
    /// not a list of its own: a stub behind an enabled camera is on it, and a
    /// stub behind only a disabled camera is not. Fails if the pump drops the
    /// roll-up or computes any part of it apart. A subscribed camera has
    /// stalled, so the roll-up carries more than the recorder issue, and the
    /// camera list stops reading after one good read, which the roll-up
    /// answers from and a read of the pump's own would not. Compares all but
    /// the detector's issues, whose registry is process-global (BUG-159).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_heartbeat_carries_the_shared_roll_up() {
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cfg = nexus_config::Config::load(repo_root.join(crate::DEFAULT_CONFIG))
            .expect("load the engine's default config");
        let live_view = live_view_manager();
        live_view.on_subscribe(&nexus_cloud_protocol::v1::LbrSubscribePayload {
            camera_id: 7,
            tile_w: Some(320),
            tile_h: Some(180),
            fps_tier: Some("grid".to_string()),
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while live_view.stalled_cameras() != vec![7] {
            assert!(
                std::time::Instant::now() < deadline,
                "fixture: the subscribed camera never stalled"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for enabled in [true, false] {
            let (store, dir) = test_store().await;
            let mut camera = cfg.cameras[0].clone();
            camera.ingest.enabled = enabled;
            store
                .upsert_camera(&camera)
                .await
                .expect("store the camera");
            let health = EngineHealth::with_real_recorder(
                true,
                Arc::new(nexus_pipeline::StubClipRecorder::new(
                    store.clone(),
                    dir.path().join("clips"),
                )),
                store.clone(),
                live_view.clone(),
                crate::reconciler::HandleMap::default(),
            );
            assert_eq!(
                recorder_issue(&health).await.is_some(),
                enabled,
                "fixture: the good read's answer",
            );
            super::health_tests::make_the_camera_list_unreadable(&store).await;
            let frame_stats = FrameStatsRegistry::new();
            let liveness = TunnelLiveness::new();
            let tunnel = CapturingTunnel::default();
            let webrtc = crate::webrtc_bridge::WebRtcBridge::disabled();

            let outbox = TunnelOutbox::new();
            let plate_key = no_plate_key();
            let plate_lists = no_plate_lists();
            let pump = pump_heartbeats(
                &tunnel,
                "core-1",
                store,
                &liveness,
                &frame_stats,
                &health,
                &webrtc,
                &outbox,
                &plate_key,
                &plate_lists,
            );
            tokio::pin!(pump);
            let sent = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        () = &mut pump => return,
                        () = tokio::time::sleep(Duration::from_millis(10)) => {
                            if !tunnel.sent.lock().is_empty() {
                                return;
                            }
                        }
                    }
                }
            })
            .await;
            assert!(sent.is_ok(), "fixture never sent a heartbeat");

            let EnvelopeBody::Heartbeat(beat) = tunnel.sent.lock()[0].body.clone() else {
                panic!("the pump's first envelope is a heartbeat");
            };
            let without_detector = |h: &EdgeHealth| -> Vec<EdgeDegradation> {
                h.issues
                    .iter()
                    .flatten()
                    .filter(|i| i.component != "detector")
                    .cloned()
                    .collect()
            };
            let carried = without_detector(beat.health.as_ref().expect("health on the heartbeat"));
            assert_eq!(carried, without_detector(&health.rollup().await));
            assert_eq!(
                carried.iter().any(|i| i.code == "recorder_stub"),
                enabled,
                "a stub behind an enabled camera, and only then: {carried:?}",
            );
            assert!(
                carried.iter().any(|i| i.code == "camera_source_stalled"),
                "the stalled camera is on the heartbeat: {carried:?}",
            );
        }
    }

    /// The other half of the same invariant, and the line everything now
    /// depends on: the OTA success gate and the go-dark watchdog both read
    /// this signal, and after this change the *only* thing that sets it is
    /// an inbound `heartbeat_ack`. Without this test that call site could
    /// be deleted and the suite would stay green — more emphatically, in
    /// fact, since the sibling test asserts the signal stays unset.
    #[tokio::test]
    async fn an_inbound_heartbeat_ack_is_what_records_cloud_liveness() {
        use nexus_cloud_protocol::v1::HeartbeatAckPayload;

        let (store, _dir) = test_store().await;
        let live_view = live_view_manager();
        let outbox = Arc::new(TunnelOutbox::new());
        let liveness = TunnelLiveness::new();
        // The supervisor marks this on connect; the round trip is the part
        // under test.
        liveness.mark_authenticated();
        let tunnel = HalfOpenTunnel::default();

        let (tx, rx) = mpsc::channel::<Envelope>(4);
        tx.send(Envelope {
            meta: EnvelopeMeta {
                id: uuid::Uuid::now_v7().to_string(),
                in_reply_to: None,
                seq: None,
                trace: None,
                ts: chrono::Utc::now().to_rfc3339(),
                v: 1,
            },
            body: EnvelopeBody::HeartbeatAck(HeartbeatAckPayload {
                cert_rotate: None,
                cloud_capabilities: None,
                server_ts: chrono::Utc::now().to_rfc3339(),
                talkdown_auto_allowed: None,
            }),
        })
        .await
        .expect("queue the ack");
        // Closing the sender lets the pump drain and return.
        drop(tx);

        assert!(
            !liveness.heartbeat_since_boot(),
            "nothing has been acknowledged yet",
        );

        let webrtc = crate::webrtc_bridge::WebRtcBridge::disabled();
        let remote_shell = Arc::new(crate::remote_shell::RemoteShellManager::new(
            Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            nexus_cloud_client::tunnel::TunnelClient::new(
                "wss://cloud.invalid/v1/tunnel",
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            None,
            Arc::clone(&outbox),
        ));
        let entitlements = Arc::new(nexus_cloud_client::entitlements::EntitlementCache::new());
        let pending_acks = Arc::new(crate::cloud_alert_sink::PendingAckRegistry::new());

        pump_rpc_dispatch(
            &tunnel,
            Some(rx),
            None,
            "core-1",
            &outbox,
            &entitlements,
            &pending_acks,
            &store,
            &live_view,
            &webrtc,
            &remote_shell,
            &liveness,
            &no_plate_key(),
            &no_plate_lists(),
            &no_plate_uplink(),
        )
        .await;

        assert!(
            liveness.heartbeat_since_boot(),
            "an acknowledged heartbeat is the only proof the cloud is on the \
             other end of this socket",
        );
    }

    /// BUG-315 — the roster publisher re-sends until the cloud acks, so
    /// both statuses must reach the outbox: `permanent_failure` means "stop
    /// retrying this revision". A late ack for an older one never lowers it.
    #[tokio::test]
    async fn a_camera_roster_ack_advances_the_roster_high_water_mark() {
        use nexus_cloud_protocol::v1::CameraRosterAckPayload;

        let (store, _dir) = test_store().await;
        let outbox = Arc::new(TunnelOutbox::new());
        let remote_shell = Arc::new(crate::remote_shell::RemoteShellManager::new(
            Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            nexus_cloud_client::tunnel::TunnelClient::new(
                "wss://cloud.invalid/v1/tunnel",
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            None,
            Arc::clone(&outbox),
        ));
        for (revision, status, acked) in [
            (7, "received", 7),
            (9, "permanent_failure", 9),
            (8, "received", 9),
        ] {
            let (tx, rx) = mpsc::channel(1);
            tx.send(Envelope {
                meta: EnvelopeMeta {
                    id: uuid::Uuid::now_v7().to_string(),
                    in_reply_to: None,
                    seq: None,
                    trace: None,
                    ts: Utc::now().to_rfc3339(),
                    v: 1,
                },
                body: EnvelopeBody::CameraRosterAck(CameraRosterAckPayload {
                    accepted_revision: revision,
                    reason: None,
                    status: status.into(),
                }),
            })
            .await
            .unwrap();
            drop(tx);
            pump_rpc_dispatch(
                &HalfOpenTunnel::default(),
                Some(rx),
                None,
                "core-1",
                &outbox,
                &Arc::new(nexus_cloud_client::entitlements::EntitlementCache::new()),
                &Arc::new(crate::cloud_alert_sink::PendingAckRegistry::new()),
                &store,
                &live_view_manager(),
                &crate::webrtc_bridge::WebRtcBridge::disabled(),
                &remote_shell,
                &TunnelLiveness::new(),
                &no_plate_key(),
                &no_plate_lists(),
                &no_plate_uplink(),
            )
            .await;
            assert_eq!(outbox.roster_acked(), acked, "{status} ack for {revision}");
        }
    }
    fn service_test_key() -> ed25519_dalek::SigningKey {
        ed25519_dalek::SigningKey::generate(&mut rand::rngs::OsRng)
    }

    fn service_test_token(
        key: &ed25519_dalek::SigningKey,
        subject: &str,
        role: &str,
        path: &str,
        permission: Option<&str>,
    ) -> String {
        signed_rpc_token(key, subject, role, "POST", path, permission)
    }

    fn signed_rpc_token(
        key: &ed25519_dalek::SigningKey,
        subject: &str,
        role: &str,
        method: &str,
        path: &str,
        permission: Option<&str>,
    ) -> String {
        use base64::Engine;
        use ed25519_dalek::Signer;
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let now = Utc::now().timestamp();
        let mut claims = serde_json::json!({"aud":"nexus-edge-rpc","core_id":"core-1","org_id":"org-1","sub":subject,"role":role,"http_method":method,"path":path,"jti":uuid::Uuid::now_v7().to_string(),"iat":now,"exp":now+60,"iss":"test"});
        if let Some(permission) = permission {
            claims["perm"] = serde_json::json!(permission);
        }
        let message = format!(
            "{}.{}",
            b64.encode(br#"{"alg":"EdDSA","kid":"test"}"#),
            b64.encode(serde_json::to_vec(&claims).unwrap())
        );
        format!(
            "{message}.{}",
            b64.encode(key.sign(message.as_bytes()).to_bytes())
        )
    }

    fn service_test_dispatcher(
        key: &ed25519_dalek::SigningKey,
        store: &Arc<Store>,
        base: String,
    ) -> Arc<RpcDispatcher<EngineRpcHandler>> {
        use ed25519_dalek::pkcs8::EncodePublicKey;
        let enrollment = CloudEnrollment {
            core_id: "core-1".into(),
            gateway_url: "wss://cloud.invalid/v1/tunnel".into(),
            cert_pem: String::new(),
            private_key_pem: String::new(),
            ca_chain_pem: String::new(),
            entitlement_jwt: String::new(),
            signing_key_pem: Some(
                key.verifying_key()
                    .to_public_key_pem(Default::default())
                    .unwrap(),
            ),
            signing_kid: Some("test".into()),
            enrolled_at: Utc::now(),
            attach_replay_after: None,
            server_cert_pem: None,
            server_private_key_pem: None,
            ssh_ca_public_key: None,
        };
        build_rpc_dispatcher(
            &enrollment,
            store,
            &Arc::new(Notify::new()),
            &Arc::new(arc_swap::ArcSwap::from_pointee(base)),
            &reqwest::Client::new(),
            None,
            &Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            &crate::alpr_worker::AlprWorker::spawn(None, Some("cpu")).1,
            &(Arc::new(nexus_bus::BroadcastBus::new(16)) as Arc<dyn Bus>),
            &Arc::new(nexus_pipeline::FrameStatsRegistry::new()),
        )
        .unwrap()
    }

    fn test_envelope(body: EnvelopeBody) -> Envelope {
        Envelope {
            meta: EnvelopeMeta {
                id: uuid::Uuid::now_v7().to_string(),
                in_reply_to: None,
                seq: None,
                trace: None,
                ts: Utc::now().to_rfc3339(),
                v: 1,
            },
            body,
        }
    }

    async fn pump_test_envelope(
        store: &Arc<Store>,
        dispatcher: &RpcDispatcher<EngineRpcHandler>,
        body: EnvelopeBody,
    ) -> usize {
        let tunnel = Arc::new(HalfOpenTunnel::default());
        let (tx, rx) = mpsc::channel(1);
        tx.send(test_envelope(body)).await.unwrap();
        drop(tx);
        pump_test_inbound(store, dispatcher, &tunnel, rx, &TunnelLiveness::new()).await;
        tunnel.sent.load(Ordering::SeqCst)
    }

    async fn pump_test_inbound<H: TunnelHandle + 'static>(
        store: &Arc<Store>,
        dispatcher: &RpcDispatcher<EngineRpcHandler>,
        tunnel: &Arc<H>,
        rx: mpsc::Receiver<Envelope>,
        liveness: &TunnelLiveness,
    ) {
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.set_handle(Some(tunnel.clone()));
        let remote_shell = Arc::new(crate::remote_shell::RemoteShellManager::new(
            dispatcher.handler().remote_access.clone(),
            nexus_cloud_client::tunnel::TunnelClient::new(
                "wss://cloud.invalid/v1/tunnel",
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            None,
            outbox.clone(),
        ));
        pump_rpc_dispatch(
            tunnel.as_ref(),
            Some(rx),
            Some(dispatcher),
            "core-1",
            &outbox,
            &Arc::new(nexus_cloud_client::entitlements::EntitlementCache::new()),
            &Arc::new(crate::cloud_alert_sink::PendingAckRegistry::new()),
            store,
            &live_view_manager(),
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            &remote_shell,
            liveness,
            &no_plate_key(),
            &no_plate_lists(),
            &no_plate_uplink(),
        )
        .await;
    }

    struct ReplyTunnel(mpsc::Sender<Envelope>);

    #[async_trait]
    impl TunnelHandle for ReplyTunnel {
        async fn send(&self, envelope: Envelope) -> Result<(), TunnelError> {
            self.0
                .send(envelope)
                .await
                .map_err(|_| TunnelError::Disconnected)
        }
    }

    fn rpc_call(method: &str, path: &str, actor_token: Option<String>) -> Envelope {
        test_envelope(EnvelopeBody::RpcCall(
            nexus_cloud_protocol::v1::RpcCallPayload {
                method: method.into(),
                path: path.into(),
                actor_token,
                body: None,
                headers: None,
                request_id: None,
            },
        ))
    }

    #[tokio::test]
    async fn shell_open_cannot_overtake_a_disable_queued_behind_delete() {
        use base64::Engine;
        use nexus_cloud_protocol::v1::ShellSessionOpenPayload;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::method("DELETE"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let (store, _dir) = test_store().await;
        let key = service_test_key();
        let dispatcher = service_test_dispatcher(&key, &store, server.uri());
        let access = &dispatcher.handler().remote_access;
        {
            let _toggle = access.lock_toggle().await;
            access.set_enabled(true).await;
        }
        let (tx, rx) = mpsc::channel(4);
        let (sent, mut replies) = mpsc::channel(4);
        let tunnel = Arc::new(ReplyTunnel(sent));
        let liveness = TunnelLiveness::new();
        let signed = |method, path| {
            rpc_call(
                method,
                path,
                Some(signed_rpc_token(&key, "human", "owner", method, path, None)),
            )
        };
        let mut disable = signed("PUT", "/admin/remote_access/");
        if let EnvelopeBody::RpcCall(call) = &mut disable.body {
            call.body =
                Some(base64::engine::general_purpose::STANDARD.encode(br#"{"enabled":false}"#));
        }
        let open = |id: &str| {
            test_envelope(EnvelopeBody::ShellSessionOpen(ShellSessionOpenPayload {
                actor_token: String::new(),
                expires_at: "2099-01-01T00:00:00Z".into(),
                max_bytes: None,
                session_id: id.into(),
                side_channel_url: "wss://cloud.invalid/shell".into(),
            }))
        };
        // Block DELETE's audit write so the disable cannot yet run. The
        // manager has no verifier: reaching token validation proves an open
        // was checked against the old, enabled policy, without dialing sshd.
        let lock = store.pool().begin_with("BEGIN IMMEDIATE").await.unwrap();
        let exercise = async {
            tx.send(signed("DELETE", "/admin/cameras/1")).await.unwrap();
            tx.send(open("before")).await.unwrap();
            let before = replies.recv().await.unwrap();
            assert!(
                matches!(before.body, EnvelopeBody::ShellSessionClosed(p) if p.session_id == "before" && p.reason == "actor_token_invalid")
            );
            tx.send(disable.clone()).await.unwrap();
            tx.send(open("after")).await.unwrap();
            let after = replies.recv().await.unwrap();
            assert!(access.is_enabled());
            assert!(
                matches!(after.body, EnvelopeBody::ShellSessionClosed(p) if p.session_id == "after" && p.reason == "disabled_on_core"),
                "shell admission used the old policy while the disable was pending"
            );
            lock.rollback().await.unwrap();
            replies.recv().await.unwrap();
            let response = replies.recv().await.unwrap();
            assert_eq!(response.meta.in_reply_to, Some(disable.meta.id));
            assert!(matches!(response.body, EnvelopeBody::RpcResponse(p) if p.status == 200));
            assert!(!access.is_enabled());
        };
        tokio::select! {
            _ = pump_test_inbound(&store, &dispatcher, &tunnel, rx, &liveness) => panic!("pump ended"),
            result = tokio::time::timeout(Duration::from_secs(4), exercise) => result.unwrap(),
        }
    }

    #[tokio::test]
    async fn slow_delete_allows_reads_and_heartbeat_acks_but_serializes_mutations() {
        use nexus_cloud_protocol::v1::HeartbeatAckPayload;
        let (store, _dir) = test_store().await;
        let key = service_test_key();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dispatcher = service_test_dispatcher(
            &key,
            &store,
            format!("http://{}", listener.local_addr().unwrap()),
        );
        let (started, mut requests) = mpsc::channel(3);
        let release = Arc::new(Notify::new());
        let gate = release.clone();
        let app = axum::Router::new().fallback(move |uri: axum::http::Uri| {
            let gate = gate.clone();
            let started = started.clone();
            async move {
                started.send(uri.path().to_string()).await.unwrap();
                if uri.path().ends_with("/1") {
                    gate.notified().await;
                }
                axum::Json(serde_json::json!({"path":uri.path()}))
            }
        });
        let delete = |path| {
            rpc_call(
                "DELETE",
                path,
                Some(signed_rpc_token(
                    &key, "human", "owner", "DELETE", path, None,
                )),
            )
        };
        let first = delete("/admin/cameras/1");
        let second = delete("/admin/cameras/2");
        let read = rpc_call("GET", "/admin/cameras", None);
        let (tx, rx) = mpsc::channel(4);
        let (sent, mut replies) = mpsc::channel(3);
        let tunnel = Arc::new(ReplyTunnel(sent));
        let liveness = TunnelLiveness::new();
        liveness.mark_authenticated();
        let exercise = async {
            tx.send(first.clone()).await.unwrap();
            assert_eq!(requests.recv().await.unwrap(), "/api/v1/admin/cameras/1");
            tx.send(second.clone()).await.unwrap();
            tx.send(test_envelope(EnvelopeBody::HeartbeatAck(
                HeartbeatAckPayload {
                    cert_rotate: None,
                    cloud_capabilities: None,
                    server_ts: Utc::now().to_rfc3339(),
                    talkdown_auto_allowed: None,
                },
            )))
            .await
            .unwrap();
            tx.send(read.clone()).await.unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(2), replies.recv())
                .await
                .expect("GET stalled behind DELETE")
                .unwrap();
            assert!(liveness.heartbeat_since_boot());
            assert_eq!(requests.recv().await.unwrap(), "/api/v1/admin/cameras");
            assert_eq!(reply.meta.in_reply_to, Some(read.meta.id));
            assert!(
                matches!(reply.body, EnvelopeBody::RpcResponse(p) if p.status == 200 && p.body["path"] == "/api/v1/admin/cameras")
            );
            release.notify_one();
            assert_eq!(requests.recv().await.unwrap(), "/api/v1/admin/cameras/2");
            for call in [first, second] {
                let reply = replies.recv().await.unwrap();
                assert_eq!(reply.meta.in_reply_to, Some(call.meta.id));
                assert!(matches!(reply.body, EnvelopeBody::RpcResponse(p) if p.status == 200));
            }
        };
        tokio::select! {
            _ = axum::serve(listener, app) => panic!("test server ended"),
            _ = pump_test_inbound(&store, &dispatcher, &tunnel, rx, &liveness) => panic!("pump ended"),
            result = tokio::time::timeout(Duration::from_secs(5), exercise) => result.unwrap(),
        }
    }

    #[tokio::test]
    async fn a_locked_heartbeat_write_preserves_ack_order_without_stalling_reads() {
        use nexus_cloud_protocol::v1::{ClipReplicatedAckPayload, HeartbeatAckPayload};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let (store, _dir) = test_store().await;
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::method("GET"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let dispatcher = service_test_dispatcher(&service_test_key(), &store, server.uri());
        let liveness = TunnelLiveness::new();
        liveness.mark_authenticated();
        let (tx, rx) = mpsc::channel(5);
        let (sent, mut replies) = mpsc::channel(1);
        let tunnel = Arc::new(ReplyTunnel(sent));

        // Observe every decision, including a revoke followed by a re-grant.
        sqlx::raw_sql(
            "INSERT INTO cameras (id, name, url, config_json) VALUES (1, 'c', 'rtsp://x', '{}');
            INSERT INTO motion_clips (camera_id, started_at, hot_handle, hot_path, cloud_announce_id)
            VALUES (1, '2026-01-01T00:00:00+00:00', 'local', 'c.mp4', 'announce');
            CREATE TABLE decisions (allowed INTEGER);
            CREATE TRIGGER record_decision AFTER UPDATE OF cloud_allowed ON talkdown_core
            BEGIN INSERT INTO decisions VALUES (NEW.cloud_allowed); END;",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let mut lock = store.pool().acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *lock)
            .await
            .unwrap();
        for allowed in [false, true, false] {
            tx.send(test_envelope(EnvelopeBody::HeartbeatAck(
                HeartbeatAckPayload {
                    cert_rotate: None,
                    cloud_capabilities: None,
                    server_ts: Utc::now().to_rfc3339(),
                    talkdown_auto_allowed: Some(allowed),
                },
            )))
            .await
            .unwrap();
        }
        let mut clip = test_envelope(EnvelopeBody::ClipReplicatedAck(ClipReplicatedAckPayload {
            status: "stored".into(),
            reason: None,
        }));
        clip.meta.in_reply_to = Some("announce".into());
        tx.send(clip).await.unwrap();
        let read = rpc_call("GET", "/admin/cameras", None);
        tx.send(read.clone()).await.unwrap();

        let exercise = async {
            let reply = tokio::time::timeout(Duration::from_secs(1), replies.recv()).await;
            sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
            let reply = reply
                .expect("GET stalled behind heartbeat persistence")
                .unwrap();
            assert!(liveness.heartbeat_since_boot());
            assert_eq!(reply.meta.in_reply_to, Some(read.meta.id));
            assert!(matches!(reply.body, EnvelopeBody::RpcResponse(p) if p.status == 200));
            drop(tx);
        };
        let pump = pump_test_inbound(&store, &dispatcher, &tunnel, rx, &liveness);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(pump, exercise);
        })
        .await
        .expect("pump did not drain accepted acknowledgments");
        let decisions: Vec<bool> =
            sqlx::query_scalar("SELECT allowed FROM decisions ORDER BY rowid")
                .fetch_all(store.pool())
                .await
                .unwrap();
        assert_eq!(decisions, [false, true, false]);
        let announced: bool = sqlx::query_scalar(
            "SELECT cloud_announced_at IS NOT NULL FROM motion_clips WHERE cloud_announce_id = 'announce'",
        ).fetch_one(store.pool()).await.unwrap();
        assert!(announced);
    }

    #[tokio::test]
    async fn saturated_reads_return_correlated_overload_and_disconnect_cancels_the_rest() {
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::method("GET"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
            .mount(&server)
            .await;
        let (store, _dir) = test_store().await;
        let dispatcher = service_test_dispatcher(&service_test_key(), &store, server.uri());
        let liveness = TunnelLiveness::new();
        let (tx, rx) = mpsc::channel(32);
        let (sent, mut replies) = mpsc::channel(32);
        let tunnel = Arc::new(ReplyTunnel(sent));
        let mut ids = Vec::new();
        for _ in 0..32 {
            let call = rpc_call("GET", "/admin/cameras", None);
            ids.push(call.meta.id.clone());
            tx.send(call).await.unwrap();
        }
        let disconnect = async {
            let reply = tokio::time::timeout(Duration::from_secs(2), replies.recv())
                .await
                .expect("unbounded or blocked reads")
                .unwrap();
            assert!(ids.contains(&reply.meta.in_reply_to.unwrap()));
            assert!(matches!(reply.body, EnvelopeBody::RpcResponse(p) if p.status == 503));
            drop(tx);
        };
        let pump = pump_test_inbound(&store, &dispatcher, &tunnel, rx, &liveness);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(pump, disconnect);
        })
        .await
        .expect("disconnect left reads running");
    }

    #[tokio::test]
    async fn routine_assignments_verify_every_present_actor_before_state_or_progress() {
        for (subject, role, permission, signed, allowed) in [
            ("human", "owner", Some("settings.write"), true, false),
            ("human", "owner", Some("unknown.permission"), true, false),
            (
                "system:notify-svc",
                "system",
                Some("fleet.apply"),
                true,
                false,
            ),
            (
                "system:api-gateway",
                "owner",
                Some("fleet.apply"),
                true,
                false,
            ),
            ("human", "system", Some("fleet.apply"), true, false),
            (
                "system:update-orchestrator",
                "system",
                Some("fleet.firmware"),
                true,
                true,
            ),
            (
                "system:update-orchestrator",
                "system",
                Some("fleet.apply"),
                true,
                true,
            ),
            ("human", "viewer", Some("fleet.apply"), true, true),
            ("human", "viewer", Some("fleet.firmware"), true, true),
            ("human", "owner", None, true, true),
            ("human", "owner", None, false, true),
        ] {
            let (store, _dir) = test_store().await;
            let key = service_test_key();
            let dispatcher = service_test_dispatcher(&key, &store, "http://127.0.0.1:1".into());
            // Already-current assignments mutate state and report success without a manifest fetch.
            let payload = nexus_cloud_protocol::v1::UpdateAssignmentPayload {
                actor_token: signed.then(|| {
                    service_test_token(&key, subject, role, "update_assignment", permission)
                }),
                allow_downgrade: Some(false),
                force: Some(false),
                artifact_sha256: "a".repeat(64),
                artifact_url: "https://invalid.test/release".into(),
                assignment_id: uuid::Uuid::now_v7().to_string(),
                channel: "review-test".into(),
                deferral_until: None,
                manifest_url: None,
                signature: String::new(),
                target_version: env!("NEXUS_BUILD_VERSION").into(),
            };
            let sent =
                pump_test_envelope(&store, &dispatcher, EnvelopeBody::UpdateAssignment(payload))
                    .await;
            let state = crate::cloud_update::read_state(&store).await;
            assert_eq!(
                state.assigned_channel.is_some(),
                allowed,
                "{subject} {role} {permission:?} signed={signed}"
            );
            assert_eq!(state.last_result.is_some(), allowed);
            assert_eq!(
                sent,
                usize::from(allowed),
                "denied assignments emit no progress"
            );
        }
    }

    /// The manifest signature does not cover `force` / `allow_downgrade`, so a
    /// tokenless assignment must never install an older version.
    #[tokio::test]
    async fn tokenless_assignments_never_downgrade() {
        let running = env!("NEXUS_BUILD_VERSION");
        assert_ne!(running, "0.0.0", "test needs an older version to send");
        // The accepted case is the idempotent re-ack, which spawns no install
        // task; strictly newer targets are covered in `cloud_update`.
        for (target, allowed) in [("0.0.0".to_string(), false), (running.to_string(), true)] {
            let (store, _dir) = test_store().await;
            let key = service_test_key();
            let dispatcher = service_test_dispatcher(&key, &store, "http://127.0.0.1:1".into());
            let payload = nexus_cloud_protocol::v1::UpdateAssignmentPayload {
                actor_token: None,
                allow_downgrade: None,
                force: None,
                artifact_sha256: "a".repeat(64),
                artifact_url: "https://invalid.test/release".into(),
                assignment_id: uuid::Uuid::now_v7().to_string(),
                channel: "review-test".into(),
                deferral_until: None,
                manifest_url: None,
                signature: String::new(),
                target_version: target.clone(),
            };
            let sent =
                pump_test_envelope(&store, &dispatcher, EnvelopeBody::UpdateAssignment(payload))
                    .await;
            let state = crate::cloud_update::read_state(&store).await;
            assert_eq!(state.assigned_channel.is_some(), allowed, "{target}");
            if !allowed {
                assert_eq!(sent, 0, "a refused downgrade emits no progress");
            }
        }
    }

    #[tokio::test]
    async fn actual_api_gateway_autoapply_reaches_only_its_finite_fleet_routes() {
        use wiremock::{
            matchers::{method, path},
            Mock, MockServer, ResponseTemplate,
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/admin/fleet/rules"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok":true})))
            .expect(2)
            .mount(&server)
            .await;
        let (store, _dir) = test_store().await;
        let key = service_test_key();
        let dispatcher = service_test_dispatcher(&key, &store, server.uri());
        for permission in [Some("fleet.apply"), None] {
            let token = service_test_token(
                &key,
                "system:api-gateway",
                "owner",
                "/admin/fleet/rules",
                permission,
            );
            let response = dispatcher
                .dispatch(
                    "rules",
                    EnvelopeContext {
                        method: "POST",
                        path: "/admin/fleet/rules",
                    },
                    Some(&token),
                    Some(b"{}"),
                )
                .await;
            assert!(
                response.is_ok(),
                "actual autoapply must reach its handler: {response:?}"
            );
        }
        for subject in [
            "system:notify-svc",
            "system:update-orchestrator",
            "system:unknown",
        ] {
            let token = service_test_token(
                &key,
                subject,
                "owner",
                "/admin/fleet/rules",
                Some("fleet.apply"),
            );
            assert!(dispatcher
                .dispatch(
                    "rules",
                    EnvelopeContext {
                        method: "POST",
                        path: "/admin/fleet/rules"
                    },
                    Some(&token),
                    Some(b"{}")
                )
                .await
                .is_err());
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    /// SPEC-252 — the gateway's resend of every camera's ALPR mode reaches the
    /// in-process handler through the engine's own dispatcher.
    #[tokio::test]
    async fn the_gateway_alpr_mode_resend_reaches_its_handler() {
        let (store, _dir) = test_store().await;
        let key = service_test_key();
        let dispatcher = service_test_dispatcher(&key, &store, "http://127.0.0.1:1".into());
        let token = service_test_token(
            &key,
            "system:api-gateway",
            "owner",
            "/admin/alpr/modes",
            Some("settings.write"),
        );
        let response = dispatcher
            .dispatch(
                "modes",
                EnvelopeContext {
                    method: "POST",
                    path: "/admin/alpr/modes",
                },
                Some(&token),
                Some(br#"{"modes":[{"edge_camera_id":7,"mode":"off"}]}"#),
            )
            .await
            .expect("the resend reaches its handler");
        let body: serde_json::Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(body["unknown"], serde_json::json!([7]));
    }

    fn plate_key_update(
        version: u64,
        hmac: &[u8],
    ) -> nexus_cloud_protocol::v1::PlateKeyUpdatePayload {
        use base64::Engine;
        let b64 = base64::engine::general_purpose::STANDARD;
        // The P-256 base point G: a valid public key.
        let seal_public = hex::decode("046b17d1f2e12c4247f8bce6e563a440f277037d812deb33a0f4a13945d898c2964fe342e2fe1a7f9b8ee7eb4a7c0f9e162bce33576b315ececbb6406837bf51f5").unwrap();
        nexus_cloud_protocol::v1::PlateKeyUpdatePayload {
            key_version: version,
            hmac_key_b64: b64.encode(hmac),
            seal_public_key_b64: b64.encode(seal_public),
        }
    }

    /// SPEC-253 — `plate_key_version` goes only to a cloud that takes plate
    /// batches, and only while a camera is live; `Some(0)` asks for the key.
    #[test]
    fn the_heartbeat_reports_the_plate_key_version_only_to_a_plate_cloud_with_a_live_camera() {
        use nexus_config::AlprMode::{Live, Off, Shadow};
        let dir = tempfile::tempdir().unwrap();
        let plate_key = crate::plate_key::PlateKeyStore::load(dir.path());
        assert_eq!(
            heartbeat_plate_key_version(false, &[Live], &plate_key),
            None
        );
        assert_eq!(
            heartbeat_plate_key_version(true, &[Off, Shadow], &plate_key),
            None
        );
        assert_eq!(
            heartbeat_plate_key_version(true, &[Shadow, Live], &plate_key),
            Some(0)
        );
        let hmac: Vec<u8> = (0..32).collect();
        plate_key.install(&plate_key_update(5, &hmac)).unwrap();
        assert_eq!(
            heartbeat_plate_key_version(true, &[Live], &plate_key),
            Some(5)
        );
        // After an un-enrolment the old cloud is not asked for the key again.
        plate_key.remove().unwrap();
        assert_eq!(heartbeat_plate_key_version(true, &[Live], &plate_key), None);
    }

    /// The `plate_list_version` of the next heartbeat over `outbox`.
    async fn next_plate_list_version(
        outbox: &TunnelOutbox,
        plate_key: &crate::plate_key::PlateKeyStore,
        plate_lists: &crate::plate_list_store::PlateListStore,
    ) -> Option<u64> {
        let (store, dir) = test_store().await;
        let health = EngineHealth::with_real_recorder(
            false,
            Arc::new(nexus_pipeline::StubClipRecorder::new(
                store.clone(),
                dir.path().join("clips"),
            )),
            store.clone(),
            live_view_manager(),
            crate::reconciler::HandleMap::default(),
        );
        let tunnel = FirstEnvelopeTunnel::default();
        pump_heartbeats(
            &tunnel,
            "core-1",
            store,
            &TunnelLiveness::new(),
            &FrameStatsRegistry::new(),
            &health,
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            outbox,
            plate_key,
            plate_lists,
        )
        .await;
        let sent = tunnel.sent.lock();
        match &sent[0].body {
            EnvelopeBody::Heartbeat(h) => h.plate_list_version,
            other => panic!("expected a heartbeat, got {other:?}"),
        }
    }

    /// SPEC-255 — `plate_list_version` goes only to a cloud that advertised
    /// the tag in this session, and 0 asks it for the list.
    #[tokio::test]
    async fn the_heartbeat_reports_the_plate_list_version_only_to_a_cloud_that_reads_it() {
        use crate::plate_list_store::tests::{enrolled, list, put_file};
        let dir = tempfile::tempdir().unwrap();
        let keys = crate::plate_key::PlateKeyStore::load(dir.path());
        let none = crate::plate_list_store::PlateListStore::new(dir.path());
        none.begin_enrolment(enrolled(1));
        put_file(dir.path(), enrolled(1), &list(7, 2));
        let held = crate::plate_list_store::PlateListStore::new(dir.path());
        held.begin_enrolment(enrolled(1));

        let outbox = TunnelOutbox::new();
        let tag = ["plate_list_sync".to_string()];
        outbox.set_handle(Some(Arc::new(HalfOpenTunnel::default())));
        outbox.update_caps(Some(&["plate_sighting_batch".to_string()]));
        assert_eq!(next_plate_list_version(&outbox, &keys, &held).await, None);
        outbox.update_caps(Some(&tag));
        assert_eq!(
            next_plate_list_version(&outbox, &keys, &none).await,
            Some(0)
        );
        assert_eq!(
            next_plate_list_version(&outbox, &keys, &held).await,
            Some(7)
        );
        // The next session can be with a gateway that rejects the field.
        outbox.set_handle(None);
        outbox.set_handle(Some(Arc::new(HalfOpenTunnel::default())));
        assert_eq!(next_plate_list_version(&outbox, &keys, &held).await, None);
        // The tunnel outlives the enrolment, whose cloud gets nothing more.
        outbox.update_caps(Some(&tag));
        keys.remove().unwrap();
        assert_eq!(next_plate_list_version(&outbox, &keys, &held).await, None);
    }

    /// Runs the dispatch on `rx` with these plate stores.
    async fn dispatch_plates(
        rx: mpsc::Receiver<Envelope>,
        outbox: &Arc<TunnelOutbox>,
        plate_key: &crate::plate_key::PlateKeyStore,
        plate_lists: &Arc<crate::plate_list_store::PlateListStore>,
    ) {
        let (store, _dir) = test_store().await;
        let remote_shell = Arc::new(crate::remote_shell::RemoteShellManager::new(
            Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            nexus_cloud_client::tunnel::TunnelClient::new(
                "wss://cloud.invalid/v1/tunnel",
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            None,
            Arc::clone(outbox),
        ));
        pump_rpc_dispatch(
            &HalfOpenTunnel::default(),
            Some(rx),
            None,
            "core-1",
            outbox,
            &Arc::new(nexus_cloud_client::entitlements::EntitlementCache::new()),
            &Arc::new(crate::cloud_alert_sink::PendingAckRegistry::new()),
            &store,
            &live_view_manager(),
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            &remote_shell,
            &TunnelLiveness::new(),
            plate_key,
            plate_lists,
            &no_plate_uplink(),
        )
        .await;
    }

    fn capabilities_ack(tag: &str) -> Envelope {
        use nexus_cloud_protocol::v1::HeartbeatAckPayload;
        test_envelope(EnvelopeBody::HeartbeatAck(HeartbeatAckPayload {
            cert_rotate: None,
            cloud_capabilities: Some(vec![tag.into()]),
            server_ts: Utc::now().to_rfc3339(),
            talkdown_auto_allowed: None,
        }))
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("never came: {what}"));
    }

    /// SPEC-255 — the dispatch goes on while a plate list downloads.
    #[tokio::test]
    async fn a_heartbeat_ack_is_handled_while_a_plate_list_downloads() {
        use crate::plate_list_store::tests::{enrolled, held_open, list, message};
        let (server, asked, go) = held_open();
        let dir = tempfile::tempdir().unwrap();
        let keys = crate::plate_key::PlateKeyStore::load(dir.path());
        let lists = crate::plate_list_store::PlateListStore::trusting(dir.path(), &server);
        lists.begin_enrolment(enrolled(1));
        let outbox = Arc::new(TunnelOutbox::new());
        let (tx, rx) = mpsc::channel(4);
        let sync = message(format!("{}/3", server.base), &list(3, 2), 3);
        let test = async {
            tx.send(test_envelope(EnvelopeBody::PlateListSync(sync)))
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(10), asked.notified())
                .await
                .expect("the download starts");
            tx.send(capabilities_ack("seen-meanwhile")).await.unwrap();
            until("the ack", || outbox.supports("seen-meanwhile")).await;
            assert_eq!(lists.version(), 0);
            go.notify_one();
            until("the list", || lists.version() == 3).await;
            drop(tx);
        };
        tokio::join!(dispatch_plates(rx, &outbox, &keys, &lists), test);
    }

    /// SPEC-255 — the tunnel outlives the enrolment it runs on, and its cloud
    /// would send the old org's list again.
    #[tokio::test]
    async fn a_plate_list_of_an_ended_enrolment_is_ignored() {
        use crate::plate_list_store::tests::{enrolled, held_open, list, message};
        let (server, asked, _go) = held_open();
        let dir = tempfile::tempdir().unwrap();
        let keys = crate::plate_key::PlateKeyStore::load(dir.path());
        let lists = crate::plate_list_store::PlateListStore::trusting(dir.path(), &server);
        lists.begin_enrolment(enrolled(1));
        keys.remove().unwrap();
        let (tx, rx) = mpsc::channel(4);
        let sync = message(format!("{}/3", server.base), &list(3, 2), 3);
        tx.send(test_envelope(EnvelopeBody::PlateListSync(sync)))
            .await
            .unwrap();
        drop(tx);
        dispatch_plates(rx, &Arc::new(TunnelOutbox::new()), &keys, &lists).await;
        let wait = Duration::from_millis(500);
        assert!(tokio::time::timeout(wait, asked.notified()).await.is_err());
    }

    #[derive(Clone, Default)]
    struct LogBuffer(Arc<parking_lot::Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// SPEC-253 — a received plate key is installed, and no log line at any
    /// level, for a good update or a refused one, carries the HMAC key.
    #[tokio::test]
    async fn a_plate_key_update_is_installed_and_never_logged() {
        let logs = LogBuffer::default();
        let writer = logs.clone();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(move || writer.clone())
                .finish(),
        );
        let hmac: Vec<u8> = (0..32).map(|i| i * 7 + 3).collect();
        let good = plate_key_update(2, &hmac);
        let mut bad = plate_key_update(3, &hmac[..31]);
        bad.seal_public_key_b64 = good.seal_public_key_b64.clone();
        let secrets = [
            good.hmac_key_b64.clone(),
            bad.hmac_key_b64.clone(),
            hmac.iter().map(|b| format!("{b:02x}")).collect::<String>(),
            hmac.iter().map(|b| format!("{b:02X}")).collect::<String>(),
        ];

        let (store, dir) = test_store().await;
        let plate_key = crate::plate_key::PlateKeyStore::load(dir.path());
        let outbox = Arc::new(TunnelOutbox::new());
        let remote_shell = Arc::new(crate::remote_shell::RemoteShellManager::new(
            Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            nexus_cloud_client::tunnel::TunnelClient::new(
                "wss://cloud.invalid/v1/tunnel",
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            None,
            Arc::clone(&outbox),
        ));
        let (tx, rx) = mpsc::channel(2);
        for payload in [good, bad] {
            tx.send(Envelope {
                meta: EnvelopeMeta {
                    id: uuid::Uuid::now_v7().to_string(),
                    in_reply_to: None,
                    seq: None,
                    trace: None,
                    ts: Utc::now().to_rfc3339(),
                    v: 1,
                },
                body: EnvelopeBody::PlateKeyUpdate(payload),
            })
            .await
            .unwrap();
        }
        drop(tx);
        pump_rpc_dispatch(
            &HalfOpenTunnel::default(),
            Some(rx),
            None,
            "core-1",
            &outbox,
            &Arc::new(nexus_cloud_client::entitlements::EntitlementCache::new()),
            &Arc::new(crate::cloud_alert_sink::PendingAckRegistry::new()),
            &store,
            &live_view_manager(),
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            &remote_shell,
            &TunnelLiveness::new(),
            &plate_key,
            &no_plate_lists(),
            &no_plate_uplink(),
        )
        .await;

        let key = plate_key.current().expect("the good update is installed");
        assert_eq!(key.version, 2);
        assert_eq!(key.hmac.to_vec(), hmac);
        let logs = String::from_utf8(logs.0.lock().clone()).unwrap();
        assert!(!logs.is_empty(), "the subscriber captured nothing");
        for secret in secrets {
            assert!(!logs.contains(&secret), "{logs}");
        }
    }

    /// SPEC-253 — a `plate_sighting_batch_ack` reaches the uplink waiting for
    /// it. One that names no envelope, or one nobody waits for, is dropped.
    #[tokio::test]
    async fn a_plate_batch_ack_reaches_the_uplink_by_in_reply_to() {
        use crate::plate_uplink::tests::{item, FakeCloud};
        use nexus_cloud_protocol::v1::PlateSightingBatchAckPayload;

        let (store, _dir) = test_store().await;
        store.plate_spool_upsert(&item("s1", 1)).await.unwrap();
        let cloud = Arc::new(FakeCloud::default());
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.set_handle(Some(cloud.clone()));
        outbox.update_caps(Some(&["plate_sighting_batch".to_string()]));
        let uplink = Arc::new(crate::plate_uplink::PlateUplink::default());
        let plate_keys = crate::alpr_worker::tests::keys(_dir.path(), true);
        let crops = crate::plate_crops::tests::unused(&plate_keys);
        let task = tokio::spawn(uplink.clone().run(
            store.clone(),
            outbox.clone(),
            plate_keys,
            crops,
        ));
        let sent = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(batch) = cloud.sent().first() {
                    return batch.id.clone();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the uplink sent its batch");

        let remote_shell = Arc::new(crate::remote_shell::RemoteShellManager::new(
            Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            nexus_cloud_client::tunnel::TunnelClient::new(
                "wss://cloud.invalid/v1/tunnel",
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            None,
            Arc::clone(&outbox),
        ));
        let (tx, rx) = mpsc::channel(3);
        for in_reply_to in [None, Some("no-such-envelope".to_string()), Some(sent)] {
            tx.send(Envelope {
                meta: EnvelopeMeta {
                    id: uuid::Uuid::now_v7().to_string(),
                    in_reply_to,
                    seq: None,
                    trace: None,
                    ts: Utc::now().to_rfc3339(),
                    v: 1,
                },
                body: EnvelopeBody::PlateSightingBatchAck(PlateSightingBatchAckPayload {
                    refused: None,
                    rejected: None,
                    stored: vec!["s1".into()],
                }),
            })
            .await
            .unwrap();
        }
        drop(tx);
        pump_rpc_dispatch(
            &HalfOpenTunnel::default(),
            Some(rx),
            None,
            "core-1",
            &outbox,
            &Arc::new(nexus_cloud_client::entitlements::EntitlementCache::new()),
            &Arc::new(crate::cloud_alert_sink::PendingAckRegistry::new()),
            &store,
            &live_view_manager(),
            &crate::webrtc_bridge::WebRtcBridge::disabled(),
            &remote_shell,
            &TunnelLiveness::new(),
            &no_plate_key(),
            &no_plate_lists(),
            &uplink,
        )
        .await;

        // Well under the uplink's own ack timeout.
        tokio::time::timeout(Duration::from_secs(10), async {
            while !store.plate_spool_oldest(1).await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the acked row left the spool");
        task.abort();
    }
}

/// Block until this core has a `cloud_enrollment` row, or until shutdown.
///
/// Returns `Some(enrollment)` once a row is readable, or `None` when the
/// shutdown signal fires first.
///
/// Wakes on three things: the shutdown signal, an in-process
/// `enrollment_changed` notification (raised by the admin HTTP handlers in
/// [`crate::admin_cloud`]), and a `poll_interval` timer. The timer is what
/// lets a `nexus-engine enroll` CLI run take effect without an engine
/// restart — that CLI is a separate process writing the same SQLite store,
/// so it has no way to signal this process's `Notify` (BUG-201).
///
/// With the row, `plate_key` takes keys again, and `plate_lists` lists: they
/// are this org's.
async fn wait_for_enrollment(
    store: &Store,
    enrollment_changed: &Notify,
    plate_key: &crate::plate_key::PlateKeyStore,
    plate_lists: &crate::plate_list_store::PlateListStore,
    rx: &mut oneshot::Receiver<()>,
    poll_interval: Duration,
) -> Option<CloudEnrollment> {
    let mut idle_logged = false;
    let mut err_logged = false;
    loop {
        let changing = plate_key.changing.lock().await;
        let row = store.get_cloud_enrollment().await;
        if let Ok(Some(e)) = &row {
            plate_key.begin_enrolment(e.enrolled_at);
            plate_lists.begin_enrolment(e.enrolled_at);
        }
        drop(changing);
        match row {
            Ok(Some(e)) => return Some(e),
            Ok(None) => {
                // INFO once, DEBUG thereafter: polling every
                // `poll_interval` would otherwise fill the journal on a
                // box that sits unenrolled for days.
                if idle_logged {
                    debug!("still no cloud enrollment; re-probing");
                } else {
                    info!(
                        poll_interval_secs = poll_interval.as_secs(),
                        "no cloud enrollment present; cloud tunnel idle until this core is enrolled (POST /v1/admin/cloud/enroll or `nexus-engine enroll`)",
                    );
                    idle_logged = true;
                }
            }
            Err(e) => {
                // Same throttle as the idle branch: a store that fails to
                // decode (a malformed `enrolled_at`, say) fails on every
                // poll, and WARN once per interval forever would bury the
                // journal on a box that is already broken.
                if err_logged {
                    debug!(error = %e, "cloud_enrollment still unreadable; re-probing");
                } else {
                    warn!(
                        error = %e,
                        "could not read cloud_enrollment; will retry on the next poll or notification",
                    );
                    err_logged = true;
                }
            }
        }
        tokio::select! {
            biased;
            _ = &mut *rx => {
                info!("cloud tunnel shutdown requested before enrollment");
                return None;
            }
            _ = enrollment_changed.notified() => {
                info!("enrollment change notification received; re-probing cloud_enrollment");
            }
            _ = tokio::time::sleep(poll_interval) => {}
        }
    }
}

#[cfg(test)]
mod enrollment_wait_tests {
    use super::*;
    use nexus_config::StoreConfig;
    use tempfile::TempDir;

    fn store_cfg(tmp: &TempDir) -> StoreConfig {
        StoreConfig {
            url: format!("sqlite://{}/store.db?mode=rwc", tmp.path().display()),
            ..StoreConfig::default()
        }
    }

    async fn fresh_store() -> (Arc<Store>, TempDir) {
        let tmp = TempDir::new().unwrap();
        let store = Store::open(&store_cfg(&tmp)).await.expect("open store");
        (Arc::new(store), tmp)
    }

    fn sample_enrollment() -> CloudEnrollment {
        CloudEnrollment {
            core_id: "11111111-2222-3333-4444-555555555555".into(),
            gateway_url: "wss://gateway.test/v1/tunnel".into(),
            cert_pem: "cert".into(),
            private_key_pem: "key".into(),
            ca_chain_pem: "ca".into(),
            entitlement_jwt: "eyJ.fake.jwt".into(),
            signing_key_pem: None,
            signing_kid: None,
            enrolled_at: chrono::Utc::now(),
            attach_replay_after: None,
            server_cert_pem: None,
            server_private_key_pem: None,
            ssh_ca_public_key: None,
        }
    }

    /// SPEC-249 — the backend API refuses the reserved `cloud` handle; the
    /// tunnel writes its own row through the store, not that API.
    #[tokio::test]
    async fn the_tunnel_still_installs_its_own_cloud_row() {
        use crate::field_crops::tests::{crop_id, grant, Cloud};
        let (store, _tmp) = fresh_store().await;
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["core.test".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let cloud = Cloud::start(grant).await;
        let enrollment = CloudEnrollment {
            gateway_url: format!("{}/v1/tunnel", cloud.uri().replace("http:", "ws:")),
            cert_pem: cert.pem(),
            private_key_pem: key.serialize_pem(),
            ca_chain_pem: cert.pem(),
            ..sample_enrollment()
        };
        let keys = crate::alpr_worker::tests::keys(_tmp.path(), false);
        let (field_crops, _queue) = crate::field_crops::FieldCrops::new(keys);
        let plate_crops = crate::plate_crops::PlateCrops::new(field_crops.clone());
        assert_eq!(field_crops.enrolment(), None);
        install_cloud_blob_backend(
            &enrollment,
            &store,
            &Registry::new(),
            &Arc::new(Notify::new()),
            &Default::default(),
            &Default::default(),
            &field_crops,
        )
        .await;
        let rows = store.list_storage_backends().await.unwrap();
        let row = rows
            .iter()
            .find(|r| r.handle == crate::cold_replicator::CLOUD_HANDLE)
            .expect("the tunnel's row");
        assert_eq!(row.kind, crate::cold_replicator::CLOUD_KIND);
        assert_eq!(field_crops.enrolment(), Some(0));
        // SPEC-254 — the one install serves the plate crops too.
        let plate = vec![crate::plate_crops::Jpeg::Plate(b"x".to_vec())];
        plate_crops.hold("s-1".into(), 1, plate, 0);
        plate_crops.stored("s-1", 1);
        tokio::spawn(plate_crops.run(crate::plate_crops::tests::takes_crops()));
        cloud.until_sent("PUT", 1).await;
        assert_eq!(crop_id(&cloud.sent("POST")[0]), "s-1");
    }

    /// BUG-201 — `nexus-engine enroll` runs in its OWN process, so it can
    /// write the `cloud_enrollment` row but cannot signal this process's
    /// `enrollment_changed` Notify. Without the poll arm the wait loop
    /// parks forever and the core stays offline until someone restarts it.
    #[tokio::test]
    async fn poll_picks_up_an_enrollment_written_without_a_notification() {
        let (store, _tmp) = fresh_store().await;
        let notify = Arc::new(Notify::new());
        let (_tx, mut rx) = oneshot::channel::<()>();

        let waiter_store = Arc::clone(&store);
        let waiter_notify = Arc::clone(&notify);
        let keys = Arc::new(crate::plate_key::PlateKeyStore::load(_tmp.path()));
        keys.remove().unwrap();
        let waiter_keys = Arc::clone(&keys);
        let waiter_lists = crate::plate_list_store::PlateListStore::new(_tmp.path());
        let waiter = tokio::spawn(async move {
            wait_for_enrollment(
                &waiter_store,
                &waiter_notify,
                &waiter_keys,
                &waiter_lists,
                &mut rx,
                Duration::from_millis(25),
            )
            .await
        });

        // Stand in for the CLI: a SECOND connection to the same database
        // writes the row, and nothing ever touches `notify`. The separate
        // Store is the point — it is what the out-of-process CLI does, and
        // it exercises the cross-connection visibility the bug turns on.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let cli_store = Store::open(&store_cfg(&_tmp))
            .await
            .expect("open cli store");
        cli_store
            .set_cloud_enrollment(&sample_enrollment())
            .await
            .expect("write enrollment");

        let got = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("wait_for_enrollment never returned — no poll fallback")
            .expect("waiter task panicked");
        assert_eq!(
            got.expect("expected an enrollment, got shutdown").core_id,
            "11111111-2222-3333-4444-555555555555",
        );
        assert!(keys.takes_keys());
    }

    /// SPEC-253: a row that an un-enrolment is about to delete does not open
    /// the key store again.
    #[tokio::test]
    async fn the_wait_takes_no_row_while_the_enrolment_changes() {
        let (store, tmp) = fresh_store().await;
        store
            .set_cloud_enrollment(&sample_enrollment())
            .await
            .unwrap();
        let keys = crate::plate_key::PlateKeyStore::load(tmp.path());
        let notify = Notify::new();
        let (_tx, mut rx) = oneshot::channel::<()>();
        let poll = Duration::from_millis(25);
        let lists = crate::plate_list_store::PlateListStore::new(tmp.path());
        let mut waiter = std::pin::pin!(wait_for_enrollment(
            &store, &notify, &keys, &lists, &mut rx, poll
        ));
        let wait = Duration::from_millis(500);
        let un_enrolment = keys.changing.lock().await;
        keys.remove().unwrap();
        assert!(tokio::time::timeout(wait, &mut waiter).await.is_err());
        store.clear_cloud_enrollment().await.unwrap();
        drop(un_enrolment);
        assert!(tokio::time::timeout(wait, &mut waiter).await.is_err());
        assert!(!keys.takes_keys());
    }

    /// SPEC-255: with the row, the plate lists of its enrolment are in force,
    /// and those of another one are gone.
    #[tokio::test]
    async fn the_wait_starts_the_plate_lists_on_the_enrolment_it_finds() {
        use crate::plate_list_store::tests::{list, put_file};
        for (stored_later, version) in [(0, 4), (1, 0)] {
            let (store, tmp) = fresh_store().await;
            store
                .set_cloud_enrollment(&sample_enrollment())
                .await
                .unwrap();
            let row = store.get_cloud_enrollment().await.unwrap().unwrap();
            let file_of = row.enrolled_at - chrono::TimeDelta::milliseconds(stored_later);
            put_file(tmp.path(), file_of, &list(4, 2));
            let keys = crate::plate_key::PlateKeyStore::load(tmp.path());
            let lists = crate::plate_list_store::PlateListStore::new(tmp.path());
            let (_tx, mut rx) = oneshot::channel::<()>();
            let poll = Duration::from_millis(25);
            wait_for_enrollment(&store, &Notify::new(), &keys, &lists, &mut rx, poll)
                .await
                .expect("the row is there");
            assert_eq!(lists.version(), version);
            assert_eq!(tmp.path().join("plate-list.json").exists(), version > 0);
        }
    }

    /// The shutdown arm must still win while unenrolled: a task parked on
    /// the poll timer has to drop out on shutdown rather than sit on the
    /// sleep. The shutdown is sent only AFTER the waiter has reached the
    /// `select!`, so the timer is genuinely armed when it fires.
    #[tokio::test]
    async fn shutdown_interrupts_a_parked_poll() {
        let (store, _tmp) = fresh_store().await;
        let notify = Arc::new(Notify::new());
        let (tx, mut rx) = oneshot::channel::<()>();

        let waiter_store = Arc::clone(&store);
        let waiter_notify = Arc::clone(&notify);
        let keys = Arc::new(crate::plate_key::PlateKeyStore::load(_tmp.path()));
        keys.remove().unwrap();
        let waiter_keys = Arc::clone(&keys);
        let waiter_lists = crate::plate_list_store::PlateListStore::new(_tmp.path());
        let waiter = tokio::spawn(async move {
            wait_for_enrollment(
                &waiter_store,
                &waiter_notify,
                &waiter_keys,
                &waiter_lists,
                &mut rx,
                Duration::from_secs(3600),
            )
            .await
        });

        // Let the waiter reach the select! and park on the 1 h timer.
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(()).expect("send shutdown");

        let got = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("shutdown did not interrupt a parked poll")
            .expect("waiter task panicked");
        assert!(got.is_none(), "shutdown must return None");
        assert!(!keys.takes_keys());
    }
}

#[cfg(test)]
mod clip_replicated_ack_tests {
    use nexus_cloud_protocol::v1::ClipReplicatedAckPayload;
    use nexus_config::StoreConfig;

    use super::*;

    fn ack(status: &str, reason: Option<&str>) -> ClipReplicatedAckPayload {
        ClipReplicatedAckPayload {
            status: status.to_string(),
            reason: reason.map(str::to_string),
        }
    }

    /// #759 — a success ack marks the clip announced, `permanent_failure`
    /// records the reason (and also ends retries), and a clip with no ack
    /// stays pending so the cold replicator re-sends it.
    #[tokio::test]
    async fn clip_replicated_ack_marks_the_announced_clip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Store::open(&StoreConfig {
            url: format!(
                "sqlite://{}?mode=rwc",
                dir.path().join("nexus.db").display()
            ),
            ..StoreConfig::default()
        })
        .await
        .expect("open store");
        sqlx::query(
            "INSERT INTO cameras (id, name, url, config_json) VALUES (1, 'c', 'rtsp://x', '{}')",
        )
        .execute(store.pool())
        .await
        .unwrap();
        for (id, msg) in [(1, "m-ok"), (2, "m-bad"), (3, "m-unacked")] {
            sqlx::query(
                "INSERT INTO motion_clips (id, camera_id, started_at, hot_handle, hot_path, cloud_announce_id)
                 VALUES (?, 1, '2026-01-01T00:00:00+00:00', 'local', 'c.mp4', ?)",
            )
            .bind(id)
            .bind(msg)
            .execute(store.pool())
            .await
            .unwrap();
        }

        // `stored` is off-schema; any non-`permanent_failure` status is success.
        record_clip_replicated_ack(&store, Some("m-ok"), &ack("stored", None)).await;
        record_clip_replicated_ack(
            &store,
            Some("m-bad"),
            &ack("permanent_failure", Some("unknown camera")),
        )
        .await;
        // Uncorrelatable: touches nothing.
        record_clip_replicated_ack(&store, None, &ack("stored", None)).await;

        let rows: Vec<(i64, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT id, cloud_announced_at, cloud_announce_error FROM motion_clips ORDER BY id",
        )
        .fetch_all(store.pool())
        .await
        .unwrap();
        assert!(
            rows[0].1.is_some() && rows[0].2.is_none(),
            "stored: {rows:?}"
        );
        assert!(
            rows[1].1.is_some(),
            "rejected clip must stop retrying: {rows:?}"
        );
        assert_eq!(rows[1].2.as_deref(), Some("unknown camera"));
        assert!(rows[2].1.is_none(), "no ack → still pending: {rows:?}");
    }
}
