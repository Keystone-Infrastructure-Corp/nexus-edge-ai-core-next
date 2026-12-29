//! Engine-side `rpc_call` handler — Phase 2 Step 2.1c.
//!
//! Routes inbound cloud-initiated mutating RPCs (verified by
//! [`nexus_cloud_client::RpcDispatcher`]) onto local engine actions.
//! The first method shipped is the Expedite endpoint paired with the
//! cloud `POST /v1/orgs/.../clips/.../expedite` button:
//!
//! ```text
//! POST /admin/clips/{edge_clip_id}/replicate
//! ```
//!
//! On success the handler bumps the matching `motion_clips.priority`
//! from 0 → 1 (idempotent), pokes the cold-replicator's `Notify` so
//! the next tick is immediate, and returns `{"queue_position": N}`.
//! Errors are encoded as JSON in the `Result<_, String>` error arm of
//! the [`Handler`] trait and translated back into the wire
//! [`RpcResponsePayload.status`] field by [`engine_rpc_response`].
//!
//! ## Status-code encoding
//!
//! The [`Handler`] trait return type is `Result<Vec<u8>, String>`,
//! which natively only expresses "ran OK with body" vs "internal
//! error". The engine needs to distinguish 404 (unknown clip), 409
//! (already replicated), and 400 (invalid args) too — so we encode
//! the desired HTTP status inside the `Err(String)` channel as a
//! JSON object `{"status":n,"error":code,"message":msg}` and
//! [`engine_rpc_response`] parses it back out when assembling the
//! `rpc_response` envelope. Bodies that fail to parse fall back to
//! HTTP 500 (`internal_error`) so a buggy handler can't mask itself
//! as a 200.

use std::sync::Arc;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use nexus_bus::BusExt;
use nexus_cloud_client::{
    AuditSink, DispatchError, EnvelopeContext, Handler, RejectReason, RpcDispatcher, VerifiedActor,
};
use nexus_cloud_protocol::v1::{Envelope, EnvelopeBody, RpcResponsePayload};
use nexus_store::{AuditActorKind, AuditOutcome, NewAuditEntry, Store};
use serde::{Deserialize, Serialize};
use serde_json::json;
#[cfg(test)]
use serde_json::Value;
use tokio::sync::Notify;
use tracing::{debug, info, warn};

use crate::cloud_audit::build_before_json;

/// Engine-side RPC handler. Owns the `Store` (for clip lookups
/// and audit), a `Notify` shared with the cold replicator (so the
/// Expedite fast-path can wake it immediately), and an HTTP client
/// pointed at the engine's own loopback admin API so every other
/// `/admin/*` envelope is forwarded verbatim to the local API
/// (Phase A Step 5 — see `handle_admin_passthrough`).
///
/// When `admin_secret` is `Some`, the passthrough mints a fresh
/// short-lived HS256 bearer per loopback request via
/// [`crate::admin_auth::mint_internal_passthrough_bearer`] and
/// attaches it as `Authorization: Bearer …`. This is required
/// whenever the engine has an admin secret configured (the M6
/// `auth.mode = "local"` default auto-provisions one), because
/// strict-mode then makes the bearer mandatory on every admin
/// write — the historic loopback bypass only applies when the
/// secret is unset. The dispatcher has already verified the
/// cloud-issued `actor_token` and the audit sink has already
/// recorded the cloud actor BEFORE this handler runs, so the
/// audit chain is preserved end-to-end.
pub struct EngineRpcHandler {
    pub store: Arc<Store>,
    pub replicator_kick: Arc<Notify>,
    /// `http://127.0.0.1:<port>` — derived from the engine's
    /// effective `server.api_bind`. Wrapped in `ArcSwap` so
    /// `main.rs` can update it after the boot-time runtime-setting
    /// override resolves (the supervisor that owns this handler
    /// runs before the listener actually binds).
    pub loopback_admin_base: Arc<ArcSwap<String>>,
    pub http_client: reqwest::Client,
    /// Snapshot of the engine's admin secret (loaded once at
    /// supervisor boot from `auth.admin_secret_path`). `None`
    /// when no secret is configured — in that case the engine's
    /// `admin_auth_layer` still allows loopback peers without a
    /// bearer (decision-matrix item 3). When `Some`, every
    /// loopback admin call must carry an HS256 bearer signed by
    /// this secret.
    pub admin_secret: Option<Arc<String>>,
    /// The live `[remote_access]` switch, shared with the tunnel's shell
    /// manager and `ApiState`. Only [`Self::handle_put_remote_access`]
    /// writes it.
    pub remote_access: Arc<crate::remote_shell::RemoteAccess>,
    /// SPEC-252 — the plate pipeline, for whether a mode other than off can
    /// run and to forget a camera set back to off.
    pub alpr: crate::alpr_worker::AlprHandle,
    /// Where a camera row this handler stores is announced.
    pub bus: Arc<dyn nexus_bus::Bus>,
    /// Holds the camera save lock (SPEC-088) a camera row write takes.
    pub frame_stats: Arc<nexus_pipeline::FrameStatsRegistry>,
}

/// Refusal when the cloud tries to switch remote access on for a box
/// whose owner opted out.
pub const CLOUD_MAY_NOT_ENABLE: &str =
    "the box owner has set [remote_access] cloud_may_enable = false on this appliance";

/// Granular handler error. Each variant maps to an HTTP status code
/// in [`Self::status`] and a wire `error` code in [`Self::code`].
/// Variants intentionally carry a `String` body — the caller stamps
/// it into the wire `message` field so the cloud handler / operator
/// has something specific to surface.
#[derive(Debug)]
pub enum EngineRpcError {
    NotFound(String),
    Conflict(String),
    BadRequest(String),
    Internal(String),
    /// SPEC-203 — the inner error plus the machine-readable `reason` the
    /// wire's `RpcErrorBody` carries where one status covers several causes.
    Because(Box<Self>, &'static str),
}

impl EngineRpcError {
    pub fn status(&self) -> u16 {
        match self {
            Self::NotFound(_) => 404,
            Self::Conflict(_) => 409,
            Self::BadRequest(_) => 400,
            Self::Internal(_) => 500,
            Self::Because(e, _) => e.status(),
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::Conflict(_) => "conflict",
            Self::BadRequest(_) => "bad_request",
            Self::Internal(_) => "internal_error",
            Self::Because(e, _) => e.code(),
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::NotFound(m) | Self::Conflict(m) | Self::BadRequest(m) | Self::Internal(m) => m,
            Self::Because(e, _) => e.message(),
        }
    }

    fn because(self, reason: &'static str) -> Self {
        Self::Because(Box::new(self), reason)
    }

    /// Encode the error as a JSON envelope the dispatcher round-trips
    /// through the `Result::Err` arm of [`Handler::handle`].
    pub fn into_wire_json(self) -> String {
        let wire = HandlerErrorWire {
            status: self.status(),
            error: self.code(),
            message: self.message().to_string(),
            reason: match &self {
                Self::Because(_, reason) => Some(reason),
                _ => None,
            },
        };
        // `serde_json::to_string` on the closed `HandlerErrorWire`
        // shape never fails — `unwrap_or_else` keeps the
        // engine on the fail-open path even if it somehow did.
        serde_json::to_string(&wire).unwrap_or_else(|_| {
            r#"{"status":500,"error":"internal_error","message":"serde failure"}"#.to_string()
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct HandlerErrorWire {
    status: u16,
    error: &'static str,
    #[serde(default)]
    message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
}

// Deserialize side uses a separate owned variant so we don't fight
// the `'static` lifetime on `error`.
#[derive(Debug, Deserialize)]
struct HandlerErrorWireOwned {
    status: u16,
    #[serde(default)]
    error: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    reason: Option<String>,
}

#[async_trait]
impl Handler for EngineRpcHandler {
    async fn handle(
        &self,
        _method: &str,
        envelope: EnvelopeContext<'_>,
        actor: &VerifiedActor,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>, String> {
        if !actor.allows_rpc(envelope, body, true) {
            return Err(
                EngineRpcError::NotFound("no handler for this path".to_string()).into_wire_json(),
            );
        }
        // Fast-path: the Expedite endpoint is implemented in-process
        // because it bumps a SQL priority + kicks the cold-replicator
        // `Notify` directly — going through the local admin API would
        // add an HTTP round-trip and a duplicate audit row for no
        // gain.
        if envelope.method.eq_ignore_ascii_case("POST") && is_expedite_path(envelope.path) {
            return self
                .handle_expedite(envelope.path, actor, body)
                .await
                .map_err(EngineRpcError::into_wire_json);
        }
        // The cloud's remote-access toggle is handled in-process and ONLY
        // here: the local admin API serves the GET but has no setter, so
        // only a verified shell.policy capability (or legacy Owner) can switch it.
        if envelope.method.eq_ignore_ascii_case("PUT") && is_remote_access_path(envelope.path) {
            return self
                .handle_put_remote_access(actor, body)
                .await
                .map_err(EngineRpcError::into_wire_json);
        }
        // SPEC-252 — a camera's ALPR mode is set only here: the local admin
        // API has no route that changes it.
        if envelope.method.eq_ignore_ascii_case("POST") {
            if let Some(camera) = alpr_mode_target(envelope.path) {
                return self
                    .handle_alpr_modes(camera, actor, body)
                    .await
                    .map_err(EngineRpcError::into_wire_json);
            }
        }
        // Phase A Step 5: every other `/admin/*` path is forwarded
        // verbatim to the engine's own local admin API. This unblocks
        // the full cloud-side administration & troubleshooting
        // surface (cameras CRUD, discovery, telemetry, network,
        // cloud enrollment, …) without hand-coding a matching arm
        // per endpoint on the engine side. See
        // `handle_admin_passthrough` for the wire-shape contract.
        if envelope.path.starts_with("/admin/") {
            return self.handle_admin_passthrough(envelope, actor, body).await;
        }
        Err(EngineRpcError::NotFound(format!(
            "no handler for {} {}",
            envelope.method, envelope.path
        ))
        .into_wire_json())
    }
}

impl EngineRpcHandler {
    /// Spawn the Phase 7.0a diagnostics collector for a verified
    /// `diag_collect`. Returns immediately — tarball assembly + SAS
    /// upload run on a detached task that emits exactly one terminal
    /// `diag_ready` envelope through `outbox` when done. The caller
    /// (the cloud-tunnel dispatch pump) has already verified the
    /// `actor_token` and gated on a privileged role.
    pub fn spawn_diag_collect(
        &self,
        payload: nexus_cloud_protocol::v1::DiagCollectPayload,
        outbox: Arc<nexus_cloud_client::TunnelOutbox>,
    ) {
        let http = self.http_client.clone();
        let loopback_admin_base = Arc::clone(&self.loopback_admin_base);
        let admin_secret = self.admin_secret.clone();
        tokio::spawn(async move {
            crate::diag_collect::run(http, loopback_admin_base, admin_secret, payload, outbox)
                .await;
        });
    }

    /// `PUT /admin/remote_access` `{"enabled": bool}` — switch remote
    /// access on or off live. Requires shell.policy or legacy Owner (NotFound
    /// like every other unauthorised arm). Switching on is refused while
    /// the box owner has `cloud_may_enable = false`; switching off is
    /// always allowed. The choice is persisted so it survives a restart.
    async fn handle_put_remote_access(
        &self,
        actor: &VerifiedActor,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>, EngineRpcError> {
        #[derive(Deserialize)]
        struct Req {
            enabled: bool,
        }
        if !actor
            .perm
            .as_deref()
            .map_or(actor.role == "owner", |permission| {
                permission == "shell.policy"
            })
        {
            return Err(EngineRpcError::NotFound(
                "no handler for this path".to_string(),
            ));
        }
        let req: Req = body
            .and_then(|b| serde_json::from_slice(b).ok())
            .ok_or_else(|| {
                EngineRpcError::BadRequest("body must be {\"enabled\": bool}".to_string())
            })?;
        if req.enabled && !self.remote_access.cloud_may_enable() {
            return Err(EngineRpcError::Conflict(CLOUD_MAY_NOT_ENABLE.to_string()));
        }
        // Load-time validation only covers `enabled = true` in nexus.toml,
        // so refuse to switch on a box whose target would make it a relay.
        // `admit` re-checks on every open as a backstop.
        if req.enabled && !self.remote_access.config().target_is_local() {
            return Err(EngineRpcError::Conflict(format!(
                "[remote_access] target '{}' is not a loopback or private address on this appliance",
                self.remote_access.config().target
            )));
        }
        // Serialise persist + apply so two concurrent PUTs cannot leave the
        // persisted and live values disagreeing.
        let _toggle = self.remote_access.lock_toggle().await;
        crate::admin_runtime::persist_remote_access_enabled(&self.store, req.enabled)
            .await
            .map_err(|e| EngineRpcError::Internal(format!("persist remote_access_enabled: {e}")))?;
        self.remote_access.set_enabled(req.enabled).await;
        info!(
            enabled = req.enabled,
            actor_sub = %actor.sub,
            "remote access switched by the cloud",
        );
        Ok(serde_json::to_vec(&self.remote_access.state()).unwrap_or_default())
    }

    /// SPEC-252 — `POST /admin/cameras/{id}/alpr-mode` `{"mode": m}` (one
    /// camera, `camera` is `Some`) and `POST /admin/alpr/modes`
    /// `{"modes": [{"edge_camera_id": id, "mode": m}]}` (`camera` is `None`).
    /// Each item stands alone: an unknown camera is listed and skipped (the
    /// one-camera path answers 404), shadow or live while the plate
    /// pipeline cannot run is refused, an unchanged mode writes nothing, and
    /// the rest are stored. Replies `{"changed": [ids], "unknown": [ids]}`, or
    /// a 409 naming why and the refused, changed and unknown ids when any
    /// item was refused.
    async fn handle_alpr_modes(
        &self,
        camera: Option<nexus_types::CameraId>,
        actor: &VerifiedActor,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>, EngineRpcError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct One {
            mode: nexus_config::AlprMode,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Item {
            edge_camera_id: nexus_types::CameraId,
            mode: nexus_config::AlprMode,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Bulk {
            modes: Vec<Item>,
        }
        if !actor
            .perm
            .as_deref()
            .map_or(is_priviledged_role(&actor.role), |permission| {
                permission == "settings.write"
            })
        {
            return Err(EngineRpcError::NotFound(
                "no handler for this path".to_string(),
            ));
        }
        let body = body.unwrap_or_default();
        let items: Vec<_> = match camera {
            Some(id) => serde_json::from_slice::<One>(body)
                .map(|one| vec![(id, one.mode)])
                .map_err(|_| {
                    EngineRpcError::BadRequest(
                        "body must be {\"mode\": \"off\" | \"shadow\" | \"live\"}".to_string(),
                    )
                })?,
            None => serde_json::from_slice::<Bulk>(body)
                .map(|bulk| {
                    bulk.modes
                        .into_iter()
                        .map(|item| (item.edge_camera_id, item.mode))
                        .collect()
                })
                .map_err(|_| {
                    EngineRpcError::BadRequest(
                        "body must be {\"modes\": [{\"edge_camera_id\": n, \"mode\": m}]}"
                            .to_string(),
                    )
                })?,
        };
        let unavailable = self.alpr.available().err();
        // SPEC-088 — read and written under the camera save lock, so no other
        // camera save lands between the read and the write and is set back.
        // Zones and the enabled flag are unchanged, so there is nothing to
        // request from the zone registry.
        let saving = self.frame_stats.zone_application().saves().write().await;
        let mut cameras = self
            .store
            .list_cameras()
            .await
            .map_err(|e| EngineRpcError::Internal(format!("list_cameras: {e}")))?;
        let (mut changed, mut unknown, mut refused) = (Vec::new(), Vec::new(), Vec::new());
        let mut told = Vec::new();
        for (id, mode) in items {
            match cameras.iter_mut().find(|c| c.id == id) {
                None => unknown.push(id),
                Some(_) if !mode.is_off() && unavailable.is_some() => refused.push(id),
                Some(cam) => {
                    told.push(id);
                    if cam.behavior.alpr_mode != mode && !changed.contains(&id) {
                        changed.push(id);
                    }
                    cam.behavior.alpr_mode = mode;
                }
            }
        }
        if let (Some(id), false) = (camera, unknown.is_empty()) {
            return Err(EngineRpcError::NotFound(format!("camera {id} not found"))
                .because("camera_not_found"));
        }
        let changed_cameras: Vec<_> = cameras.iter().filter(|c| changed.contains(&c.id)).collect();
        if !changed_cameras.is_empty() {
            let mut tx = self
                .store
                .begin_tx()
                .await
                .map_err(|e| EngineRpcError::Internal(format!("begin_tx: {e}")))?;
            for cam in &changed_cameras {
                self.store
                    .upsert_camera_tx(&mut tx, cam)
                    .await
                    .map_err(|e| EngineRpcError::Internal(format!("upsert_camera: {e}")))?;
            }
            Store::commit_tx(tx)
                .await
                .map_err(|e| EngineRpcError::Internal(format!("commit: {e}")))?;
        }
        // Under the save lock too, so the worker hears of two calls in the
        // order they were stored. Of an unchanged mode as well: a call cut off
        // after its commit left the worker untold, and the cloud sends it again.
        for cam in cameras.iter().filter(|c| told.contains(&c.id)) {
            self.alpr.set_live(
                cam.id,
                cam.behavior.alpr_mode == nexus_config::AlprMode::Live,
            );
            if cam.behavior.alpr_mode.is_off() {
                self.alpr.forget(cam.id);
            }
        }
        drop(saving);
        if !changed_cameras.is_empty() {
            // The reconciler applies the stored rows; the roster reports them.
            let _ = self
                .bus
                .publish(
                    nexus_bus::topic::CONFIG_CHANGED,
                    &json!({ "kind": "camera", "action": "upsert" }),
                )
                .await;
            info!(cameras = ?changed, actor_sub = %actor.sub, "alpr modes set by the cloud");
        }
        // The applied items stay applied; a refused one leaves the request
        // not applied, so the cloud sends it again.
        if let Some(reason) = unavailable.filter(|_| !refused.is_empty()) {
            return Err(EngineRpcError::Conflict(format!(
                "the plate pipeline cannot run on this appliance: {reason}; \
                 refused {refused:?}, changed {changed:?}, unknown {unknown:?}"
            ))
            .because(reason));
        }
        Ok(
            serde_json::to_vec(&json!({ "changed": changed, "unknown": unknown }))
                .unwrap_or_default(),
        )
    }

    async fn handle_expedite(
        &self,
        path: &str,
        actor: &VerifiedActor,
        _body: Option<&[u8]>,
    ) -> Result<Vec<u8>, EngineRpcError> {
        // Exact signed clip capability, or the legacy preset decision.
        // Keep the established NotFound response for unauthorized callers.
        if !actor
            .perm
            .as_deref()
            .map_or(is_priviledged_role(&actor.role), |permission| {
                permission == "clips.expedite"
            })
        {
            return Err(EngineRpcError::NotFound(
                "no handler for this path".to_string(),
            ));
        }

        let clip_id = parse_expedite_clip_id(path).ok_or_else(|| {
            EngineRpcError::BadRequest(format!("could not parse clip id from path {path:?}"))
        })?;

        let row = self
            .store
            .get_clip(clip_id)
            .await
            .map_err(|e| EngineRpcError::Internal(format!("get_clip: {e}")))?;

        let row = row.ok_or_else(|| {
            EngineRpcError::NotFound(format!("clip {clip_id} not found")).because("clip_not_found")
        })?;

        if row.cold_handle.is_some() {
            return Err(
                EngineRpcError::Conflict(format!("clip {clip_id} already replicated"))
                    .because("already_replicated"),
            );
        }
        if row.ended_at.is_none() {
            return Err(
                EngineRpcError::Conflict(format!("clip {clip_id} is still recording"))
                    .because("still_recording"),
            );
        }
        if row.sha256.is_none() {
            return Err(EngineRpcError::Conflict(format!(
                "clip {clip_id} has no integrity hash yet"
            ))
            .because("not_hashed"));
        }

        // Idempotent bump. `bump_clip_priority` returns false when
        // the row's priority is already >= the new value.
        let bumped = self
            .store
            .bump_clip_priority(clip_id, 1)
            .await
            .map_err(|e| EngineRpcError::Internal(format!("bump_clip_priority: {e}")))?;

        // Wake the cold replicator either way — even if the priority
        // was already 1 (e.g. the operator clicked twice), the
        // operator clearly wants this clip out now.
        self.replicator_kick.notify_one();

        let position = self
            .store
            .pending_cold_upload_position(clip_id)
            .await
            .map_err(|e| EngineRpcError::Internal(format!("pending_cold_upload_position: {e}")))?
            .unwrap_or(1);

        debug!(
            clip_id = clip_id,
            bumped = bumped,
            queue_position = position,
            actor_sub = %actor.sub,
            actor_role = %actor.role,
            "expedite_clip handled",
        );

        let body = json!({ "queue_position": position });
        Ok(serde_json::to_vec(&body).unwrap_or_default())
    }

    /// Forward an arbitrary `/admin/...` envelope to the engine's
    /// own loopback admin API. This is Phase A Step 5's generic
    /// proxy that replaces per-endpoint hand-routed arms.
    ///
    /// Wire contract:
    /// * Method: any of `GET`/`POST`/`PUT`/`PATCH`/`DELETE`.
    /// * Path: the cloud sends the `/admin/X` shorthand; the
    ///   engine's local admin API actually serves at
    ///   `/api/v1/admin/X` (because `api.rs::router` nests the
    ///   whole API under `/api`), so we prepend `/api/v1` before
    ///   firing the HTTP call.
    /// * Body: forwarded verbatim with `Content-Type:
    ///   application/json` (the cloud's outbound `forward_envelope`
    ///   only ever sends JSON bodies — see
    ///   `services/api-gateway/src/outbound.rs`).
    /// * Response: on `2xx` we return the body bytes as-is (the
    ///   dispatcher stamps `RpcResponsePayload::status = 200`,
    ///   smoothing `201/204` to `200`; the body content the cloud
    ///   actually consumes is preserved verbatim). On non-2xx we
    ///   round-trip the local API's `(status, error, message)`
    ///   through the existing `HandlerErrorWire` JSON envelope so
    ///   `parse_handler_error` reconstructs the right wire status
    ///   on the cloud side.
    ///
    /// Auth model: the dispatcher has already verified the
    /// cloud-issued `actor_token` upstream, and the audit sink has
    /// already recorded the cloud actor on a `cloud_rpc.<method>`
    /// row BEFORE this handler runs. When an admin secret is
    /// configured, `forward_admin_request` presents an in-process
    /// HS256 bearer whose `sub` is `system:rpc-passthrough:<actor
    /// sub>`, so the local admin handler's `audit_admin_action`
    /// row is labelled
    /// `system:legacy-admin:system:rpc-passthrough:<actor sub>` —
    /// both rows name the human. With no secret configured the
    /// loopback peer is trusted without a bearer (decision matrix
    /// item 3 in `admin_auth.rs`) and the engine-side row carries
    /// the dev-mode label `system:legacy-admin:dev-no-secret`,
    /// leaving the `cloud_rpc.*` row as the only one naming the
    /// human. Hard Rule 6 (R4c — every mutating cloud→edge RPC
    /// carries a verified `actor_token`) is satisfied by the
    /// upstream dispatcher check; we re-enforce a
    /// `priviledged_role` gate here as defence-in-depth.
    ///
    /// Non-JSON responses (e.g. live-frame JPEGs from
    /// `/cameras/:id/frames/latest`) MUST NOT travel through the
    /// `rpc_call` tunnel per Hard Rule 7 (SAS URLs for media). The
    /// dispatcher's `dispatch_envelope` falls back to a
    /// `String(utf8_lossy)` body when our return value doesn't
    /// parse as JSON, so binary responses do technically pass —
    /// but the cloud-side gateway will surface a 502 / "non_json_
    /// response" envelope to the caller and the UI is expected to
    /// use a separate media-relay path for those routes (TBD).
    async fn handle_admin_passthrough(
        &self,
        envelope: EnvelopeContext<'_>,
        actor: &VerifiedActor,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>, String> {
        // Enforce the verified action capability again at the side-effect
        // boundary. Tokens without a capability retain their preset gate.
        //
        // Read-only methods accept the synthesised `anonymous`
        // actor too — ARCHITECTURE.md §5.7 lets the cloud's
        // `send_read_rpc` omit `actor_token`, and the dispatcher
        // synthesises an `anonymous:cloud-read` actor in that case.
        // Legacy mutating tokens still require a privileged role.
        let is_safe = matches!(
            envelope.method.to_ascii_uppercase().as_str(),
            "GET" | "HEAD" | "OPTIONS"
        );
        let role_ok = if is_safe {
            is_read_capable_role(&actor.role)
        } else {
            is_priviledged_role(&actor.role)
        };
        if !actor.allows_rpc(envelope, body, role_ok) {
            return Err(
                EngineRpcError::NotFound("no handler for this path".to_string()).into_wire_json(),
            );
        }

        let base = self.loopback_admin_base.load();
        let result = forward_admin_request(
            &self.http_client,
            base.as_str(),
            envelope.method,
            envelope.path,
            body,
            self.admin_secret.as_deref().map(String::as_str),
            &actor.sub,
        )
        .await;

        match &result {
            Ok(bytes) => debug!(
                method = %envelope.method,
                path = %envelope.path,
                body_len = bytes.len(),
                actor_sub = %actor.sub,
                actor_role = %actor.role,
                "admin passthrough succeeded",
            ),
            Err(wire) => debug!(
                method = %envelope.method,
                path = %envelope.path,
                actor_sub = %actor.sub,
                actor_role = %actor.role,
                wire = %wire,
                "admin passthrough returned non-success",
            ),
        }

        result
    }
}

/// HTTP forwarding core for the cloud-tunnel admin passthrough.
/// Split out as a free function so the unit tests can exercise the
/// reqwest call against a stub axum server without standing up a
/// full `Store` + `Notify` + dispatcher.
///
/// Returns `Ok(body_bytes)` for any 2xx response (body forwarded
/// verbatim), or `Err(wire_json)` where `wire_json` is the
/// `HandlerErrorWire` envelope `parse_handler_error` round-trips
/// back into a `RpcResponsePayload` with the right status. The
/// caller layers a role gate on top — see
/// `EngineRpcHandler::handle_admin_passthrough`.
async fn forward_admin_request(
    http_client: &reqwest::Client,
    loopback_base: &str,
    method_str: &str,
    path: &str,
    body: Option<&[u8]>,
    admin_secret: Option<&str>,
    actor_sub: &str,
) -> Result<Vec<u8>, String> {
    let method = match method_str.to_ascii_uppercase().as_str() {
        "GET" => reqwest::Method::GET,
        "POST" => reqwest::Method::POST,
        "PUT" => reqwest::Method::PUT,
        "PATCH" => reqwest::Method::PATCH,
        "DELETE" => reqwest::Method::DELETE,
        other => {
            return Err(EngineRpcError::BadRequest(format!(
                "unsupported HTTP method for admin passthrough: {other}"
            ))
            .into_wire_json());
        }
    };

    // Cloud sends the `/admin/X` shorthand; local admin API serves
    // at `/api/v1/admin/X` (api.rs `.nest("/api", api)`).
    let url = format!("{}/api/v1{}", loopback_base.trim_end_matches('/'), path);

    let mut req = http_client.request(method, &url);
    if let Some(secret) = admin_secret {
        match crate::admin_auth::mint_internal_passthrough_bearer(secret, Some(actor_sub)) {
            Ok(token) => {
                req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"));
            }
            Err(e) => {
                warn!(
                    method = %method_str,
                    path = %path,
                    error = %e,
                    "admin passthrough: minting internal HS256 bearer failed",
                );
                return Err(EngineRpcError::Internal(format!(
                    "minting internal admin bearer failed: {e}"
                ))
                .into_wire_json());
            }
        }
    }
    if let Some(b) = body {
        req = req
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(b.to_vec());
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            warn!(
                method = %method_str,
                path = %path,
                // allow: span-cardinality url (loopback 127.0.0.1 admin URL the passthrough built itself; no userinfo, not a camera or sink location)
                url = %url,
                error = %e,
                "admin passthrough: loopback request failed",
            );
            return Err(
                EngineRpcError::Internal(format!("loopback admin call failed: {e}"))
                    .into_wire_json(),
            );
        }
    };

    let status = resp.status();
    let body_bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(e) => {
            warn!(
                method = %method_str,
                path = %path,
                error = %e,
                "admin passthrough: reading loopback response body failed",
            );
            return Err(EngineRpcError::Internal(format!(
                "reading loopback admin response body failed: {e}"
            ))
            .into_wire_json());
        }
    };

    if status.is_success() {
        return Ok(body_bytes.to_vec());
    }

    // Non-2xx: round-trip the local API's status + (error,
    // message) so `parse_handler_error` on the cloud side
    // reconstructs the right wire status. If the body is JSON
    // with `error`/`message` fields (the engine API's
    // convention via `ApiError`), reuse them; otherwise fall
    // back to a default code + lossy-utf8 body.
    let (code, message) = match serde_json::from_slice::<serde_json::Value>(&body_bytes) {
        Ok(v) => {
            let code = v
                .get("error")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| default_error_code(status.as_u16()).to_string());
            let msg = v
                .get("message")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| v.to_string());
            (code, msg)
        }
        Err(_) => (
            default_error_code(status.as_u16()).to_string(),
            String::from_utf8_lossy(&body_bytes).into_owned(),
        ),
    };

    Err(passthrough_error_wire(status.as_u16(), &code, &message))
}

/// Map a non-2xx HTTP status code to a stable wire `error` code
/// for the cloud-side response envelope. Used only when the local
/// admin API response body doesn't already carry an `error` field.
const fn default_error_code(status: u16) -> &'static str {
    match status {
        400 => "bad_request",
        401 => "unauthorized",
        403 => "forbidden",
        404 => "not_found",
        409 => "conflict",
        429 => "rate_limited",
        s if s >= 500 && s < 600 => "internal_error",
        _ => "edge_error",
    }
}

/// Encode a non-2xx passthrough response as the `HandlerErrorWire`
/// JSON envelope `parse_handler_error` round-trips back into a
/// `RpcResponsePayload`. We can't use `EngineRpcError::into_wire_
/// json` here because the engine-side enum is closed (NotFound /
/// Conflict / BadRequest / Internal) and we need to preserve
/// arbitrary local-API status codes (e.g. 403, 429, 503) verbatim.
fn passthrough_error_wire(status: u16, code: &str, message: &str) -> String {
    json!({
        "status": status,
        "error": code,
        "message": message,
    })
    .to_string()
}

/// Derive the engine's own loopback admin URL (e.g. `http://127.0.0.1:8089`)
/// from the configured / runtime-overridden `server.api_bind` string.
///
/// The cloud-tunnel admin passthrough always connects via `127.0.0.1`
/// regardless of what interface the listener is bound to: the
/// `admin_auth_layer` loopback bypass triggers on the connecting
/// peer's address, not on the listening address, so connecting via
/// loopback keeps the bypass valid even when the operator pinned
/// `api_bind` to a specific non-loopback interface (in which case
/// the passthrough naturally won't reach the listener and the
/// operator is on the hook for documenting that edge configuration).
///
/// Accepts both `host:port` and `IP:port` shapes. Falls back to the
/// engine's default port (8089) if parsing fails — the call sites
/// log a warn separately when this defaults engage.
pub fn loopback_admin_url_from_bind(bind: &str) -> String {
    // Prefer a strict `SocketAddr` parse (covers `0.0.0.0:8089`,
    // `127.0.0.1:8089`, `[::1]:8089`), then a fallback hostname-
    // style split on the last `:` to handle `localhost:8089` etc.
    let port = bind
        .parse::<std::net::SocketAddr>()
        .ok()
        .map(|sa| sa.port())
        .or_else(|| bind.rsplit(':').next().and_then(|p| p.parse::<u16>().ok()))
        .unwrap_or(8089);
    format!("http://127.0.0.1:{port}")
}

/// Audit sink that mirrors every cloud-initiated `rpc_call` into the
/// engine's local `audit_log` table.
///
/// Per Phase 1.7 design, the dispatcher calls
/// [`AuditSink::record`] AFTER verification succeeds and BEFORE the
/// handler runs, so a handler crash still leaves an audit trail.
/// Sink errors are logged and swallowed — an audit-store outage MUST
/// NOT block dispatch (Hard Rule 5 / fail-open).
pub struct EngineAuditSink {
    pub store: Arc<Store>,
}

#[async_trait]
impl AuditSink for EngineAuditSink {
    async fn record(&self, method: &str, envelope: EnvelopeContext<'_>, actor: &VerifiedActor) {
        let actor_kind = if actor.sub.starts_with("system:") {
            AuditActorKind::System
        } else {
            AuditActorKind::OidcUser
        };
        let action = format!("cloud_rpc.{method}");
        // For Expedite the cloud's path is
        // `/admin/clips/{edge_clip_id}/replicate`; the resource is
        // the clip itself.
        let (resource_kind, resource_id_owned) = if is_expedite_path(envelope.path) {
            (
                Some("clip"),
                parse_expedite_clip_id(envelope.path).map(|i| i.to_string()),
            )
        } else {
            (None, None)
        };
        let entry = NewAuditEntry {
            actor_kind: Some(actor_kind),
            actor_id: Some(actor.sub.as_str()),
            actor_label: actor.sub.as_str(),
            action: action.as_str(),
            resource_kind,
            resource_id: resource_id_owned.as_deref(),
            before_json: Some(&build_before_json(method, envelope, actor)),
            after_json: None,
            outcome: AuditOutcome::Success,
            ip: None,
            user_agent: Some(envelope.method),
        };
        if let Err(e) = self.store.record_audit_event_standalone(&entry).await {
            warn!(error = %e, "cloud rpc audit write failed; swallowing");
        }
    }
}

/// Run an inbound `rpc_call` envelope through the dispatcher and
/// build the matching `RpcResponsePayload`.
///
/// Maps:
/// - `Ok(payload)` → returned as-is (dispatcher already stamped
///   `status = 200`).
/// - `Err(DispatchError::Reject(_))` → `status = 401`,
///   `body = {"error": wire_code, "message": .. }`.
/// - `Err(DispatchError::Handler(json))` → parsed via
///   [`HandlerErrorWireOwned`] for `(status, error, message)`. If
///   the inner JSON doesn't parse, we fall through to status 500
///   `internal_error` so an undecoded payload never masquerades as
///   success.
pub async fn engine_rpc_response<H: Handler>(
    dispatcher: &RpcDispatcher<H>,
    env: &Envelope,
) -> RpcResponsePayload {
    match dispatcher.dispatch_envelope(env).await {
        Ok(payload) => payload,
        Err(DispatchError::Reject(reason)) => {
            // The wire body intentionally only carries `actor_token_missing`
            // vs `actor_token_invalid` (see `RejectReason::wire_code`) so an
            // attacker can't probe individual checks. Surface the granular
            // `InvalidReason` + the JWS `kid` to the local engine logs so the
            // operator can tell `UnknownKeyId` (kid mismatch / rotation drift
            // between enrollment-svc and entitlement-svc) from `BadSignature`
            // (ephemeral signer drift) from `PathMismatch` / `WrongCoreId`
            // (cloud-side bug) without having to attach a debugger.
            let (method, path, jws_kid) = if let EnvelopeBody::RpcCall(payload) = &env.body {
                (
                    payload.method.as_str(),
                    payload.path.as_str(),
                    payload
                        .actor_token
                        .as_deref()
                        .and_then(extract_jws_kid)
                        .unwrap_or_else(|| "<unextractable>".to_string()),
                )
            } else {
                ("<not-rpc-call>", "<not-rpc-call>", "<no-token>".to_string())
            };
            warn!(
                envelope_id = %env.meta.id,
                method = method,
                path = path,
                jws_kid = %jws_kid,
                wire_code = reason.wire_code(),
                reason = ?reason,
                "cloud->edge rpc rejected by actor_token verifier",
            );
            let body = json!({
                "error": reason.wire_code(),
                "message": reason.to_string(),
            });
            RpcResponsePayload {
                body,
                status: reject_status(reason) as u64,
            }
        }
        Err(DispatchError::Handler(msg)) => parse_handler_error(&msg),
    }
}

/// Pull the JWS `kid` header out of a compact JWT without verifying the
/// signature. Returns `None` if the token is malformed; logging-only —
/// the actual verification still happens in [`nexus_cloud_client::Verifier`].
fn extract_jws_kid(token: &str) -> Option<String> {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let header_b64 = token.split('.').next()?;
    let header_bytes = URL_SAFE_NO_PAD.decode(header_b64).ok()?;
    let header: serde_json::Value = serde_json::from_slice(&header_bytes).ok()?;
    header.get("kid")?.as_str().map(str::to_string)
}

/// Translate a [`RejectReason`] into the engine-stamped HTTP status
/// code on the wire. The dispatcher's own `wire_code` only
/// distinguishes `actor_token_missing` vs `actor_token_invalid`; both
/// ride on `status = 401` per Phase 1.7.
const fn reject_status(_: RejectReason) -> u16 {
    401
}

fn parse_handler_error(msg: &str) -> RpcResponsePayload {
    match serde_json::from_str::<HandlerErrorWireOwned>(msg) {
        Ok(parsed) => {
            let mut body = json!({
                "error": parsed.error,
                "message": parsed.message,
            });
            if let Some(reason) = parsed.reason {
                body["reason"] = serde_json::Value::String(reason);
            }
            RpcResponsePayload {
                status: u64::from(parsed.status),
                body,
            }
        }
        Err(_) => RpcResponsePayload {
            status: 500,
            body: json!({
                "error": "internal_error",
                "message": msg,
            }),
        },
    }
}

/// Parse the trailing `/admin/clips/{id}/replicate` path into the
/// matching `motion_clips.id`. Returns `None` for any other shape.
fn parse_expedite_clip_id(path: &str) -> Option<i64> {
    // Be liberal about a leading slash; the cloud always sends one,
    // but defensive against future call sites.
    let trimmed = path.strip_prefix('/').unwrap_or(path);
    let mut parts = trimmed.split('/');
    if parts.next()? != "admin" {
        return None;
    }
    if parts.next()? != "clips" {
        return None;
    }
    let id_str = parts.next()?;
    if parts.next()? != "replicate" {
        return None;
    }
    if parts.next().is_some() {
        return None;
    }
    id_str.parse::<i64>().ok()
}

/// Exact match for the remote-access toggle, tolerating one trailing slash.
pub(crate) fn is_remote_access_path(path: &str) -> bool {
    path.strip_suffix('/').unwrap_or(path) == "/admin/remote_access"
}

/// SPEC-252 — `Some(None)` for `/admin/alpr/modes`, `Some(Some(id))` for
/// `/admin/cameras/{id}/alpr-mode`, tolerating one trailing slash.
fn alpr_mode_target(path: &str) -> Option<Option<nexus_types::CameraId>> {
    let path = path.strip_suffix('/').unwrap_or(path);
    if path == "/admin/alpr/modes" {
        return Some(None);
    }
    let id = path
        .strip_prefix("/admin/cameras/")?
        .strip_suffix("/alpr-mode")?;
    id.parse().ok().map(Some)
}

fn is_expedite_path(path: &str) -> bool {
    parse_expedite_clip_id(path).is_some()
}

pub(crate) fn is_priviledged_role(role: &str) -> bool {
    matches!(role, "owner" | "admin" | "operator")
}

/// Role lattice for the read-side of the admin passthrough. Mirrors
/// the cloud's owner/admin/viewer gate on GETs, plus the synthesised
/// `anonymous` actor that the dispatcher hands us when the cloud's
/// `send_read_rpc` omits `actor_token` (ARCHITECTURE.md §5.7).
fn is_read_capable_role(role: &str) -> bool {
    matches!(
        role,
        "owner" | "admin" | "operator" | "viewer" | "anonymous"
    )
}

/// Build an outbound `rpc_response` envelope that replies to `req`
/// with `payload`. Shared by the cloud-tunnel dispatch pump and any
/// future inbound RPC test harness.
pub fn build_rpc_response_envelope(req: &Envelope, payload: RpcResponsePayload) -> Envelope {
    use nexus_cloud_protocol::v1::EnvelopeMeta;
    Envelope {
        meta: EnvelopeMeta {
            id: uuid::Uuid::now_v7().to_string(),
            in_reply_to: Some(req.meta.id.clone()),
            seq: None,
            trace: req.meta.trace.clone(),
            ts: chrono::Utc::now().to_rfc3339(),
            v: 1,
        },
        body: EnvelopeBody::RpcResponse(payload),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_expedite_clip_id() {
        assert_eq!(
            parse_expedite_clip_id("/admin/clips/42/replicate"),
            Some(42)
        );
        assert_eq!(
            parse_expedite_clip_id("admin/clips/100/replicate"),
            Some(100)
        );
        assert!(parse_expedite_clip_id("/admin/clips/abc/replicate").is_none());
        assert!(parse_expedite_clip_id("/admin/clips/42").is_none());
        assert!(parse_expedite_clip_id("/admin/clips/42/replicate/extra").is_none());
        assert!(parse_expedite_clip_id("/other/path").is_none());
    }

    #[test]
    fn handler_error_wire_roundtrip() {
        let err = EngineRpcError::Conflict("clip 7 already replicated".to_string());
        let wire = err.into_wire_json();
        let parsed: HandlerErrorWireOwned = serde_json::from_str(&wire).unwrap();
        assert_eq!(parsed.status, 409);
        assert_eq!(parsed.error, "conflict");
        assert_eq!(parsed.message, "clip 7 already replicated");
    }

    #[test]
    fn parse_handler_error_falls_back_to_500_on_garbage() {
        let resp = parse_handler_error("not json at all");
        assert_eq!(resp.status, 500);
        assert_eq!(
            resp.body.get("error").and_then(Value::as_str),
            Some("internal_error")
        );
        assert_eq!(
            resp.body.get("message").and_then(Value::as_str),
            Some("not json at all")
        );
    }

    #[test]
    fn parse_handler_error_status_round_trips() {
        let wire = EngineRpcError::NotFound("clip 99 not found".to_string()).into_wire_json();
        let resp = parse_handler_error(&wire);
        assert_eq!(resp.status, 404);
        assert_eq!(
            resp.body.get("error").and_then(Value::as_str),
            Some("not_found")
        );
        assert_eq!(
            resp.body.get("message").and_then(Value::as_str),
            Some("clip 99 not found")
        );
    }

    #[test]
    fn priviledged_role_gate() {
        assert!(is_priviledged_role("owner"));
        assert!(is_priviledged_role("admin"));
        assert!(is_priviledged_role("operator"));
        assert!(!is_priviledged_role("viewer"));
        assert!(!is_priviledged_role("system:foo"));
        assert!(!is_priviledged_role(""));
    }

    #[test]
    fn read_capable_role_gate() {
        // Mutating side: only privileged roles. Safe side: viewer +
        // synthesised `anonymous` actor are also allowed so the
        // dispatcher's token-less read carve-out (ARCHITECTURE §5.7)
        // doesn't trip the defence-in-depth gate.
        assert!(is_read_capable_role("owner"));
        assert!(is_read_capable_role("admin"));
        assert!(is_read_capable_role("operator"));
        assert!(is_read_capable_role("viewer"));
        assert!(is_read_capable_role("anonymous"));
        assert!(!is_read_capable_role("system:foo"));
        assert!(!is_read_capable_role(""));
    }

    #[test]
    fn loopback_admin_url_from_bind_parses_ipv4() {
        assert_eq!(
            loopback_admin_url_from_bind("0.0.0.0:8089"),
            "http://127.0.0.1:8089"
        );
        assert_eq!(
            loopback_admin_url_from_bind("127.0.0.1:8089"),
            "http://127.0.0.1:8089"
        );
        assert_eq!(
            loopback_admin_url_from_bind("192.168.1.10:9000"),
            "http://127.0.0.1:9000"
        );
    }

    #[test]
    fn loopback_admin_url_from_bind_parses_ipv6() {
        assert_eq!(
            loopback_admin_url_from_bind("[::]:8089"),
            "http://127.0.0.1:8089"
        );
        assert_eq!(
            loopback_admin_url_from_bind("[::1]:8089"),
            "http://127.0.0.1:8089"
        );
    }

    #[test]
    fn loopback_admin_url_from_bind_hostname_fallback() {
        // Hostname-style binds don't parse as SocketAddr, but the
        // rsplit fallback recovers the port.
        assert_eq!(
            loopback_admin_url_from_bind("localhost:8089"),
            "http://127.0.0.1:8089"
        );
    }

    #[test]
    fn loopback_admin_url_from_bind_default_port_on_garbage() {
        assert_eq!(
            loopback_admin_url_from_bind("not-a-bind"),
            "http://127.0.0.1:8089"
        );
        assert_eq!(loopback_admin_url_from_bind(""), "http://127.0.0.1:8089");
    }

    #[test]
    fn default_error_code_covers_common_codes() {
        assert_eq!(default_error_code(400), "bad_request");
        assert_eq!(default_error_code(401), "unauthorized");
        assert_eq!(default_error_code(403), "forbidden");
        assert_eq!(default_error_code(404), "not_found");
        assert_eq!(default_error_code(409), "conflict");
        assert_eq!(default_error_code(429), "rate_limited");
        assert_eq!(default_error_code(500), "internal_error");
        assert_eq!(default_error_code(503), "internal_error");
        assert_eq!(default_error_code(418), "edge_error");
    }

    #[test]
    fn passthrough_error_wire_round_trips_through_parse_handler_error() {
        // Passthrough preserves arbitrary local-API status codes
        // (e.g. 403, 503) end-to-end via the existing
        // `HandlerErrorWire` envelope.
        let wire = passthrough_error_wire(503, "service_unavailable", "store is offline");
        let resp = parse_handler_error(&wire);
        assert_eq!(resp.status, 503);
        assert_eq!(
            resp.body.get("error").and_then(Value::as_str),
            Some("service_unavailable")
        );
        assert_eq!(
            resp.body.get("message").and_then(Value::as_str),
            Some("store is offline")
        );
    }

    // --- integration tests for `forward_admin_request` against a
    //     stub axum server. These exercise the actual reqwest +
    //     HTTP round-trip path without standing up a `Store`.

    /// Spawn a tiny axum app on an OS-assigned port that mimics
    /// the engine's local admin API for a handful of paths the
    /// passthrough cares about. Returns the base URL the caller
    /// should pass as `loopback_base` (e.g. `http://127.0.0.1:NNNNN`).
    async fn spawn_admin_stub() -> (String, tokio::task::JoinHandle<()>) {
        use axum::extract::Path;
        use axum::http::StatusCode;
        use axum::routing::get;
        use axum::Json;
        use axum::Router;

        async fn list_cameras() -> Json<serde_json::Value> {
            Json(json!({ "cameras": [{"id": 1, "name": "cam-A"}] }))
        }

        async fn create_camera(
            Json(body): Json<serde_json::Value>,
        ) -> (StatusCode, Json<serde_json::Value>) {
            // Engine's create_camera returns 200 OK with the
            // populated CameraConfig (rowid assigned). Mimic that.
            let mut populated = body.clone();
            if let Some(obj) = populated.as_object_mut() {
                obj.insert("id".to_string(), json!(42));
            }
            (StatusCode::OK, Json(populated))
        }

        async fn delete_camera_not_found(
            Path(_id): Path<i64>,
        ) -> (StatusCode, Json<serde_json::Value>) {
            (
                StatusCode::NOT_FOUND,
                Json(json!({"error": "not_found", "message": "no such camera"})),
            )
        }

        async fn discovery_session_id_only_text(
        ) -> (StatusCode, [(&'static str, &'static str); 1], String) {
            // Non-JSON response body — exercises the lossy-utf8
            // fallback in forward_admin_request for non-2xx paths.
            (
                StatusCode::BAD_REQUEST,
                [("content-type", "text/plain")],
                "session expired".to_string(),
            )
        }

        let app = Router::new()
            // The stub server mounts under `/api/v1` so the
            // passthrough's `/api/v1` prefix lands on real routes.
            .nest(
                "/api/v1",
                Router::new()
                    .route("/admin/cameras", get(list_cameras).post(create_camera))
                    .route(
                        "/admin/cameras/{id}",
                        axum::routing::delete(delete_camera_not_found),
                    )
                    .route(
                        "/admin/discovery/sessions/{id}",
                        get(discovery_session_id_only_text),
                    ),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        // Tiny yield so the listener is ready when the test fires.
        tokio::task::yield_now().await;
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn forward_admin_request_get_2xx_round_trips_body() {
        let (base, _handle) = spawn_admin_stub().await;
        let client = reqwest::Client::new();
        let body = forward_admin_request(
            &client,
            &base,
            "GET",
            "/admin/cameras",
            None,
            None,
            "test-actor",
        )
        .await
        .expect("expected success");
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["cameras"][0]["id"], 1);
        assert_eq!(parsed["cameras"][0]["name"], "cam-A");
    }

    #[tokio::test]
    async fn forward_admin_request_post_with_body_returns_populated_response() {
        let (base, _handle) = spawn_admin_stub().await;
        let client = reqwest::Client::new();
        let body = serde_json::to_vec(&json!({"name": "cam-B"})).unwrap();
        let resp = forward_admin_request(
            &client,
            &base,
            "POST",
            "/admin/cameras",
            Some(body.as_slice()),
            None,
            "test-actor",
        )
        .await
        .expect("expected success");
        let parsed: serde_json::Value = serde_json::from_slice(&resp).unwrap();
        // The stub assigned id=42 on insert; the passthrough
        // forwarded the response body verbatim.
        assert_eq!(parsed["id"], 42);
        assert_eq!(parsed["name"], "cam-B");
    }

    #[tokio::test]
    async fn forward_admin_request_404_json_round_trips_status_and_message() {
        let (base, _handle) = spawn_admin_stub().await;
        let client = reqwest::Client::new();
        let wire = forward_admin_request(
            &client,
            &base,
            "DELETE",
            "/admin/cameras/999",
            None,
            None,
            "test-actor",
        )
        .await
        .expect_err("expected 404");
        // Round-trip the wire JSON back into a RpcResponsePayload
        // the way the dispatcher does on the way out.
        let resp = parse_handler_error(&wire);
        assert_eq!(resp.status, 404);
        assert_eq!(
            resp.body.get("error").and_then(Value::as_str),
            Some("not_found")
        );
        assert_eq!(
            resp.body.get("message").and_then(Value::as_str),
            Some("no such camera")
        );
    }

    #[tokio::test]
    async fn forward_admin_request_non_json_error_body_falls_back_to_default_code() {
        let (base, _handle) = spawn_admin_stub().await;
        let client = reqwest::Client::new();
        let wire = forward_admin_request(
            &client,
            &base,
            "GET",
            "/admin/discovery/sessions/abc",
            None,
            None,
            "test-actor",
        )
        .await
        .expect_err("expected non-2xx");
        let resp = parse_handler_error(&wire);
        assert_eq!(resp.status, 400);
        assert_eq!(
            resp.body.get("error").and_then(Value::as_str),
            Some("bad_request")
        );
        // Non-JSON body is round-tripped as lossy-utf8 string.
        assert_eq!(
            resp.body.get("message").and_then(Value::as_str),
            Some("session expired")
        );
    }

    #[tokio::test]
    async fn forward_admin_request_unknown_method_returns_bad_request_wire() {
        let (base, _handle) = spawn_admin_stub().await;
        let client = reqwest::Client::new();
        let wire = forward_admin_request(
            &client,
            &base,
            "OPTIONS",
            "/admin/cameras",
            None,
            None,
            "test-actor",
        )
        .await
        .expect_err("OPTIONS not supported by passthrough");
        let resp = parse_handler_error(&wire);
        assert_eq!(resp.status, 400);
        assert_eq!(
            resp.body.get("error").and_then(Value::as_str),
            Some("bad_request")
        );
    }

    #[tokio::test]
    async fn forward_admin_request_connection_refused_maps_to_internal_500() {
        // Use a port nothing is bound to (high range; chance of
        // collision is negligible) — reqwest returns
        // ConnectionRefused / Network error, which the
        // passthrough wraps in `Internal(500)`.
        let client = reqwest::Client::new();
        let wire = forward_admin_request(
            &client,
            "http://127.0.0.1:1", // port 1 is privileged + unbound
            "GET",
            "/admin/cameras",
            None,
            None,
            "test-actor",
        )
        .await
        .expect_err("expected connection error");
        let resp = parse_handler_error(&wire);
        assert_eq!(resp.status, 500);
        assert_eq!(
            resp.body.get("error").and_then(Value::as_str),
            Some("internal_error")
        );
    }

    /// Regression for the v0.1.41 production 401 — when the
    /// engine has an admin secret configured (the M6 `auth.mode
    /// = "local"` default auto-provisions one), the loopback
    /// admin API enforces JWT-or-bust and rejects bare loopback
    /// requests. The passthrough must mint and present an HS256
    /// bearer signed with the same secret on every call.
    #[tokio::test]
    async fn forward_admin_request_with_secret_attaches_internal_bearer() {
        use axum::extract::Request as AxumRequest;
        use axum::http::StatusCode;
        use axum::routing::post;
        use axum::Json;
        use axum::Router;
        use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};

        const TEST_SECRET: &str = "shared-with-admin-auth-do-not-leak";

        async fn echo_auth(req: AxumRequest) -> (StatusCode, Json<serde_json::Value>) {
            let auth = req
                .headers()
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            (StatusCode::OK, Json(json!({ "authorization": auth })))
        }

        let app = Router::new().nest(
            "/api/v1",
            Router::new().route("/admin/echo-auth", post(echo_auth)),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        tokio::task::yield_now().await;
        let base = format!("http://{addr}");

        let client = reqwest::Client::new();
        let body = forward_admin_request(
            &client,
            &base,
            "POST",
            "/admin/echo-auth",
            Some(b"{}"),
            Some(TEST_SECRET),
            "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c100",
        )
        .await
        .expect("expected success");
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let auth = parsed["authorization"]
            .as_str()
            .expect("Authorization header should have been forwarded");
        let token = auth
            .strip_prefix("Bearer ")
            .expect("expected Bearer scheme");

        // Verify the engine signed it with the same secret and
        // tagged the sub as the documented system principal acting
        // for the verified cloud actor.
        #[derive(serde::Deserialize)]
        struct Claims {
            sub: String,
            #[allow(dead_code)]
            exp: u64,
        }
        let mut validation = Validation::new(Algorithm::HS256);
        validation.leeway = 30;
        let decoded = decode::<Claims>(
            token,
            &DecodingKey::from_secret(TEST_SECRET.as_bytes()),
            &validation,
        )
        .expect("token should verify against the same secret");
        assert_eq!(
            decoded.claims.sub,
            "system:rpc-passthrough:0190f7be-7c6a-7d4f-8f01-d9b1f0c0c100"
        );
    }

    /// When no admin secret is configured, the passthrough must
    /// NOT attach an Authorization header — the engine relies on
    /// the `admin_auth_layer` loopback bypass (decision-matrix
    /// item 3) in that mode.
    #[tokio::test]
    async fn forward_admin_request_without_secret_omits_authorization() {
        use axum::extract::Request as AxumRequest;
        use axum::http::StatusCode;
        use axum::routing::post;
        use axum::Json;
        use axum::Router;

        async fn echo_auth(req: AxumRequest) -> (StatusCode, Json<serde_json::Value>) {
            let auth = req
                .headers()
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            (StatusCode::OK, Json(json!({ "authorization": auth })))
        }

        let app = Router::new().nest(
            "/api/v1",
            Router::new().route("/admin/echo-auth", post(echo_auth)),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        tokio::task::yield_now().await;
        let base = format!("http://{addr}");

        let client = reqwest::Client::new();
        let body = forward_admin_request(
            &client,
            &base,
            "POST",
            "/admin/echo-auth",
            Some(b"{}"),
            None,
            "test-actor",
        )
        .await
        .expect("expected success");
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(parsed["authorization"].is_null());
    }

    /// edge-core #378 / R4c: a cloud camera edit writes the `cloud_rpc.*`
    /// row naming the human, and the local admin API's own mutation row.
    /// That second row must name the human too — before, it read
    /// `system:legacy-admin:legacy`, linked to the first only by timestamp.
    #[tokio::test]
    async fn cloud_passthrough_write_names_the_verified_actor_on_the_mutation_row() {
        use crate::admin_auth::AdminAuthState;
        use crate::auth::admin_audit::test_support;

        const SECRET: &str = "shared-with-admin-auth-do-not-leak";
        let (base, store, _dir) = test_support::spawn_audited_admin_api(
            AdminAuthState::from_secret_bytes(Some(SECRET.as_bytes()), false),
        )
        .await;
        let handler = EngineRpcHandler {
            store: store.clone(),
            replicator_kick: Arc::new(Notify::new()),
            loopback_admin_base: Arc::new(ArcSwap::from_pointee(base)),
            http_client: reqwest::Client::new(),
            admin_secret: Some(Arc::new(SECRET.to_string())),
            remote_access: Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            alpr: crate::alpr_worker::AlprWorker::spawn(None, Some("cpu")).1,
            bus: Arc::new(nexus_bus::BroadcastBus::new(16)),
            frame_stats: Arc::new(nexus_pipeline::FrameStatsRegistry::new()),
        };
        let actor = VerifiedActor {
            sub: "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c100".into(),
            role: "operator".into(),
            jti: "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c101".into(),
            org_id: "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c102".into(),
            actor_org_id: None,
            perm: None,
        };

        handler
            .handle(
                "PUT /admin/cameras/47",
                EnvelopeContext {
                    method: "PUT",
                    path: "/admin/cameras/47",
                },
                &actor,
                Some(b"{}"),
            )
            .await
            .expect("passthrough succeeds");

        let row = test_support::only_camera_row(&store, "47").await;
        assert_eq!(row.action, "camera.upsert");
        assert_eq!(
            row.actor_label,
            "system:legacy-admin:system:rpc-passthrough:0190f7be-7c6a-7d4f-8f01-d9b1f0c0c100"
        );
    }

    // ── PUT /admin/remote_access ──────────────────────────────────

    async fn remote_access_handler(
        cloud_may_enable: bool,
        enabled: bool,
    ) -> (
        EngineRpcHandler,
        Arc<crate::remote_shell::RemoteAccess>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: std::path::PathBuf::from("/tmp/unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        let access = Arc::new(crate::remote_shell::RemoteAccess::new(
            nexus_config::RemoteAccessConfig {
                cloud_may_enable,
                ..Default::default()
            },
            enabled,
        ));
        let handler = EngineRpcHandler {
            store,
            replicator_kick: Arc::new(Notify::new()),
            loopback_admin_base: Arc::new(ArcSwap::from_pointee("http://127.0.0.1:1".to_string())),
            http_client: reqwest::Client::new(),
            admin_secret: None,
            remote_access: Arc::clone(&access),
            alpr: crate::alpr_worker::AlprWorker::spawn(None, Some("cpu")).1,
            bus: Arc::new(nexus_bus::BroadcastBus::new(16)),
            frame_stats: Arc::new(nexus_pipeline::FrameStatsRegistry::new()),
        };
        (handler, access, dir)
    }

    fn actor_with_role(role: &str) -> VerifiedActor {
        VerifiedActor {
            sub: "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c200".into(),
            role: role.into(),
            jti: "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c201".into(),
            org_id: "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c202".into(),
            actor_org_id: None,
            perm: None,
        }
    }

    async fn put_remote_access(
        handler: &EngineRpcHandler,
        role: &str,
        path: &str,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        handler
            .handle(
                "PUT",
                EnvelopeContext {
                    method: "put",
                    path,
                },
                &actor_with_role(role),
                Some(body),
            )
            .await
    }

    fn wire_status(err: &str) -> u64 {
        serde_json::from_str::<Value>(err).unwrap()["status"]
            .as_u64()
            .unwrap()
    }

    /// Phase 11.E2: the sink the tunnel wires must put the rpc path, and the
    /// org a station operator acted for, into `before_json`. It wrote `None`,
    /// so the box's own audit never named who the human was working for.
    #[tokio::test]
    async fn audit_row_records_the_path_and_the_acting_org_only_when_set() {
        let (handler, _access, _dir) = remote_access_handler(false, false).await;
        let sink = EngineAuditSink {
            store: Arc::clone(&handler.store),
        };
        let station = VerifiedActor {
            actor_org_id: Some("0190f7be-7c6a-7d4f-8f01-d9b1f0c0c999".into()),
            ..actor_with_role("operator")
        };
        for (method, path, actor) in [
            // A query can carry a SAS signature; it never reaches the row.
            ("station", "/admin/cameras/7?sig=s3cret&se=2026", station),
            ("ordinary", "/admin/cameras/8", actor_with_role("operator")),
        ] {
            sink.record(
                method,
                EnvelopeContext {
                    method: "PUT",
                    path,
                },
                &actor,
            )
            .await;
        }

        let rows = handler
            .store
            .list_audit_filtered(&nexus_store::audit::AuditFilter::default(), 10, 0)
            .await
            .unwrap();
        let before = |action: &str| -> Value {
            let row = rows.iter().find(|r| r.action == action).unwrap();
            serde_json::from_str(row.before_json.as_deref().expect("before_json")).unwrap()
        };
        let station = before("cloud_rpc.station");
        assert_eq!(station["path"], "/admin/cameras/7");
        assert_eq!(
            station["actor_org_id"],
            "0190f7be-7c6a-7d4f-8f01-d9b1f0c0c999"
        );
        let ordinary = before("cloud_rpc.ordinary");
        assert_eq!(ordinary["path"], "/admin/cameras/8");
        assert!(ordinary.get("actor_org_id").is_none(), "{ordinary}");
    }

    #[test]
    fn remote_access_path_is_exact_with_an_optional_trailing_slash() {
        assert!(is_remote_access_path("/admin/remote_access"));
        assert!(is_remote_access_path("/admin/remote_access/"));
        assert!(!is_remote_access_path("/admin/remote_access/x"));
        assert!(!is_remote_access_path("/admin/remote-access"));
        assert!(!is_remote_access_path("/admin/remote_access//"));
    }

    #[tokio::test]
    async fn remote_access_owner_enable_applies_live_and_persists() {
        let (handler, access, _dir) = remote_access_handler(true, false).await;
        let body = put_remote_access(
            &handler,
            "owner",
            "/admin/remote_access",
            br#"{"enabled":true}"#,
        )
        .await
        .expect("owner enable succeeds");
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v, json!({ "enabled": true, "cloud_may_enable": true }));
        assert!(access.is_enabled());
        assert_eq!(
            crate::admin_runtime::read_persisted_remote_access_enabled(&handler.store).await,
            Some(true)
        );
    }

    #[tokio::test]
    async fn remote_access_non_owner_is_not_found_and_changes_nothing() {
        for role in ["admin", "operator", "viewer", "anonymous"] {
            let (handler, access, _dir) = remote_access_handler(true, false).await;
            let err = put_remote_access(
                &handler,
                role,
                "/admin/remote_access/",
                br#"{"enabled":true}"#,
            )
            .await
            .expect_err("non-owner refused");
            assert_eq!(wire_status(&err), 404, "{role}");
            assert!(!access.is_enabled(), "{role}");
            assert_eq!(
                crate::admin_runtime::read_persisted_remote_access_enabled(&handler.store).await,
                None,
                "{role}"
            );
        }
    }

    #[tokio::test]
    async fn remote_access_bad_body_is_bad_request() {
        let (handler, _access, _dir) = remote_access_handler(true, false).await;
        for body in [&b"not json"[..], br#"{"enabled":"yes"}"#, b"{}"] {
            let err = put_remote_access(&handler, "owner", "/admin/remote_access", body)
                .await
                .expect_err("bad body refused");
            assert_eq!(wire_status(&err), 400);
        }
    }

    #[tokio::test]
    async fn remote_access_enable_is_conflict_when_owner_opted_out() {
        let (handler, access, _dir) = remote_access_handler(false, false).await;
        let err = put_remote_access(
            &handler,
            "owner",
            "/admin/remote_access",
            br#"{"enabled":true}"#,
        )
        .await
        .expect_err("opted-out box refuses a cloud enable");
        let v: Value = serde_json::from_str(&err).unwrap();
        assert_eq!(v["status"], json!(409));
        assert_eq!(v["message"], json!(CLOUD_MAY_NOT_ENABLE));
        assert!(!access.is_enabled());
        assert_eq!(
            crate::admin_runtime::read_persisted_remote_access_enabled(&handler.store).await,
            None
        );
    }

    #[tokio::test]
    async fn remote_access_enable_is_conflict_for_a_public_target() {
        let (mut handler, _unused, _dir) = remote_access_handler(true, false).await;
        let access = Arc::new(crate::remote_shell::RemoteAccess::new(
            nexus_config::RemoteAccessConfig {
                target: "8.8.8.8:22".to_string(),
                ..Default::default()
            },
            false,
        ));
        handler.remote_access = Arc::clone(&access);
        let err = put_remote_access(
            &handler,
            "owner",
            "/admin/remote_access",
            br#"{"enabled":true}"#,
        )
        .await
        .expect_err("a public target is never cloud-enabled");
        let v: Value = serde_json::from_str(&err).unwrap();
        assert_eq!(v["status"], json!(409));
        assert_eq!(
            v["message"],
            json!(
                "[remote_access] target '8.8.8.8:22' is not a loopback or private address on this appliance"
            )
        );
        assert!(!access.is_enabled());
        assert_eq!(
            crate::admin_runtime::read_persisted_remote_access_enabled(&handler.store).await,
            None
        );
    }

    #[tokio::test]
    async fn remote_access_disable_is_allowed_when_opted_out_and_closes_sessions() {
        let (handler, access, _dir) = remote_access_handler(false, true).await;
        let manager = crate::remote_shell::tests::attached_manager(&access);
        let mut cancel = manager.insert_test_session("s-1");

        let body = put_remote_access(
            &handler,
            "owner",
            "/admin/remote_access",
            br#"{"enabled":false}"#,
        )
        .await
        .expect("disable is always allowed");
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v, json!({ "enabled": false, "cloud_may_enable": false }));
        assert!(!access.is_enabled());
        assert!(cancel.try_recv().is_ok(), "live session cancelled");
        assert_eq!(
            manager.test_stop_reason("s-1"),
            Some("disabled_on_core"),
            "a cloud disable reports disabled_on_core"
        );
        assert_eq!(
            crate::admin_runtime::read_persisted_remote_access_enabled(&handler.store).await,
            Some(false)
        );
    }

    /// Two concurrent opposite toggles end with the persisted value and the
    /// live switch agreeing, whichever wins. Spawned on a multi-thread
    /// runtime so the two PUTs really interleave.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remote_access_concurrent_toggles_leave_persisted_equal_to_live() {
        let (handler, access, _dir) = remote_access_handler(true, false).await;
        let handler = Arc::new(handler);
        for _ in 0..2000 {
            let put = |body: &'static [u8]| {
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    put_remote_access(&h, "owner", "/admin/remote_access", body).await
                })
            };
            let (a, b) = tokio::join!(put(br#"{"enabled":true}"#), put(br#"{"enabled":false}"#));
            a.unwrap().expect("enable succeeds");
            b.unwrap().expect("disable succeeds");
            assert_eq!(
                crate::admin_runtime::read_persisted_remote_access_enabled(&handler.store).await,
                Some(access.is_enabled())
            );
        }
    }
    fn signed_test_token(
        key: &ed25519_dalek::SigningKey,
        role: &str,
        permission: Option<&str>,
        method: &str,
        path: &str,
    ) -> String {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        use ed25519_dalek::Signer as _;
        let now = chrono::Utc::now().timestamp();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA","kid":"test"}"#);
        let claims = json!({"iss":"test","aud":"nexus-edge-rpc","sub":"human", "role":role,"perm":permission,"jti":uuid::Uuid::now_v7().to_string(),"core_id":"core","org_id":"org","http_method":method,"path":path,"iat":now-1,"exp":now+60});
        let input = format!(
            "{header}.{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap())
        );
        format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(key.sign(input.as_bytes()).to_bytes())
        )
    }

    fn signed_test_dispatcher(
        handler: EngineRpcHandler,
    ) -> (ed25519_dalek::SigningKey, RpcDispatcher<EngineRpcHandler>) {
        let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
        let verifier = nexus_cloud_client::actor_token::VerifierBuilder::new("core")
            .trusted_key(nexus_cloud_client::actor_token::TrustedKey {
                kid: "test".to_string(),
                key: key.verifying_key(),
            })
            .build()
            .unwrap();
        (
            key,
            RpcDispatcher::new(
                verifier,
                nexus_cloud_client::dispatcher::SystemMethodPolicy::default(),
                handler,
            ),
        )
    }

    #[tokio::test]
    async fn signed_permissions_gate_real_engine_forwarding_without_promoting_viewers() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let captured = calls.clone();
        let app = axum::Router::new().fallback(move || {
            captured.fetch_add(1, Ordering::SeqCst);
            async { axum::Json(json!({"ok":true})) }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let (mut handler, _, _dir) = remote_access_handler(true, false).await;
        handler.loopback_admin_base = Arc::new(ArcSwap::from_pointee(base));
        let (key, dispatcher) = signed_test_dispatcher(handler);
        for (role, permission, method, path, body, allowed) in [
            (
                "viewer",
                Some("settings.write"),
                "PUT",
                "/admin/cameras/1",
                json!({"camera_id":1}),
                true,
            ),
            (
                "owner",
                Some("live.ptz"),
                "PUT",
                "/admin/cameras/1",
                json!({}),
                false,
            ),
            (
                "owner",
                Some("settings.write"),
                "PUT",
                "/admin/cameras/1",
                json!({"camera_id":2}),
                false,
            ),
            (
                "viewer",
                Some("live.ptz"),
                "POST",
                "/admin/cameras/1/ptz",
                json!({"action":"set_home"}),
                false,
            ),
            (
                "viewer",
                Some("settings.write"),
                "POST",
                "/admin/cameras/1/ptz",
                json!({"action":"set_home"}),
                true,
            ),
            (
                "viewer",
                Some("live.ptz"),
                "POST",
                "/admin/cameras/1/ptz",
                json!({"action":"move"}),
                true,
            ),
            (
                "viewer",
                Some("fleet.firmware"),
                "POST",
                "/admin/cameras/1/firmware:upgrade",
                json!({}),
                true,
            ),
            (
                "owner",
                Some("settings.write"),
                "POST",
                "/admin/cameras/1/firmware:upgrade",
                json!({}),
                false,
            ),
            (
                "viewer",
                Some("settings.network"),
                "PUT",
                "/admin/cameras/1/network/interface",
                json!({}),
                true,
            ),
            (
                "owner",
                Some("settings.write"),
                "PUT",
                "/admin/network/plan",
                json!({}),
                false,
            ),
            ("viewer", None, "PUT", "/admin/cameras/1", json!({}), false),
            ("owner", None, "PUT", "/admin/cameras/1", json!({}), true),
            // A legacy (perm-less) token never reaches an opaque or unmapped
            // mutating route, whatever its role.
            ("owner", None, "POST", "/admin/proxy", json!({}), false),
            (
                "owner",
                None,
                "POST",
                "/admin/cameras/1/onvif/raw",
                json!({}),
                false,
            ),
            ("owner", None, "POST", "/admin/unmapped", json!({}), false),
            // The cloud's core rename and core delete sign cores.manage.
            (
                "viewer",
                Some("cores.manage"),
                "PUT",
                "/admin/server/identity",
                json!({}),
                true,
            ),
            (
                "viewer",
                Some("cores.manage"),
                "DELETE",
                "/admin/cloud/enrollment",
                json!({}),
                true,
            ),
            (
                "owner",
                Some("cores.manage"),
                "PUT",
                "/admin/server/bind",
                json!({}),
                false,
            ),
        ] {
            let token = signed_test_token(&key, role, permission, method, path);
            let result = dispatcher
                .dispatch(
                    "admin_write",
                    EnvelopeContext { method, path },
                    Some(&token),
                    Some(&serde_json::to_vec(&body).unwrap()),
                )
                .await;
            assert_eq!(
                result.is_ok(),
                allowed,
                "{role} {permission:?} {method} {path} {body}: {result:?}"
            );
            assert_eq!(
                calls.swap(0, Ordering::SeqCst),
                usize::from(allowed),
                "denied calls must never reach loopback handlers"
            );
        }
        // Tokenless safe reads keep the existing local/read-only contract.
        assert!(dispatcher
            .dispatch(
                "read",
                EnvelopeContext {
                    method: "GET",
                    path: "/admin/cameras"
                },
                None,
                None
            )
            .await
            .is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn signed_shell_policy_controls_the_real_persisted_switch() {
        let (handler, access, _dir) = remote_access_handler(true, false).await;
        let (key, dispatcher) = signed_test_dispatcher(handler);
        let envelope = EnvelopeContext {
            method: "PUT",
            path: "/admin/remote_access",
        };
        for permission in [Some("settings.write"), Some("unknown.permission")] {
            let token =
                signed_test_token(&key, "owner", permission, envelope.method, envelope.path);
            assert!(dispatcher
                .dispatch(
                    "remote_access",
                    envelope,
                    Some(&token),
                    Some(br#"{"enabled":true}"#)
                )
                .await
                .is_err());
            assert!(!access.is_enabled());
            assert_eq!(
                crate::admin_runtime::read_persisted_remote_access_enabled(
                    &dispatcher.handler().store
                )
                .await,
                None
            );
        }
        let token = signed_test_token(
            &key,
            "viewer",
            Some("shell.policy"),
            envelope.method,
            envelope.path,
        );
        dispatcher
            .dispatch(
                "remote_access",
                envelope,
                Some(&token),
                Some(br#"{"enabled":true}"#),
            )
            .await
            .unwrap();
        assert!(access.is_enabled());
        assert_eq!(
            crate::admin_runtime::read_persisted_remote_access_enabled(&dispatcher.handler().store)
                .await,
            Some(true)
        );
    }

    // ── SPEC-203: why an expedite was refused ───────────────────────

    fn expediter() -> VerifiedActor {
        VerifiedActor {
            perm: Some("clips.expedite".into()),
            ..actor_with_role("viewer")
        }
    }

    /// POST the expedite for `clip_id`; the refusal as the cloud sees it.
    async fn expedite_refusal(
        handler: &EngineRpcHandler,
        actor: &VerifiedActor,
        clip_id: i64,
    ) -> RpcResponsePayload {
        let path = format!("/admin/clips/{clip_id}/replicate");
        let err = handler
            .handle(
                "POST",
                EnvelopeContext {
                    method: "POST",
                    path: &path,
                },
                actor,
                None,
            )
            .await
            .expect_err("refused");
        parse_handler_error(&err)
    }

    /// A clip on a fresh camera 1, closed with `sha256` when `closed`.
    async fn expedite_clip(store: &Store, closed: Option<Option<String>>) -> i64 {
        store
            .upsert_camera(&nexus_config::CameraConfig {
                id: 1,
                name: "cam1".into(),
                ingest: nexus_config::CameraIngest {
                    url: url::Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: nexus_config::CameraDetector {
                    prompts: vec![],
                    visual_prompts: vec![],
                    model_override: None,
                },
                behavior: Default::default(),
                onvif: Default::default(),
                talk_down: Default::default(),
                zones: vec![],
            })
            .await
            .unwrap();
        let started = chrono::Utc::now() - chrono::Duration::minutes(5);
        let id = store
            .open_clip(&nexus_store::NewClip {
                camera_id: 1,
                started_at: started,
                hot_path: "1/a.mp4".into(),
                codec: "h264".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        if let Some(sha256) = closed {
            store
                .close_clip(
                    id,
                    &nexus_store::ClipClose {
                        ended_at: chrono::Utc::now(),
                        duration_ms: 1000,
                        size_bytes: 10,
                        hot_path: None,
                        sha256,
                    },
                )
                .await
                .unwrap();
        }
        id
    }

    fn assert_refusal(resp: &RpcResponsePayload, status: u64, reason: Option<&str>) {
        assert_eq!(resp.status, status, "{resp:?}");
        assert_eq!(
            resp.body.get("reason").and_then(Value::as_str),
            reason,
            "{resp:?}"
        );
        // The body is the wire's RpcErrorBody.
        serde_json::from_value::<nexus_cloud_protocol::v1::RpcErrorBody>(resp.body.clone())
            .unwrap();
    }

    #[tokio::test]
    async fn expedite_of_an_unknown_clip_says_clip_not_found() {
        let (handler, _access, _dir) = remote_access_handler(false, false).await;
        let resp = expedite_refusal(&handler, &expediter(), 999).await;
        assert_refusal(&resp, 404, Some("clip_not_found"));
        assert_eq!(resp.body["message"], "clip 999 not found");
    }

    #[tokio::test]
    async fn expedite_of_a_replicated_clip_says_already_replicated() {
        let (handler, _access, _dir) = remote_access_handler(false, false).await;
        let id = expedite_clip(&handler.store, Some(Some("a".repeat(64)))).await;
        handler
            .store
            .upsert_storage_backend("cold", "lan", "{\"root\":\"/tmp/c\"}")
            .await
            .unwrap();
        handler
            .store
            .mark_cold_replicated(
                id,
                &nexus_store::ClipColdMark {
                    cold_handle: "cold".into(),
                    cold_path: "1/a.mp4".into(),
                    cold_uploaded_at: chrono::Utc::now(),
                },
            )
            .await
            .unwrap();
        let resp = expedite_refusal(&handler, &expediter(), id).await;
        assert_refusal(&resp, 409, Some("already_replicated"));
        assert_eq!(
            resp.body["message"],
            format!("clip {id} already replicated")
        );
    }

    #[tokio::test]
    async fn expedite_of_an_open_clip_says_still_recording() {
        let (handler, _access, _dir) = remote_access_handler(false, false).await;
        let id = expedite_clip(&handler.store, None).await;
        let resp = expedite_refusal(&handler, &expediter(), id).await;
        assert_refusal(&resp, 409, Some("still_recording"));
        assert_eq!(
            resp.body["message"],
            format!("clip {id} is still recording")
        );
    }

    #[tokio::test]
    async fn expedite_of_an_unhashed_clip_says_not_hashed() {
        let (handler, _access, _dir) = remote_access_handler(false, false).await;
        let id = expedite_clip(&handler.store, Some(None)).await;
        let resp = expedite_refusal(&handler, &expediter(), id).await;
        assert_refusal(&resp, 409, Some("not_hashed"));
        assert_eq!(
            resp.body["message"],
            format!("clip {id} has no integrity hash yet")
        );
    }

    #[tokio::test]
    async fn expedite_without_the_permission_carries_no_reason() {
        let (handler, _access, _dir) = remote_access_handler(false, false).await;
        let other = VerifiedActor {
            perm: Some("clips.read".into()),
            ..actor_with_role("owner")
        };
        for actor in [actor_with_role("viewer"), other] {
            let resp = expedite_refusal(&handler, &actor, 999).await;
            assert_refusal(&resp, 404, None);
        }
    }

    // ── SPEC-252: POST /admin/cameras/{id}/alpr-mode and /admin/alpr/modes ──

    use crate::alpr_worker::{AlprHandle, AlprWorker};
    use futures::StreamExt;
    use nexus_config::AlprMode;

    /// A handler over cameras `ids`, stored off, and a subscription to
    /// `config.changed` taken before any call.
    async fn alpr_handler(
        alpr: AlprHandle,
        ids: &[i64],
    ) -> (EngineRpcHandler, nexus_bus::DynStream, tempfile::TempDir) {
        let (handler, _access, dir) = remote_access_handler(false, false).await;
        let bus: Arc<dyn nexus_bus::Bus> = Arc::new(nexus_bus::BroadcastBus::new(16));
        let changes = bus
            .subscribe_raw(nexus_bus::topic::CONFIG_CHANGED)
            .await
            .unwrap();
        for id in ids {
            handler
                .store
                .upsert_camera(&nexus_config::CameraConfig {
                    id: *id,
                    name: format!("cam-{id}"),
                    ingest: nexus_config::CameraIngest {
                        url: url::Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                        analysis_url: None,
                        enabled: true,
                        max_fps: 0,
                        codec: None,
                    },
                    detector: nexus_config::CameraDetector {
                        prompts: vec![],
                        visual_prompts: vec![],
                        model_override: None,
                    },
                    behavior: nexus_config::CameraBehavior::default(),
                    onvif: nexus_config::CameraOnvif::default(),
                    talk_down: nexus_config::CameraTalkDown::default(),
                    zones: vec![],
                })
                .await
                .unwrap();
        }
        let handler = EngineRpcHandler {
            alpr,
            bus,
            ..handler
        };
        (handler, changes, dir)
    }

    /// A worker that runs (no frames fed).
    fn running_alpr() -> AlprHandle {
        struct NoPlates;
        impl nexus_alpr::PlateLocaliser for NoPlates {
            fn locate(
                &self,
                _: &[u8],
                _: u32,
                _: u32,
            ) -> Result<Vec<nexus_alpr::PlateBox>, nexus_alpr::AlprError> {
                Ok(Vec::new())
            }
        }
        impl nexus_alpr::PlateRecogniser for NoPlates {
            fn read(
                &self,
                _: &[u8],
                _: u32,
                _: u32,
            ) -> Result<nexus_alpr::RawRead, nexus_alpr::AlprError> {
                Ok(nexus_alpr::RawRead { chars: Vec::new() })
            }
        }
        let models: crate::alpr_worker::PlateModels = (Arc::new(NoPlates), Arc::new(NoPlates));
        AlprWorker::spawn(Some(models), Some("cpu")).1
    }

    fn hailo_alpr() -> AlprHandle {
        AlprWorker::spawn(None, Some("hailo")).1
    }

    fn settings_writer() -> VerifiedActor {
        VerifiedActor {
            perm: Some("settings.write".into()),
            ..actor_with_role("owner")
        }
    }

    async fn post_alpr(
        handler: &EngineRpcHandler,
        path: &str,
        body: Value,
    ) -> Result<Value, RpcResponsePayload> {
        handler
            .handle(
                "POST",
                EnvelopeContext {
                    method: "POST",
                    path,
                },
                &settings_writer(),
                Some(&serde_json::to_vec(&body).unwrap()),
            )
            .await
            .map(|b| serde_json::from_slice(&b).unwrap())
            .map_err(|e| parse_handler_error(&e))
    }

    async fn stored_mode(handler: &EngineRpcHandler, id: i64) -> AlprMode {
        handler
            .store
            .list_cameras()
            .await
            .unwrap()
            .into_iter()
            .find(|c| c.id == id)
            .unwrap()
            .behavior
            .alpr_mode
    }

    async fn published(changes: &mut nexus_bus::DynStream) -> bool {
        tokio::time::timeout(std::time::Duration::from_millis(200), changes.next())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn setting_shadow_stores_it_and_publishes_the_camera_change() {
        let (handler, mut changes, _dir) = alpr_handler(running_alpr(), &[1, 2]).await;
        post_alpr(
            &handler,
            "/admin/cameras/1/alpr-mode",
            json!({"mode":"shadow"}),
        )
        .await
        .unwrap();
        assert_eq!(stored_mode(&handler, 1).await, AlprMode::Shadow);
        assert_eq!(stored_mode(&handler, 2).await, AlprMode::Off);
        assert!(published(&mut changes).await, "no config.changed");

        post_alpr(
            &handler,
            "/admin/alpr/modes",
            json!({"modes":[{"edge_camera_id":2,"mode":"shadow"}]}),
        )
        .await
        .unwrap();
        assert_eq!(stored_mode(&handler, 2).await, AlprMode::Shadow);
        assert!(published(&mut changes).await, "no config.changed");
    }

    #[tokio::test]
    async fn an_unchanged_mode_writes_nothing() {
        let (handler, mut changes, _dir) = alpr_handler(running_alpr(), &[1]).await;
        let path = "/admin/cameras/1/alpr-mode";
        post_alpr(&handler, path, json!({"mode":"shadow"}))
            .await
            .unwrap();
        assert!(published(&mut changes).await);
        let reply = post_alpr(&handler, path, json!({"mode":"shadow"}))
            .await
            .unwrap();
        assert_eq!(reply["changed"], json!([]));
        assert!(!published(&mut changes).await, "a no-op published a change");
        let reply = post_alpr(
            &handler,
            "/admin/alpr/modes",
            json!({"modes":[{"edge_camera_id":1,"mode":"shadow"}]}),
        )
        .await
        .unwrap();
        assert_eq!(reply["changed"], json!([]));
        assert!(!published(&mut changes).await, "a no-op published a change");
    }

    #[tokio::test]
    async fn on_hailo_shadow_is_a_conflict_naming_hailo_and_stores_nothing() {
        let (handler, mut changes, _dir) = alpr_handler(hailo_alpr(), &[1]).await;
        for (path, body) in [
            ("/admin/cameras/1/alpr-mode", json!({"mode":"shadow"})),
            (
                "/admin/alpr/modes",
                json!({"modes":[{"edge_camera_id":1,"mode":"shadow"}]}),
            ),
        ] {
            let refusal = post_alpr(&handler, path, body).await.unwrap_err();
            assert_refusal(&refusal, 409, Some("hailo"));
        }
        assert_eq!(stored_mode(&handler, 1).await, AlprMode::Off);
        assert!(!published(&mut changes).await);
    }

    /// Each item of a bulk request stands alone: an off item is applied even
    /// when another item is refused, and the reply says which were refused.
    #[tokio::test]
    async fn a_bulk_off_applies_beside_a_refused_shadow() {
        let missing = AlprWorker::spawn(None, Some("cpu")).1;
        let (handler, mut changes, _dir) = alpr_handler(missing, &[1, 2]).await;
        let mut cam = handler.store.list_cameras().await.unwrap().remove(0);
        cam.behavior.alpr_mode = AlprMode::Shadow;
        handler.store.upsert_camera(&cam).await.unwrap();
        let refusal = post_alpr(
            &handler,
            "/admin/alpr/modes",
            json!({"modes":[
                {"edge_camera_id":1,"mode":"off"},
                {"edge_camera_id":2,"mode":"shadow"}
            ]}),
        )
        .await
        .unwrap_err();
        assert_refusal(&refusal, 409, Some("models_missing"));
        let message = refusal.body["message"].as_str().unwrap();
        assert!(message.contains("refused [2]"), "{message}");
        assert!(message.contains("changed [1]"), "{message}");
        assert_eq!(stored_mode(&handler, 1).await, AlprMode::Off);
        assert_eq!(stored_mode(&handler, 2).await, AlprMode::Off);
        assert!(
            published(&mut changes).await,
            "the applied off was not published"
        );
    }

    #[tokio::test]
    async fn off_works_on_hailo() {
        let (handler, mut changes, _dir) = alpr_handler(hailo_alpr(), &[1]).await;
        let mut cam = handler.store.list_cameras().await.unwrap().remove(0);
        cam.behavior.alpr_mode = AlprMode::Shadow;
        handler.store.upsert_camera(&cam).await.unwrap();
        post_alpr(
            &handler,
            "/admin/cameras/1/alpr-mode",
            json!({"mode":"off"}),
        )
        .await
        .unwrap();
        assert_eq!(stored_mode(&handler, 1).await, AlprMode::Off);
        assert!(published(&mut changes).await);
    }

    #[tokio::test]
    async fn an_unknown_camera_is_reported() {
        let (handler, _changes, _dir) = alpr_handler(running_alpr(), &[1]).await;
        let reply = post_alpr(
            &handler,
            "/admin/alpr/modes",
            json!({"modes":[
                {"edge_camera_id":99,"mode":"shadow"},
                {"edge_camera_id":1,"mode":"shadow"}
            ]}),
        )
        .await
        .unwrap();
        assert_eq!(reply["unknown"], json!([99]));
        assert_eq!(reply["changed"], json!([1]));
        assert_eq!(stored_mode(&handler, 1).await, AlprMode::Shadow);

        let refusal = post_alpr(
            &handler,
            "/admin/cameras/99/alpr-mode",
            json!({"mode":"off"}),
        )
        .await
        .unwrap_err();
        assert_refusal(&refusal, 404, Some("camera_not_found"));
    }

    #[tokio::test]
    async fn live_is_stored_like_shadow() {
        let (handler, mut changes, _dir) = alpr_handler(running_alpr(), &[1, 2]).await;
        post_alpr(
            &handler,
            "/admin/cameras/1/alpr-mode",
            json!({"mode":"live"}),
        )
        .await
        .unwrap();
        post_alpr(
            &handler,
            "/admin/alpr/modes",
            json!({"modes":[{"edge_camera_id":2,"mode":"live"}]}),
        )
        .await
        .unwrap();
        assert_eq!(stored_mode(&handler, 1).await, AlprMode::Live);
        assert_eq!(stored_mode(&handler, 2).await, AlprMode::Live);
        assert!(published(&mut changes).await, "no config.changed");
    }

    #[tokio::test]
    async fn on_hailo_live_is_a_conflict_and_stores_nothing() {
        let (handler, mut changes, _dir) = alpr_handler(hailo_alpr(), &[1]).await;
        for (path, body) in [
            ("/admin/cameras/1/alpr-mode", json!({"mode":"live"})),
            (
                "/admin/alpr/modes",
                json!({"modes":[{"edge_camera_id":1,"mode":"live"}]}),
            ),
        ] {
            let refusal = post_alpr(&handler, path, body).await.unwrap_err();
            assert_refusal(&refusal, 409, Some("hailo"));
        }
        assert_eq!(stored_mode(&handler, 1).await, AlprMode::Off);
        assert!(!published(&mut changes).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn setting_live_makes_the_camera_spool() {
        use crate::alpr_worker::tests::{keys, live_worker, pass, until_rows, MARKER};
        let (handler, _changes, dir) = alpr_handler(hailo_alpr(), &[1]).await;
        let (feed, alpr) = live_worker(handler.store.clone(), keys(dir.path(), true), MARKER);
        let handler = EngineRpcHandler { alpr, ..handler };
        post_alpr(
            &handler,
            "/admin/cameras/1/alpr-mode",
            json!({"mode":"live"}),
        )
        .await
        .unwrap();
        pass(&*feed, true);
        until_rows(&handler.store, "a spooled row", |r| r.len() == 1).await;
    }

    /// Off stops the field crops though the supervisor still feeds; shadow
    /// brings them back, also when the row says shadow already and a call that
    /// was cut off left the worker untold.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mode_call_turns_the_cameras_field_crops_off_and_on() {
        use crate::alpr_worker::tests::{all_worked, marker_crop_worker, pass};
        let (handler, _changes, dir) = alpr_handler(hailo_alpr(), &[1]).await;
        let (feed, alpr, mut queue) = marker_crop_worker(dir.path());
        let handler = EngineRpcHandler {
            alpr: alpr.clone(),
            ..handler
        };
        let set = |mode: &'static str| {
            let body = json!({ "mode": mode });
            post_alpr(&handler, "/admin/cameras/1/alpr-mode", body)
        };
        set("shadow").await.unwrap();
        pass(&*feed, true);
        all_worked(&*feed, &alpr, 91).await;
        assert!(queue.try_recv().is_ok());
        set("off").await.unwrap();
        pass(&*feed, true);
        all_worked(&*feed, &alpr, 92).await;
        assert!(queue.try_recv().is_err());
        set("shadow").await.unwrap();
        alpr.forget(1);
        set("shadow").await.unwrap();
        pass(&*feed, true);
        all_worked(&*feed, &alpr, 93).await;
        assert!(queue.try_recv().is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn setting_off_forgets_the_cameras_counts() {
        let alpr = crate::alpr_worker::tests::handle_after_a_marker_pass().await;
        let (handler, _changes, _dir) = alpr_handler(alpr.clone(), &[1]).await;
        let path = "/admin/cameras/1/alpr-mode";
        post_alpr(&handler, path, json!({"mode":"shadow"}))
            .await
            .unwrap();
        assert!(alpr.readiness(1).is_some());
        post_alpr(&handler, path, json!({"mode":"off"}))
            .await
            .unwrap();
        assert_eq!(alpr.readiness(1), None);
    }
}
