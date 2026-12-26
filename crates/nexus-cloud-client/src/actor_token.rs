//! Ed25519 `actor_token` verifier.
//!
//! Verifies the compact JWS produced by the cloud-console
//! `entitlement-svc /v1/internal/sign-actor-token` endpoint. The wire
//! format is documented in `WIRE_PROTOCOL.md §11` (cloud repo); the
//! claim shape is [`nexus_cloud_protocol::v1::ActorTokenClaims`].
//!
//! ## Verification checks
//!
//! In order, the verifier:
//!
//! 1. Splits the JWS into `<header>.<payload>.<sig>`.
//! 2. Base64url-decodes each segment.
//! 3. Parses the header; requires `alg == "EdDSA"` and matches `kid`
//!    against the configured trusted-key set.
//! 4. Parses the payload as `ActorTokenClaims`.
//! 5. Verifies the Ed25519 signature over `<header>.<payload>` raw bytes.
//! 6. Checks `aud == "nexus-edge-rpc"`.
//! 7. Checks `core_id == self.core_id`.
//! 8. Checks `http_method == envelope.method` and `path == envelope.path`.
//! 9. Checks `iat <= now + SKEW` and `exp > now - SKEW`. The 30 s skew
//!    window matches Phase 1.15 (`docs/ARCHITECTURE.md §3.7`).
//! 10. When the token carries `perm`, checks that the edge's action table
//!     maps `(method, path)` to that permission.
//! 11. Checks the system-action contract: a `system:` subject may only
//!     invoke its service's exact actions, and a non-system subject may not
//!     claim the `system` role.
//! 12. Consults the [`JtiReplayCache`] — replays are rejected.
//!
//! The dispatcher then applies [`VerifiedActor::allows_rpc`] before the
//! handler runs: the signed permission must also match the request body
//! (PTZ action, talk-down mode, camera ids), and a token without `perm`
//! falls back to its role only for a safe method or a mutating route the
//! action table maps, never for typed speech.
//!
//! All post-parse rejections collapse to `RejectReason::Invalid(_)` on
//! the wire to avoid leaking which check failed. The fine-grained
//! [`InvalidReason`] is returned in-process so the engine audit log can
//! record exactly why a token was refused.

use std::collections::HashMap;
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::Utc;
use ed25519_dalek::{Signature, Verifier as DalekVerifier, VerifyingKey};
use nexus_cloud_protocol::v1::{ActorTokenClaims, ShellActorTokenClaims};
use serde::Deserialize;

use crate::error::{InvalidReason, RejectReason};
use crate::jti_cache::JtiReplayCache;

/// Audience claim that all `actor_token`s targeting the engine MUST carry.
pub const EXPECTED_AUDIENCE: &str = "nexus-edge-rpc";

/// Audience claim carried by remote-shell grants. Distinct from
/// [`EXPECTED_AUDIENCE`] on purpose: a token minted to call an
/// `/admin/*` RPC must never be usable to open a shell, and vice versa.
pub const SHELL_AUDIENCE: &str = "nexus-edge-shell";

/// Clock-skew window per Phase 1.15. ±30 s on both sides.
pub const CLOCK_SKEW_SECS: i64 = 30;

/// Logical OTA verbs `system:update-orchestrator` may invoke. The engine's
/// dispatcher system-method policy is built from this same list.
pub const UPDATE_ORCHESTRATOR_ACTIONS: &[&str] =
    &["update_assignment", "update_cancel", "update_rollback"];

/// Fleet categories behind `POST /admin/fleet/<category>`: the only routes
/// `system:api-gateway` (autoapply) may invoke, and the routes that take
/// `fleet.apply`. The engine's dispatcher system-method policy is built
/// from this same list.
pub const FLEET_CATEGORIES: &[&str] = &[
    "rules",
    "text_prompts",
    "visual_prompts",
    "detector_config",
    "delivery_settings",
    "alert_sinks",
    "live_view",
    "talkdown_audio",
];

/// A single trusted Ed25519 verification key bundled at enrollment.
///
/// The cloud-console may rotate the entitlement signing key without a
/// re-enrollment, so the verifier accepts a set of keys indexed by `kid`.
#[derive(Debug, Clone)]
pub struct TrustedKey {
    /// `kid` carried in the JWS header.
    pub kid: String,
    /// Public key bytes (32 bytes). Loaded from the enrollment artifact.
    pub key: VerifyingKey,
}

/// Resolved actor extracted from a successfully verified token. The
/// engine writes this to its local audit log before dispatching the
/// handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedActor {
    /// `sub` claim — UUID for human users, `system:<svc>` for service
    /// accounts.
    pub sub: String,
    /// `role` claim — `viewer`, `operator`, `admin`, `owner`, or
    /// `system` for internal service tokens.
    pub role: String,
    /// Exact signed capability; absent only on legacy or separate shell grants.
    pub perm: Option<String>,
    /// `jti` of the token. Recorded so the audit log can be replayed
    /// against the source `actor_token` if needed.
    pub jti: String,
    /// Tenant the token was minted for. Equals `Verifier`'s `core_id`
    /// resolution context.
    pub org_id: String,
    /// Phase 11.E2 — the org the human was ACTING AS, when that differs from
    /// [`Self::org_id`]. Present only for a monitoring-station operator
    /// reaching into a customer's estate; `None` for the ordinary case where
    /// the human belongs to the org that owns this core.
    ///
    /// Audit-only, and deliberately so: the engine does not authorise on it.
    /// Whether a station may act at all was decided in the cloud, against a
    /// live `monitoring_grants` row, before the token was minted — re-deciding
    /// it here from an unverifiable claim would invent a second, weaker
    /// authority. What the edge owes is the record: without this field the
    /// on-box audit can say a mutation happened and who typed it, but not
    /// which company they were working for, which is the question an operator
    /// standing at the appliance actually asks.
    pub actor_org_id: Option<String>,
}

impl VerifiedActor {
    /// Service actors are confined to existing producers' exact actions, even
    /// when a legacy token omits its permission. Entitlements use a different JWT.
    #[must_use]
    pub fn allows_system_action(&self, envelope: EnvelopeContext<'_>) -> bool {
        if !self.sub.starts_with("system:") {
            return self.role != "system" && !self.role.starts_with("system:");
        }
        envelope.method == "POST"
            && match self.sub.as_str() {
                "system:update-orchestrator" => {
                    UPDATE_ORCHESTRATOR_ACTIONS.contains(&envelope.path)
                }
                "system:api-gateway" => {
                    envelope
                        .path
                        .strip_prefix("/admin/fleet/")
                        .is_some_and(|category| FLEET_CATEGORIES.contains(&category))
                        // SPEC-252 — the gateway's resend of every camera's mode.
                        || rpc_path_parts(envelope.path).as_deref()
                            == Some(&["admin", "alpr", "modes"][..])
                }
                _ => false,
            }
    }

    /// Signed capabilities take precedence over preset roles. Legacy callers
    /// retain the supplied role decision; shell grants use a separate audience.
    #[must_use]
    pub fn allows_rpc(
        &self,
        envelope: EnvelopeContext<'_>,
        body: Option<&[u8]>,
        legacy_allowed: bool,
    ) -> bool {
        if !self.allows_system_action(envelope) {
            return false;
        }
        let Some(permission) = self.perm.as_deref() else {
            // Role-only fallback, kept only for tokens minted before the cloud
            // signs `perm`; removed once every cloud mint path signs it (cloud
            // ADR-090). While it exists, a mutating route still needs an entry
            // in the action table, so the opaque LAN proxy, raw SOAP and
            // unmapped routes always require a signed permission.
            let safe = matches!(
                envelope.method.to_ascii_uppercase().as_str(),
                "GET" | "HEAD" | "OPTIONS"
            );
            // Typed speech is never a role decision (D12). Only a talk-down
            // start's body is parsed.
            if talk_down_body(envelope, None).is_some() {
                let payload =
                    body.and_then(|b| serde_json::from_slice::<serde_json::Value>(b).ok());
                if talk_down_body(envelope, payload.as_ref()) == Some(true) {
                    return false;
                }
            }
            return legacy_allowed && (safe || !rpc_permissions(envelope).is_empty());
        };
        rpc_permissions(envelope).contains(&permission)
            && rpc_body_matches(envelope, permission, body)
    }
}

/// The one path normalizer both [`rpc_permissions`] and [`rpc_body_matches`]
/// use: the query is dropped, the leading `/` is optional and one trailing
/// `/` is stripped. Encoded, empty and dot segments yield `None`.
fn rpc_path_parts(path: &str) -> Option<Vec<&str>> {
    let path = path.split('?').next().unwrap_or(path);
    if path.contains(['%', '#', '\\'])
        || path.contains("//")
        || path.split('/').any(|part| matches!(part, "." | ".."))
    {
        return None;
    }
    let path = path.strip_suffix('/').unwrap_or(path);
    Some(path.trim_start_matches('/').split('/').collect())
}

/// Explicit edge action contract. No wildcard grants for unknown admin routes,
/// raw SOAP, or arbitrary LAN proxy requests. Query data cannot change the path.
fn rpc_permissions(envelope: EnvelopeContext<'_>) -> &'static [&'static str] {
    let Some(parts) = rpc_path_parts(envelope.path) else {
        return &[];
    };
    let verb = envelope.method.to_ascii_uppercase();
    let method = verb.as_str();
    match (method, parts.as_slice()) {
        ("POST", ["diag_collect"]) => &["diagnostics.collect"],
        ("POST", ["update_assignment" | "update_cancel" | "update_rollback"]) => {
            &["fleet.apply", "fleet.firmware"]
        }
        ("PUT", ["admin", "remote_access"]) => &["shell.policy"],
        ("POST", ["admin", "remote-access", "restart-sshd"]) => &["shell.manage"],
        ("POST", ["admin", "clips", id, "replicate"]) if id.parse::<u64>().is_ok() => {
            &["clips.expedite"]
        }
        ("POST", ["admin", "fleet", category]) if FLEET_CATEGORIES.contains(category) => {
            &["fleet.apply"]
        }
        ("PUT", ["admin", "network", "plan" | "roles"])
        | ("POST", ["admin", "network", "plan", "apply" | "confirm" | "rollback"]) => {
            &["settings.network"]
        }
        (_, ["admin", "cameras", id, tail @ ..]) if id.parse::<u64>().is_ok() => {
            camera_rpc_permissions(method, tail)
        }
        // The cloud's typed core rename and core delete sign cores.manage.
        ("PUT", ["admin", "server", "identity"]) | ("DELETE", ["admin", "cloud", "enrollment"]) => {
            &["settings.write", "cores.manage"]
        }
        ("POST", ["admin", "cameras"])
        | ("POST", ["admin", "cameras", "reprobe"])
        | ("POST", ["admin", "cameras", "reprobe", "apply"])
        | ("PUT", ["admin", "storage", "cold"])
        | ("PUT" | "DELETE", ["admin", "storage", "backends", _])
        | ("PUT", ["admin", "runtime", "usb_preferred"])
        | ("PUT", ["admin", "delivery"])
        | ("PUT" | "DELETE", ["admin", "sinks", "config", _, _])
        | ("POST", ["admin", "sinks", "config", _, _, "test"])
        | ("PUT", ["admin", "reid", "config"])
        | ("PUT", ["admin", "live-view", "transport"])
        | ("POST", ["admin", "oauth", _, "start"])
        | ("POST", ["admin", "discovery", "onvif" | "scan"])
        | (
            "POST",
            ["admin", "discovery", "sessions", _, "probe-rtsp" | "onvif-streams" | "cancel"],
        )
        | ("POST", ["admin", "visual-prompts"])
        | ("DELETE", ["admin", "visual-prompts", _])
        | ("PUT", ["admin", "server", "bind" | "watermarks" | "inference"])
        | ("POST", ["admin", "server", "restart"])
        | ("PUT", ["admin", "auth", "config"])
        | ("POST", ["admin", "auth", "oidc", "test-discovery"])
        | ("POST", ["admin", "cloud", "enroll"])
        // Speaker setup, assignment and the test chime (cloud ADR-091).
        | ("POST", ["admin", "speakers"])
        | ("PUT" | "DELETE", ["admin", "speakers", _])
        | ("PUT", ["admin", "speakers", _, "cameras" | "output"])
        | ("POST", ["admin", "speakers", _, "test"])
        // SPEC-252 — the cloud's resend of every camera's ALPR mode.
        | ("POST", ["admin", "alpr", "modes"]) => &["settings.write"],
        // Renders a TTS preview to the cloud's write SAS, for whoever may write
        // the library (a station: manage_fleet_settings), or read it: the cloud
        // sends a reader's preview only with a saved item's own text. The local
        // `tts/preview` is deliberately unmapped.
        ("POST", ["admin", "talkdown", "tts", "preview-upload"]) => {
            &["settings.write", "fleet.apply", "live.talkdown"]
        }
        ("POST", ["admin", "users"])
        | ("PUT" | "DELETE", ["admin", "users", _])
        | ("POST", ["admin", "users", _, "reset-password" | "unlock"]) => &["members.manage"],
        ("GET", ["admin", "diagnostics", "export"]) => &["diagnostics.read"],
        (
            "GET",
            ["admin", "storage" | "delivery" | "sinks" | "remote_access" | "users" | "audit"
            | "visual-prompts" | "cameras" | "rules"],
        )
        | ("GET", ["admin", "cameras", "stats"])
        | ("GET", ["admin", "sinks", "health"])
        | ("GET", ["admin", "live", "status"])
        | ("GET", ["admin", "reid", "status"])
        | ("GET", ["admin", "system", "metrics-history"])
        | ("GET", ["admin", "live-view", "transport"])
        | ("GET", ["admin", "oauth", "status"])
        | ("GET", ["admin", "discovery", "sessions", _])
        | ("GET", ["admin", "audit", "resource", _, _])
        | ("GET", ["admin", "visual-prompts", _])
        | ("GET", ["admin", "fleet", "managed"])
        | ("GET", ["admin", "server", "bind" | "watermarks" | "inference" | "identity" | "all"])
        | ("GET", ["admin", "auth", "config"])
        | ("GET", ["admin", "cloud", "enrollment"])
        | ("GET", ["admin", "network", "interfaces" | "plan" | "roles"])
        | ("GET", ["admin", "network", "apply", "status"])
        | ("GET", ["admin", "speakers"])
        | ("GET", ["admin", "speakers", _]) => &["settings.read"],
        ("GET", ["admin", "talkdown", "audio" | "status" | "plays"]) => {
            &["settings.read", "live.talkdown"]
        }
        // Arming automatic (rule) talk-down is a live act (cloud ADR-095).
        ("PUT", ["admin", "talkdown", "arming"] | ["admin", "speakers", _, "arming"]) => {
            &["live.talkdown"]
        }
        _ => &[],
    }
}

fn camera_rpc_permissions(method: &str, tail: &[&str]) -> &'static [&'static str] {
    match (method, tail) {
        ("POST", ["ptz"]) => &["live.ptz", "settings.write"],
        ("POST", ["firmware:upgrade"]) => &["fleet.firmware"],
        ("PUT", ["network", "interface"]) => &["settings.network"],
        // Starting, stopping or setting the volume of talk-down is a live act
        // on this camera; its speaker assignment is a setting (cloud ADR-091).
        // Typed speech (`mode: "tts"`) takes `live.talkdown_speak` instead,
        // matched on the body. Arming automatic plays is a live act too
        // (cloud ADR-095).
        ("POST", ["talk-down"]) => &["live.talkdown", "live.talkdown_speak"],
        ("POST", ["talk-down", "stop" | "volume"]) | ("PUT", ["talk-down", "arming"]) => {
            &["live.talkdown"]
        }
        ("GET", ["talk-down"]) => &["settings.read", "live.talkdown"],
        ("PUT", ["talk-down"])
        | ("PUT" | "DELETE", [])
        | ("PUT", ["imaging" | "encoder" | "recording-policy"])
        | ("PUT", ["network", "safe"])
        | ("PUT", ["deviceio", "relays"])
        | ("POST", ["device"])
        | ("POST", ["imaging", "focus"])
        | ("POST", ["deviceio", "osd"])
        | ("POST" | "DELETE", ["visual-prompts", _])
        // SPEC-252 — one camera's ALPR mode.
        | ("POST", ["alpr-mode"]) => &["settings.write"],
        (
            "GET",
            ["stats" | "imaging" | "encoder" | "snapshot" | "network" | "speakers" | "device"
            | "visual-prompts" | "config-snapshot"],
        )
        | ("GET", ["ptz", "presets" | "nodes" | "status" | "config-options"])
        | ("GET", ["media", "profiles"])
        | ("GET", ["device", "log"])
        | ("GET", ["deviceio", "relays" | "inputs" | "audio-sources" | "osds"]) => {
            &["settings.read"]
        }
        _ => &[],
    }
}

fn rpc_body_matches(envelope: EnvelopeContext<'_>, permission: &str, body: Option<&[u8]>) -> bool {
    let Some(parts) = rpc_path_parts(envelope.path) else {
        return false;
    };
    let ["admin", "cameras", camera, tail @ ..] = parts.as_slice() else {
        return true;
    };
    let Ok(camera) = camera.parse::<u64>() else {
        return true;
    };
    let payload = body.and_then(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).ok());
    if tail == ["ptz"] && envelope.method.eq_ignore_ascii_case("POST") {
        let required = match payload
            .as_ref()
            .and_then(|v| v.get("action"))
            .and_then(serde_json::Value::as_str)
        {
            Some(
                "move" | "relative_move" | "absolute_move" | "stop" | "goto_preset" | "goto_home",
            ) => "live.ptz",
            Some("set_preset" | "remove_preset" | "set_home" | "aux") => "settings.write",
            _ => return false,
        };
        if permission != required {
            return false;
        }
    }
    if let Some(tts) = talk_down_body(envelope, payload.as_ref()) {
        if permission
            != if tts {
                "live.talkdown_speak"
            } else {
                "live.talkdown"
            }
        {
            return false;
        }
    }
    let mut pending: Vec<&serde_json::Value> = payload.as_ref().into_iter().collect();
    while let Some(value) = pending.pop() {
        match value {
            serde_json::Value::Object(fields) => {
                for (key, value) in fields {
                    if matches!(key.as_str(), "camera_id" | "edge_camera_id" | "camera_ids") {
                        let values: Vec<_> = value
                            .as_array()
                            .map_or_else(|| vec![value], |ids| ids.iter().collect());
                        if values.into_iter().any(|id| {
                            id.as_u64()
                                .or_else(|| id.as_str().and_then(|s| s.parse().ok()))
                                != Some(camera)
                        }) {
                            return false;
                        }
                    } else {
                        pending.push(value);
                    }
                }
            }
            serde_json::Value::Array(values) => pending.extend(values),
            _ => {}
        }
    }
    true
}

/// For a camera talk-down start, whether its body asks for typed speech
/// (`mode: "tts"`); `None` for any other route. A body that does not parse
/// is not typed speech: the engine refuses it too.
fn talk_down_body(
    envelope: EnvelopeContext<'_>,
    payload: Option<&serde_json::Value>,
) -> Option<bool> {
    let parts = rpc_path_parts(envelope.path)?;
    let ["admin", "cameras", camera, "talk-down"] = parts.as_slice() else {
        return None;
    };
    if !envelope.method.eq_ignore_ascii_case("POST") || camera.parse::<u64>().is_err() {
        return None;
    }
    Some(payload.is_some_and(|v| v.get("mode").and_then(serde_json::Value::as_str) == Some("tts")))
}

/// What the verifier was asked to authorise.
#[derive(Debug, Clone, Copy)]
pub struct EnvelopeContext<'a> {
    /// `rpc_call.payload.method` — HTTP verb (e.g. `POST`).
    pub method: &'a str,
    /// `rpc_call.payload.path` — absolute path on the edge loopback admin API.
    pub path: &'a str,
}

/// Verifier configured at engine startup. Cloneable (cheap `Arc`
/// internals) so it can be shared across dispatcher tasks.
#[derive(Debug, Clone)]
pub struct Verifier {
    inner: Arc<VerifierInner>,
}

#[derive(Debug)]
struct VerifierInner {
    core_id: String,
    trusted_keys: HashMap<String, VerifyingKey>,
    replay: Arc<JtiReplayCache>,
    /// When `true`, the verifier accepts an unsigned-`kid` header iff the
    /// trusted-key set has exactly one key. Useful in dev where the
    /// cloud-console hasn't rotated yet; off in prod.
    allow_kidless_when_single: bool,
}

impl Verifier {
    /// Build a verifier from a core id and a non-empty set of trusted
    /// keys. Returns `None` if `trusted_keys` is empty — a verifier with
    /// no keys would reject every token and is almost certainly a config
    /// bug worth surfacing early.
    #[must_use]
    pub fn new(
        core_id: impl Into<String>,
        trusted_keys: Vec<TrustedKey>,
        replay: Arc<JtiReplayCache>,
    ) -> Option<Self> {
        if trusted_keys.is_empty() {
            return None;
        }
        let map = trusted_keys
            .into_iter()
            .map(|tk| (tk.kid, tk.key))
            .collect();
        Some(Self {
            inner: Arc::new(VerifierInner {
                core_id: core_id.into(),
                trusted_keys: map,
                replay,
                allow_kidless_when_single: false,
            }),
        })
    }

    /// Returns the configured core id.
    #[must_use]
    pub fn core_id(&self) -> &str {
        &self.inner.core_id
    }

    /// Shared handle to the JTI replay cache.
    #[must_use]
    pub fn replay_cache(&self) -> Arc<JtiReplayCache> {
        Arc::clone(&self.inner.replay)
    }

    /// Verify a compact JWS against the envelope it travelled in.
    ///
    /// On success, returns the resolved [`VerifiedActor`]; the dispatcher
    /// then uses [`VerifiedActor::sub`] for the system-sub method
    /// whitelist check.
    ///
    /// # Errors
    ///
    /// Returns [`RejectReason::Invalid`] for any post-parse failure
    /// (bad sig, mismatched claims, expired, replay, etc.). The caller
    /// stamps `actor_token_invalid` into the wire response; the granular
    /// [`InvalidReason`] is for engine audit logging only.
    pub fn verify(
        &self,
        token: &str,
        envelope: EnvelopeContext<'_>,
    ) -> Result<VerifiedActor, RejectReason> {
        self.verify_with_request_id(token, envelope, None)
    }

    /// Phase 1.16 — verify against a `(jti, request_id)` replay key.
    /// Pass `request_id = Some(envelope.payload.request_id)` so a
    /// legitimate idempotent retry (same `request_id`, fresh `jti`) is
    /// admitted while a true replay (same tuple) is rejected. The
    /// envelope-less [`Self::verify`] keeps the v1.7 contract for
    /// callers that don't propagate idempotency keys.
    ///
    /// # Errors
    ///
    /// Same as [`Self::verify`].
    pub fn verify_with_request_id(
        &self,
        token: &str,
        envelope: EnvelopeContext<'_>,
        request_id: Option<&str>,
    ) -> Result<VerifiedActor, RejectReason> {
        let actor = self.verify_no_replay(token, envelope)?;
        // Replay cache — last check so that bad sig / claims rejections
        // don't pollute the cache (otherwise an attacker could flood it).
        if !self.inner.replay.insert_keyed(&actor.jti, request_id) {
            return Err(RejectReason::Invalid(InvalidReason::Replay));
        }
        Ok(actor)
    }

    /// Phase 1.16 — perform every check in [`Self::verify_with_request_id`]
    /// **except** the [`JtiReplayCache`] insert. Returns the
    /// [`VerifiedActor`] (with the resolved `jti`) so the caller can
    /// make its own replay decision.
    ///
    /// Used by [`crate::dispatcher::RpcDispatcher`] when it has been
    /// configured with an [`crate::response_cache::RpcResponseCache`]
    /// so that the dispatcher can serve the cached response for a
    /// legitimate retry instead of rejecting it as a replay. The
    /// dispatcher still consults the replay cache as a safety net for
    /// the (rare) case where a response was evicted before its retry
    /// arrived.
    ///
    /// Callers that do NOT operate a response cache should keep
    /// using [`Self::verify_with_request_id`] — bypassing the replay
    /// check without compensating dedup machinery would re-open the
    /// replay-attack surface the cache exists to close.
    ///
    /// # Errors
    ///
    /// Same as [`Self::verify_with_request_id`] minus
    /// [`InvalidReason::Replay`] (the caller must guard against that
    /// case on its own).
    pub fn verify_no_replay(
        &self,
        token: &str,
        envelope: EnvelopeContext<'_>,
    ) -> Result<VerifiedActor, RejectReason> {
        let claims_bytes = self.verified_claims_bytes(token)?;

        // Signature OK — parse claims.
        let claims: ActorTokenClaims = serde_json::from_slice(&claims_bytes)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedClaims))?;

        if claims.aud != EXPECTED_AUDIENCE {
            return Err(RejectReason::Invalid(InvalidReason::WrongAudience));
        }
        if claims.core_id != self.inner.core_id {
            return Err(RejectReason::Invalid(InvalidReason::WrongCoreId));
        }
        if claims.http_method != envelope.method {
            return Err(RejectReason::Invalid(InvalidReason::MethodMismatch));
        }
        if claims.path != envelope.path {
            return Err(RejectReason::Invalid(InvalidReason::PathMismatch));
        }

        self.check_window(claims.iat, claims.exp)?;
        if claims
            .perm
            .as_deref()
            .is_some_and(|permission| !rpc_permissions(envelope).contains(&permission))
        {
            return Err(RejectReason::Invalid(InvalidReason::PermissionMismatch));
        }

        let actor = VerifiedActor {
            sub: claims.sub,
            role: claims.role,
            perm: claims.perm,
            jti: claims.jti,
            org_id: claims.org_id,
            actor_org_id: claims.actor_org_id.map(|id| id.to_string()),
        };
        if !actor.allows_system_action(envelope) {
            return Err(RejectReason::Invalid(
                InvalidReason::SystemSubNotPermittedForMethod,
            ));
        }
        Ok(actor)
    }

    /// Verify a remote-shell `actor_token` — the grant that authorises
    /// opening ONE byte pipe to the local sshd.
    ///
    /// This is a deliberately separate entry point from
    /// [`Self::verify_no_replay`], mirroring the schema's decision to
    /// keep [`ShellActorTokenClaims`] structurally incompatible with
    /// [`ActorTokenClaims`]: the audience differs, and a shell token
    /// binds to a `session_id` rather than an `(http_method, path)`
    /// pair. An `/admin/*` RPC token therefore cannot be replayed as a
    /// shell grant even if a future audience check regressed — the
    /// claim shapes simply do not deserialise into one another.
    ///
    /// `session_id` is the id carried on the `shell_session_open`
    /// envelope; binding it here is what stops one 30-second token from
    /// opening a second pipe.
    ///
    /// The `jti` is consumed from the replay cache on success, so a
    /// captured token cannot re-open the same session either.
    ///
    /// # Errors
    ///
    /// [`RejectReason::Invalid`] for any failure — bad signature,
    /// wrong audience, wrong core, wrong session, outside the validity
    /// window, or replay.
    pub fn verify_shell(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<VerifiedActor, RejectReason> {
        let claims_bytes = self.verified_claims_bytes(token)?;

        let claims: ShellActorTokenClaims = serde_json::from_slice(&claims_bytes)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedClaims))?;

        if claims.aud != SHELL_AUDIENCE {
            return Err(RejectReason::Invalid(InvalidReason::WrongAudience));
        }
        if claims.core_id != self.inner.core_id {
            return Err(RejectReason::Invalid(InvalidReason::WrongCoreId));
        }
        // Same class of failure as a path mismatch on an RPC token: the
        // token authorises a different thing than the one being asked for.
        if claims.session_id != session_id {
            return Err(RejectReason::Invalid(InvalidReason::PathMismatch));
        }

        self.check_window(claims.iat, claims.exp)?;

        if !self.inner.replay.insert_keyed(&claims.jti, None) {
            return Err(RejectReason::Invalid(InvalidReason::Replay));
        }

        Ok(VerifiedActor {
            sub: claims.sub,
            role: claims.role,
            perm: None,
            jti: claims.jti,
            org_id: claims.org_id,
            // `ShellActorTokenClaims` has no acting-org field: a shell grant is
            // issued under the customer's own remote-access policy, not under a
            // monitoring grant, so there is no second org to name.
            actor_org_id: None,
        })
    }

    /// Decode the compact JWS, resolve its key by `kid`, and verify the
    /// Ed25519 signature. Returns the raw claims bytes — the caller
    /// decides which claim shape to parse them as.
    fn verified_claims_bytes(&self, token: &str) -> Result<Vec<u8>, RejectReason> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err(RejectReason::Invalid(InvalidReason::MalformedJws));
        }
        let header_b64 = parts[0];
        let claims_b64 = parts[1];
        let sig_b64 = parts[2];

        let header_bytes = URL_SAFE_NO_PAD
            .decode(header_b64)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedJws))?;
        let claims_bytes = URL_SAFE_NO_PAD
            .decode(claims_b64)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedJws))?;
        let sig_bytes = URL_SAFE_NO_PAD
            .decode(sig_b64)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedJws))?;

        let header: JwsHeader = serde_json::from_slice(&header_bytes)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedJws))?;
        if header.alg != "EdDSA" {
            return Err(RejectReason::Invalid(InvalidReason::UnsupportedAlg));
        }

        // Resolve the verifying key by `kid`. If `kid` is absent and the
        // verifier was configured with exactly one trusted key AND
        // `allow_kidless_when_single` was set, fall back to that key.
        let verifying_key = match header.kid.as_deref() {
            Some(kid) => self
                .inner
                .trusted_keys
                .get(kid)
                .ok_or(RejectReason::Invalid(InvalidReason::UnknownKeyId))?,
            None if self.inner.allow_kidless_when_single && self.inner.trusted_keys.len() == 1 => {
                self.inner
                    .trusted_keys
                    .values()
                    .next()
                    .ok_or(RejectReason::Invalid(InvalidReason::UnknownKeyId))?
            }
            None => {
                return Err(RejectReason::Invalid(InvalidReason::UnknownKeyId));
            }
        };

        // The signature covers `<header_b64>.<claims_b64>` ASCII bytes.
        let signing_input = format!("{header_b64}.{claims_b64}");
        if sig_bytes.len() != Signature::BYTE_SIZE {
            return Err(RejectReason::Invalid(InvalidReason::BadSignature));
        }
        let mut sig_arr = [0_u8; Signature::BYTE_SIZE];
        sig_arr.copy_from_slice(&sig_bytes);
        let signature = Signature::from_bytes(&sig_arr);
        verifying_key
            .verify(signing_input.as_bytes(), &signature)
            .map_err(|_| RejectReason::Invalid(InvalidReason::BadSignature))?;

        Ok(claims_bytes)
    }

    /// Enforce the `iat` / `exp` validity window with the shared skew
    /// allowance.
    fn check_window(&self, iat: u64, exp: u64) -> Result<(), RejectReason> {
        let now = Utc::now().timestamp();
        // `iat` and `exp` are `u64` in the schema; widen carefully.
        let iat_i = i64::try_from(iat)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedClaims))?;
        let exp_i = i64::try_from(exp)
            .map_err(|_| RejectReason::Invalid(InvalidReason::MalformedClaims))?;
        if iat_i > now + CLOCK_SKEW_SECS {
            return Err(RejectReason::Invalid(InvalidReason::NotYetValid));
        }
        if exp_i <= now - CLOCK_SKEW_SECS {
            return Err(RejectReason::Invalid(InvalidReason::Expired));
        }
        Ok(())
    }
}

/// Builder so dev-mode callers can opt into `allow_kidless_when_single`
/// without changing the production [`Verifier::new`] signature.
#[derive(Debug)]
pub struct VerifierBuilder {
    core_id: String,
    trusted_keys: Vec<TrustedKey>,
    replay: Option<Arc<JtiReplayCache>>,
    allow_kidless_when_single: bool,
}

impl VerifierBuilder {
    /// Start a builder with the engine's core id.
    #[must_use]
    pub fn new(core_id: impl Into<String>) -> Self {
        Self {
            core_id: core_id.into(),
            trusted_keys: Vec::new(),
            replay: None,
            allow_kidless_when_single: false,
        }
    }

    /// Add a trusted Ed25519 key. Multiple calls accumulate.
    #[must_use]
    pub fn trusted_key(mut self, key: TrustedKey) -> Self {
        self.trusted_keys.push(key);
        self
    }

    /// Override the default `JtiReplayCache::new()` with a shared one
    /// (useful when several verifier instances need a single cache).
    #[must_use]
    pub fn replay(mut self, cache: Arc<JtiReplayCache>) -> Self {
        self.replay = Some(cache);
        self
    }

    /// Allow tokens that omit `kid` if exactly one trusted key exists.
    /// Off by default — keep on only for local dev.
    #[must_use]
    pub fn allow_kidless_when_single(mut self) -> Self {
        self.allow_kidless_when_single = true;
        self
    }

    /// Build the verifier. Returns `None` if no trusted key was added.
    #[must_use]
    pub fn build(self) -> Option<Verifier> {
        if self.trusted_keys.is_empty() {
            return None;
        }
        let map = self
            .trusted_keys
            .into_iter()
            .map(|tk| (tk.kid, tk.key))
            .collect();
        let replay = self
            .replay
            .unwrap_or_else(|| Arc::new(JtiReplayCache::new()));
        Some(Verifier {
            inner: Arc::new(VerifierInner {
                core_id: self.core_id,
                trusted_keys: map,
                replay,
                allow_kidless_when_single: self.allow_kidless_when_single,
            }),
        })
    }
}

#[derive(Debug, Deserialize)]
struct JwsHeader {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
}
