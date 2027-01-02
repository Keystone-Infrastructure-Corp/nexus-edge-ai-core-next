// @generated — DO NOT EDIT BY HAND
// Regenerate with `cargo xtask gen-proto` from proto/v1.json.
//
// Source schema: Nexus edge↔cloud wire protocol
// Canonical schema for v1 of the wire envelope. Message kinds: heartbeat, heartbeat_ack, alert, alert_ack, clip_replicated, clip_replicated_ack, entitlement_update, rpc_call, rpc_response, close_session, camera_roster, camera_roster_ack, entity_sighting, entity_sighting_batch, diag_collect, diag_ready, core_state_hashes, model_catalog, update_assignment, update_cancel, update_rollback, update_progress, lbr_subscribe, lbr_frame, lbr_unsubscribe, live_hd_start, live_hd_offer, live_hd_answer, live_hd_publishing, live_hd_stop, live_hd_bitrate, bus_event. HUMAN-EDITED source of truth. Rust types live in proto/generated/rust/v1.rs; TypeScript zod schemas in proto/generated/ts/v1.ts. `cargo xtask gen-proto` regenerates both; CI fails if they're stale.

use serde::{Deserialize, Serialize};

/// Structural shape of the JWT body inside ActorTokenJwt. Not transmitted standalone — included in this schema so codegen produces a typed verifier struct on the edge side.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorTokenClaims {
    /// Phase 7.5 (additive). Present only when the human triggering the mutation belongs to a different org than the targeted core (a CMS operator acting on a monitored org via the fleet-settings hierarchy). Carries the acting org's UUID; org_id keeps the target (monitored) org's UUID. The token is still signed with the single global Ed25519 key, so engine verification is unchanged — it treats this as an opaque audit-only string. See WIRE_PROTOCOL.md §11.2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_org_id: Option<Uuid>,
    pub aud: String,
    pub core_id: Uuid,
    /// MUST be iat + 30 s.
    pub exp: UnixSeconds,
    pub http_method: String,
    pub iat: UnixSeconds,
    /// https://entitlement.nexus.example
    pub iss: String,
    pub jti: Uuid,
    pub org_id: Uuid,
    /// Exact match against rpc_call.payload.path.
    pub path: String,
    /// Phase P3 (SPEC-071 BUG-095). Permission catalog key that authorized minting this token (e.g. `fleet.apply`). Optional, and genuinely omitted when the internal caller supplied none. NOT free to start emitting: ActorTokenClaims is `deny_unknown_fields`, so an engine build that predates this claim REJECTS any token carrying it as MalformedClaims and refuses every state-mutating rpc_call. The engine build that understands `perm` MUST reach the whole fleet before the cloud is deployed with a signer that emits it — see WIRE_PROTOCOL.md §11.2. `role` is unchanged and remains the only claim the edge enforces on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perm: Option<String>,
    pub role: String,
    /// User UUID, or `system:<svc-name>`.
    pub sub: String,
}

/// Compact JWS (Ed25519). Header `{alg:"EdDSA", kid:<keyvault-key-id>}`. Claims per WIRE_PROTOCOL.md §11.2; engine verifies before applying any state-mutating rpc_call. See ActorTokenClaims for the structural shape of the inner JWT body.
pub type ActorTokenJwt = String;

/// Cloud → Edge. permanent_failure tells the edge outbox to mark the row suppressed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertAckPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub status: String,
}

/// Edge → Cloud. AlertEvent — shape mirrors nexus-types/src/lib.rs on the edge side.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertPayload {
    /// M-Event-Audit (additive on v=1). Edge-computed delivery-schedule verdict for the firing rule at `ts`: true = the match fell within the active delivery cascade (global + per-rule enabled AND within schedule) and was promoted to an alert (→ cloud alerts queue + notifications); false = an audit-only off-schedule match (logged to the cloud `events` audit only — no queue row, no notification, no alert clip). Omitted by N-1 edges → the cloud treats it as true (legacy alerts predate the events/alerts split).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alerted: Option<bool>,
    /// Phase 21.2 — clip pre-attached on edge.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached_history: Option<bool>,
    /// [x, y, w, h] normalised 0..1
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bbox: Option<Vec<f64>>,
    /// Per-core integer id (matches cameras.edge_camera_id).
    pub camera_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clip_blob_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f64>,
    /// Core-local id. Dedup key on cloud INSERT (cores.id × edge_event_id).
    pub edge_event_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge_rule_id: Option<String>,
    /// Phase 8.2. Edge-populated pointer to the urgent-upload evidence clip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_clip_ref: Option<EvidenceClipRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_label: Option<String>,
    /// Additive on v=1. The list state of the vehicle's plate when this alert or audit event was made. Sent only after the cloud advertised `plate_list_sync` in `HeartbeatAckPayload.cloud_capabilities`. Omitted for an object that is not a vehicle and while the state was still pending. A value the cloud does not know, or of another JSON type, is stored as null and never costs the alert; the same holds for the three fields below.
    #[serde(default, deserialize_with = "lenient", skip_serializing_if = "Option::is_none")]
    pub plate_list: Option<String>,
    /// Additive on v=1. The list that matched. Sent only with `plate_list` `allow` or `watch`; the cloud drops it with any other state.
    #[serde(default, deserialize_with = "lenient", skip_serializing_if = "Option::is_none")]
    pub plate_list_id: Option<String>,
    /// Additive on v=1. True when this alert was raised late: an allow-list match had suppressed it and the match no longer held, because a later read of the plate differed or the entry was removed or expired. Omitted otherwise.
    #[serde(default, deserialize_with = "lenient", skip_serializing_if = "Option::is_none")]
    pub plate_list_late: Option<bool>,
    /// Additive on v=1. True when a watch-list match was made on the folded token only. Sent only with `plate_list` `watch`.
    #[serde(default, deserialize_with = "lenient", skip_serializing_if = "Option::is_none")]
    pub plate_list_possible: Option<bool>,
    /// Additive on v=1. The `sighting_id` of the plate sighting on the vehicle track that fired this alert. Sent only after the cloud advertised `alert_plate_sighting_id` in `HeartbeatAckPayload.cloud_capabilities`. The sighting itself may arrive later or never.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plate_sighting_id: Option<String>,
    pub severity: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_blob_url: Option<String>,
    pub ts: Timestamp,
    /// Phase 8.2. Verifier confidence 0..1. Cloud-written; edge always omits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict_confidence: Option<f64>,
    /// Phase 8.2. Human-readable VLM verdict headline. Cloud-written; edge always omits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict_description: Option<String>,
    /// Phase 8.2. Structured-evidence map from the verifier. Cloud-written; edge always omits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict_evidence: Option<std::collections::BTreeMap<String, serde_json::Value>>,
    /// Phase 8.2 (additive). Edge fires `candidate`; cloud verifier overwrites. Omitted by N-1 edges → treated as `verified`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_state: Option<VerificationState>,
}

/// Edge → Cloud. ADR-075 Tier 2: edge-emitted, best-effort, over the lossy tunnel — the reservation §9 of WIRE_PROTOCOL.md made for this exact purpose ("surfacing the edge's internal event bus to cloud subscribers"); this schema entry is the first caller. Additive on `v=1`: an older gateway that has never heard of `bus_event` ignores the unknown `kind` per §3, and an older edge that never sends one is unaffected. `topic` discriminates the shape of the nested `payload` object the same way `MessageKind` discriminates the envelope itself, but stays a plain (bounded) string rather than a schema enum so a future topic can ship without a wire-schema edit — the gateway's own allow-list is the enforcement point, not this schema. v1 defines four topics: `storage.watermark`, whose `payload` deserializes as `StorageWatermarkPayload`, `storage.eviction.aggressive`, whose `payload` deserializes as `StorageEvictionAggressivePayload`, `sink.delivery.health`, whose `payload` deserializes as `SinkDeliveryHealthPayload`, and `camera.decode.health`, whose `payload` deserializes as `CameraDecodeHealthPayload`. `core_id` is optional defense-in-depth ONLY: per WIRE_PROTOCOL.md §8 and §1, scope is derived exclusively from the mTLS certificate SAN at handshake time, never from any payload field; if present here it MUST equal the cert-derived core id or the gateway rejects the envelope (logged, tunnel left intact) — a core cannot use this field to claim events on another core's behalf.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BusEventPayload {
    /// Optional. Defense-in-depth echo of the sender's own core id — never the source of scope. MUST equal the mTLS-derived core id when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_id: Option<Uuid>,
    /// Topic-specific body. For `topic = "storage.watermark"`, deserializes as `StorageWatermarkPayload`. The gateway also enforces a byte-size ceiling on this object independent of the 256 KiB envelope limit.
    pub payload: serde_json::Value,
    /// Bus topic name, mirroring the edge's `nexus_bus::topic` constants (`storage.panic` publishes under topic `storage.watermark` here — the wire name is the durable contract, not the in-process bus topic string). Unknown values are rejected by the gateway without disturbing the tunnel.
    pub topic: String,
}

/// Additive on v=1. Edge-held ALPR mode of one camera and, while the mode is not off, readiness counts over the camera's most recent vehicle tracks. Counts and one median only: never plate text, a token, a crop or a per-vehicle value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraAlprStatus {
    /// Plate crops localised in the window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crops: Option<u64>,
    /// Of `crops`, those that passed the sharpness gate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crops_sharp: Option<u64>,
    /// Median over `tracks` of the widest plate seen on the track, in pixels of the 1536-wide analysis frame. Omitted when no plate was seen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub median_plate_px: Option<u64>,
    /// Plate width gate the edge applies, in pixels of the 1536-wide analysis frame.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_plate_px: Option<u64>,
    /// The mode the edge has stored and is running.
    pub mode: String,
    /// Stable vehicle tracks finished in the window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracks: Option<u64>,
    /// Of `tracks`, those that reached a consensus read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracks_read: Option<u64>,
}

/// One camera's decode counters inside a `CameraDecodeHealthPayload` window. Identifiers and counts only — the camera's RTSP URL and ONVIF credentials never leave the edge (AGENTS.md rule 6).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraDecodeCounts {
    /// The per-core integer camera id, the same key `CameraRosterEntry.edge_camera_id` uses; the cloud maps it to a camera UUID through `cameras (core_id, edge_camera_id)`.
    pub edge_camera_id: u64,
    /// Compressed access units dropped ahead of the decoder DURING THIS WINDOW — a delta of the engine's cumulative `DecodeHealth::decoder_input_drops`, not the running total, so a condition that ends can be seen to end.
    pub input_drops: u64,
}

/// The shape of `BusEventPayload.payload` when `topic = "camera.decode.health"`. One periodic sample of every camera's decode health on this core, feeding the `camera.stream.degraded` platform-event type (Camera-scoped, stateful, warning). "Degraded" here is the catalogue's own definition — decode errors above a threshold — read off `nexus_pipeline::DecodeHealth::decoder_input_drops`, the compressed access units the RGB branch's decoder-input queue leaked ahead of the decoder. That is deliberately NOT camera liveness, which is already `camera.offline` from the roster; a camera can stream perfectly and still be losing access units, and a camera that has stopped streaming is offline rather than degraded. The edge sets `drop_threshold` because the cloud cannot see the decode chain, the same division of labour as `storage.watermark`. Sticky like `sink.delivery.health`, not one-shot: a census is sent immediately on every reconnect and again whenever the picture changes, so a lost envelope cannot strand an open condition. The edge carries its per-camera baseline ACROSS reconnects, so the on-connect census reports the drops accumulated while the tunnel was down rather than an empty window. `cameras` is a complete census of the cameras this core has decode health for — including cameras at zero drops — so the cloud resolves the condition for any camera the census omits, UNLESS `truncated` says the omission is the cap rather than health. Deliberately ids, counts and durations only — never the RTSP URL, ONVIF credential or `PipelineStatus.last_error` (a free-form GStreamer string whose `debug` field embeds the source URI), all of which stay edge-resident per AGENTS.md rule 6 / REPO_BOUNDARY R5b.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraDecodeHealthPayload {
    /// One entry per camera the core recorded decode health for during the window, INCLUDING cameras at zero drops — the absent-vs-zero distinction the cloud needs to resolve a condition rather than leave it open forever. Ordered worst-first and cut to `maxItems`, which `truncated` reports; bounded so the sample cannot approach the gateway's per-payload ceiling.
    pub cameras: Vec<CameraDecodeCounts>,
    /// Access-unit drops inside one window above which the edge considers a camera's stream degraded. Zero means any loss counts, matching the engine's own shipped verdict rule (`decode_verdict::compute_decode_verdict` treats `decoder_input_drops > 0` as `over`), because one lost access unit corrupts every picture until the next IDR.
    pub drop_threshold: u64,
    /// True when `cameras` was cut to `maxItems` and one or more cameras were dropped from the census. The census is then NOT complete, so absence carries no information and a consumer MUST NOT resolve `camera.stream.degraded` for the cameras it omits — resolving on a known-incomplete census would assert health about a camera the core never reported on. Optional and absent-means-false, so an older edge that never sets it is unaffected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
    /// Length of the sampling window the per-camera counters below were accumulated over.
    pub window_secs: u64,
}

/// Cloud → Edge. Reply to a camera_roster. `permanent_failure` tells the edge to stop retrying this revision (e.g. malformed metadata). `accepted_revision` is echoed back so the edge can drop the outbox entry and advance its high-water-mark.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraRosterAckPayload {
    pub accepted_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub status: String,
}

/// One camera in a CameraRosterPayload. Per AGENTS.md Rule 6 this struct MUST NOT carry any per-camera credential (RTSP URL with embedded creds, ONVIF password, etc.) — those stay edge-resident. Metadata only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraRosterEntry {
    /// Additive on v=1. Sent only to a cloud whose heartbeat_ack lists `camera_roster_alpr`. Omitted means the edge makes no statement: the cloud changes nothing for that camera.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alpr: Option<CameraAlprStatus>,
    /// Source video codec. Optional.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    /// Per-core integer id. Cloud uses this as the dedup key together with (core_id).
    pub edge_camera_id: u64,
    /// Operator-controlled on the edge.
    pub enabled: bool,
    /// Source backend on the edge. Identifies how the edge ingests this camera but reveals no credential material.
    pub kind: String,
    /// Active detector kind on this camera (e.g. "yolo", "yolo_world", "yoloe", "mock"). Optional metadata; the wire shape doesn't constrain the value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_kind: Option<String>,
    pub name: String,
    /// Edge-observed liveness in the last frame-source pass. Optional.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub online: Option<bool>,
    /// Source resolution as negotiated. Optional — unknown for virtual/file kinds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<CameraRosterEntryResolution>,
    /// Monotonic counter incremented on every local mutation. Used by the cloud to ignore out-of-order rosters and (Phase D) for optimistic-concurrency on cloud-pushed config changes.
    pub revision: u64,
    /// Opaque key/value labels. Free-form; the cloud doesn't interpret them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<std::collections::BTreeMap<String, String>>,
    /// Edge wall-clock at the latest mutation that produced this revision.
    pub updated_at: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraRosterEntryResolution {
    pub height: u64,
    pub width: u64,
}

/// Edge → Cloud. Full snapshot of the camera roster on this core. Sent (a) on tunnel-up after enrollment, (b) immediately after any local camera CRUD (POST/PATCH/DELETE on /api/v1/cameras), and (c) opportunistically on the heartbeat cadence if the roster has changed since the last ack. The cloud treats this as authoritative — cameras present here are upserted into `cameras`; cameras previously known for this core but absent here are soft-deleted (`cameras.deleted_at = now()`). No credential material crosses the tunnel (AGENTS.md Rule 6). Phase A of the cloud-managed CRUD wedge.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraRosterPayload {
    /// Full list. Empty array is meaningful (= all cameras removed).
    pub cameras: Vec<CameraRosterEntry>,
    /// Monotonic per-core counter. Bumped on every local CRUD. Cloud drops envelopes whose revision is <= the last successfully-ingested one (out-of-order delivery defense).
    pub roster_revision: u64,
    /// Edge wall-clock at snapshot. Diagnostics only.
    pub snapshot_at: Timestamp,
}

/// Edge → Cloud. SPEC-203. A closed motion clip the core's upload selection is holding on the core: indexed in `held_clips`, not uploaded. Idempotent on `(core_id, edge_clip_id)`; writes nothing when the clip is already stored. Acknowledged with `clip_replicated_ack`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClipHeldPayload {
    /// Per-core integer id (matches cameras.edge_camera_id).
    pub camera_id: u64,
    pub duration_ms: u64,
    /// Core-local clip id, the same id a later clip_replicated carries.
    pub edge_clip_id: String,
    pub sha256_hex: String,
    pub size_bytes: u64,
    pub started_at: Timestamp,
    /// Milliseconds between the stills in `stills_blob_url`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub still_interval_ms: Option<u64>,
    /// Optional preview stills blob for the clip. Same SAS-issuing host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stills_blob_url: Option<String>,
}

/// Cloud → Edge. Reply to clip_replicated. Mirrors AlertAckPayload semantics — permanent_failure tells the edge outbox to mark the row suppressed (e.g. unknown camera_id, signature_invalid).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClipReplicatedAckPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub status: String,
}

/// Edge → Cloud. Sent after the edge successfully PUTs a closed motion clip to the SAS URL issued by POST /v1/cores/me/blob-sas. Cloud INSERTs a row into the `clips` table; the `(core_id, edge_clip_id)` UNIQUE index makes the handler idempotent under outbox replay (ARCHITECTURE.md §3.6, §8.5). Phase 2.3 / Phase 2.8.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClipReplicatedPayload {
    /// Phase 2.9 / ARCHITECTURE.md §21.2 — clip was already on the edge before this core enrolled. Cloud renders an `imported` badge and suppresses notify-svc fan-out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached_history: Option<bool>,
    /// Blob URL of the freshly-uploaded clip MP4. Always the SAS-issuing host; cloud strips the SAS query before storing.
    pub blob_url: String,
    /// Per-core integer id (matches cameras.edge_camera_id).
    pub camera_id: u64,
    /// Video codec inside the MP4. Optional; defaults to h264.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    /// Container format. Optional; defaults to mp4.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container: Option<String>,
    pub duration_ms: u64,
    /// Core-local clip id. Dedup key on cloud INSERT (cores.id × edge_clip_id).
    pub edge_clip_id: String,
    /// M-Alert-Clip — true when this is a short, burned-in alert clip (the alert's evidence, edge_clip_id prefixed `alert-`), not a passthrough motion clip. Cloud stores clips.is_alert_clip and the alert→clip resolver prefers it over the covering motion clip. Optional; defaults to false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_alert_clip: Option<bool>,
    /// Hex-encoded streaming SHA-256 of the clip bytes computed during MP4 write on the edge. Cloud stores in clips.sha256 and the Phase 6.17 integrity sweep verifies against Blob on read. Pairs with x-ms-blob-content-md5 set during PUT (ARCHITECTURE.md §8.5).
    pub sha256_hex: String,
    /// Final on-disk byte count after MP4 close. Used for tariff accounting + cold-storage cost projection.
    pub size_bytes: u64,
    pub started_at: Timestamp,
    /// Optional JPEG thumbnail blob URL. Same SAS-issuing host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thumbnail_blob_url: Option<String>,
}

/// Cloud → Edge. Server-initiated clean disconnect. Edge reconnects immediately.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloseSessionPayload {
    pub reason: String,
}

/// Edge → Cloud. Phase 7.5.5 (additive on v=1). Periodic + change-triggered digest of the edge's current canonical configuration state, one SHA-256 per fleet-settings category (rules, text_prompts, visual_prompts, detector_config, delivery_settings, talkdown_audio). Each hash is the lower-hex SHA-256 of the canonical JSON (recursively sorted object keys, arrays in document order, no insignificant whitespace) the edge derives from its local config for that category — byte-identical canonicalisation to the cloud's `fleet/effective` projection, so the cloud compares reported vs projected to surface configuration drift without round-tripping the full config. The edge emits this on startup and (debounced) whenever local config mutates (config.changed / delivery.settings.changed bus signals). A category hash is omitted when that category has no state on the edge. The cloud upserts these into `core_runtime_hashes` keyed on core_id; the edge-gateway resolves org_id from the cores FK. Additive: pre-7.5.5 cloud peers ignore this kind, pre-7.5.5 edges never emit it. No ack — fire-and-forget; the cloud reconciler is the recovery path when the tunnel is down.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreStateHashesPayload {
    /// Edge wall-clock when the hashes were computed. Diagnostics only — the cloud stores this as core_runtime_hashes.computed_at; reported_at is set server-side on receipt.
    pub computed_at: Timestamp,
    /// Lower-hex SHA-256 of the canonical JSON of the delivery settings singleton. Omitted when delivery settings are unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_settings_sha256: Option<String>,
    /// Lower-hex SHA-256 of the canonical JSON of the per-camera detector model overrides. Omitted when no camera overrides the detector model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detector_config_sha256: Option<String>,
    /// Lower-hex SHA-256 of the canonical JSON of the edge's full rule set. Omitted when the edge has no rules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules_sha256: Option<String>,
    /// Additive on v=1. Lower-hex SHA-256 of the canonical JSON of the fleet-managed talk-down library items that are ready to play on this core (items still downloading or rendering, failed items and locally created items are excluded). Omitted until the core has applied a `talkdown_audio` fleet push. Because this payload has `additionalProperties: false`, the cloud accepts this field before any core sends it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub talkdown_audio_sha256: Option<String>,
    /// Lower-hex SHA-256 of the canonical JSON of the per-camera detector text prompts. Omitted when no camera has text prompts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_prompts_sha256: Option<String>,
    /// Lower-hex SHA-256 of the canonical JSON of the per-camera attached visual prompts. Omitted when no visual prompts are attached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visual_prompts_sha256: Option<String>,
}

/// One detector kind the engine knows how to build, with the prompt vocabulary it actually resolves at boot. The console renders prompt suggestions from these entries instead of a hand-maintained mirror, so closed-vocab kinds advertise the exact label set the detector emits and open-vocab kinds advertise the baked prompt vocabulary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DetectorVocabEntry {
    /// Canonical detector kind name (e.g. "yolo", "yolo_world", "yoloe", "yoloe_promptfree", "yoloe_visual", "classifier_ensemble", "mock"). Matches CameraRosterEntry.model_kind values.
    pub kind: String,
    /// True iff the engine's router already built a layer for this kind at boot. The console may surface a restart-engine-to-activate hint for unloaded kinds chosen as a camera override.
    pub loaded: bool,
    /// Optional human-readable note describing the detector, shown beneath the suggestion strip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// True for open-vocab detectors (yolo_world / yoloe) that accept arbitrary user prompt strings but only emit labels from the baked vocabulary; false for closed-vocab detectors that emit a fixed label set. The console renders a free-text+suggestion box when true and a fixed chip strip when false.
    pub open_vocab: bool,
    /// Every label/prompt this detector kind is known to emit (closed-vocab) or accept (open-vocab baked vocabulary). Empty for detectors whose vocabulary is unknown (e.g. mock / visual-prompt).
    pub prompts: Vec<String>,
}

/// Cloud → Edge. Phase 7.0a. Operator-initiated diagnostic-tarball collection request. The cloud mints a single-use Azure Blob SAS PUT URL scoped to a unique `diag_id` path under the `diagnostics` container, then pushes this envelope down the existing edge-gateway tunnel. The edge tarballs (logs ∪ scrubbed-config ∪ telemetry snapshot ∪ optional sqlite dump), `reqwest::put`s the bytes to `sas_put_url`, then emits `diag_ready` (status=uploaded|failed) with the same `diag_id`. Operator-facing endpoints in the console resolve diag_id → fresh download SAS URL via Blob listBlobs. State-mutating on the edge (creates a tarball, makes outbound network calls), so `actor_token` is REQUIRED and the edge verifies signature + path-binding before any local work. The 30-second actor_token TTL is honoured for receipt-validation only; the tarball+upload work continues past the token expiry (the SAS URL has its own independent expiry).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiagCollectPayload {
    /// REQUIRED. JWT proves cloud-side operator provenance. Edge verifies signature, `aud=nexus-edge-rpc`, `path=diag_collect` (logical RPC path), and `exp > now`. State-mutating; same posture as `RpcCallPayload`.
    pub actor_token: ActorTokenJwt,
    /// Cloud-minted UUIDv7. Echoed back in the matching `diag_ready` envelope. Also the canonical key the cloud DB uses to track this collection request.
    pub diag_id: Uuid,
    /// SAS URL hard expiry. Edge gives up + emits `diag_ready{status=failed, error_code=sas_expired}` if it can't complete the upload by this time. Typical value is `now + 15 min`.
    pub expires_at: Timestamp,
    /// Optional. If true, include the live edge sqlite state DB in the tarball (operator opt-in — the DB may contain PII like camera names and clip metadata). Default false. If true but the edge can't snapshot the DB (file lock, disk full), the tarball is uploaded WITHOUT the sqlite file and `diag_ready` carries `error_code=include_sqlite_unavailable` with `status=uploaded` (partial success — operator can still inspect logs).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_sqlite: Option<bool>,
    /// Optional cap on the uncompressed tarball size, defense against runaway disk pressure. Default 52428800 (50 MiB). If the assembled tarball would exceed this, the edge truncates the noisiest input (typically logs) and adds a `_TRUNCATED.txt` marker file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// Single-use HTTPS PUT URL. Must include `sp=cw` (Create+Write) and `sr=b` (blob scope) per the cloud SAS-minting contract. Edge MUST NOT log this URL (it carries the SAS token).
    pub sas_put_url: String,
}

/// Edge → Cloud. Phase 7.0a. Completion notification for a `diag_collect`. Routed by the cloud orchestrator to the diag-tracking row keyed on `diag_id` (NOT the envelope `in_reply_to` — diag_collect is a fire-and-confirm pattern, not a sync RPC, because tarball assembly + upload can take 30+ seconds well past the actor_token's TTL). Cloud uses (status, error_code) to set the diag row's final state; the SPA polls that row to surface progress + the download button.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiagReadyPayload {
    /// Echoes back the `diag_collect.diag_id`. The cloud orchestrator uses this — not envelope.in_reply_to — to bind to the open diag row.
    pub diag_id: Uuid,
    /// Failure mode. Required when status=failed; ALSO present with status=uploaded for partial successes (currently only `include_sqlite_unavailable` — the tarball uploaded but the optional sqlite snapshot couldn't be included). `actor_token_invalid` arrives via this kind rather than as an envelope-level error so the cloud orchestrator can mark the diag row instead of just dropping the envelope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// Operator-facing detail. Optional; safe to display verbatim in the SPA (the edge MUST scrub paths/secrets before populating).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Uncompressed tarball size (informational). Required when status=uploaded; omitted when status=failed (no tarball was assembled or the upload itself failed). Compressed size is unavailable — the edge streams `tar | gzip` straight into reqwest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    /// `uploaded` = the bytes are in Blob and the operator can download them. `failed` = no usable bytes are in Blob; the operator may retry by calling the collect endpoint again.
    pub status: String,
}

/// Additive on v=1. One machine-routable loss-of-function condition, referenced by `EdgeHealth.issues`. The cloud renders these verbatim on the core detail page; `detail` is written to be actionable by an operator, and says so when the fix needs shell access to the box. NOTE: named `EdgeDegradation` rather than `EdgeHealthIssue` so it sorts BEFORE `EdgeHealth` — the TS emitter writes `$defs` in sorted order and zod evaluates `z.object` shapes eagerly, so a referent that sorts after its referrer is a temporal-dead-zone ReferenceError at module load.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeDegradation {
    /// Stable machine-readable cause. Defined codes, each with the `component` it is reported under: `detector_unavailable` (`detector`: a configured model could not be loaded, so the engine reports zero detections for it; one issue per failed model), `camera_source_stalled` (`live_view`: subscribed cameras have produced no new frame for longer than the live-view stall window; one issue naming every such camera), `decode_oversubscribed` (`decode`: a fixed-function video decode engine is oversubscribed, so every camera decoding on it drops or duplicates frames), `recorder_stub` (`recorder`: the clip recorder is the stub while cameras are enabled, or while the camera list cannot be read to count them, so nothing is recorded), `camera_pipeline_stopped` (`pipeline`: a camera's analysis pipeline exited without being stopped, so nothing on it is detected, alerted on or saved as a motion clip until the engine's next supervision pass restarts it; one issue naming every such camera), `camera_config_unreadable` (`store`: stored camera rows this engine build cannot read, so those cameras do not run until each is deleted or saved again; one issue naming every such camera), `speaker_offline` (`talkdown`: a configured talk-down speaker has not answered its last reachability check; one issue naming every such speaker), `talkdown_audio_failed` (`talkdown`: synced talk-down library items failed to download or render, so they cannot be played until the next sync re-pushes them), `talkdown_rule_failing` (`talkdown`: rules whose last automatic talk-down attempt in the past 24 h failed because the speaker was missing or unreachable or the audio was missing). The cloud notifies when a code joins the set of open codes, never when only a `detail` changes, so a code names a kind of condition, never one occurrence of it. Unknown codes MUST render as the raw string rather than being dropped, so a newer edge can report a condition an older console has no special-casing for.
    pub code: String,
    /// Subsystem that is impaired, e.g. `detector`. Used to group issues in the UI.
    pub component: String,
    /// Operator-facing explanation, truncated by the edge to 512 chars. For `detector_unavailable` this is the detector kind, a colon, and its diagnostic; for a model that failed to resolve, the diagnostic names both the shape that was requested and the shapes present in the model pack.
    pub detail: String,
}

/// Additive on v=1. Edge-reported health roll-up carried on the heartbeat. `ok` means every subsystem the edge self-checks is functioning; `degraded` means the engine is up and answering the tunnel but has at least one known loss of function described in `issues`. What still works depends on the issue: under `recorder_stub` nothing is recorded, and under `detector_unavailable` the failed model detects nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeHealth {
    /// Open loss-of-function conditions. Empty or omitted when `status` is `ok`. Capped at 16 — the edge reports distinct conditions, not per-occurrence events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issues: Option<Vec<EdgeDegradation>>,
    /// Roll-up over `issues`. `degraded` iff `issues` is non-empty.
    pub status: String,
}

/// Cloud → Edge. Push triggered by Stripe webhook or initial enrollment. Edge persists + applies immediately.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntitlementUpdatePayload {
    /// Compact JWS. Verified with the entitlement public key bundled at enrollment.
    pub jwt: String,
}

/// Edge → Cloud. Phase M_PERF_CROWD A3 (additive on v=1). Batched form of `entity_sighting`: an array of up to 32 `EntitySightingPayload` items, intended to amortise WSS frame overhead and JSON dictionary warmup over a 100ms drain window. Cloud routing is identical to `entity_sighting` — each item is validated and inserted independently; a rejection of one item does NOT discard the batch. Edges MUST only emit this kind when the cloud advertised `entity_sighting_batch` in `HeartbeatAckPayload.cloud_capabilities`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntitySightingBatchPayload {
    /// 1..32 sightings. Order is preserved on insert.
    pub items: Vec<EntitySightingPayload>,
}

/// Edge → Cloud. Phase 5 (additive on v=1). Appearance-embedding sighting for the identity-graph linker. Sent at first-detection per stable track + every 5 s while alive. `embedding_b64` is base64 of little-endian float32[embedding_dim]; allowed `embedding_model` values are `dinov2-s-v1` (384 dims) and `osnet-x1.0-v1` (512 dims). `entity_local_id` is the engine's per-track UUIDv7 — the cloud assigns the cross-camera `entity_global_id` via the pgvector linker. `bbox` is in the supervisor frame; `frame_w/frame_h` carry those dims so the cloud can scale to native MP4 resolution when overlaying. **Hard invariant per REPO_BOUNDARY R9:** appearance embeddings only; the gateway rejects envelopes whose `embedding_model` matches a face-recognition model name (`AdaFace`, `ArcFace`, `InsightFace`, `Buffalo`, `FaceNet`, `SphereFace`, `CosFace`, `MagFace`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntitySightingPayload {
    /// [x, y, w, h] absolute pixel coords in the supervisor frame (see `frame_w` / `frame_h`).
    pub bbox: Vec<u64>,
    /// Per-core integer id (matches cameras.edge_camera_id).
    pub camera_id: u64,
    /// Phase 6.8 (additive on v=1). Optional detector class name (raw detector vocabulary, e.g. `person`, `car`, `truck`, `bicycle`). Cloud normalises into `entities.kind` via the gateway-side allowlist: `person` → `person`; `car|truck|motorcycle|bus|bicycle|vehicle` → `vehicle`; anything else (or omitted) → `unknown`. Pre-6.8 edges omit this field and continue to produce `unknown`-kind entities.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class_label: Option<String>,
    /// Detector confidence for the track at this sighting.
    pub confidence: f64,
    /// Base64 of `float32[embedding_dim]` in little-endian by default. When `embedding_dtype` is `"f16"`, length is `2 * embedding_dim` bytes (IEEE-754 binary16 little-endian) before base64 padding.
    pub embedding_b64: String,
    /// Must agree with `embedding_model`: 384 for `dinov2-s-v1`, 512 for `osnet-x1.0-v1`. Cloud rejects with `embedding_dim_mismatch` otherwise.
    pub embedding_dim: i64,
    /// Phase M_PERF_CROWD A1: numeric type of `embedding_b64`. Omitted/null/`"f32"` mean little-endian float32 (legacy / pre-Phase-A engines). `"f16"` means little-endian IEEE-754 binary16 — the cloud expands to FP32 on ingest. Edges MUST only emit `"f16"` when the cloud advertised `embedding_dtype_f16` in `HeartbeatAckPayload.cloud_capabilities`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_dtype: Option<String>,
    /// Free-form on the wire but constrained to the cloud's allowlist; unknown values are rejected with `embedding_model_unknown`. Face-recognition model names are rejected with `embedding_face_model_rejected` (REPO_BOUNDARY R9).
    pub embedding_model: String,
    /// Stable per-track id (engine UUIDv7). Two sightings with the same `(core_id, entity_local_id)` are the same track on the edge; the cloud uses it as the dedup key and to follow a track across re-sends.
    pub entity_local_id: String,
    /// Supervisor frame height (typically 540 for RTSP sources).
    pub frame_h: u64,
    /// Supervisor frame width (typically 960 for RTSP sources — see `RTSP_SOURCE_FRAME_WIDTH` in the engine).
    pub frame_w: u64,
    /// True for the first envelope emitted for this (core_id, entity_local_id); false for periodic re-sends.
    pub is_first_sighting: bool,
    /// Edge wall-clock of the FIRST frame the track was observed on.
    pub started_ts: Timestamp,
    /// Edge wall-clock of THIS sighting (== started_ts for the first envelope, > started_ts for periodic re-sends).
    pub ts: Timestamp,
}

/// Phase 8.2 — pointer to the urgent-upload clip the cloud verifier samples keyframes from. Edge populates this when an alert fires; sas_url is dereferenceable by the time the alert reaches the verifier (8.3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceClipRef {
    /// Clip-relative end of the evidence window, ms.
    pub frame_end_ms: u64,
    /// Clip-relative start of the evidence window, ms.
    pub frame_start_ms: u64,
    /// Signed Blob SAS URL for the evidence clip MP4.
    pub sas_url: String,
}

/// Cloud → Edge. Reply to a heartbeat. May hint at cert rotation after day 75. Phase M_PERF_CROWD A: optionally carries `cloud_capabilities` so the edge can gate batched / FP16 sighting envelopes on cloud-side support. Talk-down (additive): optionally carries `talkdown_auto_allowed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeartbeatAckPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_rotate: Option<HeartbeatAckPayloadCertRotate>,
    /// Phase M_PERF_CROWD A: advertised gateway capabilities. Edge enables a feature only if the corresponding tag is present. Defined tags so far: `entity_sighting_batch` (gateway routes batched envelopes), `embedding_dtype_f16` (gateway decodes FP16 embeddings), `camera_roster_alpr` (gateway accepts the `alpr` property of a `CameraRosterEntry`; the edge sends it only after seeing this tag), `plate_sighting_batch` (gateway accepts `plate_sighting_batch` and `HeartbeatPayload.plate_key_version`, and sends `plate_sighting_batch_ack` and `plate_key_update`; the edge sends neither before seeing this tag), `alert_plate_sighting_id` (gateway accepts `AlertPayload.plate_sighting_id` and signs an upload URL for the blob class `plate`; the edge sends the field and asks for that URL only after seeing this tag), `plate_list_sync` (gateway accepts `HeartbeatPayload.plate_list_version` and `AlertPayload.plate_list`, `plate_list_id`, `plate_list_possible` and `plate_list_late`, and sends `plate_list_sync`; the edge sends none of the five before seeing this tag). Unknown tags are ignored; missing field is treated identically to an empty array (pre-Phase-A gateway).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_capabilities: Option<Vec<String>>,
    pub server_ts: Timestamp,
    /// Additive on v=1. Whether the core may play a rule's talk-down audio automatically (ADR-095). `false` disallows automatic plays within one heartbeat; manual and live talk-down are unaffected. Omitted means "no change": the core keeps the last value it received, and a core that has never received `true` plays nothing automatically. The cloud sends it only to cores whose latest heartbeat advertised the `talkdown_rules` cap, because this payload has `additionalProperties: false` and an older engine would reject the whole ack.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub talkdown_auto_allowed: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeartbeatAckPayloadCertRotate {
    pub reason: String,
}

/// Edge → Cloud. Sent every 30 s. Minimum health snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeartbeatPayload {
    /// Optional. Inference capability profile the edge probed (nexus-probe HardwareProfile), e.g. "hailo" or "intel-npu"; "dev" on unprovisioned/dev builds. Omitted by pre-capability-profile edges. Replaces the former required hardware-tier field (t10..t64) in place on v=1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability_profile: Option<String>,
    /// Phase 10 (additive on v=1). Edge-advertised live-view capabilities. Defined tags: `live_view` (the always-on LBR snapshot pump is available) and `webrtc` (the gstreamer-webrtc HD sub-pipeline is compiled in). The cloud greys the HD control / hides the live wall for cores that do not advertise the matching tag (an N-1 edge, or a build without the gstreamer-webrtc feature). Talk-down tags (additive on v=1): `talkdown_stored` (the engine stores the org talk-down library and plays items by `audio_uid`; the cloud syncs the library only to cores advertising it), `talkdown_tts` (the engine renders text-to-speech items locally), `talkdown_rules` (the engine plays a rule's talk-down audio automatically and reads `HeartbeatAckPayload.talkdown_auto_allowed`), `talkdown_hw_volume` (at least one speaker's volume is set on the speaker itself through ONVIF rather than as a core-side gain). ALPR tag (additive on v=1): `alpr` (the engine has both plate models loaded and is not on the Hailo profile; the cloud lets a camera be set to shadow only on a core advertising it). Plate list tag (additive on v=1): `plate_list_sync` (the engine applies `plate_list_sync`, holds an alert while a plate's list state is pending, and stamps `AlertPayload.plate_list`; the cloud sends the message only to a core advertising it). The cloud stores the latest list in `cores.edge_caps`, replaced on every heartbeat. Unknown tags ignored; missing field is treated identically to an empty array (pre-Phase-10 edge).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caps: Option<Vec<String>>,
    /// Phase 1.15: edge wall-clock for skew tracking (gateway writes EMA to cores.last_skew_ms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge_ts_unix_ms: Option<u64>,
    /// Additive on v=1. Edge self-assessment of loss-of-function conditions that leave the engine running but not doing its job (e.g. the object detector failed to load its model, so no detections are produced at all). Distinct from `cores.status`, which tracks tunnel connectivity: a core can be perfectly online and still be blind. Omitted by pre-health edges, which the cloud treats as `ok`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health: Option<EdgeHealth>,
    /// Phase C: operator-set engine display name (admin/server/identity). Gateway upserts into cores.name as a cache; UI renders this everywhere a core is listed. Omitted by pre-Phase-C edges; empty string is treated identically to omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub online_cameras: u64,
    /// Additive on v=1. The plate key version the core holds, 0 for none. Sent only after the cloud advertised `plate_sighting_batch` and only while at least one camera's stored ALPR mode is live. Omitted means the core asks for nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plate_key_version: Option<u64>,
    /// Additive on v=1. The version of the plate list file the core holds, 0 for none. Sent only after the cloud advertised `plate_list_sync` in `HeartbeatAckPayload.cloud_capabilities`. Omitted means the core asks for nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plate_list_version: Option<u64>,
    pub queued_alerts: u64,
    /// Phase 7: OTA-update status block. Omitted by pre-Phase-7 edges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<ReleaseStatus>,
    /// Seconds since the running engine image started. It resets on every engine restart, including the in-place self-exec restart, and never when the tunnel reconnects: the cloud reads a decrease as a restart (core.restarted.unexpected, BUG-339).
    pub uptime_s: u64,
    /// Engine semver, e.g. "0.5.0".
    pub version: String,
}

/// One camera's entry in held_clips_state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeldCameraState {
    pub camera_id: u64,
    pub held_bytes: u64,
    pub held_count: u64,
    /// Oldest held clip; omitted when none is held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_held_started_at: Option<Timestamp>,
    /// Oldest closed motion clip whose upload the cloud has not acknowledged; omitted when there is none, and the cloud then prunes every held row for the camera. The prune watermark.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_local_started_at: Option<Timestamp>,
}

/// Edge → Cloud. SPEC-203. What the core holds, per camera. Sent when it changed and at least once an hour. The cloud prunes `held_clips` rows older than each camera's `oldest_local_started_at` and stores the rest on the core row. No acknowledgement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeldClipsStatePayload {
    pub cameras: Vec<HeldCameraState>,
    /// Held clips deleted by disk pressure in the last 24 hours.
    pub pressure_deleted_24h: u64,
    /// The core's motion clip retention.
    pub retention_days: u64,
    pub upload_selection: UploadSelection,
}

/// Phase 10 (additive on v=1). One ICE server for a WebRTC session, shaped like the browser RTCIceServer dict. STUN entries carry only `urls`; TURN entries additionally carry ephemeral HMAC `username` / `credential` (30-min TTL) minted by the api-gateway from the coturn static-auth-secret.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IceServer {
    /// TURN only. base64(HMAC-SHA1(static_auth_secret, username)); 30-min TTL. Never logged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
    /// STUN/TURN URLs, e.g. "stun:turn.nexusedge.ai:3478", "turn:turn.nexusedge.ai:3478?transport=udp", "turns:turn.nexusedge.ai:5349".
    pub urls: Vec<String>,
    /// TURN only. Ephemeral username `<expiry_unix>:<rand>` (coturn long-term-credential REST convention).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
}

/// Edge → Cloud. Phase 10 (additive on v=1). One adaptive-fps JPEG snapshot for a subscribed camera. Fire-and-forget: the cloud LiveHub fans it out to every subscribed browser, and it is the FIRST payload dropped under backpressure (a dropped frame is invisible — the next snapshot supersedes it). The frame is the CLEAN supervisor frame (no detection overlays), resized to the subscriber's tile size, JPEG q70–75. Emitted at the fps_tier floor when the scene is static (keepalive: grid 2 fps, focus 8 fps) and bursts up to the tier ceiling on pixel motion (grid 8 fps, focus 15 fps).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LbrFramePayload {
    /// Per-core integer id (matches cameras.edge_camera_id). Disambiguates cameras multiplexed on the one live WS.
    pub camera_id: u64,
    /// Base64-encoded JPEG of the clean, tile-sized supervisor frame. Bounded so one lbr_frame stays within the 256 KiB envelope cap; in practice a 640×360 q70 JPEG is ~15–50 KiB. The edge keeps encodes well under the cap.
    pub jpeg_b64: String,
    /// Edge capture wall-clock, unix ms. Diagnostics / staleness only — never used for security or ordering (frames are idempotent snapshots).
    pub ts: u64,
}

/// Cloud → Edge. Phase 10 (additive on v=1). Requests the edge start (or keep running) the always-on Low-Bit-Rate JPEG snapshot pump for one camera. The cloud LiveHub ref-counts browser subscribers and sends exactly one lbr_subscribe when the first viewer engages a (core, camera); it re-sends when the max tile size or highest fps_tier across viewers changes. Idempotent — a subscribe for an already-pumping camera just updates the encode target. LBR rides the gateway WSS path and never touches WebRTC / coturn.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LbrSubscribePayload {
    /// Per-core integer id (matches cameras.edge_camera_id).
    pub camera_id: u64,
    /// Optional. Adaptive-fps ceiling tier: `grid` (~4 fps, a normal wall cell) or `focus` (~8 fps, the hovered/selected cell warmed for a smoother preview). Omitted = grid. The edge takes the highest tier across all viewers of the camera.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fps_tier: Option<String>,
    /// Optional. On-screen tile height in CSS pixels. Omitted = native height.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tile_h: Option<u64>,
    /// Optional. On-screen tile width in CSS pixels the client is painting into; the edge encodes to actual need and never upscales past the native supervisor frame. Omitted = native width.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tile_w: Option<u64>,
}

/// Cloud → Edge. Phase 10 (additive on v=1). The LiveHub's last browser subscriber for a (core, camera) disengaged (removed the cell, switched preset, closed the tab, or the WS dropped). The edge stops that camera's LBR pump within ~1 s. Idempotent / no-op when the camera is not pumping.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LbrUnsubscribePayload {
    /// Per-core integer id (matches cameras.edge_camera_id).
    pub camera_id: u64,
}

/// Cloud → Edge. Phase 2 (additive on v=1). The SFU's SDP answer to the edge's live_hd_offer, relayed by the api-gateway. The edge sets it as the remote description to complete the publish handshake. Routed by session_id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveHdAnswerPayload {
    /// The SFU's SDP answer (unified-plan).
    pub sdp: String,
    /// Echoes the live_hd_start.session_id.
    pub session_id: Uuid,
}

/// Cloud → Edge. Phase 2 adaptive-bitrate (additive on v=1). Carries a client-measured downlink hint so the edge encoder tracks the SLOWEST real subscriber's receive path instead of the fat edge→SFU relay leg. Background: over the Cloudflare SFU the edge's rtpgccbwe/TWCC only observes the edge→CF publish leg (datacenter-class), so it ramps to its static ceiling and over-sends into a browser whose CF→client downlink is narrower — packets drop, the browser floods PLI, the forced IDR also can't fit, and the stream goes black with no end-to-end feedback path. The api-gateway samples each viewer's inbound-rtp stats, derives a target, takes the MIN across all viewers of the shared publisher, and sends this. The edge clamps the running session's rtpgccbwe `max-bitrate` (and encoder `bitrate`) to `target_kbps`. Idempotent; a hint for an unknown/torn-down session is dropped. Routed by session_id (the live_hd_start publish session).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveHdBitratePayload {
    /// Echoes the live_hd_start.session_id (the shared publisher's cloud↔edge handshake id).
    pub session_id: Uuid,
    /// Target encoder ceiling in kbps for this publisher, the min across all viewers' measured downlinks. Clamped by the cloud to [600, 4000]: 4000 is the relay-safe ceiling above which the delay-based estimate has been observed to run away and collapse the return feedback (the edge never raises past it); 600 keeps 1080p watchable at the floor. The edge applies min(GCC_MAX, target_kbps).
    pub target_kbps: u64,
}

/// Edge → Cloud. Phase 2 (additive on v=1). The edge's SDP offer to publish its local HD track. The api-gateway relays it to the Cloudflare SFU (tracks/new, location=local) and returns the SFU's answer as live_hd_answer. ICE is bundled in the SDP (the edge waits for gathering-complete before sending). Routed by session_id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveHdOfferPayload {
    /// The edge's SDP offer (unified-plan, send-only), ICE candidates bundled.
    pub sdp: String,
    /// Echoes the live_hd_start.session_id.
    pub session_id: Uuid,
}

/// Edge → Cloud. Phase 2 (additive on v=1). The edge confirms it is publishing the HD stream and reports the transport-specific handle browsers subscribe to. For `sfu`, `track_name` is the SFU track name (the api-gateway pairs it with the publisher session to create per-browser subscriber sessions). For `moq`, `broadcast`/`track` identify the relay broadcast. `codec` is what the edge actually sent. Routed by session_id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveHdPublishingPayload {
    /// MoQ-only. The relay broadcast id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broadcast: Option<String>,
    /// Optional. The video codec the edge actually published.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    /// Echoes the live_hd_start.session_id.
    pub session_id: Uuid,
    /// MoQ-only. The relay track name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track: Option<String>,
    /// SFU-only. The SFU track name browsers subscribe to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_name: Option<String>,
    /// The transport this stream is published on.
    pub transport: String,
}

/// Cloud → Edge. Phase 2 dual-transport (additive on v=1). Tells the edge to begin publishing the solo (expanded) camera's HD stream on the selected transport. For `sfu` the edge builds a send-only webrtcbin, gathers ICE, and replies live_hd_offer (the api-gateway relays it to the Cloudflare SFU publisher session it already created and returns live_hd_answer). For `moq` (gated until preview) the edge publishes to the relay. The edge never talks to the SFU directly — the api-gateway holds CALLS_APP_SECRET and proxies. Routed by session_id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveHdStartPayload {
    /// Per-core integer id (cameras.edge_camera_id) of the solo camera to publish.
    pub camera_id: u64,
    /// SFU-only. STUN + ephemeral Cloudflare TURN servers the edge publisher webrtcbin uses to gather srflx/relay candidates so its offer reaches the SFU through NAT. Omitted / empty = host candidates only. Ignored for `moq`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ice_servers: Option<Vec<IceServer>>,
    /// Optional. `passthrough` (default) or `transcode` to H.264 when the subscriber can't decode the native codec. Omitted = passthrough.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// MoQ-only. The cloud-chosen broadcast name the edge publishes under (stable per camera so every viewer subscribes the same fan-out). Omitted for `sfu`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moq_broadcast: Option<String>,
    /// MoQ-only. The signed publish JWT (operations:[publish]) the edge presents as `?jwt=`. Cloudflare mints + signs it; the api-gateway relays it here. Revoked on live_hd_stop. Omitted for `sfu`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moq_publish_token: Option<String>,
    /// MoQ-only. The relay WebTransport base URL the edge publisher dials (e.g. https://relay.cloudflare.mediaoverquic.com). The edge appends `?jwt=<moq_publish_token>` at the root path. Omitted for `sfu`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moq_relay_url: Option<String>,
    /// Cloud-minted HD session id; echoed on every live_hd_* for this session.
    pub session_id: Uuid,
    /// Optional. Which camera stream to publish: `sub` (default) or `main`. Omitted = sub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<String>,
    /// HD transport for this session (matches the core's hd_transport setting).
    pub transport: String,
}

/// Cloud → Edge. Phase 2 (additive on v=1). Tears down the edge's HD publish for this session (last browser viewer left, or the transport was switched). The edge stops the publisher webrtcbin / MoQ publisher and releases the camera stream. Idempotent. Routed by session_id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveHdStopPayload {
    /// Echoes the live_hd_start.session_id.
    pub session_id: Uuid,
}

/// Edge → Cloud. Additive on v=1. The detector-prompt vocabulary the engine actually resolved at boot — one DetectorVocabEntry per detector kind the engine knows how to build. Sent on tunnel-up and whenever the loaded model pack changes (rare — effectively per OTA / restart). The console renders prompt suggestions from this live data instead of a hand-maintained mirror of the engine's label map. Fire-and-forget — no ack in the v1 wire schema; the cloud upserts these into core_model_catalog keyed on core_id (org_id resolved from the cores FK), and the next report on reconnect is the recovery path. Pre-feature cloud peers ignore this kind; pre-feature edges never emit it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCatalogPayload {
    /// Edge wall-clock when the catalog was built (engine boot). Diagnostics only — the cloud stores this as core_model_catalog.computed_at; reported_at is set server-side on receipt.
    pub computed_at: Timestamp,
    /// inference.model.kind from the loaded config — the kind every camera that does NOT set a per-camera override runs against.
    pub default_kind: String,
    /// One entry per detector kind the engine knows how to build, regardless of whether the router currently has a layer for it (loaded distinguishes).
    pub kinds: Vec<DetectorVocabEntry>,
}

/// Cloud → Edge. Additive on v=1. The org's current plate key. Sent only to a core whose heartbeat carried `plate_key_version` and only when that version is not the current one. The core writes it to its key file and never to its database, config or logs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlateKeyUpdatePayload {
    /// Standard base64 of the 32-byte HMAC-SHA256 key.
    pub hmac_key_b64: String,
    pub key_version: u64,
    /// Standard base64 of the 65-byte uncompressed SEC1 P-256 public key.
    pub seal_public_key_b64: String,
}

/// Cloud → Edge. Additive on v=1. Tells a core which plate list file is current for it. Sent only to a core whose heartbeat `caps` carry `plate_list_sync`, and only when the `plate_list_version` it reported is not the current one. The core downloads the file, checks size and hash, and replaces its whole list or changes nothing. There is no reply: the next heartbeat reports the version the core then holds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlateListSyncPayload {
    /// Short-lived signed read URL. Never logged by either side.
    pub download_url: String,
    /// The plate key version every token in the file was made with. 0 only for a file with no entries from an org that has no key yet.
    pub key_version: u64,
    /// The org's list version the file was derived at. 0 only when the core reported another version and the org has never had a list, for example after a restore; the file is then empty.
    pub list_version: u64,
    /// SHA-256 of the file bytes.
    pub sha256: String,
    pub size_bytes: u64,
}

/// Additive on v=1. One plate read on one vehicle track. It carries two keyed tokens and the plate text sealed to the org's public key. It never carries plate text or a crop.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlateSighting {
    /// [x, y, w, h] of the plate in the analysis frame.
    pub bbox: Vec<u64>,
    /// Per-core integer id (matches cameras.edge_camera_id).
    pub camera_id: u64,
    pub confidence: f64,
    pub entity_local_id: String,
    pub frame_h: u64,
    pub frame_w: u64,
    pub is_final: bool,
    pub plate_px_width: u64,
    /// Standard base64 of the 98-byte sealed box, format 1.
    pub plate_text_sealed_b64: String,
    pub plate_token: String,
    pub plate_token_folded: String,
    pub recogniser_model: String,
    /// The cloud keeps the highest revision it has seen for a sighting_id.
    pub revision: u64,
    /// UUIDv7 made by the edge. The same for every revision of one sighting.
    pub sighting_id: String,
    pub started_ts: Timestamp,
    pub token_key_version: u64,
    pub ts: Timestamp,
}

/// Cloud → Edge. Additive on v=1. Reply to `plate_sighting_batch`, matched by `in_reply_to`. An id in `stored` or `rejected` leaves the spool. `refused` means the whole batch was refused and nothing was stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlateSightingBatchAckPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejected: Option<Vec<PlateSightingRejection>>,
    /// Ids now held at the sent revision or a higher one.
    pub stored: Vec<String>,
}

/// Edge → Cloud. Additive on v=1. 1 to 32 plate sightings from the edge's durable spool. Sent only after the cloud advertised `plate_sighting_batch` in `HeartbeatAckPayload.cloud_capabilities`. The edge sends one batch, waits for its ack, then sends the next.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlateSightingBatchPayload {
    pub items: Vec<PlateSighting>,
}

/// Additive on v=1. One sighting of a `plate_sighting_batch` the cloud did not store, and why.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlateSightingRejection {
    pub reason: String,
    pub sighting_id: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseStatus {
    pub channel: String,
    pub current_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_update_attempt_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_update_result: Option<String>,
    pub recording_active: bool,
}

/// Cloud → Edge. Proxies an HTTP call to the edge's loopback admin API. State-mutating methods MUST carry actor_token.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcCallPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_token: Option<ActorTokenJwt>,
    /// Optional request body. Base64 of the raw bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<std::collections::BTreeMap<String, String>>,
    pub method: String,
    /// Absolute path on the edge loopback admin API.
    pub path: String,
    /// Phase 1.16: propagated from HTTP Idempotency-Key for end-to-end dedup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<Uuid>,
}

/// Shape of body on 4xx/5xx responses. See WIRE_PROTOCOL.md §4.3 for the full code catalogue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcErrorBody {
    pub error: String,
    pub message: String,
    /// Optional machine-readable cause, where one status covers several. The edge sets it on expedite refusals: clip_not_found, already_replicated, still_recording, not_hashed (WIRE_PROTOCOL.md §4.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Edge → Cloud. Reply to an rpc_call. Uses envelope.in_reply_to to bind to the original.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcResponsePayload {
    pub body: serde_json::Value,
    pub status: u64,
}

/// Structural shape of the JWT body inside a remote-shell `actor_token`. Deliberately a SEPARATE type from ActorTokenClaims, not a variant of it: the `aud` const differs, and this token binds to a `session_id` instead of an (http_method, path) pair. Keeping them structurally incompatible means an /admin/* RPC token can never satisfy a shell verifier and vice versa, even if a future verifier bug relaxed the `aud` check. Not transmitted standalone — included so codegen produces a typed verifier struct on the edge side.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShellActorTokenClaims {
    pub aud: String,
    pub core_id: Uuid,
    /// MUST be iat + 30 s. Authorizes OPENING the pipe only; the session's own `expires_at` governs how long it may live.
    pub exp: UnixSeconds,
    pub iat: UnixSeconds,
    /// https://entitlement.nexus.example
    pub iss: String,
    pub jti: Uuid,
    pub org_id: Uuid,
    pub role: String,
    /// MUST equal `shell_session_open.session_id`. Binds the token to exactly one session so it cannot be replayed to open a second pipe.
    pub session_id: Uuid,
    /// `user:<uuid>` of the org admin who ISSUED the grant, or `system:shell-broker`. Never the recipient — the recipient holds no Nexus account (REMOTE_SHELL_PLAN §1.1 R8).
    pub sub: String,
}

/// Cloud → Edge. Remote shell kill switch. Tears down a live session immediately. Idempotent: closing an unknown or already-closed `session_id` is a no-op and is NOT an error. Carries no actor_token by design — revocation must work even when token minting is degraded, and the worst a spurious close can do is end a session early.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShellSessionClosePayload {
    /// Why the cloud is closing it. Surfaced verbatim in the engine's local audit line and in the recipient's terminal.
    pub reason: String,
    /// Session to tear down.
    pub session_id: Uuid,
}

/// Edge → Cloud. Remote shell. Terminal notification for a session, whether it ended by recipient disconnect, expiry, byte ceiling, kill switch, or local failure. Routed on `session_id`, not envelope `in_reply_to` — a session outlives the 30-second actor_token that opened it, so this is a fire-and-confirm pattern rather than a synchronous RPC reply.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShellSessionClosedPayload {
    /// Bytes relayed sshd → recipient.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_down: Option<u64>,
    /// Bytes relayed recipient → sshd. Zero when the session never attached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_up: Option<u64>,
    /// Optional operator-facing detail. The edge MUST scrub paths and secrets before populating.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// `disabled_on_core` means `[remote_access] enabled = false` — the box owner never opted in, and no pipe was opened. `bad_side_channel_host` means the cloud tried to point the engine at a host other than its own tunnel endpoint, which is treated as hostile and logged loudly.
    pub reason: String,
    /// Echoes `shell_session_open.session_id`. The cloud binds on this to close out the `shell_sessions` row.
    pub session_id: Uuid,
}

/// Cloud → Edge. Remote shell. Instructs the engine to open a SECOND, non-enveloped binary WSS side-channel to `side_channel_url` and pipe it to the locally configured sshd. Sent ONLY once a human recipient has claimed a grant — never at grant time (see REMOTE_SHELL_PLAN §5). The side channel terminates on edge-gateway, the same service and the same FQDN as the control tunnel (SPEC-032); the interpreter that gives the bytes meaning dials that leg from the cloud side. The engine refuses unless `[remote_access] enabled = true` in nexus.toml. Note there is deliberately NO `target` field: the pipe destination comes exclusively from the engine's own config, so a compromised cloud cannot use a core as an SSRF pivot into the customer LAN.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShellSessionOpenPayload {
    /// REQUIRED. Edge verifies signature, `aud = nexus-edge-shell` (NOT `nexus-edge-rpc` — a distinct audience so an `/admin/*` RPC token can never be replayed as a shell grant), `core_id`, `jti` freshness, and `exp > now`. Minted at attach time with a 30-second TTL; it authorizes OPENING the pipe only, never its continuation.
    pub actor_token: ActorTokenJwt,
    /// Hard session expiry. The engine tears the pipe down at this instant regardless of cloud liveness, so a wedged broker cannot hold a shell open.
    pub expires_at: Timestamp,
    /// Optional byte ceiling across both directions. The engine closes with `close_reason = byte_limit` when exceeded. Defense-in-depth: edge-gateway enforces the same cap cloud-side.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// Cloud-minted session id. Echoed in `shell_session_close` / `shell_session_closed` and encoded in the SSH certificate principal for native-mode sessions.
    pub session_id: Uuid,
    /// `wss://<host>/v1/shell/edge/<session_id>`, where `<host>` is the control tunnel's own authority — the URL is derived cloud-side from the edge-gateway replica holding this core's tunnel, so it cannot name anything else (SPEC-032). The engine MUST still verify the host equals its control tunnel's before dialling — no second DNS name, no second port, no new outbound firewall rule. A mismatch is rejected with `close_reason = bad_side_channel_host`.
    pub side_channel_url: String,
}

/// One sink's delivery counters inside a `SinkDeliveryHealthPayload` window. Identifiers and counts only — the sink's URL, mailbox or SureView endpoint never leaves the edge (REPO_BOUNDARY R5b), and neither does `alert_sink_outbox.last_error`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkDeliveryCounts {
    /// Rows dead-lettered to this sink inside the window — retries exhausted, the alert will never be delivered.
    pub dead: u64,
    /// Outbox rows whose FIRST delivery attempt failed during the window. Deliberately not every failed attempt: the retry schedule allows 8 per row, so a per-attempt count would report one outage eight times.
    pub first_failures: u64,
    /// The operator-assigned sink identifier (`nexus_sinks::SinkId`). An id, never an endpoint.
    pub sink_id: String,
}

/// The shape of `BusEventPayload.payload` when `topic = "sink.delivery.health"`. One periodic sample of the edge's alert-delivery outbox, feeding three platform-event types at once: `sink.outbox.backlogged` (stateful — open while `queued > queue_threshold`, resolve below it), `sink.delivery.dead` (stateful, ONE condition per core rather than per sink — open while any sink in the sample dead-lettered, resolved by a sample in which none did; per-sink would be unresolvable, because a sink that stops receiving alerts stops appearing at all) and `sink.delivery.failed` (one-shot, per sink — appended when `first_failures` is non-zero). The edge sets `queue_threshold` because it is the dispatcher's own drain cadence (`nexus_sinks::dispatcher::BATCH_SIZE`, one bounded sweep per tick), which the cloud has no visibility into — the same division of labour as `storage.watermark`. Sticky like `storage.watermark`, not one-shot: a sample is sent immediately on every reconnect and again whenever the picture changes, so a lost envelope cannot strand an open condition. The on-reconnect sample carries `window_secs = 0`, meaning the `queued` gauge is live but no counter window has been observed yet — see `window_secs`. Deliberately ids, counts and durations only — never `alert_sink_outbox.last_error` (free-form remote text) and never a sink's URL, mailbox or endpoint, which stay edge-resident per REPO_BOUNDARY R5b.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkDeliveryHealthPayload {
    /// Depth above which the edge considers the outbox backlogged. One dispatcher sweep's worth of rows: at or below it the queue is under a single tick's work.
    pub queue_threshold: u64,
    /// Outbox rows still awaiting delivery at sample time (the same depth `HeartbeatPayload.queued_alerts` reports).
    pub queued: u64,
    /// One entry per sink that produced a delivery outcome during the window — a first failure or a dead-letter. This is NOT a roster: a sink that was configured but delivered cleanly (or had nothing to deliver) is ABSENT, not present with zero counters. Ordered busiest-first and cut to `maxItems`, which `truncated` reports; bounded so the sample cannot approach the gateway's per-payload ceiling.
    pub sinks: Vec<SinkDeliveryCounts>,
    /// True when `sinks` was cut to `maxItems` and one or more sinks with non-zero counters were dropped from it. Absence of a sink is then NOT evidence of health, so a consumer MUST NOT resolve `sink.delivery.dead` on a truncated sample. Optional and absent-means-false, so an older edge that never sets it is unaffected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
    /// Length of the sampling window the per-sink counters below were accumulated over. ZERO is meaningful and means this is the gauge-only sample sent immediately on connect: `queued` is a live point-in-time read, but the per-sink counters come off a bus subscription that only exists while connected, so nothing has been observed yet. A consumer MUST drive only `sink.outbox.backlogged` from a zero-window sample and MUST NOT read the empty `sinks` array as evidence that no sink failed or dead-lettered.
    pub window_secs: u64,
}

/// The shape of `BusEventPayload.payload` when `topic = "storage.eviction.aggressive"`. Feeds the `storage.eviction.aggressive` platform-event type (Core-scoped, one-shot, warning). The edge — not the cloud — decides when eviction is "aggressive", because the verdict needs the clip-creation rate, which the cloud has no visibility into; the same division of labour as `storage.watermark`, where the edge's FSM decides the level. The verdict is a RATIO, not a count, and that is deliberate: eviction only runs at all once the disk is at the Low or Panic watermark, which is exactly where a healthy retention-limited recorder permanently lives, so any absolute count of evictions per window is a function of how many cameras the site has rather than of whether anything is wrong. At steady state a full disk deletes roughly one clip for every clip it writes, on a 4-camera site and a 32-camera site alike; the edge publishes only when evictions exceed twice the clips closed in the same window, i.e. footage is being destroyed materially faster than it is being recorded and retention depth is actively collapsing. A floor of one full reclaim batch (`storage_safety::MAX_RECLAIM_STEPS_PER_TICK`) suppresses the degenerate small-sample case where a near-idle box evicts a handful of clips against zero closures. One sustained episode is reported ONCE — the edge re-arms only after a window that does not trip — so a core under prolonged pressure does not notify on a timer. Deliberately counts and durations only: no clip ids, no camera ids, and above all no `cold_path`/`hot_path`, which are local filesystem paths that can embed customer naming. Unlike `storage.watermark` this is a one-shot EDGE, not a sticky STATE, so an envelope lost to the tunnel is simply lost — acceptable because a still-worsening episode re-detects after the next quiet window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageEvictionAggressivePayload {
    /// Clips the recorder finished writing in the same window — the denominator of the ratio that produced this verdict, so a consumer can show why the core reported rather than a bare eviction count that means nothing without the site's size. Optional, so an older edge that never sets it is unaffected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clips_closed: Option<u64>,
    /// Total clips evicted in the window (soft + hard).
    pub evictions: u64,
    /// Bytes reclaimed by those evictions.
    pub freed_bytes: u64,
    /// Subset of `evictions` that had no cold copy and were therefore permanently lost, not merely tiered out of the hot store. Never exceeds `evictions`.
    pub hard_evictions: u64,
    /// Length of the rolling window the counts below were accumulated over.
    pub window_secs: u64,
}

/// The shape of `BusEventPayload.payload` when `topic = "storage.watermark"`. Mirrors the edge's `storage_safety::StoragePanicEvent` (minus the local `clips_dir` path, which never leaves the box) — the edge's hysteretic watermark FSM (`storage_safety::WatermarkController`, already anti-flap: 5-point hysteresis) is the sole producer. ADR-075's sticky-level argument is what makes Tier 2 acceptable for this event and no other: the edge republishes its CURRENT `level` on every threshold crossing AND on every tunnel (re)connect, not only on crossings, so an envelope dropped by the lossy tunnel is recovered by the very next publish rather than lost. A duplicate publish of the same level is harmless by construction — nothing downstream keys off occurrence count, only the level value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageWatermarkPayload {
    /// Free-space percentage at the sample that produced this level.
    pub free_pct: f64,
    /// Mirrors `storage_safety::WatermarkLevel`.
    pub level: String,
    /// Configured low-watermark threshold (context for the level, not itself alertable).
    pub low_watermark_pct: u64,
    /// Configured panic-watermark threshold.
    pub panic_watermark_pct: u64,
}

pub type Timestamp = String;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceContext {
    /// 8-byte W3C span-id, hex-encoded.
    pub parent_span_id: String,
    /// 16-byte W3C trace-id, hex-encoded.
    pub trace_id: String,
}

pub type UnixSeconds = u64;

/// Cloud → Edge. Phase 7 (additive on v=1). The update-orchestrator-svc assigns a signed release to a core when its deterministic cohort bucket is reached for the active rollout (or immediately on operator Force). The engine's in-process update handler re-verifies the cloud's Ed25519 manifest `signature` against the public key embedded in the engine binary (NEXUS_RELEASE_SIGNING_PUBKEY_V1) BEFORE downloading the tarball, then re-verifies `artifact_sha256` over the downloaded bytes. Dispatch is fire-and-forget — progress flows back asynchronously via `update_progress`, never as a sync RPC reply. Routine cohort assignments rely on the manifest signature as the trust boundary; operator `force` and orchestrator-issued downgrades additionally carry a system/human actor_token at the envelope level (see WIRE_PROTOCOL §11.4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateAssignmentPayload {
    /// Optional. Present ONLY when `force` or `allow_downgrade` is set (operator force / orchestrator-issued downgrade); routine cohort assignments omit it and rely on the manifest signature as the trust boundary. When present the edge verifies signature, `aud=nexus-edge-rpc`, `path=update_assignment` (logical RPC path), `core_id`, and `exp > now`, and enforces the system-sub method whitelist for `system:<svc>` subjects (WIRE_PROTOCOL §11.4). Additive on v=1 — pre-feature edges ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_token: Option<ActorTokenJwt>,
    /// Optional. Permit installing a `target_version` older than the running version. Set true only by orchestrator-issued rollbacks/downgrades; refused otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_downgrade: Option<bool>,
    /// Lower-hex SHA-256 of the tarball bytes. The edge re-computes this over the downloaded artifact and aborts with `digest_mismatch` on any difference. Also bound into the signed manifest.
    pub artifact_sha256: String,
    /// HTTPS URL of the signed release tarball (GitHub Releases in v1; the trust model is host-agnostic so a Blob/SAS mirror is a future additive change). The edge downloads with reqwest only — bytes never transit the gateway.
    pub artifact_url: String,
    /// Cloud-minted UUID for this assignment. Echoed back in every `update_progress` envelope so the orchestrator can bind progress to the open update_history row.
    pub assignment_id: Uuid,
    /// Release channel this assignment is drawn from. The edge persists it as its assigned channel and reports it back in heartbeat.release.channel.
    pub channel: String,
    /// Optional. The edge holds the update until this wall-clock time (operator maintenance window). Omitted = apply now. Ignored when `force` is true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferral_until: Option<Timestamp>,
    /// Optional. Operator/orchestrator override that bypasses the maintenance window and any soak deferral. Force assignments are accompanied by an envelope-level actor_token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
    /// Optional. URL of the full signed manifest JSON when it is not inlined. Omitted in v1 — the signature covers the canonical fields carried in this payload directly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_url: Option<String>,
    /// Base64-encoded Ed25519 signature over the canonical release manifest (version ∪ channel ∪ artifact_url ∪ artifact_sha256 ∪ min/max wire_v ∪ min_engine_version_to_apply). The engine re-verifies against NEXUS_RELEASE_SIGNING_PUBKEY_V1 before any download; failure → `update_progress.error = "failed:signature_invalid"`.
    pub signature: String,
    /// Engine semver to install, e.g. "0.6.0". The edge no-ops the assignment if it is already running this version (idempotent re-delivery).
    pub target_version: String,
}

/// Cloud → Edge. Phase 7 (additive on v=1). Idempotent abort of an in-progress assignment. The edge cancels if it has not yet passed the `restarting` phase; once the symlink flip + restart is committed the cancel is ignored (the new version will simply heartbeat and the orchestrator reconciles). No-op if no assignment is active.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateCancelPayload {
    /// REQUIRED for the edge to honour the cancel. Operator-initiated cancels carry a human actor_token forwarded by the api-gateway. The edge verifies signature, `aud=nexus-edge-rpc`, `path=update_cancel` (logical RPC path), `core_id`, and `exp > now`, and enforces the system-sub method whitelist for `system:<svc>` subjects (WIRE_PROTOCOL §11.4). Kept out of `required` so the field is additive on v=1; the edge drops a cancel that arrives without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_token: Option<ActorTokenJwt>,
    /// The `update_assignment.assignment_id` to abort. Ignored if it does not match the edge's currently-active assignment.
    pub assignment_id: Uuid,
}

/// Edge → Cloud. Phase 7 (additive on v=1). Emitted by the engine's in-process update handler at each phase transition. Fire-and-forget — routed by the cloud on `assignment_id` (NOT envelope.in_reply_to; an update outlives any actor_token TTL and spans an engine restart). The orchestrator uses (phase, error) to advance the per-core update_history row and feed the rollout state machine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateProgressPayload {
    /// Echoes the `update_assignment.assignment_id`. Binds this progress event to the open update_history row.
    pub assignment_id: Uuid,
    /// Required when phase=failed. Format `failed:<code>` where code ∈ signature_invalid | digest_mismatch | recording_in_progress | artifact_unavailable | staging_failed | health_check_failed | rollback_also_failed. Surfaced verbatim in the console update history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Optional coarse progress percentage, primarily meaningful during `fetching_artifact`. Omitted for instantaneous phases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pct: Option<u64>,
    /// Current update phase. `restarting` is the last event the OLD binary emits; `verifying_health`/`success` are emitted by the NEW binary after it comes up (recovered from the persisted last_phase). `failed` is terminal for this attempt.
    pub phase: String,
}

/// Cloud → Edge. Phase 7 (additive on v=1). Forces re-install of the edge's locally-cached `previous_good` release. The previous-good directory is already on disk under /opt/nexus/releases/<version>/ and was Ed25519-verified when it was first installed, so a rollback carries NO artifact_url, NO sha256, and NO signature — the edge just flips the `current` symlink back to previous_good and restarts. Bypasses maintenance windows and implies allow_downgrade. Issued by the orchestrator on auto-halt or by an operator via the console; both paths carry an envelope-level system/human actor_token.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateRollbackPayload {
    /// REQUIRED for the edge to honour the rollback. Auto-halt rollbacks carry a `system:update-orchestrator` actor_token minted by entitlement-svc; operator rollbacks carry a human token forwarded by the api-gateway. The edge verifies signature, `aud=nexus-edge-rpc`, `path=update_rollback` (logical RPC path), `core_id`, and `exp > now`, and enforces the system-sub method whitelist for `system:<svc>` subjects (WIRE_PROTOCOL §11.4). Kept out of `required` so the field is additive on v=1; the edge drops a rollback that arrives without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_token: Option<ActorTokenJwt>,
    /// Operator-facing rollback reason (e.g. "auto-halt: alert volume collapsed", "operator rollback"). Recorded by the edge and surfaced in update_history.
    pub reason: String,
}

/// SPEC-202. Which closed motion clips a core uploads on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadSelection {
    All,
    RuleMatches,
}

pub type Uuid = String;

/// Phase 8.2 — lifecycle of a behavior-verified alert. Edge fires `candidate`; cloud verifier advances it. A N-1 edge that omits the field is treated as `verified` (legacy rule-engine alerts predate the verifier).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationState {
    Candidate,
    Pending,
    Verified,
    Dismissed,
    Review,
}

/// For a field that must never cost the message it is on: a value of the wrong JSON type
/// reads as absent.
fn lenient<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

/// Envelope metadata — every field of [`Envelope`] except the
/// `kind`/`payload` discriminator, which is encoded by [`EnvelopeBody`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnvelopeMeta {
    pub id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<TraceContext>,
    pub ts: Timestamp,
    pub v: i64,
}

/// Tagged-union body of every [`Envelope`]. Serde writes `kind` +
/// `payload` as siblings of the envelope-meta fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum EnvelopeBody {
    Heartbeat(HeartbeatPayload),
    HeartbeatAck(HeartbeatAckPayload),
    Alert(AlertPayload),
    AlertAck(AlertAckPayload),
    ClipReplicated(ClipReplicatedPayload),
    ClipReplicatedAck(ClipReplicatedAckPayload),
    ClipHeld(ClipHeldPayload),
    HeldClipsState(HeldClipsStatePayload),
    EntitlementUpdate(EntitlementUpdatePayload),
    RpcCall(RpcCallPayload),
    RpcResponse(RpcResponsePayload),
    CloseSession(CloseSessionPayload),
    CameraRoster(CameraRosterPayload),
    CameraRosterAck(CameraRosterAckPayload),
    EntitySighting(EntitySightingPayload),
    EntitySightingBatch(EntitySightingBatchPayload),
    PlateSightingBatch(PlateSightingBatchPayload),
    PlateSightingBatchAck(PlateSightingBatchAckPayload),
    PlateKeyUpdate(PlateKeyUpdatePayload),
    PlateListSync(PlateListSyncPayload),
    DiagCollect(DiagCollectPayload),
    DiagReady(DiagReadyPayload),
    ShellSessionOpen(ShellSessionOpenPayload),
    ShellSessionClose(ShellSessionClosePayload),
    ShellSessionClosed(ShellSessionClosedPayload),
    CoreStateHashes(CoreStateHashesPayload),
    ModelCatalog(ModelCatalogPayload),
    UpdateAssignment(UpdateAssignmentPayload),
    UpdateCancel(UpdateCancelPayload),
    UpdateRollback(UpdateRollbackPayload),
    UpdateProgress(UpdateProgressPayload),
    LbrSubscribe(LbrSubscribePayload),
    LbrFrame(LbrFramePayload),
    LbrUnsubscribe(LbrUnsubscribePayload),
    LiveHdStart(LiveHdStartPayload),
    LiveHdOffer(LiveHdOfferPayload),
    LiveHdAnswer(LiveHdAnswerPayload),
    LiveHdPublishing(LiveHdPublishingPayload),
    LiveHdStop(LiveHdStopPayload),
    LiveHdBitrate(LiveHdBitratePayload),
    BusEvent(BusEventPayload),
}

/// One WebSocket text frame on the wire. See the schema header for invariants.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    #[serde(flatten)]
    pub meta: EnvelopeMeta,
    #[serde(flatten)]
    pub body: EnvelopeBody,
}
