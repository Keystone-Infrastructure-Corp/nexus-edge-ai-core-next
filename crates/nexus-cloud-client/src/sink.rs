//! `CloudConsoleSink` — engine-facing sink that projects local
//! `AlertEvent`s into wire `Envelope::Alert` frames and hands them to
//! the [`crate::tunnel::TunnelHandle`].
//!
//! Phase 1.7 ships the projection function and the sink shell; the
//! engine wires the sink into its bus in Phase 1.11 alongside the
//! tunnel body.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use nexus_cloud_protocol::v1::{
    AlertPayload, ClipHeldPayload, ClipReplicatedPayload, DiagReadyPayload,
    EntitySightingBatchPayload, EntitySightingPayload, Envelope, EnvelopeBody, EnvelopeMeta,
    HeldCameraState, HeldClipsStatePayload, LbrFramePayload, PlateSighting,
    PlateSightingBatchPayload, TraceContext, UploadSelection, VerificationState,
};
use uuid::Uuid;

use crate::tunnel::{TunnelError, TunnelHandle};

/// Edge-side projection of an alert as the sink expects it. The engine
/// already has a richer `AlertEvent` in [`nexus_types`]; this struct
/// names just the fields that travel over the wire.
#[derive(Debug, Clone)]
pub struct AlertProjection {
    /// Core-local id. Dedup key on cloud INSERT (`cores.id × edge_event_id`).
    pub edge_event_id: String,
    /// Wall-clock timestamp at which the event was detected.
    pub ts: DateTime<Utc>,
    /// Per-core integer id (matches `cameras.edge_camera_id`).
    pub camera_id: u64,
    /// 0..255 severity. The cloud-console rule mapper bins these into
    /// the SPA's visual severities.
    pub severity: u64,
    /// Edge rule id that fired, when known.
    pub edge_rule_id: Option<String>,
    /// Matched label (`"person"`, `"vehicle"`, …) when the rule was
    /// label-bound.
    pub matched_label: Option<String>,
    /// Detector confidence, when applicable.
    pub confidence: Option<f64>,
    /// Bounding box as `[x, y, w, h]` normalised 0..1.
    pub bbox: Option<Vec<f64>>,
    /// SAS URL of the snapshot blob, pre-uploaded by the storage layer.
    pub snapshot_blob_url: Option<String>,
    /// SAS URL of the clip blob, when the rule had clip-on.
    pub clip_blob_url: Option<String>,
    /// Phase 21.2 — set when the clip was pre-attached on edge.
    pub attached_history: Option<bool>,
    /// Cloud verification lifecycle state (Phase 8.2). `None` lets the
    /// cloud default it to `verified`; the engine's cloud-console alert
    /// sink sets `Some(Verified)` for plain rule-engine alerts and
    /// reserves `Some(Candidate)` for composite / verify-tagged rules
    /// the cloud VLM should adjudicate.
    pub verification_state: Option<VerificationState>,
    /// W3C 32-hex-lowercase trace id, stamped into the envelope
    /// `meta.trace` so the cloud can wire the alert to its end-to-end
    /// App Insights trace ("View end-to-end trace"). `None` → no trace
    /// context on the envelope.
    pub trace_id: Option<String>,
    /// M-Event-Audit: the edge delivery-schedule verdict. `Some(true)` =
    /// alert (within schedule); `Some(false)` = audit-only off-schedule
    /// match; `None` = legacy (cloud treats as alert). Routes the cloud
    /// events-audit vs alerts-queue split.
    pub alerted: Option<bool>,
    /// The `sighting_id` of the plate sighting on the alert's vehicle track
    /// (SPEC-254). Callers MUST set it only while the cloud advertises
    /// [`crate::cloud_capabilities::ALERT_PLATE_SIGHTING_ID`].
    pub plate_sighting_id: Option<String>,
    /// What the plate lists said of the alert's vehicle: `allow`, `watch`,
    /// `unlisted` or `unreadable` (SPEC-255). Callers MUST set this and the
    /// three below only while the cloud advertises
    /// [`crate::cloud_capabilities::PLATE_LIST_SYNC`].
    pub plate_list: Option<String>,
    /// The list that matched, with `allow` and `watch`.
    pub plate_list_id: Option<String>,
    /// `Some(true)` for a watch match on the folded token only.
    pub plate_list_possible: Option<bool>,
    /// `Some(true)` for an alert that an allow match had stopped at first.
    pub plate_list_late: Option<bool>,
}

/// Sink shell. Wraps any [`TunnelHandle`] impl so the engine can
/// substitute a mock tunnel in tests.
pub struct CloudConsoleSink {
    tunnel: Arc<dyn TunnelHandle>,
}

impl CloudConsoleSink {
    /// Build a sink around the given tunnel handle.
    #[must_use]
    pub fn new(tunnel: Arc<dyn TunnelHandle>) -> Self {
        Self { tunnel }
    }

    /// Publish one alert. The sink builds the envelope and hands it to
    /// the tunnel; persistence + retry on send-failure is the tunnel
    /// implementation's job (the engine outbox sits in front of this).
    ///
    /// # Errors
    ///
    /// Returns [`TunnelError`] from the underlying handle. Phase 1.7
    /// always surfaces [`TunnelError::NotImplemented`] from the default
    /// [`TunnelClient`](crate::tunnel::TunnelClient).
    pub async fn publish_alert(&self, alert: AlertProjection) -> Result<(), TunnelError> {
        let (envelope, _id) = build_alert_envelope(alert);
        self.tunnel.send(envelope).await
    }

    /// Publish one cold-replicated clip. The sink builds the envelope
    /// from the edge-side projection and hands it to the tunnel.
    ///
    /// Phase 2 · Step 2.8 — paired with the cold replicator: after
    /// `Store::mark_cold_replicated` stamps the row, the replicator
    /// builds a [`ClipReplicatedProjection`] from the [`ClipRow`]
    /// plus the `PutReceipt::cold_url` returned by the backend, then
    /// fires this method via the shared [`crate::TunnelOutbox`].
    ///
    /// # Errors
    ///
    /// Returns [`TunnelError`] from the underlying handle (e.g.
    /// `Disconnected` when the WSS tunnel is currently down — the
    /// replicator logs and continues; its polling backstop re-sends
    /// any `clip_replicated` the cloud has not acked).
    pub async fn publish_clip_replicated(
        &self,
        clip: ClipReplicatedProjection,
    ) -> Result<(), TunnelError> {
        let envelope = build_clip_replicated_envelope(clip);
        self.tunnel.send(envelope).await
    }

    /// Publish one appearance-embedding sighting from the per-camera
    /// tracker. Phase 5.6 4c-i: pairs with the cloud-side
    /// `services/edge-gateway/src/entity_sighting.rs` ingester and
    /// migration `db/migrations/0035_entity_sightings.sql`.
    ///
    /// Per AGENTS.md rule 7 and `WIRE_PROTOCOL.md` §4 / `REPO_BOUNDARY.md`
    /// R9 the cloud gateway rejects payloads whose `embedding_model`
    /// matches a face-recognition brand or whose `embedding_dim`
    /// disagrees with the model. Build the projection from
    /// [`nexus_reid::Extractor::model_id`] + [`nexus_reid::Embedding::dim`]
    /// to guarantee both fields stay in lockstep — see
    /// [`build_entity_sighting_envelope`] for the validation that
    /// happens inside the projection.
    ///
    /// # Errors
    ///
    /// Returns [`TunnelError`] from the underlying handle (most
    /// commonly `Disconnected` when the WSS tunnel is currently down
    /// — the pipeline supervisor logs and continues; the next live
    /// sighting will retry on its own cadence).
    pub async fn publish_entity_sighting(
        &self,
        sighting: EntitySightingProjection,
    ) -> Result<(), TunnelError> {
        let envelope = build_entity_sighting_envelope(sighting);
        self.tunnel.send(envelope).await
    }
}

/// Pure-function projection. Public so engine tests can construct
/// reference envelopes without instantiating a sink.
///
/// Returns the built [`Envelope`] and its `meta.id` — the caller (the
/// cloud alert sink) registers a pending-ack waiter keyed by that id
/// BEFORE sending, so the inbound `alert_ack` (whose `in_reply_to`
/// echoes this id) can be correlated back to the delivery.
#[must_use]
pub fn build_alert_envelope(alert: AlertProjection) -> (Envelope, String) {
    let payload = AlertPayload {
        edge_event_id: alert.edge_event_id,
        ts: alert.ts.to_rfc3339(),
        camera_id: alert.camera_id,
        severity: alert.severity,
        edge_rule_id: alert.edge_rule_id,
        matched_label: alert.matched_label,
        confidence: alert.confidence,
        bbox: alert.bbox,
        snapshot_blob_url: alert.snapshot_blob_url,
        clip_blob_url: alert.clip_blob_url,
        attached_history: alert.attached_history,
        // M-Event-Audit: edge delivery-schedule verdict for the cloud's
        // events-audit vs alerts-queue routing (None → cloud treats as alert).
        alerted: alert.alerted,
        // Phase 8.2: verification lifecycle is caller-chosen via the
        // projection — plain rule alerts fire `verified` (shown in the
        // console immediately), composite / verify-tagged rules fire
        // `candidate` for the cloud VLM to adjudicate. `None` lets the
        // cloud default to `verified`. verdict_* + evidence_clip_ref are
        // cloud-written.
        verification_state: alert.verification_state,
        verdict_description: None,
        verdict_evidence: None,
        verdict_confidence: None,
        evidence_clip_ref: None,
        plate_sighting_id: alert.plate_sighting_id,
        plate_list: alert.plate_list,
        plate_list_id: alert.plate_list_id,
        plate_list_late: alert.plate_list_late,
        plate_list_possible: alert.plate_list_possible,
    };
    // Stamp the edge's W3C trace id into meta.trace so the cloud can wire
    // the alert to its end-to-end App Insights trace. The alert is a root
    // event on the edge (no parent span), so we mint a fresh 16-hex
    // parent_span_id.
    let trace = alert.trace_id.filter(|t| !t.is_empty()).map(|trace_id| {
        let parent_span_id: String = Uuid::now_v7()
            .simple()
            .to_string()
            .chars()
            .take(16)
            .collect();
        TraceContext {
            trace_id,
            parent_span_id,
        }
    });
    let id = Uuid::now_v7().to_string();
    let envelope = Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: id.clone(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace,
        },
        body: EnvelopeBody::Alert(payload),
    };
    (envelope, id)
}

#[async_trait]
trait _SinkContract: Send + Sync {
    async fn publish_alert(&self, alert: AlertProjection) -> Result<(), TunnelError>;
    async fn publish_clip_replicated(
        &self,
        clip: ClipReplicatedProjection,
    ) -> Result<(), TunnelError>;
    async fn publish_entity_sighting(
        &self,
        sighting: EntitySightingProjection,
    ) -> Result<(), TunnelError>;
}

/// Edge-side projection of a cold-replicated clip as the sink expects it.
/// Mirrors [`AlertProjection`] in shape (engine has a richer [`nexus_store::motion::ClipRow`];
/// this struct names just the fields that travel over the wire as a
/// [`ClipReplicatedPayload`]).
///
/// Phase 2 · Step 2.8.
#[derive(Debug, Clone)]
pub struct ClipReplicatedProjection {
    /// Core-local clip id. Dedup key on cloud INSERT (`cores.id × edge_clip_id`).
    pub edge_clip_id: String,
    /// Per-core integer id (matches `cameras.edge_camera_id`).
    pub camera_id: u64,
    /// Bare blob URL (no SAS query) of the freshly-uploaded clip MP4.
    /// Sourced from `PutReceipt::cold_url`, which the Azure backend
    /// stamps as the bare `blob_url_unsigned` minted by the SAS issuer.
    pub blob_url: String,
    /// Wall-clock at which the clip recording started.
    pub started_at: DateTime<Utc>,
    /// Final clip duration in milliseconds.
    pub duration_ms: u64,
    /// Final on-disk byte count after MP4 close.
    pub size_bytes: u64,
    /// 64-character lowercase hex of the streaming SHA-256 computed
    /// over the MP4 bytes during write on the edge. Cloud stores in
    /// `clips.sha256` and the cloud integrity sweep verifies
    /// against Blob on read.
    pub sha256_hex: String,
    /// Video codec inside the MP4. `None` → cloud defaults to `h264`.
    pub codec: Option<String>,
    /// Container format. `None` → cloud defaults to `mp4`.
    pub container: Option<String>,
    /// SAS-stripped URL of the per-clip thumbnail, when generated.
    pub thumbnail_blob_url: Option<String>,
    /// Phase 21.2 — set when the clip was pre-attached on edge
    /// (i.e. existed on disk before this core enrolled).
    pub attached_history: Option<bool>,
    /// M-Alert-Clip — `Some(true)` when this is a short, burned-in alert
    /// clip (`edge_clip_id` prefixed `alert-`), not a passthrough motion
    /// clip. Cloud stamps `clips.is_alert_clip` so the alert→clip resolver
    /// prefers it over the covering motion clip. `None` → cloud defaults
    /// to `false`.
    pub is_alert_clip: Option<bool>,
}

/// Pure-function projection. Public so engine tests can construct
/// reference envelopes without instantiating a sink.
///
/// Phase 2 · Step 2.8.
#[must_use]
pub fn build_clip_replicated_envelope(clip: ClipReplicatedProjection) -> Envelope {
    let payload = ClipReplicatedPayload {
        attached_history: clip.attached_history,
        blob_url: clip.blob_url,
        camera_id: clip.camera_id,
        codec: clip.codec,
        container: clip.container,
        duration_ms: clip.duration_ms,
        edge_clip_id: clip.edge_clip_id,
        is_alert_clip: clip.is_alert_clip,
        sha256_hex: clip.sha256_hex,
        size_bytes: clip.size_bytes,
        started_at: clip.started_at.to_rfc3339(),
        thumbnail_blob_url: clip.thumbnail_blob_url,
    };
    Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: Uuid::now_v7().to_string(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace: None,
        },
        body: EnvelopeBody::ClipReplicated(payload),
    }
}

/// SPEC-203 — a closed motion clip the upload selection holds on the
/// core, announced so the cloud can index it without the bytes.
#[derive(Debug, Clone)]
pub struct ClipHeldProjection {
    /// Core-local clip id, the same id a later `clip_replicated` carries.
    pub edge_clip_id: String,
    pub camera_id: u64,
    pub started_at: DateTime<Utc>,
    pub duration_ms: u64,
    pub size_bytes: u64,
    pub sha256_hex: String,
    pub stills_blob_url: Option<String>,
    pub still_interval_ms: Option<u32>,
}

/// SPEC-203 — `clip_held`, acknowledged with `clip_replicated_ack`.
#[must_use]
pub fn build_clip_held_envelope(p: &ClipHeldProjection) -> Envelope {
    envelope(EnvelopeBody::ClipHeld(ClipHeldPayload {
        camera_id: p.camera_id,
        duration_ms: p.duration_ms,
        edge_clip_id: p.edge_clip_id.clone(),
        sha256_hex: p.sha256_hex.clone(),
        size_bytes: p.size_bytes,
        started_at: p.started_at.to_rfc3339(),
        still_interval_ms: p.still_interval_ms.map(u64::from),
        stills_blob_url: p.stills_blob_url.clone(),
    }))
}

/// SPEC-203 — `held_clips_state`: what the core holds, per camera.
#[must_use]
pub fn build_held_clips_state_envelope(
    selection: UploadSelection,
    retention_days: u32,
    pressure_deleted_24h: i64,
    cameras: &[HeldCameraState],
) -> Envelope {
    envelope(EnvelopeBody::HeldClipsState(HeldClipsStatePayload {
        cameras: cameras.to_vec(),
        pressure_deleted_24h: u64::try_from(pressure_deleted_24h).unwrap_or(0),
        retention_days: u64::from(retention_days),
        upload_selection: selection,
    }))
}

/// A fresh v1 edge-originated envelope around `body`.
fn envelope(body: EnvelopeBody) -> Envelope {
    Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: Uuid::now_v7().to_string(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace: None,
        },
        body,
    }
}

/// Build an `lbr_frame` envelope for the Phase 10 Live View LBR pump.
///
/// Fire-and-forget: the cloud `LiveHub` fans this out to every subscribed
/// browser, and it is the FIRST payload dropped under backpressure (a
/// dropped frame is invisible — the next snapshot supersedes it). The
/// `jpeg_b64` is the CLEAN, tile-sized supervisor frame (no detection
/// overlays) at q70–75; `camera_id` is the per-core integer id
/// (`cameras.edge_camera_id`); `ts_unix_ms` is the edge capture wall-clock
/// in unix ms (diagnostics / staleness only — frames are idempotent
/// snapshots, never ordered or security-relevant).
///
/// Public so engine tests + the `LbrSnapshotPump` can build reference
/// envelopes without instantiating a sink.
#[must_use]
pub fn build_lbr_frame_envelope(camera_id: u64, ts_unix_ms: u64, jpeg_b64: String) -> Envelope {
    Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: Uuid::now_v7().to_string(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace: None,
        },
        body: EnvelopeBody::LbrFrame(LbrFramePayload {
            camera_id,
            jpeg_b64,
            ts: ts_unix_ms,
        }),
    }
}

/// Build the terminal `diag_ready` envelope for a Phase 7.0a
/// `diag_collect`. Fire-and-confirm: the cloud binds this to the open
/// diag row on `diag_id` (NOT `in_reply_to`), because tarball assembly +
/// upload routinely outlive the originating `actor_token` TTL.
///
/// `status` is `"uploaded"` or `"failed"`. On `uploaded`, `size_bytes`
/// carries the on-wire (gzip) artifact size and `error_code` is `None`
/// unless the run was a partial success (e.g.
/// `include_sqlite_unavailable`). On `failed`, `size_bytes` is `None` and
/// `error_code` names the stable failure mode.
///
/// Public so engine tests can construct reference envelopes without
/// instantiating a collector.
#[must_use]
pub fn build_diag_ready_envelope(
    diag_id: String,
    status: String,
    size_bytes: Option<u64>,
    error_code: Option<String>,
    error_message: Option<String>,
) -> Envelope {
    Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: Uuid::now_v7().to_string(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace: None,
        },
        body: EnvelopeBody::DiagReady(DiagReadyPayload {
            diag_id,
            error_code,
            error_message,
            size_bytes,
            status,
        }),
    }
}

/// Edge-side projection of an appearance-embedding sighting as the
/// sink expects it. Mirrors [`AlertProjection`] / [`ClipReplicatedProjection`]
/// in shape; the engine pipeline supervisor builds one of these per
/// stable track at first-detection + every 5 s while alive, then hands
/// it to [`CloudConsoleSink::publish_entity_sighting`].
///
/// Phase 5.6 · slice 4c-i.
///
/// # Wire-shape invariants
///
/// * `embedding_model` MUST match the cloud's allowlist
///   (`dinov2-s-v1`; `osnet-ain-x1.0-v1` once the cloud adds it).
///   Anything else is
///   rejected by the gateway with `embedding_model_unknown`; mock
///   model ids (e.g. `mock_dinov2_s_224` produced by
///   [`nexus_reid::MockExtractor::default`]) should NOT be published
///   — the engine pipeline supervisor is responsible for skipping
///   emission when the extractor is a mock.
/// * `embedding_dim` MUST equal the actual length of the f32 slice
///   that was base64'd into `embedding_b64`; the cloud cross-checks
///   the dimension against the model.
/// * `bbox` is `[x, y, w, h]` in **supervisor frame coords**
///   (typically 960×540 on RTSP sources — see
///   `RTSP_SOURCE_FRAME_WIDTH` in `nexus-pipeline::source`). The
///   accompanying `frame_w` / `frame_h` carry the actual supervisor
///   dimensions so the cloud can scale to native MP4 resolution when
///   overlaying.
/// * Coordinates and dimensions are clamped to `u64` at projection
///   time — negative bbox values from upstream are saturated to 0,
///   matching the JSON Schema `minimum: 0` constraint.
#[derive(Debug, Clone)]
pub struct EntitySightingProjection {
    /// Per-core integer id (matches `cameras.edge_camera_id`).
    pub camera_id: u64,
    /// Stable per-track id (UUIDv7 minted on the edge). Two sightings
    /// sharing `(core_id, entity_local_id)` are the same track; the
    /// cloud uses this as the dedup key and to follow a track across
    /// re-sends. Capped at 64 bytes per the JSON Schema.
    pub entity_local_id: String,
    /// Raw L2-normalised float32 embedding in little-endian wire
    /// order. Length MUST equal `embedding_model`'s declared
    /// dimension (384 for `dinov2-s-v1`, 512 for
    /// `osnet-ain-x1.0-v1`).
    /// `build_entity_sighting_envelope` base64-encodes this verbatim.
    pub embedding: Vec<f32>,
    /// Model id string from [`nexus_reid::Extractor::model_id`]. MUST
    /// match the cloud's allowlist — see struct-level docs.
    pub embedding_model: String,
    /// Bbox `[x, y, w, h]` in supervisor-frame pixel coords. Signed
    /// inputs are saturated to `0..=u64::MAX` at projection time.
    pub bbox: [i64; 4],
    /// Detector confidence at this sighting, 0..=1.
    pub confidence: f64,
    /// Supervisor frame width (typically 960 for RTSP sources).
    pub frame_w: u64,
    /// Supervisor frame height (typically 540 for RTSP sources).
    pub frame_h: u64,
    /// Wall-clock of the FIRST frame this track was observed on.
    pub started_ts: DateTime<Utc>,
    /// Wall-clock of THIS sighting. Equals `started_ts` for the
    /// first envelope, `>started_ts` for periodic re-sends.
    pub ts: DateTime<Utc>,
    /// `true` for the first envelope emitted for this track,
    /// `false` for every periodic re-send.
    pub is_first_sighting: bool,
    /// Phase 6.8: optional raw detector class label for this track
    /// (e.g. `"person"`, `"car"`). `None` means "no class signal";
    /// the cloud-side `class_to_kind` falls back to `'unknown'`.
    /// Wire shape: `EntitySightingPayload.class_label` (optional).
    pub class_label: Option<String>,
}

/// Pure-function projection. Public so engine tests can construct
/// reference envelopes without instantiating a sink.
///
/// Phase 5.6 · slice 4c-i.
#[must_use]
pub fn build_entity_sighting_envelope(sighting: EntitySightingProjection) -> Envelope {
    build_entity_sighting_envelope_with_dtype(sighting, false)
}

/// Phase M_PERF_CROWD A1: same as [`build_entity_sighting_envelope`]
/// but selects FP16 wire encoding when `use_f16` is true.
/// Callers MUST gate `use_f16` on the cloud advertising
/// [`crate::cloud_capabilities::EMBEDDING_DTYPE_F16`] in
/// `HeartbeatAckPayload.cloud_capabilities`.
#[must_use]
pub fn build_entity_sighting_envelope_with_dtype(
    sighting: EntitySightingProjection,
    use_f16: bool,
) -> Envelope {
    let payload = build_entity_sighting_payload(sighting, use_f16);
    Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: Uuid::now_v7().to_string(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace: None,
        },
        body: EnvelopeBody::EntitySighting(payload),
    }
}

/// Phase M_PERF_CROWD A3: bundle 1..=32 sightings into a single
/// `entity_sighting_batch` envelope. Callers MUST gate emission on
/// the cloud advertising
/// [`crate::cloud_capabilities::ENTITY_SIGHTING_BATCH`].
///
/// # Panics
///
/// Debug-only assert that `1..=32` items are passed — the wire
/// schema rejects empty and >32. In release builds an oversized
/// vector silently produces an envelope the cloud will refuse, so
/// the worker pre-chunks to 32.
#[must_use]
pub fn build_entity_sighting_batch_envelope(
    sightings: Vec<EntitySightingProjection>,
    use_f16: bool,
) -> Envelope {
    debug_assert!(
        !sightings.is_empty() && sightings.len() <= 32,
        "entity_sighting_batch requires 1..=32 items, got {}",
        sightings.len()
    );
    let items = sightings
        .into_iter()
        .map(|s| build_entity_sighting_payload(s, use_f16))
        .collect();
    Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: Uuid::now_v7().to_string(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace: None,
        },
        body: EnvelopeBody::EntitySightingBatch(EntitySightingBatchPayload { items }),
    }
}

/// Bundle 1..=32 plate sightings into one `plate_sighting_batch` envelope
/// (SPEC-253). Callers MUST gate emission on the cloud advertising
/// [`crate::cloud_capabilities::PLATE_SIGHTING_BATCH`].
///
/// # Panics
///
/// Debug-only assert that `1..=32` items are passed, as in
/// [`build_entity_sighting_batch_envelope`].
#[must_use]
pub fn build_plate_sighting_batch_envelope(items: Vec<PlateSighting>) -> Envelope {
    debug_assert!(
        !items.is_empty() && items.len() <= 32,
        "plate_sighting_batch requires 1..=32 items, got {}",
        items.len()
    );
    envelope(EnvelopeBody::PlateSightingBatch(
        PlateSightingBatchPayload { items },
    ))
}

fn build_entity_sighting_payload(
    sighting: EntitySightingProjection,
    use_f16: bool,
) -> EntitySightingPayload {
    let embedding_dim = sighting.embedding.len() as i64;
    let bytes = if use_f16 {
        let mut out = Vec::with_capacity(sighting.embedding.len() * 2);
        for v in &sighting.embedding {
            out.extend_from_slice(&f32_to_f16_bits(*v).to_le_bytes());
        }
        out
    } else {
        let mut out = Vec::with_capacity(sighting.embedding.len() * 4);
        for v in &sighting.embedding {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out
    };
    use base64::Engine as _;
    let embedding_b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
    let bbox: Vec<u64> = sighting
        .bbox
        .iter()
        .map(|v| u64::try_from(*v).unwrap_or(0))
        .collect();
    EntitySightingPayload {
        bbox,
        camera_id: sighting.camera_id,
        confidence: sighting.confidence,
        embedding_b64,
        embedding_dim,
        embedding_dtype: if use_f16 {
            Some("f16".to_string())
        } else {
            None
        },
        embedding_model: sighting.embedding_model,
        entity_local_id: sighting.entity_local_id,
        frame_h: sighting.frame_h,
        frame_w: sighting.frame_w,
        is_first_sighting: sighting.is_first_sighting,
        started_ts: sighting.started_ts.to_rfc3339(),
        ts: sighting.ts.to_rfc3339(),
        class_label: sighting.class_label,
    }
}

/// Mirror of `nexus_reid::f32_to_f16_bits`. Duplicated here to keep
/// `nexus-cloud-client` free of the `nexus-reid` (ORT-heavy) dep.
/// Both paths are checked in `crates/nexus-reid/tests/fp16_parity.rs`.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap
)]
fn f32_to_f16_bits(value: f32) -> u16 {
    let bits = value.to_bits();
    let sign = ((bits >> 31) & 0x1) as u16;
    let exponent = ((bits >> 23) & 0xff) as i32;
    let mantissa = bits & 0x007f_ffff;
    if exponent == 0xff {
        let mantissa16 = if mantissa != 0 { 0x0200 } else { 0 };
        return (sign << 15) | 0x7c00 | mantissa16;
    }
    let new_exp = exponent - 127 + 15;
    if new_exp >= 0x1f {
        return (sign << 15) | 0x7c00;
    }
    if new_exp <= 0 {
        return sign << 15;
    }
    let mantissa16 = (mantissa >> 13) as u16;
    (sign << 15) | ((new_exp as u16) << 10) | mantissa16
}

#[cfg(test)]
mod tests {
    use super::*;

    struct CapturingTunnel {
        last: parking_lot::Mutex<Option<Envelope>>,
    }

    #[async_trait]
    impl TunnelHandle for CapturingTunnel {
        async fn send(&self, envelope: Envelope) -> Result<(), TunnelError> {
            *self.last.lock() = Some(envelope);
            Ok(())
        }
    }

    #[tokio::test]
    async fn publish_alert_builds_v1_envelope() {
        let tunnel = Arc::new(CapturingTunnel {
            last: parking_lot::Mutex::new(None),
        });
        let sink = CloudConsoleSink::new(tunnel.clone());
        sink.publish_alert(AlertProjection {
            edge_event_id: "evt-1".into(),
            ts: Utc::now(),
            camera_id: 7,
            severity: 4,
            edge_rule_id: Some("rule_person".into()),
            matched_label: Some("person".into()),
            confidence: Some(0.91),
            bbox: Some(vec![0.0, 0.0, 1.0, 1.0]),
            snapshot_blob_url: None,
            clip_blob_url: None,
            attached_history: None,
            verification_state: Some(VerificationState::Verified),
            trace_id: Some("0af7651916cd43dd8448eb211c80319c".into()),
            alerted: None,
            plate_sighting_id: None,
            plate_list: None,
            plate_list_id: None,
            plate_list_possible: None,
            plate_list_late: None,
        })
        .await
        .expect("send");
        let captured = tunnel.last.lock().clone().expect("captured envelope");
        assert_eq!(captured.meta.v, 1);
        assert_eq!(
            captured.meta.trace.as_ref().map(|t| t.trace_id.as_str()),
            Some("0af7651916cd43dd8448eb211c80319c")
        );
        match captured.body {
            EnvelopeBody::Alert(p) => {
                assert_eq!(p.edge_event_id, "evt-1");
                assert_eq!(p.camera_id, 7);
                assert_eq!(p.verification_state, Some(VerificationState::Verified));
            }
            other => panic!("expected Alert, got {other:?}"),
        }
    }

    /// The wire JSON of one alert with fixed envelope fields.
    fn alert_json(plate_sighting_id: Option<&str>) -> String {
        json_of(AlertProjection {
            plate_sighting_id: plate_sighting_id.map(Into::into),
            ..alert()
        })
    }

    fn alert() -> AlertProjection {
        AlertProjection {
            edge_event_id: "evt-1".into(),
            ts: DateTime::UNIX_EPOCH,
            camera_id: 7,
            severity: 3,
            edge_rule_id: Some("rule_vehicle".into()),
            matched_label: Some("vehicle.car".into()),
            confidence: Some(0.5),
            bbox: Some(vec![0.25, 0.25, 0.5, 0.5]),
            snapshot_blob_url: Some("https://blob.example/x.jpg".into()),
            clip_blob_url: None,
            attached_history: None,
            verification_state: Some(VerificationState::Verified),
            trace_id: Some("0af7651916cd43dd8448eb211c80319c".into()),
            alerted: Some(true),
            plate_sighting_id: None,
            plate_list: None,
            plate_list_id: None,
            plate_list_possible: None,
            plate_list_late: None,
        }
    }

    fn json_of(alert: AlertProjection) -> String {
        let (mut envelope, _) = build_alert_envelope(alert);
        envelope.meta.id = "env-1".into();
        envelope.meta.ts = "1970-01-01T00:00:00+00:00".into();
        envelope.meta.trace.as_mut().unwrap().parent_span_id = "00f067aa0ba902b7".into();
        serde_json::to_string(&envelope).unwrap()
    }

    /// Byte for byte what [`alert_json`] was before SPEC-254.
    const ALERT_JSON: &str = concat!(
        r#"{"id":"env-1","trace":{"parent_span_id":"00f067aa0ba902b7","#,
        r#""trace_id":"0af7651916cd43dd8448eb211c80319c"},"#,
        r#""ts":"1970-01-01T00:00:00+00:00","v":1,"kind":"alert","#,
        r#""payload":{"alerted":true,"bbox":[0.25,0.25,0.5,0.5],"camera_id":7,"#,
        r#""confidence":0.5,"edge_event_id":"evt-1","edge_rule_id":"rule_vehicle","#,
        r#""matched_label":"vehicle.car","severity":3,"#,
        r#""snapshot_blob_url":"https://blob.example/x.jpg","#,
        r#""ts":"1970-01-01T00:00:00+00:00","verification_state":"verified"}}"#,
    );

    #[test]
    fn an_alert_without_a_plate_sighting_serialises_as_before() {
        assert_eq!(alert_json(None), ALERT_JSON);
    }

    #[test]
    fn a_plate_sighting_adds_its_one_key_to_an_alert() {
        let want = ALERT_JSON.replace(
            r#""severity":3"#,
            r#""plate_sighting_id":"sighting-1","severity":3"#,
        );
        assert_eq!(alert_json(Some("sighting-1")), want);
    }

    #[test]
    fn the_plate_list_status_adds_its_four_keys_to_an_alert() {
        let got = json_of(AlertProjection {
            plate_list: Some("watch".into()),
            plate_list_id: Some("list-1".into()),
            plate_list_possible: Some(true),
            plate_list_late: Some(true),
            ..alert()
        });
        let mut want: serde_json::Value = serde_json::from_str(ALERT_JSON).unwrap();
        want["payload"]["plate_list"] = "watch".into();
        want["payload"]["plate_list_id"] = "list-1".into();
        want["payload"]["plate_list_possible"] = true.into();
        want["payload"]["plate_list_late"] = true.into();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&got).unwrap(),
            want
        );
    }

    #[tokio::test]
    async fn publish_clip_replicated_builds_v1_envelope() {
        let tunnel = Arc::new(CapturingTunnel {
            last: parking_lot::Mutex::new(None),
        });
        let sink = CloudConsoleSink::new(tunnel.clone());
        let started_at = Utc::now();
        sink.publish_clip_replicated(ClipReplicatedProjection {
            edge_clip_id: "clip-42".into(),
            camera_id: 3,
            blob_url: "https://core.blob.core.windows.net/clips/clip-42.mp4".into(),
            started_at,
            duration_ms: 30_000,
            size_bytes: 1_234_567,
            sha256_hex: "a".repeat(64),
            codec: Some("h264".into()),
            container: Some("mp4".into()),
            thumbnail_blob_url: None,
            attached_history: None,
            is_alert_clip: None,
        })
        .await
        .expect("send");
        let captured = tunnel.last.lock().clone().expect("captured envelope");
        assert_eq!(captured.meta.v, 1);
        match captured.body {
            EnvelopeBody::ClipReplicated(p) => {
                assert_eq!(p.edge_clip_id, "clip-42");
                assert_eq!(p.camera_id, 3);
                assert_eq!(p.duration_ms, 30_000);
                assert_eq!(p.size_bytes, 1_234_567);
                assert_eq!(p.sha256_hex.len(), 64);
                assert_eq!(p.started_at, started_at.to_rfc3339());
            }
            other => panic!("expected ClipReplicated, got {other:?}"),
        }
    }

    #[test]
    fn plate_sighting_batch_envelope_carries_the_items() {
        let item = PlateSighting {
            bbox: vec![1, 2, 3, 4],
            camera_id: 1,
            confidence: 0.5,
            entity_local_id: "e1".into(),
            frame_h: 720,
            frame_w: 1280,
            is_final: true,
            plate_px_width: 90,
            plate_text_sealed_b64: "RkFLRQ==".into(),
            plate_token: "1".repeat(64),
            plate_token_folded: "2".repeat(64),
            recogniser_model: "test-model".into(),
            revision: 3,
            sighting_id: "s1".into(),
            started_ts: "2026-01-01T00:00:00Z".into(),
            token_key_version: 1,
            ts: "2026-01-01T00:00:01Z".into(),
        };
        let env = build_plate_sighting_batch_envelope(vec![item.clone()]);
        assert_eq!(env.meta.v, 1);
        assert_eq!(env.meta.in_reply_to, None);
        assert!(!env.meta.id.is_empty());
        let EnvelopeBody::PlateSightingBatch(batch) = env.body else {
            panic!("expected a plate_sighting_batch");
        };
        assert_eq!(batch.items, vec![item]);
    }

    /// SPEC-203 — a held clip goes up as `clip_held`, stills omitted when unset.
    #[test]
    fn clip_held_envelope_carries_the_clip_metadata() {
        let env = build_clip_held_envelope(&ClipHeldProjection {
            edge_clip_id: "42".into(),
            camera_id: 3,
            started_at: DateTime::parse_from_rfc3339("2026-12-01T10:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            duration_ms: 30_000,
            size_bytes: 1_234,
            sha256_hex: "a".repeat(64),
            stills_blob_url: None,
            still_interval_ms: None,
        });
        assert_eq!(env.meta.v, 1);
        let json = serde_json::to_value(&env).unwrap();
        assert_eq!(json["kind"], "clip_held");
        assert_eq!(
            json["payload"],
            serde_json::json!({
                "edge_clip_id": "42",
                "camera_id": 3,
                "started_at": "2026-12-01T10:00:00+00:00",
                "duration_ms": 30_000,
                "size_bytes": 1_234,
                "sha256_hex": "a".repeat(64),
            })
        );
    }

    /// SPEC-203 — the state report; a camera with nothing local omits both
    /// timestamps, which the cloud reads as null.
    #[test]
    fn held_clips_state_envelope_lists_every_camera() {
        let cameras = [
            HeldCameraState {
                camera_id: 1,
                held_bytes: 2_000,
                held_count: 2,
                oldest_held_started_at: Some("2026-12-01T10:00:00+00:00".into()),
                oldest_local_started_at: Some("2026-12-01T09:52:00+00:00".into()),
            },
            HeldCameraState {
                camera_id: 2,
                held_bytes: 0,
                held_count: 0,
                oldest_held_started_at: None,
                oldest_local_started_at: None,
            },
        ];
        let env = build_held_clips_state_envelope(UploadSelection::RuleMatches, 30, 4, &cameras);
        let json = serde_json::to_value(&env).unwrap();
        assert_eq!(json["kind"], "held_clips_state");
        assert_eq!(
            json["payload"],
            serde_json::json!({
                "upload_selection": "rule_matches",
                "retention_days": 30,
                "pressure_deleted_24h": 4,
                "cameras": [
                    {
                        "camera_id": 1,
                        "held_bytes": 2_000,
                        "held_count": 2,
                        "oldest_held_started_at": "2026-12-01T10:00:00+00:00",
                        "oldest_local_started_at": "2026-12-01T09:52:00+00:00",
                    },
                    {"camera_id": 2, "held_bytes": 0, "held_count": 0},
                ],
            })
        );
    }

    #[tokio::test]
    async fn publish_entity_sighting_builds_v1_envelope() {
        let tunnel = Arc::new(CapturingTunnel {
            last: parking_lot::Mutex::new(None),
        });
        let sink = CloudConsoleSink::new(tunnel.clone());
        let started_ts = Utc::now();
        let embedding = vec![0.1f32, 0.2, -0.3, 0.5];
        sink.publish_entity_sighting(EntitySightingProjection {
            camera_id: 3,
            entity_local_id: "0192d3c2-7c4f-7000-8000-000000000001".into(),
            embedding: embedding.clone(),
            embedding_model: "dinov2-s-v1".into(),
            bbox: [10, 20, 100, 200],
            confidence: 0.87,
            frame_w: 960,
            frame_h: 540,
            started_ts,
            ts: started_ts,
            is_first_sighting: true,
            class_label: Some("person".into()),
        })
        .await
        .expect("send");
        let captured = tunnel.last.lock().clone().expect("captured envelope");
        assert_eq!(captured.meta.v, 1);
        match captured.body {
            EnvelopeBody::EntitySighting(p) => {
                assert_eq!(p.camera_id, 3);
                assert_eq!(p.embedding_model, "dinov2-s-v1");
                assert_eq!(p.embedding_dim, 4);
                assert_eq!(p.bbox, vec![10u64, 20, 100, 200]);
                assert!(p.is_first_sighting);
                assert_eq!(p.frame_w, 960);
                assert_eq!(p.frame_h, 540);
                assert!((p.confidence - 0.87).abs() < 1e-9);
                assert_eq!(p.class_label.as_deref(), Some("person"));
                // round-trip the embedding through base64 and confirm
                // we got the same float32-little-endian bytes back
                use base64::Engine as _;
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(p.embedding_b64.as_bytes())
                    .expect("base64 decodes");
                assert_eq!(bytes.len(), embedding.len() * 4);
                for (i, v) in embedding.iter().enumerate() {
                    let mut le = [0u8; 4];
                    le.copy_from_slice(&bytes[i * 4..i * 4 + 4]);
                    assert_eq!(f32::from_le_bytes(le).to_bits(), v.to_bits());
                }
            }
            other => panic!("expected EntitySighting, got {other:?}"),
        }
    }

    #[test]
    fn build_entity_sighting_envelope_clamps_negative_bbox_to_zero() {
        let env = build_entity_sighting_envelope(EntitySightingProjection {
            camera_id: 1,
            entity_local_id: "t1".into(),
            embedding: vec![0.0f32; 384],
            embedding_model: "dinov2-s-v1".into(),
            // Negative inputs are saturated to 0 to keep the JSON
            // Schema `minimum: 0` invariant on the bbox array
            // honoured at the wire boundary.
            bbox: [-5, -1, 10, 20],
            confidence: 0.5,
            frame_w: 960,
            frame_h: 540,
            started_ts: Utc::now(),
            ts: Utc::now(),
            is_first_sighting: false,
            class_label: None,
        });
        match env.body {
            EnvelopeBody::EntitySighting(p) => {
                assert_eq!(p.bbox, vec![0u64, 0, 10, 20]);
                assert_eq!(p.embedding_dim, 384);
                assert!(!p.is_first_sighting);
                assert!(p.class_label.is_none());
            }
            other => panic!("expected EntitySighting, got {other:?}"),
        }
    }

    #[test]
    fn build_diag_ready_uploaded_envelope_shape() {
        let env = build_diag_ready_envelope(
            "0191c111-2222-7333-8444-555566667777".to_string(),
            "uploaded".to_string(),
            Some(4096),
            None,
            None,
        );
        assert_eq!(env.meta.v, 1);
        assert!(env.meta.in_reply_to.is_none());
        match env.body {
            EnvelopeBody::DiagReady(p) => {
                assert_eq!(p.diag_id, "0191c111-2222-7333-8444-555566667777");
                assert_eq!(p.status, "uploaded");
                assert_eq!(p.size_bytes, Some(4096));
                assert!(p.error_code.is_none());
                assert!(p.error_message.is_none());
            }
            other => panic!("expected DiagReady, got {other:?}"),
        }
    }

    #[test]
    fn build_diag_ready_failed_envelope_shape() {
        let env = build_diag_ready_envelope(
            "0191c111-2222-7333-8444-555566667777".to_string(),
            "failed".to_string(),
            None,
            Some("sas_expired".to_string()),
            Some("the upload URL expired".to_string()),
        );
        match env.body {
            EnvelopeBody::DiagReady(p) => {
                assert_eq!(p.status, "failed");
                assert!(p.size_bytes.is_none());
                assert_eq!(p.error_code.as_deref(), Some("sas_expired"));
                assert_eq!(p.error_message.as_deref(), Some("the upload URL expired"));
            }
            other => panic!("expected DiagReady, got {other:?}"),
        }
    }
}
