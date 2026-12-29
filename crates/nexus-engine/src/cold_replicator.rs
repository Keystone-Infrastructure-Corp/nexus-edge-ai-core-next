//! M2.2 Phase 1 — cold-mirror replicator.
//!
//! A single follower task that copies closed motion clips from the local
//! hot tier onto the configured cold backend; alert clips upload on their
//! own task ([`run_alert_clip_uploader`]). Two design rules are
//! load-bearing and MUST stay true at every refactor:
//!
//! 1. **The replicator NEVER deletes from source.** It only ever
//!    *adds* a cold pointer to a row. Deletion of the hot copy is
//!    the eviction path's job (see [`crate::storage_safety`]) and
//!    the eviction path will refuse to soft-evict any row that
//!    isn't already cold-replicated.
//!
//! 2. **There is exactly one active cold backend at a time.** It's
//!    the row pointed at by `storage_cold_replica.backend_handle`.
//!    A NULL handle (or a handle that doesn't resolve in the
//!    [`Registry`]) means "cold disabled" — the replicator skips
//!    every tick quietly and does NOT emit unreachable warnings
//!    (those are reserved for "configured but cannot reach").
//!
//! The replicator is event-driven on `topic::CLIP_CLOSED` and has a
//! 5-minute polling backstop so a missed bus event (e.g. lagged
//! subscriber on engine restart) can never strand a clip outside
//! cold for more than that interval. Both triggers funnel into the
//! same `tick()` body that drains
//! [`Store::clips_pending_cold_upload`] in oldest-first order.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures::StreamExt;
use nexus_bus::{topic, Bus, BusExt};
use nexus_cloud_client::{
    build_clip_held_envelope, build_clip_replicated_envelope, build_held_clips_state_envelope,
    ClipHeldProjection, ClipReplicatedProjection, TunnelError, TunnelOutbox,
};
use nexus_cloud_protocol::v1::{Envelope, EnvelopeBody};
use nexus_storage::{BackendError, HealthStatus, Registry};
use nexus_store::cloud::CloudEnrollment;
use nexus_store::{AlertClipColdMark, AlertClipRow, ClipColdMark, ClipRow, RecordingSource, Store};
use nexus_types::AlertEvent;
use serde::Deserialize;
use tokio::sync::Notify;
use tracing::{debug, info, warn};

use nexus_storage::TokenBucket;

/// Polling backstop interval. A bus event is the normal trigger; the
/// timer just guarantees forward progress if a subscriber lagged or
/// a closed clip was created out-of-band (e.g. operator imported a
/// row by hand). 5 min is long enough to keep idle CPU near zero on
/// a quiet box and short enough that a missed event never strands a
/// clip past its eviction window.
pub const POLL_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Max clips drained per tick. Keeps a single pass bounded so a
/// large backfill (e.g. operator just attached a fresh LAN share to
/// a long-running box with a backlog) doesn't monopolise the task
/// for an entire interval — we keep ticking, and each tick makes
/// progress. The 32 number is per-tick; with the default 5 min
/// backstop that's >9 k clips/day even with zero bus events.
pub const BATCH_SIZE: i64 = 32;

/// Phase 8.3 — clip priority at or above which the cold replicator
/// treats a clip as "urgent" and bypasses the bandwidth throttle so
/// the cloud behaviour-verifier gets its evidence clip with minimal
/// latency. Priority 1 is the human "Expedite" lane (Phase 2.1c);
/// priority 2 is auto-bumped when a candidate (verification) alert
/// fires on the clip's camera. `bump_clip_priority` is idempotent so
/// an Expedite + candidate alert on the same clip just lands at 2.
pub const URGENT_CLIP_PRIORITY: i64 = 2;

/// M-Alert-Clip cloud delivery — max alert clips per drain call.
/// Alert clips are small (seconds) and few (one per motion burst), so
/// a small batch is plenty; the alert uploader repeats the drain until
/// no ready clip is left, so a bigger backlog still clears in one wake.
pub const ALERT_COLD_BATCH: i64 = 8;

/// M-Alert-Clip cloud delivery — minimum spacing between cold-upload
/// attempts for a single alert clip. A clip whose last attempt is
/// newer than `now - ALERT_COLD_RETRY` is held out of the pending set,
/// so a persistently-unreachable backend is retried at ~1/min rather
/// than every tick. The evictor's grace window is the ultimate
/// backstop that reclaims a stuck alert clip from the hot tier. Owned by
/// the store so the SPEC-090 backoff partition uses the same value.
pub const ALERT_COLD_RETRY: Duration = Duration::from_secs(nexus_store::ALERT_COLD_RETRY_SECS);

/// #759 — max clips per table re-announced per polling backstop.
pub const ANNOUNCE_BATCH: i64 = 32;

/// #759 — wait after a clip's first `clip_replicated` before re-sending
/// it, doubling after every further send up to [`ANNOUNCE_BACKOFF_CAP`].
/// One [`POLL_INTERVAL`]: an ack normally arrives within a second, so
/// the first re-send lands on the next backstop pass.
pub const ANNOUNCE_BACKOFF_BASE: Duration = Duration::from_secs(5 * 60);

/// #759 — ceiling on the re-announce backoff. A clip the cloud never
/// acks (its camera is not in the cloud roster yet) costs at most four
/// sends a day, yet is still delivered within six hours of the cloud
/// starting to accept it. There is no give-up bound: the backoff alone
/// moves a re-sent clip behind every waiting clip (see [`reannounce`]).
pub const ANNOUNCE_BACKOFF_CAP: Duration = Duration::from_secs(6 * 60 * 60);

/// When a clip announced at `now` for the `(attempts + 1)`-th time may
/// next be re-sent: `ANNOUNCE_BACKOFF_BASE * 2^attempts`, capped.
fn announce_next_at(now: chrono::DateTime<Utc>, attempts: i64) -> chrono::DateTime<Utc> {
    let delay = ANNOUNCE_BACKOFF_BASE
        .saturating_mul(1 << attempts.clamp(0, 16) as u32)
        .min(ANNOUNCE_BACKOFF_CAP);
    now + chrono::Duration::from_std(delay).unwrap_or_else(|_| chrono::Duration::hours(6))
}

/// Configuration for the replicator task. All fields are owned so
/// the spawn site can `clone()` and move into the spawn future.
#[derive(Clone)]
pub struct ColdReplicatorConfig {
    /// Hot clips_dir root — used to resolve a [`ClipRow::hot_path`]
    /// (which is stored as a path relative to clips_dir) to an
    /// absolute filesystem path the replicator can read from.
    pub clips_dir: std::path::PathBuf,
    /// Optional external kick channel — when present, the cloud-
    /// tunnel supervisor (or any other subsystem that newly
    /// installs/replaces a cold backend) can call `notify_one()`
    /// on this `Notify` to wake the replicator without waiting for
    /// the 5-min polling backstop. When `None` (no cloud tunnel,
    /// LAN-only deployments) the replicator falls back to its own
    /// internal `Notify` that fires once at startup only.
    ///
    /// Wired in [Phase 2 Step 2.1b](../../../../nexus-cloud-console/docs/cloud-console/PHASES.md)
    /// so a fresh enrollment kicks the replicator immediately
    /// instead of stranding any pre-enrollment clip backlog for
    /// up to 5 min.
    pub kick: Option<Arc<Notify>>,
    /// Optional shared outbox to the cloud tunnel. When present
    /// and a fresh upload yielded a [`nexus_storage::PutReceipt::cold_url`],
    /// the replicator sends a `clip_replicated` envelope through
    /// it AFTER `Store::mark_cold_replicated` has committed. When
    /// `None` (LAN-only / pre-enrollment deployments) the replicator
    /// just stamps the row and moves on.
    ///
    /// Delivery is durable (#759): the blob URL and envelope id are
    /// stamped on the row first, and every polling backstop
    /// re-sends `clip_replicated` for clips the cloud has not yet
    /// answered with a `clip_replicated_ack` (see [`reannounce`]).
    /// A failed send is therefore only logged.
    ///
    /// Phase 2 · Step 2.8.
    pub outbox: Option<Arc<TunnelOutbox>>,
    /// Hard ceiling (bytes) above which a clip is pre-emptively
    /// quarantined out of the cold-upload queue instead of being
    /// uploaded. Derived at the spawn site as
    /// `runtime.clips.max_clip_bytes * 2` — the 2x headroom absorbs
    /// the recorder's stat-every-N-frames rotation overshoot. A clip
    /// this large can only be a corrupt byte-explosion; attempting it
    /// would burn the whole batch on a PUT that can't finish inside
    /// any sane timeout, head-of-line-blocking every healthy clip
    /// behind it. See [`Store::quarantine_clip`].
    pub max_cold_upload_bytes: u64,
    /// SPEC-203 — `runtime.clips.motion_clips_retention_days`, reported
    /// to the cloud in `held_clips_state`.
    pub motion_clips_retention_days: u32,
    /// SPEC-211 — uploads a held clip's preview stills before its
    /// `clip_held`. Empty until the core enrolls.
    pub stills: StillsUploaderSlot,
}

/// SPEC-211 — uploads the preview stills of the held clip `edge_clip_id`
/// and returns their blob URL without the SAS query. An error never
/// carries the SAS URL.
#[async_trait::async_trait]
pub trait StillsUploader: Send + Sync {
    async fn upload(&self, edge_clip_id: &str, bytes: Vec<u8>) -> Result<String, String>;
}

#[async_trait::async_trait]
impl StillsUploader for nexus_storage_cloud::AzureBlobBackend {
    async fn upload(&self, edge_clip_id: &str, bytes: Vec<u8>) -> Result<String, String> {
        self.put_stills(edge_clip_id, bytes)
            .await
            .map_err(|e| e.to_string())
    }
}

/// SPEC-211 — late-bound [`StillsUploader`], filled at enrollment.
pub type StillsUploaderSlot = Arc<parking_lot::RwLock<Option<Arc<dyn StillsUploader>>>>;

/// Backoff schedule indexed by attempt number. The Nth consecutive
/// failure delays the next attempt by `COLD_BACKOFF[min(N, len) - 1]`,
/// capping at 6 h so a transiently-unreachable backend is still
/// retried a few times a day without hammering it every tick. A failing
/// upload only backs off, never quarantines (BUG-395): one bad clip or
/// backend still cannot monopolise a batch because its due time moves out.
const COLD_BACKOFF: [Duration; 5] = [
    Duration::from_secs(60),          // attempt 1 → +1m
    Duration::from_secs(5 * 60),      // attempt 2 → +5m
    Duration::from_secs(30 * 60),     // attempt 3 → +30m
    Duration::from_secs(2 * 60 * 60), // attempt 4 → +2h
    Duration::from_secs(6 * 60 * 60), // attempt 5+ → +6h
];

/// The `next_attempt_at` for a clip that just failed its
/// `new_attempts`-th consecutive cold-upload attempt: the matching
/// [`COLD_BACKOFF`] step, capped at its last entry.
fn cold_backoff_schedule(new_attempts: i64, now: chrono::DateTime<Utc>) -> chrono::DateTime<Utc> {
    let idx = (new_attempts.max(1) as usize - 1).min(COLD_BACKOFF.len() - 1);
    let delay = chrono::Duration::from_std(COLD_BACKOFF[idx])
        .unwrap_or_else(|_| chrono::Duration::seconds(60));
    now + delay
}

/// Subscriber payload for `topic::CLIP_CLOSED`. We only deserialise
/// the fields we need; extra fields are ignored. The recorder
/// publishes more (camera_id, hot_handle, size_bytes, sha256) but
/// the replicator re-reads everything from the database to avoid
/// a race where the bus event arrives before the row's commit is
/// visible to other connections — `Store::clips_pending_cold_upload`
/// is the source of truth.
#[derive(Debug, Deserialize)]
struct ClipClosedHint {
    #[allow(dead_code)] // included only so missing field doesn't break deserialise
    clip_id: i64,
}

/// Run the cold replicator until `shutdown` resolves. Intended to be
/// spawned once from `main.rs` alongside the storage-safety task.
///
/// The task is structured as a `select!` over three sources:
/// * 5-min polling timer (backstop)
/// * `CLIP_CLOSED` bus subscription (event-driven)
/// * a future-only `Notify::notified()` that the boot path can use
///   to kick a tick immediately at startup
///
/// All three sources funnel into the same `tick()` body, so adding
/// a fourth (e.g. `STORAGE_BACKENDS_CHANGED` causing a registry
/// rehydrate then an opportunistic tick) is mechanical.
pub async fn run_cold_replicator(
    cfg: ColdReplicatorConfig,
    store: Arc<Store>,
    bus: Arc<dyn Bus>,
    registry: Registry,
    shutdown: impl std::future::Future<Output = ()>,
) {
    info!(
        clips_dir = %cfg.clips_dir.display(),
        poll_interval_secs = POLL_INTERVAL.as_secs(),
        batch_size = BATCH_SIZE,
        "cold replicator starting"
    );
    store.track_transfers(RecordingSource::Ordinary);

    // Subscribe BEFORE the first tick so we don't miss events that
    // fire while we're servicing the boot-time drain.
    let mut events = match bus.subscribe::<ClipClosedHint>(topic::CLIP_CLOSED).await {
        Ok(s) => s,
        Err(e) => {
            // Subscribing to a broadcast bus shouldn't fail in
            // practice; log and fall back to polling-only.
            warn!(error = %e, "cold replicator: subscribe to CLIP_CLOSED failed; running polling-only");
            Box::pin(futures::stream::pending())
        }
    };

    // Phase 8.3 — also watch alerts so a candidate (verification)
    // alert auto-bumps that camera's most-recent pending clip into
    // the urgent cold-upload lane. The verifier needs the evidence
    // clip fast; the urgent lane bypasses the bandwidth throttle.
    let mut alerts = match bus.subscribe::<AlertEvent>(topic::ALERT_EVENT).await {
        Ok(s) => s,
        Err(e) => {
            warn!(error = %e, "cold replicator: subscribe to ALERT_EVENT failed; urgent lane disabled");
            Box::pin(futures::stream::pending())
        }
    };

    // Track the last unreachable warning so we don't spam the log
    // every 5 min when the LAN share is permanently down. The bus
    // event is emitted exactly once per "transition into
    // unreachable" state.
    let mut last_health_was_ok = true;

    // One persistent throttle, kept alive across every tick. Pre-
    // M2.2-closeout the bucket was constructed fresh on every entry
    // to `tick()` (see git blame), which silently dropped any
    // credit a quiet interval would have accrued. We now build it
    // once and call `set_rate` at the top of each tick so a live
    // admin config change still takes effect immediately while the
    // accumulated burst budget survives.
    let throttle = TokenBucket::new(0);

    // Kick a first tick immediately at startup so any backlog from
    // a previous engine run gets attention without waiting for
    // either an event or the first 5-min interval.
    //
    // If the caller supplied an external `kick` (Phase 2 Step
    // 2.1b — the cloud-tunnel supervisor shares one so a fresh
    // enrollment wakes the replicator immediately), use that;
    // otherwise we own a private `Notify` for the boot pulse only.
    let kick = cfg.kick.clone().unwrap_or_else(|| Arc::new(Notify::new()));
    kick.notify_one();

    let mut interval = tokio::time::interval(POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // The first interval tick fires immediately; consume it so the
    // boot kick above is the actual first action.
    interval.tick().await;

    tokio::pin!(shutdown);
    // SPEC-203 — the last held-state report sent, and when.
    let mut last_held_state = None;

    loop {
        let kick_fut = kick.notified();
        tokio::pin!(kick_fut);

        tokio::select! {
            biased;
            _ = &mut shutdown => {
                info!("cold replicator: shutdown requested");
                return;
            }
            _ = interval.tick() => {
                debug!("cold replicator: polling backstop tick");
                tick(&cfg, &store, &bus, &registry, &throttle, &mut last_health_was_ok).await;
                reannounce(&cfg, &store, Utc::now()).await;
                report_held_state(&cfg, &store, Utc::now(), &mut last_held_state).await;
            }
            ev = events.next() => {
                match ev {
                    None => {
                        // Stream ended (bus dropped). Fall back to
                        // polling-only by re-arming with a pending
                        // future for the next loop iteration.
                        warn!("cold replicator: CLIP_CLOSED stream ended; polling-only mode");
                        events = Box::pin(futures::stream::pending());
                    }
                    Some(Err(e)) => {
                        // Lagged subscriber, deserialise error,
                        // etc. — the polling backstop will catch
                        // up so we just log and continue.
                        warn!(error = %e, "cold replicator: CLIP_CLOSED stream error");
                    }
                    Some(Ok(_hint)) => {
                        debug!("cold replicator: CLIP_CLOSED event received");
                        tick(&cfg, &store, &bus, &registry, &throttle, &mut last_health_was_ok).await;
                    }
                }
            }
            _ = &mut kick_fut => {
                debug!("cold replicator: boot kick");
                tick(&cfg, &store, &bus, &registry, &throttle, &mut last_health_was_ok).await;
            }
            ev = alerts.next() => {
                match ev {
                    None => {
                        warn!("cold replicator: ALERT_EVENT stream ended; urgent lane off");
                        alerts = Box::pin(futures::stream::pending());
                    }
                    Some(Err(e)) => {
                        warn!(error = %e, "cold replicator: ALERT_EVENT stream error");
                    }
                    Some(Ok(alert)) => {
                        // Auto-expedite the camera's most-recent pending
                        // clip into the urgent lane; kick so it ships now.
                        match store
                            .bump_latest_pending_clip_for_camera(
                                alert.camera_id,
                                URGENT_CLIP_PRIORITY,
                            )
                            .await
                        {
                            Ok(Some(clip_id)) => {
                                debug!(
                                    clip_id,
                                    camera_id = alert.camera_id,
                                    "cold replicator: candidate alert bumped clip to urgent lane"
                                );
                                kick.notify_one();
                            }
                            Ok(None) => {}
                            Err(e) => warn!(error = %e, "cold replicator: urgent bump failed"),
                        }
                    }
                }
            }
        }
    }
}

/// Reserved registry handle the cloud tunnel installs (see `cloud_tunnel.rs`).
pub(crate) const CLOUD_HANDLE: &str = "cloud";
/// Backend kind the cloud tunnel installs under [`CLOUD_HANDLE`].
pub(crate) const CLOUD_KIND: &str = "azure_blob";

/// True for `storage_backends` rows `build_backend` cannot build at boot by
/// design: the implicit hot `local` backend and the tunnel-installed cloud
/// backend. Not worth a WARN.
pub(crate) fn expected_unbuildable_at_boot(handle: &str, kind: &str) -> bool {
    kind == "local" || (handle == CLOUD_HANDLE && kind == CLOUD_KIND)
}

/// True when a handle missing from the registry is normal: the cloud tunnel
/// installs [`CLOUD_HANDLE`] shortly after boot.
// shortcut: a core bound to "cloud" whose tunnel never installs it is quiet
// here at info level (install failures WARN in cloud_tunnel.rs); upgrade to
// warn-after-first-tick if stalled uploads go unnoticed.
pub(crate) fn missing_backend_is_expected(handle: &str) -> bool {
    handle == CLOUD_HANDLE
}

/// One drain attempt. Reads the active cold backend off
/// `storage_cold_replica` and the `Registry`, then uploads up to
/// [`BATCH_SIZE`] pending clips. Single-shot: returns to the
/// `select!` after one batch so other triggers (shutdown, bus) get
/// a chance.
async fn tick(
    cfg: &ColdReplicatorConfig,
    store: &Arc<Store>,
    bus: &Arc<dyn Bus>,
    registry: &Registry,
    throttle: &TokenBucket,
    last_health_was_ok: &mut bool,
) {
    // 1. Read active cold target.
    let policy = match store.read_cold_replica().await {
        Ok(p) => p,
        Err(e) => {
            warn!(error = %e, "cold replicator: read_cold_replica failed");
            return;
        }
    };
    let Some(handle) = policy.backend_handle.as_deref() else {
        // Cold disabled. Quiet skip — this is a normal config.
        return;
    };
    if handle == "local" {
        // Defensive: 'local' should never appear here (it's the
        // implicit hot backend and `build_backend` rejects it).
        // Treat as disabled.
        return;
    }
    let Some(backend) = registry.get(handle) else {
        // Configured-but-unhydrated. Logged so the operator
        // notices, but the next backends-changed event will fix it.
        if missing_backend_is_expected(handle) {
            debug!(
                handle,
                "cold replicator: backend not installed yet; skipping tick"
            );
        } else {
            warn!(
                handle,
                "cold replicator: configured backend not in registry; skipping tick"
            );
        }
        return;
    };

    // 2. Health probe. A persistently-down share would otherwise
    // turn every tick into a flurry of failed put() retries.
    match backend.health().await {
        HealthStatus::Ok => {
            if !*last_health_was_ok {
                info!(handle, "cold replicator: backend recovered");
                *last_health_was_ok = true;
            }
        }
        HealthStatus::ReadOnly { reason } => {
            warn!(
                handle,
                reason, "cold replicator: backend read-only; pausing tick"
            );
            return;
        }
        HealthStatus::Unreachable { reason } => {
            // Emit STORAGE_COLD_UNREACHABLE exactly once per
            // transition into the unreachable state so the UI can
            // surface a single sticky banner rather than 1/tick.
            if *last_health_was_ok {
                let payload = serde_json::json!({
                    "handle": handle,
                    "reason": reason,
                    "at": Utc::now().to_rfc3339(),
                });
                if let Err(e) = bus.publish(topic::STORAGE_COLD_UNREACHABLE, &payload).await {
                    warn!(error = %e, "cold replicator: publish STORAGE_COLD_UNREACHABLE failed");
                }
                *last_health_was_ok = false;
            }
            warn!(
                handle,
                reason, "cold replicator: backend unreachable; pausing tick"
            );
            return;
        }
    }

    // 3. Determine the enrollment eligibility floor BEFORE selecting
    // the batch so pre-enrollment clips are excluded at selection
    // time rather than filtered out after the LIMIT. Phase 2 · Step
    // 2.9 — if the box has been enrolled, gate which clips are
    // eligible for cloud cold replication by the enrollment
    // timestamp; clips that predate the enrollment window stay
    // local-only unless the operator explicitly opted into history
    // replay via `nexus-engine enroll --keep-history`.
    //
    // * No enrollment row → LAN/USB-only deployment, no floor
    //   (today's behaviour).
    // * Enrollment row, `attach_replay_after = NULL` → floor is
    //   `enrolled_at`; pre-enrollment clips skipped silently.
    // * Enrollment row, `attach_replay_after = Some(cutoff)` →
    //   floor is `cutoff`; pre-enrollment clips in [cutoff,
    //   enrolled_at) are uploaded AND stamped
    //   `attached_history: true` on the wire so the cloud renders
    //   an "imported" badge and suppresses notify-svc fan-out.
    //
    // Pushing the floor into the SQL predicate (rather than filtering
    // the fetched batch in memory) is essential: the pending query is
    // oldest-first with a LIMIT, so a large pre-enrollment backlog
    // used to fill every batch and head-of-line-block all eligible
    // post-enrollment clips — a freshly-enrolled core replicated
    // nothing until the (skipped-not-drained) backlog was cleared.
    let enrollment = match store.get_cloud_enrollment().await {
        Ok(e) => e,
        Err(e) => {
            warn!(error = %e, "cold replicator: get_cloud_enrollment failed");
            None
        }
    };
    let floor = upload_floor(enrollment.as_ref());

    // 4. Pull a batch of eligible pending clips and process
    // oldest-first. The floor predicate is applied in SQL so the
    // LIMIT window only ever contains upload-eligible clips.
    //
    // Sync the persistent bucket to the current admin throttle FIRST.
    // `set_rate` preserves whatever credit accrued during the quiet
    // interval, so a normal "one clip every 30 s" workload is
    // effectively unthrottled at the moment of upload — and a burst
    // after a long quiet period is still smoothed by the bucket's
    // 1-second capacity ceiling. Resolved up front for the motion
    // drain below.
    throttle.set_rate(policy.throttle_bps.max(0) as u64).await;
    let backend_handle = backend.handle().to_string();

    let pending = match store.clips_pending_cold_upload(BATCH_SIZE, floor).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(error = %e, "cold replicator: clips_pending_cold_upload failed");
            Vec::new()
        }
    };
    if pending.is_empty() {
        debug!("cold replicator: no eligible pending clips this tick");
    }

    let mut uploaded = 0usize;
    let mut failed = 0usize;
    let mut quarantined = 0usize;
    for clip in pending {
        // Pre-emptive size guard. A clip whose on-disk bytes exceed
        // the cold-upload ceiling (2x the recorder's `max_clip_bytes`
        // cap) can only be a corrupt byte-explosion — it can never
        // finish a PUT inside any sane timeout on a typical edge
        // uplink, and left in the queue it head-of-line-blocks every
        // healthy clip behind it. Quarantine it on first sight and
        // move on. This is the self-healing path for the field
        // incident where a corrupt camera H.264 stream ballooned
        // single 640x360 clips to ~2 GiB.
        if clip.size_bytes > 0 && clip.size_bytes as u64 > cfg.max_cold_upload_bytes {
            warn!(
                clip_id = clip.id,
                size_bytes = clip.size_bytes,
                ceiling = cfg.max_cold_upload_bytes,
                "cold replicator: clip exceeds cold-upload size ceiling; quarantining (will not retry)"
            );
            if let Err(e) = store
                .quarantine_clip(
                    clip.id,
                    Utc::now(),
                    &format!(
                        "size {} bytes exceeds cold-upload ceiling {} bytes",
                        clip.size_bytes, cfg.max_cold_upload_bytes
                    ),
                )
                .await
            {
                warn!(clip_id = clip.id, error = %e, "cold replicator: quarantine_clip failed");
            } else {
                quarantined += 1;
            }
            continue;
        }
        let attached_history = attached_history(enrollment.as_ref(), clip.started_at);
        match upload_one(
            cfg,
            store,
            &*backend,
            throttle,
            &backend_handle,
            &clip,
            attached_history,
        )
        .await
        {
            Ok(()) => uploaded += 1,
            Err(e) => {
                failed += 1;
                // Schedule an exponential backoff, capped at 6 h and never
                // a quarantine (BUG-395), so a clip that keeps failing
                // stops monopolising the batch on every tick. The
                // increment is authoritative in SQL; we derive the
                // schedule from the snapshot count + 1, which matches
                // because there is exactly one replicator task.
                let now = Utc::now();
                let new_attempts = clip.cold_attempts + 1;
                let next_attempt_at = cold_backoff_schedule(new_attempts, now);
                if let Err(se) = store
                    .record_cold_upload_failure(clip.id, now, &e.to_string(), next_attempt_at)
                    .await
                {
                    warn!(
                        clip_id = clip.id,
                        error = %se,
                        "cold replicator: record_cold_upload_failure failed"
                    );
                    store.record_accounting_gap(Utc::now()).await;
                }
                warn!(
                    clip_id = clip.id,
                    attempts = new_attempts,
                    error = %e,
                    "cold replicator: upload failed; backing off"
                );
            }
        }
    }
    if uploaded > 0 || failed > 0 || quarantined > 0 {
        info!(
            backend = %backend_handle,
            uploaded,
            failed,
            quarantined,
            "cold replicator: batch complete"
        );
    }

    // Alert clips (M-Alert-Clip) upload on their own task: see
    // [`run_alert_clip_uploader`].
}

/// Phase 2 · Step 2.9 — the earliest `started_at` the current
/// enrollment sends to the cloud: the `--keep-history` cutoff, else
/// `enrolled_at`. `None` (not enrolled) means no floor. Applied to the
/// upload drain, to re-announces and to the SPEC-090 delivery snapshot.
pub(crate) fn upload_floor(enrollment: Option<&CloudEnrollment>) -> Option<chrono::DateTime<Utc>> {
    enrollment.map(CloudEnrollment::upload_floor)
}

/// SPEC-090 — count a transfer as it starts, so attempted bytes include
/// retries and transfers that never finish. Accounting never blocks an
/// upload: a failed write is logged and recorded as an accounting gap, so
/// no window overlapping it reads complete.
async fn record_attempt(store: &Store, source: RecordingSource, id: i64, bytes: usize) {
    let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
    if let Err(e) = store
        .record_upload_attempt(source, id, Utc::now(), bytes)
        .await
    {
        warn!(id, ?source, error = %e, "cold replicator: record_upload_attempt failed");
        store.record_accounting_gap(Utc::now()).await;
    }
}

/// Phase 2 · Step 2.9 — `attached_history: true` iff (a) the operator
/// opted into history replay AND (b) the clip predates the enrollment
/// timestamp. The combination means "this clip would not exist in the
/// cloud at all without --keep-history; flag it so the console renders
/// an 'imported' badge and notify-svc skips fan-out."
fn attached_history(
    enrollment: Option<&CloudEnrollment>,
    started_at: chrono::DateTime<Utc>,
) -> Option<bool> {
    enrollment
        .filter(|e| e.attach_replay_after.is_some())
        .map(|e| started_at < e.enrolled_at)
}

/// `clip_replicated` for a cold-uploaded motion clip.
fn motion_clip_envelope(
    clip: &ClipRow,
    blob_url: String,
    attached_history: Option<bool>,
) -> Envelope {
    build_clip_replicated_envelope(ClipReplicatedProjection {
        edge_clip_id: clip.id.to_string(),
        camera_id: u64::try_from(clip.camera_id).unwrap_or(0),
        blob_url,
        started_at: clip.started_at,
        duration_ms: u64::try_from(clip.duration_ms).unwrap_or(0),
        size_bytes: u64::try_from(clip.size_bytes).unwrap_or(0),
        sha256_hex: clip.sha256.clone().unwrap_or_default(),
        codec: Some(clip.codec.clone()),
        container: Some(clip.container.clone()),
        thumbnail_blob_url: None,
        attached_history,
        is_alert_clip: None,
    })
}

/// `clip_replicated` (`is_alert_clip = true`) for a cold-uploaded alert
/// clip. `edge_clip_id` is `alert-<id>` — see [`upload_alert_clip_one`].
fn alert_clip_envelope(clip: &AlertClipRow, blob_url: String) -> Envelope {
    build_clip_replicated_envelope(ClipReplicatedProjection {
        edge_clip_id: format!("alert-{}", clip.id),
        camera_id: u64::try_from(clip.camera_id).unwrap_or(0),
        blob_url,
        started_at: clip.started_at,
        duration_ms: u64::try_from(clip.duration_ms).unwrap_or(0),
        size_bytes: u64::try_from(clip.size_bytes).unwrap_or(0),
        sha256_hex: clip.sha256.clone().unwrap_or_default(),
        codec: Some("h264".to_string()),
        container: Some("mp4".to_string()),
        thumbnail_blob_url: None,
        attached_history: None,
        is_alert_clip: Some(true),
    })
}

/// Send one `clip_replicated` whose id is already stamped on the clip's
/// row. A failure is only logged: the clip stays un-acked, so
/// [`reannounce`] re-sends it.
async fn send_announce(
    outbox: &TunnelOutbox,
    env: Envelope,
    edge_clip_id: &str,
) -> Result<(), TunnelError> {
    let res = outbox.send(env).await;
    match &res {
        Ok(()) => debug!(edge_clip_id, "cold replicator: clip_replicated sent"),
        Err(TunnelError::Disconnected) => debug!(
            edge_clip_id,
            "cold replicator: tunnel disconnected; clip_replicated will be re-sent"
        ),
        Err(e) => warn!(
            edge_clip_id,
            error = %e,
            "cold replicator: clip_replicated send failed; will be re-sent"
        ),
    }
    res
}

/// #759 — re-send `clip_replicated` for cold-uploaded clips the cloud
/// has not acked, until it answers with a `clip_replicated_ack`
/// (`cloud_tunnel` stamps the ack — stored or permanently rejected —
/// and the clip leaves the set). The cloud sends no ack on a transient
/// failure, so this is also the retry for those. Runs on the polling
/// backstop, at most [`ANNOUNCE_BATCH`] per table, and the pass stops
/// at the first failed send (the tunnel is down). Only a *successful*
/// send pushes the clip's next attempt out by [`announce_next_at`] —
/// a failed send leaves attempts/next_at untouched so it is retried
/// immediately rather than burning backoff on a send that never left
/// the box. The pending set is taken earliest-next-attempt first, so
/// clips the cloud never acks cycle behind newer ones instead of
/// filling every batch. Only clips uploaded under the current
/// enrollment's core, and inside its [`upload_floor`], are re-sent —
/// a prior enrollment's never, and a same-core re-enrollment without
/// `--keep-history` drops the old enrollment's backlog like the upload
/// drain does.
async fn reannounce(cfg: &ColdReplicatorConfig, store: &Store, now: chrono::DateTime<Utc>) {
    let Some(outbox) = cfg.outbox.as_deref() else {
        return;
    };
    if !outbox.is_connected() {
        return;
    }
    let enrollment = store.get_cloud_enrollment().await.unwrap_or_else(|e| {
        warn!(error = %e, "cold replicator: get_cloud_enrollment failed");
        None
    });
    let floor = upload_floor(enrollment.as_ref());

    let motion = store
        .clips_pending_cloud_announce(ANNOUNCE_BATCH, now, floor)
        .await
        .unwrap_or_else(|e| {
            warn!(error = %e, "cold replicator: clips_pending_cloud_announce failed");
            Vec::new()
        });
    for (clip, url, attempts) in motion {
        let env = motion_clip_envelope(
            &clip,
            url.clone(),
            attached_history(enrollment.as_ref(), clip.started_at),
        );
        if let Err(e) = store.stamp_clip_announce(clip.id, &url, &env.meta.id).await {
            warn!(clip_id = clip.id, error = %e, "cold replicator: stamp_clip_announce failed");
            continue;
        }
        if send_announce(outbox, env, &clip.id.to_string())
            .await
            .is_err()
        {
            return;
        }
        if let Err(e) = store
            .record_clip_announce_sent(clip.id, announce_next_at(now, attempts))
            .await
        {
            warn!(clip_id = clip.id, error = %e, "cold replicator: record_clip_announce_sent failed");
        }
    }

    // Alert clips go before held clips, so they never wait behind a
    // held clip's stills upload.
    let alert = store
        .alert_clips_pending_cloud_announce(ANNOUNCE_BATCH, now, floor)
        .await
        .unwrap_or_else(|e| {
            warn!(error = %e, "cold replicator: alert_clips_pending_cloud_announce failed");
            Vec::new()
        });
    for (clip, url, attempts) in alert {
        let env = alert_clip_envelope(&clip, url.clone());
        if let Err(e) = store
            .stamp_alert_clip_announce(clip.id, &url, &env.meta.id)
            .await
        {
            warn!(alert_clip_id = clip.id, error = %e, "cold replicator: stamp_alert_clip_announce failed");
            continue;
        }
        if send_announce(outbox, env, &format!("alert-{}", clip.id))
            .await
            .is_err()
        {
            return;
        }
        if let Err(e) = store
            .record_alert_clip_announce_sent(clip.id, announce_next_at(now, attempts))
            .await
        {
            warn!(alert_clip_id = clip.id, error = %e, "cold replicator: record_alert_clip_announce_sent failed");
        }
    }

    // SPEC-249 — stills that missed an acknowledged `clip_held`: upload them
    // and reopen the announce, so the held loop below sends it again.
    let mut stills_budget = STILLS_PASS_BUDGET;
    let late = store
        .held_clips_announced_without_stills(ANNOUNCE_BATCH, now - LATE_STILLS_WINDOW, floor)
        .await
        .unwrap_or_else(|e| {
            warn!(error = %e, "cold replicator: held_clips_announced_without_stills failed");
            Vec::new()
        });
    for clip in late {
        let edge_clip_id = clip.id.to_string();
        if let Some(url) = upload_stills(cfg, &clip, &edge_clip_id, &mut stills_budget).await {
            if let Err(e) = store
                .set_clip_stills_url_and_reopen_announce(clip.id, &url)
                .await
            {
                warn!(clip_id = clip.id, error = %e, "cold replicator: set_clip_stills_url_and_reopen_announce failed");
            }
        }
    }

    // SPEC-203 — announce held clips so the cloud indexes them.
    let held = store
        .held_clips_pending_cloud_announce(ANNOUNCE_BATCH, now, floor)
        .await
        .unwrap_or_else(|e| {
            warn!(error = %e, "cold replicator: held_clips_pending_cloud_announce failed");
            Vec::new()
        });
    for (clip, stills_url, attempts) in held {
        let edge_clip_id = clip.id.to_string();
        let stills_url = match stills_url {
            Some(url) => Some(url),
            None => {
                let url = upload_stills(cfg, &clip, &edge_clip_id, &mut stills_budget).await;
                if let Some(url) = &url {
                    if let Err(e) = store.set_clip_stills_url(clip.id, url).await {
                        warn!(clip_id = clip.id, error = %e, "cold replicator: set_clip_stills_url failed");
                    }
                }
                url
            }
        };
        let env = build_clip_held_envelope(&ClipHeldProjection {
            edge_clip_id,
            camera_id: u64::try_from(clip.camera_id).unwrap_or(0),
            started_at: clip.started_at,
            duration_ms: u64::try_from(clip.duration_ms).unwrap_or(0),
            size_bytes: u64::try_from(clip.size_bytes).unwrap_or(0),
            sha256_hex: clip.sha256.clone().unwrap_or_default(),
            still_interval_ms: stills_url
                .as_ref()
                .map(|_| nexus_pipeline::stills::STILL_INTERVAL_MS),
            stills_blob_url: stills_url,
        });
        if let Err(e) = store.stamp_held_clip_announce(clip.id, &env.meta.id).await {
            warn!(clip_id = clip.id, error = %e, "cold replicator: stamp_held_clip_announce failed");
            continue;
        }
        if send_announce(outbox, env, &clip.id.to_string())
            .await
            .is_err()
        {
            return;
        }
        if let Err(e) = store
            .record_clip_announce_sent(clip.id, announce_next_at(now, attempts))
            .await
        {
            warn!(clip_id = clip.id, error = %e, "cold replicator: record_clip_announce_sent failed");
        }
    }
}

/// SPEC-249 — how long after a held clip ends its late stills are looked for.
const LATE_STILLS_WINDOW: chrono::Duration = chrono::Duration::hours(24);

/// SPEC-211 — a stills file larger than this is never uploaded.
const STILLS_MAX_UPLOAD_BYTES: u64 = 20 * 1024 * 1024;

/// SPEC-211 — once the stills uploads of one re-announce pass have taken
/// this long, no further one starts in that pass.
const STILLS_PASS_BUDGET: Duration = Duration::from_secs(60);

/// SPEC-211 — upload the held clip's stills file, if it has a valid one,
/// under `edge_clip_id` (the id its `clip_held` carries) and return the URL
/// without its query, for the caller to store. `None`, logged, when there
/// is nothing to upload or the upload failed: the clip is announced
/// without stills.
///
/// `budget` is what is left of the pass's [`STILLS_PASS_BUDGET`]: each
/// upload spends its time, a failed one spends it all, and nothing is
/// uploaded once it is gone.
async fn upload_stills(
    cfg: &ColdReplicatorConfig,
    clip: &ClipRow,
    edge_clip_id: &str,
    budget: &mut Duration,
) -> Option<String> {
    if budget.is_zero() {
        debug!(
            clip_id = clip.id,
            "cold replicator: no stills upload left in this pass; announced without stills"
        );
        return None;
    }
    let uploader = cfg.stills.read().clone()?;
    let path = nexus_pipeline::stills::stills_path(&cfg.clips_dir.join(clip.hot_path.as_deref()?));
    let size = tokio::fs::metadata(&path).await.ok()?.len();
    if size > STILLS_MAX_UPLOAD_BYTES {
        warn!(
            clip_id = clip.id,
            size, "cold replicator: stills file too large; announced without stills"
        );
        return None;
    }
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(e) => {
            warn!(clip_id = clip.id, error = %e, "cold replicator: stills file unreadable");
            return None;
        }
    };
    match nexus_pipeline::stills::read_stills(&bytes) {
        Ok(stills) if !stills.is_empty() => {}
        Ok(_) => return None,
        Err(e) => {
            warn!(clip_id = clip.id, error = %e, "cold replicator: stills file invalid; announced without stills");
            return None;
        }
    }
    let started = tokio::time::Instant::now();
    let uploaded = uploader.upload(edge_clip_id, bytes).await;
    *budget = budget.saturating_sub(started.elapsed());
    let url = match uploaded {
        Ok(url) => url,
        Err(e) => {
            *budget = Duration::ZERO;
            warn!(clip_id = clip.id, error = %e, "cold replicator: stills upload failed; announced without stills");
            return None;
        }
    };
    // The query is the SAS signature: it never reaches the store or the wire.
    Some(
        url.split_once('?')
            .map_or(url.as_str(), |(base, _)| base)
            .to_owned(),
    )
}

/// SPEC-203 — how often an unchanged `held_clips_state` is re-sent.
const HELD_STATE_RESEND: chrono::Duration = chrono::Duration::hours(1);

/// SPEC-203 — send `held_clips_state` when it differs from `last` (the
/// last report sent, and when) or `last` is [`HELD_STATE_RESEND`] old.
/// Nothing is sent while the tunnel is down, and `last` only moves on a
/// successful send. The cloud sends no ack: the hourly re-send is the retry.
async fn report_held_state(
    cfg: &ColdReplicatorConfig,
    store: &Store,
    now: chrono::DateTime<Utc>,
    last: &mut Option<(EnvelopeBody, chrono::DateTime<Utc>)>,
) {
    let Some(outbox) = cfg.outbox.as_deref() else {
        return;
    };
    if !outbox.is_connected() {
        return;
    }
    let enrollment = store.get_cloud_enrollment().await.unwrap_or_else(|e| {
        warn!(error = %e, "cold replicator: get_cloud_enrollment failed");
        None
    });
    let selection = match store.read_cold_replica().await {
        Ok(policy) => match policy.upload_selection {
            nexus_store::UploadSelection::All => nexus_cloud_protocol::v1::UploadSelection::All,
            nexus_store::UploadSelection::RuleMatches => {
                nexus_cloud_protocol::v1::UploadSelection::RuleMatches
            }
        },
        Err(e) => {
            warn!(error = %e, "cold replicator: read_cold_replica failed; no held state");
            return;
        }
    };
    let cameras = match store
        .held_clips_state(upload_floor(enrollment.as_ref()))
        .await
    {
        Ok(cameras) => cameras,
        Err(e) => {
            warn!(error = %e, "cold replicator: held_clips_state failed");
            return;
        }
    };
    let pressure_deleted = match store
        .held_pressure_deleted_since(now - chrono::Duration::hours(24))
        .await
    {
        Ok(n) => n,
        Err(e) => {
            warn!(error = %e, "cold replicator: held_pressure_deleted_since failed");
            return;
        }
    };
    // The wire caps the list at 512; a camera left off is left unchanged.
    let cameras: Vec<_> = cameras
        .into_iter()
        .take(512)
        .map(|c| nexus_cloud_protocol::v1::HeldCameraState {
            camera_id: u64::try_from(c.camera_id).unwrap_or(0),
            held_bytes: u64::try_from(c.held_bytes).unwrap_or(0),
            held_count: u64::try_from(c.held_count).unwrap_or(0),
            oldest_held_started_at: c.oldest_held_started_at.map(|t| t.to_rfc3339()),
            oldest_local_started_at: c.oldest_local_started_at.map(|t| t.to_rfc3339()),
        })
        .collect();
    let env = build_held_clips_state_envelope(
        selection,
        cfg.motion_clips_retention_days,
        pressure_deleted,
        &cameras,
    );
    if last
        .as_ref()
        .is_some_and(|(sent, at)| *sent == env.body && now - *at < HELD_STATE_RESEND)
    {
        return;
    }
    let body = env.body.clone();
    match outbox.send(env).await {
        Ok(()) => *last = Some((body, now)),
        Err(e) => {
            debug!(error = %e, "cold replicator: held_clips_state send failed; will be re-sent")
        }
    }
}

/// M-Alert-Clip cloud delivery — drain up to [`ALERT_COLD_BATCH`]
/// ready alert clips onto the active cold backend and emit a
/// `clip_replicated` (`is_alert_clip = true`) envelope for each. Runs in
/// [`alert_upload_pass`] on the alert uploader task, never inside
/// [`tick`]. Returns how many clips it uploaded.
async fn drain_alert_clips(
    cfg: &ColdReplicatorConfig,
    store: &Arc<Store>,
    backend: &dyn nexus_storage::ColdBackend,
    backend_handle: &str,
    floor: Option<chrono::DateTime<Utc>>,
) -> usize {
    let now = Utc::now();
    let retry_cutoff = now
        - chrono::Duration::from_std(ALERT_COLD_RETRY)
            .unwrap_or_else(|_| chrono::Duration::seconds(60));
    let pending = match store
        .alert_clips_pending_cold_upload(ALERT_COLD_BATCH, floor, retry_cutoff)
        .await
    {
        Ok(rows) => rows,
        Err(e) => {
            warn!(error = %e, "cold replicator: alert_clips_pending_cold_upload failed");
            return 0;
        }
    };
    if pending.is_empty() {
        return 0;
    }
    let mut uploaded = 0usize;
    let mut failed = 0usize;
    for clip in pending {
        match upload_alert_clip_one(cfg, store, backend, backend_handle, &clip).await {
            Ok(()) => uploaded += 1,
            Err(e) => {
                failed += 1;
                if let Err(se) = store
                    .record_alert_clip_cold_failure(clip.id, Utc::now(), &e.to_string())
                    .await
                {
                    warn!(
                        alert_clip_id = clip.id,
                        error = %se,
                        "cold replicator: record_alert_clip_cold_failure failed"
                    );
                    store.record_accounting_gap(Utc::now()).await;
                }
                warn!(
                    alert_clip_id = clip.id,
                    error = %e,
                    "cold replicator: alert clip upload failed"
                );
            }
        }
    }
    if uploaded > 0 || failed > 0 {
        info!(
            backend = %backend_handle,
            uploaded,
            failed,
            "cold replicator: alert-clip batch complete"
        );
    }
    uploaded
}

/// Alert-clip cloud uploader. Runs on its own task (own `kick`, since a
/// `Notify` wakes one waiter) so an alert clip never queues behind the
/// motion replicator's batch.
pub async fn run_alert_clip_uploader(
    cfg: ColdReplicatorConfig,
    store: Arc<Store>,
    registry: Registry,
    kick: Arc<Notify>,
    shutdown: impl std::future::Future<Output = ()>,
) {
    info!("alert-clip uploader starting");
    store.track_transfers(RecordingSource::Alert);
    // The first interval tick fires immediately, so clips left ready
    // across a restart ship at boot.
    let mut interval = tokio::time::interval(ALERT_COLD_RETRY);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tokio::pin!(shutdown);

    loop {
        let kick_fut = kick.notified();
        tokio::pin!(kick_fut);

        tokio::select! {
            biased;
            _ = &mut shutdown => {
                info!("alert-clip uploader: shutdown requested");
                return;
            }
            _ = &mut kick_fut => {
                debug!("alert-clip uploader: kicked");
                alert_upload_pass(&cfg, &store, &registry).await;
            }
            _ = interval.tick() => {
                alert_upload_pass(&cfg, &store, &registry).await;
            }
        }
    }
}

/// One alert-upload wake: resolve the cold backend like [`tick`] and
/// drain ready alert clips until a drain uploads none (so a backlog
/// beyond [`ALERT_COLD_BATCH`] clears at once, and an unrecordable
/// failure cannot spin). Gated on a wired outbox because console
/// delivery is the feature's whole point: with no cloud tunnel there is
/// nowhere to deliver, and the evictor's grace window reclaims the
/// transient hot file anyway. Health trouble is the motion tick's to
/// report (`STORAGE_COLD_UNREACHABLE`); this just skips.
async fn alert_upload_pass(cfg: &ColdReplicatorConfig, store: &Arc<Store>, registry: &Registry) {
    if cfg.outbox.is_none() {
        return;
    }
    let policy = match store.read_cold_replica().await {
        Ok(p) => p,
        Err(e) => {
            warn!(error = %e, "alert-clip uploader: read_cold_replica failed");
            return;
        }
    };
    let Some(handle) = policy.backend_handle.as_deref() else {
        return;
    };
    if handle == "local" {
        return;
    }
    let Some(backend) = registry.get(handle) else {
        debug!(
            handle,
            "alert-clip uploader: configured backend not in registry"
        );
        return;
    };
    let enrollment = match store.get_cloud_enrollment().await {
        Ok(e) => e,
        Err(e) => {
            warn!(error = %e, "alert-clip uploader: get_cloud_enrollment failed");
            None
        }
    };
    let floor = upload_floor(enrollment.as_ref());
    // Check for work first: this is a local read, while the health probe
    // below is a network round trip on Azure, every 60 s even when idle.
    if matches!(
        store.alert_clips_pending_cold_upload(1, floor, Utc::now()).await,
        Ok(rows) if rows.is_empty()
    ) {
        return;
    }
    if !matches!(backend.health().await, HealthStatus::Ok) {
        return;
    }
    let backend_handle = backend.handle().to_string();
    while drain_alert_clips(cfg, store, &*backend, &backend_handle, floor).await > 0 {}
}

/// Per-alert-clip upload path. Mirrors [`upload_one`] but targets the
/// `alert_clips` table and stamps `is_alert_clip = true` on the wire.
///
/// The cold-path basename is `alert-<id>` — a DISTINCT namespace from
/// motion clips (which use the bare integer clip id) so the two can
/// never collide in the cloud `(core_id, edge_clip_id)` unique index.
/// The cloud recomputes the playback SAS path from `edge_clip_id`, so
/// the PUT basename MUST equal the wire `edge_clip_id`.
async fn upload_alert_clip_one(
    cfg: &ColdReplicatorConfig,
    store: &Arc<Store>,
    backend: &dyn nexus_storage::ColdBackend,
    backend_handle: &str,
    clip: &AlertClipRow,
) -> Result<(), UploadError> {
    // SPEC-090 — in flight until this returns, after the completion commits.
    let _transfer = store.begin_transfer(RecordingSource::Alert, clip.id);
    let sha256 = clip.sha256.as_deref().ok_or(UploadError::MissingSha256)?;
    let hot_path_rel = clip.path.as_str();
    let edge_clip_id = format!("alert-{}", clip.id);

    // Preserve the hot path's parent dir (human-navigable on gdrive /
    // onedrive backends); for Azure only the basename becomes the blob
    // name. Basename MUST equal `edge_clip_id`.
    let cold_path = match std::path::Path::new(hot_path_rel).parent() {
        Some(parent) if !parent.as_os_str().is_empty() => {
            format!("{}/{edge_clip_id}.mp4", parent.display())
        }
        _ => format!("{edge_clip_id}.mp4"),
    };

    // Idempotent fast-path: backend already has a complete copy. Only
    // taken when nothing will be announced — the announce needs the
    // blob URL, which only a put receipt carries, and `put` is
    // idempotent (#759: skipping it left a blob with no cloud row).
    let announces = cfg.outbox.is_some() && backend.yields_cloud_url();
    let (cold_url, payload_bytes) = match backend.exists(&cold_path, sha256).await {
        Ok(true) if !announces => {
            debug!(
                alert_clip_id = clip.id,
                cold_path, "cold replicator: backend already has alert clip; stamping pointer only"
            );
            (None, existing_copy_bytes(cfg, hot_path_rel).await)
        }
        Ok(_) => {
            let abs = cfg.clips_dir.join(hot_path_rel);
            let bytes = tokio::fs::read(&abs)
                .await
                .map_err(|e| UploadError::HotRead {
                    path: abs.display().to_string(),
                    source: e,
                })?;
            // No throttle: alert clips bypass it like the urgent lane
            // (small evidence), and sharing the bucket would clamp a big
            // motion upload's accumulated credit and stall it.
            record_attempt(store, RecordingSource::Alert, clip.id, bytes.len()).await;
            let receipt = backend
                .put(&cold_path, &bytes, sha256)
                .await
                .map_err(UploadError::Backend)?;
            (receipt.cold_url, i64::try_from(bytes.len()).ok())
        }
        Err(e) => return Err(UploadError::Backend(e)),
    };

    // #759 — stamp the blob URL + envelope id BEFORE marking the clip
    // cold, so every cold clip with a URL is in the re-announce set
    // until the cloud acks it. LAN/USB backends return no URL and are
    // never announced.
    let announce = match cold_url {
        Some(url) => {
            let env = alert_clip_envelope(clip, url.clone());
            match store
                .stamp_alert_clip_announce(clip.id, &url, &env.meta.id)
                .await
            {
                Ok(()) => Some(env),
                // SPEC-090 — camera deleted mid-PUT: no row to announce, but
                // the mark below still counts the delivery against the loss.
                Err(nexus_store::StoreError::NotFound(_)) => None,
                Err(e) => return Err(UploadError::Store(e)),
            }
        }
        None => None,
    };

    store
        .mark_alert_clip_cold_uploaded(
            clip.id,
            &AlertClipColdMark {
                cold_handle: backend_handle.to_string(),
                cold_path,
                cold_uploaded_at: Utc::now(),
            },
            payload_bytes,
        )
        .await
        .map_err(UploadError::Store)?;

    if let (Some(outbox), Some(env)) = (cfg.outbox.as_deref(), announce) {
        // #759 — only a successful send counts the attempt and starts
        // the backoff; a failed send leaves the clip due immediately
        // so `reannounce` retries it on the very next backstop pass.
        if send_announce(outbox, env, &edge_clip_id).await.is_ok() {
            if let Err(e) = store
                .record_alert_clip_announce_sent(clip.id, announce_next_at(Utc::now(), 0))
                .await
            {
                warn!(alert_clip_id = clip.id, error = %e, "cold replicator: record_alert_clip_announce_sent failed");
            }
        }
    }

    Ok(())
}

/// Per-clip upload path. Idempotent: relies on
/// [`nexus_storage::ColdBackend::exists`] (which does a sha256
/// spot-check) to skip clips that are already on the cold side
/// from a previous interrupted run.
async fn upload_one(
    cfg: &ColdReplicatorConfig,
    store: &Arc<Store>,
    backend: &dyn nexus_storage::ColdBackend,
    throttle: &TokenBucket,
    backend_handle: &str,
    clip: &ClipRow,
    attached_history: Option<bool>,
) -> Result<(), UploadError> {
    // Acquiring after deletion is harmless: re-read before touching the source.
    // Cancellation and failed attempts drop ownership along with the transfer guard.
    let _ownership = store.clip_operation_lock(clip.id).read_owned().await;
    let Some(current) = store.get_clip(clip.id).await.map_err(UploadError::Store)? else {
        return Ok(());
    };
    if current.hot_path != clip.hot_path || current.hot_handle != clip.hot_handle {
        return Ok(());
    }
    // SPEC-090 — in flight until this returns, after the completion commits.
    let _transfer = store.begin_transfer(RecordingSource::Ordinary, clip.id);
    let hot_path_rel = clip
        .hot_path
        .as_deref()
        .ok_or(UploadError::MissingHotPath)?;
    let sha256 = clip.sha256.as_deref().ok_or(UploadError::MissingSha256)?;

    // Cold path basename MUST equal `clip.id.to_string()` — the
    // value we send as `edge_clip_id` in the `clip_replicated`
    // envelope below. The cloud's api-gateway recomputes the
    // playback SAS path as `org-.../core-.../{edge_clip_id}.mp4`
    // and reads back what we wrote, so any drift between the PUT
    // basename and the wire `edge_clip_id` yields silent 404s on
    // every playback attempt. We preserve the hot path's parent
    // directory (typically `cam<camera_id>`) so non-Azure backends
    // (gdrive / onedrive, where the operator may navigate the
    // drive by hand) keep human-navigable organisation. For the
    // Azure backend the prefix is ignored — only the basename
    // becomes the blob name.
    let cold_path = match std::path::Path::new(hot_path_rel).parent() {
        Some(parent) if !parent.as_os_str().is_empty() => {
            format!("{}/{}.mp4", parent.display(), clip.id)
        }
        _ => format!("{}.mp4", clip.id),
    };

    // Idempotent fast-path: if the backend already has a complete
    // copy (sha256 spot-check passes), skip the read+upload and
    // just stamp the row. Only taken when nothing will be announced
    // — the announce needs the blob URL, which only a put receipt
    // carries, and `put` is idempotent (#759: skipping it left a
    // blob with no cloud row).
    let announces = cfg.outbox.is_some() && backend.yields_cloud_url();
    match backend.exists(&cold_path, sha256).await {
        Ok(true) if !announces => {
            debug!(
                clip_id = clip.id,
                cold_path, "cold replicator: backend already has clip; stamping pointer only"
            );
            store
                .mark_cold_uploaded(
                    clip.id,
                    &ClipColdMark {
                        cold_handle: backend_handle.to_string(),
                        cold_path,
                        cold_uploaded_at: Utc::now(),
                    },
                    existing_copy_bytes(cfg, hot_path_rel).await,
                )
                .await
                .map_err(UploadError::Store)?;
            return Ok(());
        }
        Ok(_) => {} // proceed with upload
        Err(e) => return Err(UploadError::Backend(e)),
    }

    // Read the source bytes off the hot tier.
    let abs = cfg.clips_dir.join(hot_path_rel);
    let bytes = tokio::fs::read(&abs)
        .await
        .map_err(|e| UploadError::HotRead {
            path: abs.display().to_string(),
            source: e,
        })?;

    // Throttle BEFORE the put so the bandwidth budget actually
    // governs the bytes-on-the-wire moment. Phase 8.3: urgent clips
    // (a candidate verification alert fired on this camera) bypass
    // the bucket entirely so the verifier's evidence isn't delayed
    // behind a slow backfill on a metered uplink.
    if clip.priority < URGENT_CLIP_PRIORITY {
        throttle.acquire(bytes.len() as u64).await;
    } else {
        debug!(
            clip_id = clip.id,
            priority = clip.priority,
            "cold replicator: urgent clip bypasses bandwidth throttle"
        );
    }

    record_attempt(store, RecordingSource::Ordinary, clip.id, bytes.len()).await;
    let receipt = backend
        .put(&cold_path, &bytes, sha256)
        .await
        .map_err(UploadError::Backend)?;

    let receipt_bytes = receipt.bytes_written;

    // #759 — stamp the blob URL + envelope id BEFORE marking the clip
    // cold, so every cold clip with a URL is in the re-announce set
    // until the cloud acks it. LAN/USB backends return no URL and are
    // never announced.
    let announce = match receipt.cold_url {
        Some(url) => {
            let env = motion_clip_envelope(clip, url.clone(), attached_history);
            match store.stamp_clip_announce(clip.id, &url, &env.meta.id).await {
                Ok(()) => Some(env),
                // SPEC-090 — evicted mid-PUT: no row to announce, but the
                // mark below still counts the delivery against the loss.
                Err(nexus_store::StoreError::NotFound(_)) => None,
                Err(e) => return Err(UploadError::Store(e)),
            }
        }
        None => None,
    };

    store
        .mark_cold_uploaded(
            clip.id,
            &ClipColdMark {
                cold_handle: backend_handle.to_string(),
                cold_path: receipt.cold_path,
                cold_uploaded_at: receipt.uploaded_at,
            },
            i64::try_from(bytes.len()).ok(),
        )
        .await
        .map_err(UploadError::Store)?;

    // Phase 2 · Step 2.8 — emit `clip_replicated` to cloud after
    // the local commit. A failed or un-acked send is re-sent by
    // `reannounce` on the polling backstop. #759 — only a successful
    // send counts the attempt and starts the backoff; a failed send
    // leaves the clip due immediately for the next backstop pass.
    if let (Some(outbox), Some(env)) = (cfg.outbox.as_deref(), announce) {
        if send_announce(outbox, env, &clip.id.to_string())
            .await
            .is_ok()
        {
            if let Err(e) = store
                .record_clip_announce_sent(clip.id, announce_next_at(Utc::now(), 0))
                .await
            {
                warn!(clip_id = clip.id, error = %e, "cold replicator: record_clip_announce_sent failed");
            }
        }
    }

    debug!(
        clip_id = clip.id,
        bytes_written = receipt_bytes,
        "cold replicator: clip uploaded"
    );
    Ok(())
}

/// SPEC-090 — the payload size of a copy the backend already holds (an
/// earlier PUT whose completion was never recorded): the hot file it was
/// written from, which `exists` matched by hash. `None` counts the stored
/// size instead, or an unknown-size delivery when that is unknown too.
async fn existing_copy_bytes(cfg: &ColdReplicatorConfig, hot_path_rel: &str) -> Option<i64> {
    let abs = cfg.clips_dir.join(hot_path_rel);
    match tokio::fs::metadata(&abs).await {
        Ok(m) => i64::try_from(m.len()).ok(),
        Err(e) => {
            warn!(path = %abs.display(), error = %e, "cold replicator: existing copy's size unknown; counting the stored size");
            None
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum UploadError {
    #[error("clip has no hot_path (already soft-evicted?)")]
    MissingHotPath,
    #[error("clip has no sha256 (recorder hash failed)")]
    MissingSha256,
    #[error("read hot file {path}: {source}")]
    HotRead {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("backend: {0}")]
    Backend(#[from] BackendError),
    #[error("store: {0}")]
    Store(nexus_store::StoreError),
}

// ===================================================================
// Tests — M2.2 Phase 1
// ===================================================================
//
// These exercise `run_cold_replicator` end-to-end against an
// in-process mock backend. They cover:
//
// * Event-driven pickup (CLIP_CLOSED triggers an immediate tick
//   well before the 5-min polling backstop)
// * Cold-disabled fast skip (backend_handle is NULL → no put())
// * Unreachable backend emits STORAGE_COLD_UNREACHABLE EXACTLY
//   ONCE per outage, not once per tick
// * upload_one is idempotent on already-uploaded clips (skips
//   read+upload, just stamps the row)
//
// Together with the soft/hard eviction tests in
// storage_safety.rs::tests these fulfil §Tests of plan-m22.md.

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn boot_warn_decisions() {
        assert!(expected_unbuildable_at_boot("local", "local"));
        assert!(expected_unbuildable_at_boot(CLOUD_HANDLE, CLOUD_KIND));
        assert!(!expected_unbuildable_at_boot("nas", "lan"));
        assert!(!expected_unbuildable_at_boot("nas", "azure_blob"));
        assert!(missing_backend_is_expected(CLOUD_HANDLE));
        assert!(!missing_backend_is_expected("nas"));
    }
    use async_trait::async_trait;
    use chrono::Duration as ChronoDuration;
    use nexus_bus::BroadcastBus;
    use nexus_config::{CameraConfig, StoreConfig};
    use nexus_storage::{ColdBackend, PutReceipt, VolumeInfo};
    use nexus_store::{ClipClose, NewClip};
    use parking_lot::Mutex;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};
    use url::Url;

    /// In-process mock cold backend. Health is configurable; every
    /// `put` records the args and returns a successful receipt.
    struct MockBackend {
        handle: String,
        health: Mutex<HealthStatus>,
        puts: AtomicU32,
        existing: Mutex<std::collections::HashSet<String>>,
        fail: Mutex<bool>,
        /// When true, `put` returns a URL-form receipt like the Azure
        /// backend does, so the clip gets announced.
        with_url: Mutex<bool>,
        /// Every `put` path, in call order.
        put_paths: Mutex<Vec<String>>,
        /// One-shot future awaited inside the first `put`, after its path
        /// is recorded — lets a test change state mid-upload.
        first_put_hook:
            Mutex<Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>>,
    }
    impl MockBackend {
        fn new(handle: &str, health: HealthStatus) -> Arc<Self> {
            Arc::new(Self {
                handle: handle.into(),
                health: Mutex::new(health),
                puts: AtomicU32::new(0),
                existing: Mutex::new(Default::default()),
                fail: Mutex::new(false),
                with_url: Mutex::new(false),
                put_paths: Mutex::new(Vec::new()),
                first_put_hook: Mutex::new(None),
            })
        }
        fn put_count(&self) -> u32 {
            self.puts.load(Ordering::SeqCst)
        }
        /// Inject a transient `put` failure so the replicator's
        /// per-clip backoff path can be exercised.
        fn set_fail(&self, v: bool) {
            *self.fail.lock() = v;
        }
    }
    #[async_trait]
    impl ColdBackend for MockBackend {
        fn handle(&self) -> &str {
            &self.handle
        }
        fn kind(&self) -> &str {
            "mock"
        }
        /// #759 — mirrors Azure's override when configured with a URL,
        /// so the announce fast-path tests exercise the real trait
        /// method rather than a `kind()` string match.
        fn yields_cloud_url(&self) -> bool {
            *self.with_url.lock()
        }
        async fn put(
            &self,
            path: &str,
            bytes: &[u8],
            _expected_sha256: &str,
        ) -> Result<PutReceipt, BackendError> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            self.put_paths.lock().push(path.to_string());
            let hook = self.first_put_hook.lock().take();
            if let Some(hook) = hook {
                hook.await;
            }
            if *self.fail.lock() {
                return Err(BackendError::Other("injected put failure".into()));
            }
            self.existing.lock().insert(path.to_string());
            Ok(PutReceipt {
                cold_path: path.to_string(),
                uploaded_at: Utc::now(),
                bytes_written: bytes.len() as u64,
                cold_url: self
                    .with_url
                    .lock()
                    .then(|| format!("https://blob.test/{path}")),
            })
        }
        async fn get_range(
            &self,
            _path: &str,
            _start: u64,
            _end_inclusive: u64,
        ) -> Result<Vec<u8>, BackendError> {
            Ok(vec![])
        }
        async fn delete(&self, _path: &str) -> Result<bool, BackendError> {
            Ok(true)
        }
        async fn exists(&self, path: &str, _expected_sha256: &str) -> Result<bool, BackendError> {
            Ok(self.existing.lock().contains(path))
        }
        async fn volume_info(&self) -> Result<VolumeInfo, BackendError> {
            Ok(VolumeInfo {
                free_bytes: Some(1 << 30),
                total_bytes: Some(1 << 31),
                used_bytes: Some(1 << 30),
            })
        }
        async fn health(&self) -> HealthStatus {
            self.health.lock().clone()
        }
    }

    /// Build a Store with a single camera + one closed clip ready
    /// to upload (sha256 set, ended_at non-NULL). Returns the store,
    /// the clip-id of the seeded clip, the hot clips_dir, and the
    /// owning TempDir to keep on the stack.
    async fn seed_one_pending_clip() -> (Arc<Store>, i64, PathBuf, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}?mode=rwc", db_path.display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        let clips_dir = dir.path().join("clips");
        tokio::fs::create_dir_all(clips_dir.join("1"))
            .await
            .unwrap();

        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "cam1".into(),
                ingest: nexus_config::CameraIngest {
                    url: Url::parse("rtsp://127.0.0.1/stream1").unwrap(),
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
                behavior: nexus_config::CameraBehavior {
                    parking_lot_mode: false,
                    anchor_ttl_secs: None,
                    ..Default::default()
                },
                onvif: Default::default(),
                talk_down: Default::default(),
                zones: vec![],
            })
            .await
            .unwrap();
        store
            .upsert_storage_backend("mock", "lan", "{\"root\":\"/tmp/mock\"}")
            .await
            .unwrap();

        let now = Utc::now();
        let rel = "1/clip_0001.mp4".to_string();
        let clip_id = store
            .open_clip(&NewClip {
                camera_id: 1,
                started_at: now - ChronoDuration::seconds(60),
                hot_path: rel.clone(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join(&rel), b"clip-bytes")
            .await
            .unwrap();
        store
            .close_clip(
                clip_id,
                &ClipClose {
                    ended_at: now,
                    duration_ms: 1000,
                    size_bytes: 10,
                    hot_path: Some(rel),
                    sha256: Some(format!("{:064x}", clip_id)),
                },
            )
            .await
            .unwrap();

        (store, clip_id, clips_dir, dir)
    }

    /// CLIP_CLOSED on the bus drives a tick well before the 5-min
    /// backstop fires; the seeded clip's row gets a cold pointer
    /// stamped. Also covers the boot kick (it would have ticked
    /// even without the event) — that's exercised by the next test.
    #[tokio::test]
    async fn replicator_uploads_pending_clip_on_event() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Wait until the row's cold pointer is populated, polling
        // every 25ms with a 2s budget — generous for a single
        // mock-backend put + DB write.
        let mut got_cold = false;
        for _ in 0..80 {
            let row = store.clips_pending_cold_upload(8, None).await.unwrap();
            if !row.iter().any(|c| c.id == clip_id) {
                got_cold = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        assert!(
            got_cold,
            "replicator should have stamped cold pointer within 2s"
        );
        assert_eq!(backend.put_count(), 1, "exactly one put expected");
    }

    /// A clip whose `size_bytes` exceeds `max_cold_upload_bytes` is
    /// quarantined on the next tick WITHOUT any upload attempt. This
    /// is the head-of-line-blocking fix: one corrupt byte-exploding
    /// clip can never wedge the backfill queue behind it.
    #[tokio::test]
    async fn replicator_quarantines_oversized_clip_without_put() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        // The seeded clip is 10 bytes; a 5-byte ceiling makes it
        // oversized → pre-emptive quarantine.
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 5,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Poll until the clip leaves the pending set (quarantined).
        let mut quarantined = false;
        for _ in 0..80 {
            let row = store.clips_pending_cold_upload(8, None).await.unwrap();
            if !row.iter().any(|c| c.id == clip_id) {
                quarantined = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        assert!(
            quarantined,
            "oversized clip should have been quarantined within 2s"
        );
        assert_eq!(
            backend.put_count(),
            0,
            "oversized clip must never trigger an upload"
        );
        let row = store.get_clip(clip_id).await.unwrap().unwrap();
        assert!(row.cold_quarantined, "row must be flagged quarantined");
        assert_eq!(
            row.cold_attempts, 0,
            "a pre-emptive size skip consumes no attempt"
        );
    }

    /// When `put` fails, the replicator records the failure and
    /// schedules an exponential backoff (first delay = 60 s), so the
    /// clip is gated out of the pending set for the backoff window
    /// instead of being retried on every tick. One attempt is made,
    /// the clip is NOT quarantined, and `put_count`
    /// stays at 1 across the remaining ticks in the test window.
    #[tokio::test]
    async fn replicator_backs_off_failing_clip() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        backend.set_fail(true);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Poll until the failure is recorded (cold_attempts == 1).
        let mut backed_off = false;
        for _ in 0..80 {
            let row = store.get_clip(clip_id).await.unwrap().unwrap();
            if row.cold_attempts >= 1 {
                backed_off = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Let a couple more ticks pass; the backoff must keep the
        // clip out of the working set (no further put attempts).
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        assert!(backed_off, "replicator should record a failure within 2s");
        let row = store.get_clip(clip_id).await.unwrap().unwrap();
        assert_eq!(row.cold_attempts, 1, "exactly one attempt before backoff");
        assert!(!row.cold_quarantined, "a failed upload never quarantines");
        assert!(
            row.cold_next_attempt_at.is_some_and(|t| t > Utc::now()),
            "a future retry must be scheduled"
        );
        assert_eq!(
            backend.put_count(),
            1,
            "the backoff window must suppress further put attempts"
        );
    }

    /// `cold_backoff_schedule` always returns a future retry and caps at
    /// the last [`COLD_BACKOFF`] step; there is no attempt ceiling.
    #[test]
    fn cold_backoff_schedule_caps_and_never_gives_up() {
        let now = Utc::now();
        let cap = now + chrono::Duration::hours(6);
        for attempts in [1, 7, 8, 9, 1000] {
            let next = cold_backoff_schedule(attempts, now);
            assert!(
                next > now,
                "attempt {attempts} must schedule a future retry"
            );
            assert!(next <= cap, "attempt {attempts} stays within the 6 h cap");
        }
        assert_eq!(cold_backoff_schedule(1000, now), cap);
    }

    /// When the cold replica is disabled (handle is NULL), the
    /// replicator MUST NOT call `put` even though there are
    /// pending clips. This is the "exactly one cold backend at a
    /// time, NULL means disabled" invariant.
    #[tokio::test]
    async fn replicator_skips_when_cold_disabled() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        // Leave write_cold_replica untouched → backend_handle is NULL.

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Give the boot kick ample time to fire and discover the
        // disabled config.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        assert_eq!(backend.put_count(), 0, "no put when cold disabled");
        // Row still pending.
        let pending = store.clips_pending_cold_upload(8, None).await.unwrap();
        assert!(
            pending.iter().any(|c| c.id == clip_id),
            "pending clip stays pending when cold is disabled"
        );
    }

    /// An Unreachable backend MUST emit STORAGE_COLD_UNREACHABLE
    /// exactly once per outage, NOT once per tick. We force
    /// multiple kicks by publishing CLIP_CLOSED several times in
    /// quick succession and assert at most one event lands on the
    /// subscriber within the outage window.
    #[tokio::test]
    async fn replicator_unreachable_emits_event_once_per_outage() {
        let (store, _clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new(
            "mock",
            HealthStatus::Unreachable {
                reason: "test-down".into(),
            },
        );
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        // Subscribe BEFORE spawning the replicator so the boot
        // kick's emission isn't missed.
        let mut sub = bus
            .subscribe::<serde_json::Value>(topic::STORAGE_COLD_UNREACHABLE)
            .await
            .unwrap();

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Push 3 CLIP_CLOSED events to force 3 tick attempts.
        for _ in 0..3 {
            bus.publish(topic::CLIP_CLOSED, &serde_json::json!({"clip_id": 1}))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(75)).await;
        }
        // Brief drain window before shutdown.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        // Drain the subscriber and count STORAGE_COLD_UNREACHABLE.
        let mut count = 0;
        while let Ok(Some(Ok(_v))) = tokio::time::timeout(
            Duration::from_millis(50),
            tokio_stream::StreamExt::next(&mut sub),
        )
        .await
        {
            count += 1;
        }
        assert_eq!(
            count, 1,
            "exactly one STORAGE_COLD_UNREACHABLE per outage, not one per tick"
        );
        assert_eq!(
            backend.put_count(),
            0,
            "unreachable backend never receives puts"
        );
    }

    /// The fast-path branch of `upload_one` — when
    /// `backend.exists()` returns true the replicator MUST skip the
    /// read+upload and only stamp the row. Drives this through
    /// `run_cold_replicator` (event-driven) by pre-seeding the
    /// mock's existing-set with the hot path.
    #[tokio::test]
    async fn replicator_idempotent_skips_already_uploaded() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        // Pre-mark the clip as already-on-cold so exists() returns true.
        // Cold path is `<parent_of_hot>/<clip.id>.mp4` — see
        // `upload_one` comment for why the basename is the row id.
        backend.existing.lock().insert(format!("1/{}.mp4", clip_id));

        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Wait for cold-stamp.
        let mut got_cold = false;
        for _ in 0..80 {
            let row = store.clips_pending_cold_upload(8, None).await.unwrap();
            if !row.iter().any(|c| c.id == clip_id) {
                got_cold = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        assert!(got_cold, "row should be stamped via fast-path");
        assert_eq!(
            backend.put_count(),
            0,
            "fast-path must NOT call put when exists() returns true"
        );
    }

    /// Records every envelope sent through the outbox.
    #[derive(Default)]
    struct CapturingTunnel {
        sent: Mutex<Vec<Envelope>>,
    }
    #[async_trait]
    impl nexus_cloud_client::tunnel::TunnelHandle for CapturingTunnel {
        async fn send(&self, envelope: Envelope) -> Result<(), TunnelError> {
            self.sent.lock().push(envelope);
            Ok(())
        }
    }

    fn announce_cfg(clips_dir: PathBuf, outbox: Arc<TunnelOutbox>) -> ColdReplicatorConfig {
        ColdReplicatorConfig {
            clips_dir,
            kick: None,
            outbox: Some(outbox),
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        }
    }

    const CORE_A: &str = "11111111-2222-3333-4444-555555555555";
    const CORE_B: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

    /// Enroll the store as `core_id` at `enrolled_at`, with
    /// `attach_replay_after` as the `--keep-history` cutoff (`None` is
    /// the default no-history policy).
    async fn enroll(
        store: &Store,
        core_id: &str,
        enrolled_at: chrono::DateTime<Utc>,
        attach_replay_after: Option<chrono::DateTime<Utc>>,
    ) {
        store
            .set_cloud_enrollment(&nexus_store::cloud::CloudEnrollment {
                core_id: core_id.into(),
                gateway_url: "wss://gateway.test/v1/tunnel".into(),
                cert_pem: "x".into(),
                private_key_pem: "x".into(),
                ca_chain_pem: "x".into(),
                entitlement_jwt: "x".into(),
                signing_key_pem: None,
                signing_kid: None,
                enrolled_at, // overwritten by DB default; reset below
                attach_replay_after,
                server_cert_pem: None,
                server_private_key_pem: None,
                ssh_ca_public_key: None,
            })
            .await
            .unwrap();
        sqlx::query("UPDATE cloud_enrollment SET enrolled_at = ?")
            .bind(enrolled_at.to_rfc3339())
            .execute(store.pool())
            .await
            .unwrap();
    }

    /// PR #366 review — a lost announce is only re-sent if the enrollment
    /// now in force would upload the clip: never to a different core
    /// (its blob URL is in the old core's namespace), whether the
    /// enrollment was cleared first or overwritten in place, and to the
    /// same core only inside the new enrollment's history policy.
    #[tokio::test]
    async fn reannounce_does_not_cross_an_enrollment_boundary() {
        let hour_ago = || Some(Utc::now() - ChronoDuration::hours(1));
        // (re-enrolled core, clear first, --keep-history cutoff, re-sent)
        let cases = [
            (CORE_B, true, None, false),
            (CORE_B, false, None, false),
            (CORE_B, false, hour_ago(), false),
            (CORE_A, true, None, false),
            (CORE_A, true, hour_ago(), true),
        ];
        for (core, clear_first, keep_history, resent) in cases {
            let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
            enroll(&store, CORE_A, Utc::now() - ChronoDuration::hours(1), None).await;
            let backend = MockBackend::new("mock", HealthStatus::Ok);
            *backend.with_url.lock() = true;
            // The old tunnel is down, so the upload's announce is pending.
            let outbox = Arc::new(TunnelOutbox::new());
            let cfg = announce_cfg(clips_dir, outbox.clone());
            let clip = store.get_clip(clip_id).await.unwrap().unwrap();
            upload_one(
                &cfg,
                &store,
                &*backend,
                &TokenBucket::new(0),
                "mock",
                &clip,
                None,
            )
            .await
            .unwrap();

            if clear_first {
                store.clear_cloud_enrollment().await.unwrap();
            }
            enroll(&store, core, Utc::now(), keep_history).await;
            let new_tunnel = Arc::new(CapturingTunnel::default());
            outbox.set_handle(Some(new_tunnel.clone()));
            reannounce(&cfg, &store, Utc::now()).await;
            let sent = new_tunnel.sent.lock();
            let case =
                format!("core={core} clear_first={clear_first} keep_history={keep_history:?}");
            if !resent {
                assert!(
                    sent.is_empty(),
                    "{case}: re-sent across the boundary: {sent:?}"
                );
                continue;
            }
            assert_eq!(sent.len(), 1, "{case}: not re-sent");
            let nexus_cloud_protocol::v1::EnvelopeBody::ClipReplicated(p) = &sent[0].body else {
                panic!("expected clip_replicated, got {:?}", sent[0].body);
            };
            assert_eq!(p.attached_history, Some(true), "{case}: imported history");
        }
    }

    /// #759 — a blob that is already on the backend (crash between
    /// upload and mark) used to be stamped cold with no announce, so
    /// the cloud never got a row. With an outbox wired the clip is
    /// re-put to obtain the blob URL and announced; once the cloud
    /// acks, the re-announce pass leaves it alone.
    #[tokio::test]
    async fn already_uploaded_clip_is_still_announced() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        *backend.with_url.lock() = true;
        backend.existing.lock().insert(format!("1/{clip_id}.mp4"));
        let tunnel = Arc::new(CapturingTunnel::default());
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.set_handle(Some(tunnel.clone()));
        enroll(&store, CORE_A, Utc::now() - ChronoDuration::hours(1), None).await;
        let cfg = announce_cfg(clips_dir, outbox);

        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        upload_one(
            &cfg,
            &store,
            &*backend,
            &TokenBucket::new(0),
            "mock",
            &clip,
            None,
        )
        .await
        .unwrap();

        assert_eq!(backend.put_count(), 1, "re-put to obtain the blob URL");
        let sent = std::mem::take(&mut *tunnel.sent.lock());
        assert_eq!(sent.len(), 1, "clip_replicated must be sent");
        let nexus_cloud_protocol::v1::EnvelopeBody::ClipReplicated(p) = &sent[0].body else {
            panic!("expected clip_replicated, got {:?}", sent[0].body);
        };
        assert_eq!(p.edge_clip_id, clip_id.to_string());
        assert_eq!(p.blob_url, format!("https://blob.test/1/{clip_id}.mp4"));

        // The row carries the sent envelope's id, so the ack lands on it.
        assert_eq!(
            store
                .record_clip_announce_ack(&sent[0].meta.id, Utc::now(), None)
                .await
                .unwrap(),
            1
        );
        reannounce(&cfg, &store, Utc::now() + ChronoDuration::hours(1)).await;
        assert!(
            tunnel.sent.lock().is_empty(),
            "an acked clip is not re-sent"
        );
    }

    /// #759 — a `clip_replicated` lost to a down tunnel (or never acked)
    /// is re-sent by every backstop pass until the cloud acks the
    /// latest send; a `permanent_failure` ack also ends the retries.
    /// Also covers the re-review fix: a send that never left the box
    /// must not burn an attempt or start a backoff — only a send that
    /// actually reached the tunnel does.
    #[tokio::test]
    async fn unacked_clip_is_reannounced_until_acked() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        *backend.with_url.lock() = true;
        // Boot-before-tunnel: no handle installed, so the upload's
        // announce attempt fails.
        let outbox = Arc::new(TunnelOutbox::new());
        enroll(&store, CORE_A, Utc::now() - ChronoDuration::hours(1), None).await;
        let cfg = announce_cfg(clips_dir, outbox.clone());
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        upload_one(
            &cfg,
            &store,
            &*backend,
            &TokenBucket::new(0),
            "mock",
            &clip,
            None,
        )
        .await
        .unwrap();
        assert!(store
            .get_clip(clip_id)
            .await
            .unwrap()
            .unwrap()
            .cold_uploaded_at
            .is_some());

        // The failed send above must not have counted as an attempt or
        // pushed a backoff: the clip is due right now, not held back
        // `ANNOUNCE_BACKOFF_BASE`.
        let pending = store
            .clips_pending_cloud_announce(10, Utc::now(), None)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1, "a failed send leaves the clip due now");
        assert_eq!(pending[0].2, 0, "a failed send must not burn an attempt");

        let tunnel = Arc::new(CapturingTunnel::default());
        outbox.set_handle(Some(tunnel.clone()));
        let at = |h: i64| Utc::now() + ChronoDuration::hours(h);

        // Tunnel is up now: the very next backstop pass sends it — no
        // backoff was earned by the earlier failure.
        reannounce(&cfg, &store, Utc::now()).await;
        assert_eq!(tunnel.sent.lock().len(), 1);

        // That send succeeded, so a real backoff now applies: an
        // immediate second pass skips it.
        reannounce(&cfg, &store, Utc::now()).await;
        assert_eq!(
            tunnel.sent.lock().len(),
            1,
            "inside the backoff window, not re-sent"
        );

        reannounce(&cfg, &store, at(1)).await;
        // The send pushed the next attempt out: an immediate pass skips it.
        reannounce(&cfg, &store, at(1)).await;
        reannounce(&cfg, &store, at(2)).await;
        let sent: Vec<String> = tunnel
            .sent
            .lock()
            .iter()
            .map(|e| e.meta.id.clone())
            .collect();
        assert_eq!(sent.len(), 3, "no ack → re-sent once each backoff elapses");

        // An ack for a superseded send does not stop the loop.
        store
            .record_clip_announce_ack(&sent[0], Utc::now(), None)
            .await
            .unwrap();
        reannounce(&cfg, &store, at(4)).await;
        let latest = tunnel.sent.lock().last().unwrap().meta.id.clone();
        assert_eq!(tunnel.sent.lock().len(), 4);

        store
            .record_clip_announce_ack(&latest, Utc::now(), Some("unknown camera"))
            .await
            .unwrap();
        reannounce(&cfg, &store, at(48)).await;
        assert_eq!(
            tunnel.sent.lock().len(),
            4,
            "a permanently rejected clip is not re-sent"
        );
    }

    /// #759 — more never-acked clips than one batch holds (a camera
    /// missing from the cloud roster) must not starve a newer clip
    /// whose announce was lost: every send pushes a clip's next
    /// attempt out, so the newer clip is re-sent within two passes.
    #[tokio::test]
    async fn stuck_clips_do_not_starve_a_newer_reannounce() {
        let (store, first, clips_dir, _dir) = seed_one_pending_clip().await;
        let tunnel = Arc::new(CapturingTunnel::default());
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.set_handle(Some(tunnel.clone()));
        enroll(&store, CORE_A, Utc::now() - ChronoDuration::days(2), None).await;
        let cfg = announce_cfg(clips_dir, outbox);
        let t0 = Utc::now() - ChronoDuration::days(1);

        // A cold, announced, un-acked clip whose next attempt is due at `due`.
        let announced = |id: i64, due: chrono::DateTime<Utc>| {
            let store = store.clone();
            async move {
                if id != first {
                    store
                        .close_clip(
                            id,
                            &ClipClose {
                                ended_at: t0,
                                duration_ms: 1000,
                                size_bytes: 10,
                                hot_path: None,
                                sha256: Some(format!("{id:064x}")),
                            },
                        )
                        .await
                        .unwrap();
                }
                store
                    .stamp_clip_announce(id, "https://blob.test/x.mp4", "old")
                    .await
                    .unwrap();
                store.record_clip_announce_sent(id, due).await.unwrap();
                store
                    .mark_cold_replicated(
                        id,
                        &ClipColdMark {
                            cold_handle: "mock".into(),
                            cold_path: format!("1/{id}.mp4"),
                            cold_uploaded_at: due,
                        },
                    )
                    .await
                    .unwrap();
            }
        };
        let open = || async {
            store
                .open_clip(&NewClip {
                    camera_id: 1,
                    started_at: t0,
                    hot_path: "1/x.mp4".into(),
                    codec: "h264".into(),
                    container: "mp4".into(),
                    hot_handle: "local".into(),
                    frame_width: 960,
                    frame_height: 540,
                })
                .await
                .unwrap()
        };

        announced(first, t0).await;
        for _ in 1..(ANNOUNCE_BATCH + 8) {
            let id = open().await;
            announced(id, t0).await;
        }
        let newer = open().await;
        announced(newer, t0 + ChronoDuration::hours(1)).await;

        let now = Utc::now();
        reannounce(&cfg, &store, now).await;
        reannounce(&cfg, &store, now + ChronoDuration::minutes(1)).await;
        let sent_ids: Vec<String> = tunnel
            .sent
            .lock()
            .iter()
            .map(|e| match &e.body {
                nexus_cloud_protocol::v1::EnvelopeBody::ClipReplicated(p) => p.edge_clip_id.clone(),
                other => panic!("expected clip_replicated, got {other:?}"),
            })
            .collect();
        assert!(
            sent_ids.contains(&newer.to_string()),
            "the newer clip must be re-sent despite {} stuck clips",
            ANNOUNCE_BATCH + 8
        );
        assert_eq!(
            sent_ids.len(),
            ANNOUNCE_BATCH as usize + 9,
            "every pending clip is sent exactly once across the two passes"
        );
    }

    /// #759 — a backend whose receipts never carry a blob URL (LAN/USB)
    /// has nothing to announce, so an existing blob keeps the
    /// stamp-only fast path even with the tunnel outbox wired.
    #[tokio::test]
    async fn already_uploaded_clip_on_lan_backend_is_not_reput() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        backend.existing.lock().insert(format!("1/{clip_id}.mp4"));
        let tunnel = Arc::new(CapturingTunnel::default());
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.set_handle(Some(tunnel.clone()));
        let cfg = announce_cfg(clips_dir, outbox);

        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        upload_one(
            &cfg,
            &store,
            &*backend,
            &TokenBucket::new(0),
            "mock",
            &clip,
            None,
        )
        .await
        .unwrap();

        assert_eq!(backend.put_count(), 0, "fast path must not re-put");
        assert!(store
            .get_clip(clip_id)
            .await
            .unwrap()
            .unwrap()
            .cold_uploaded_at
            .is_some());
        assert!(tunnel.sent.lock().is_empty(), "nothing to announce");
    }

    /// Phase 2 · Step 2.9 — when an enrollment row is present and
    /// `attach_replay_after` is NULL (i.e. the operator did NOT
    /// pass `--keep-history`), clips that predate the enrollment
    /// timestamp MUST stay local-only. The replicator skips them
    /// silently; no `put()`, no cold-pointer stamp.
    ///
    /// Acceptance criterion from
    /// [ARCHITECTURE.md §21.2](../../../../nexus-cloud-console/docs/cloud-console/ARCHITECTURE.md):
    /// > "without the flag, history is left local"
    #[tokio::test]
    async fn pre_enrollment_clip_stays_local_without_keep_history() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        // Enrollment timestamp AFTER the seeded clip's started_at
        // (seed_one_pending_clip sets started_at = now - 60s).
        let mut enrollment = nexus_store::cloud::CloudEnrollment {
            core_id: "11111111-2222-3333-4444-555555555555".into(),
            gateway_url: "wss://gateway.test/v1/tunnel".into(),
            cert_pem: "x".into(),
            private_key_pem: "x".into(),
            ca_chain_pem: "x".into(),
            entitlement_jwt: "x".into(),
            signing_key_pem: None,
            signing_kid: None,
            enrolled_at: Utc::now(), // overwritten by DB default
            attach_replay_after: None,
            server_cert_pem: None,
            server_private_key_pem: None,
            ssh_ca_public_key: None,
        };
        store.set_cloud_enrollment(&enrollment).await.unwrap();
        // Reload to capture the DB-default enrolled_at.
        enrollment = store.get_cloud_enrollment().await.unwrap().unwrap();
        assert!(
            enrollment.enrolled_at > Utc::now() - ChronoDuration::seconds(30),
            "enrolled_at should be ~now"
        );

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Give the replicator ample time to NOT do the thing.
        // 600ms is well above the boot-kick + one drain budget.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        // Clip is STILL pending (no cold pointer).
        let pending = store.clips_pending_cold_upload(8, None).await.unwrap();
        assert!(
            pending.iter().any(|c| c.id == clip_id),
            "pre-enrollment clip should stay local-only without --keep-history"
        );
        assert_eq!(
            backend.put_count(),
            0,
            "replicator must NOT upload pre-enrollment clips by default"
        );
    }

    /// Phase 2 · Step 2.9 — when `attach_replay_after` is set
    /// (operator passed `--keep-history`), the same pre-enrollment
    /// clip IS uploaded (so the cloud can render the "imported"
    /// badge after the cold-pointer is stamped).
    #[tokio::test]
    async fn pre_enrollment_clip_uploads_with_keep_history() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        // `attach_replay_after` 30 days back; enrolled_at = now.
        // Clip's started_at = now - 60s — sits inside the window.
        let enrollment = nexus_store::cloud::CloudEnrollment {
            core_id: "11111111-2222-3333-4444-555555555555".into(),
            gateway_url: "wss://gateway.test/v1/tunnel".into(),
            cert_pem: "x".into(),
            private_key_pem: "x".into(),
            ca_chain_pem: "x".into(),
            entitlement_jwt: "x".into(),
            signing_key_pem: None,
            signing_kid: None,
            enrolled_at: Utc::now(),
            attach_replay_after: Some(Utc::now() - ChronoDuration::days(30)),
            server_cert_pem: None,
            server_private_key_pem: None,
            ssh_ca_public_key: None,
        };
        store.set_cloud_enrollment(&enrollment).await.unwrap();

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.clone(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let store_clone = store.clone();
        let bus_clone = bus.clone();
        let task = tokio::spawn(async move {
            run_cold_replicator(cfg, store_clone, bus_clone, registry, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        let mut got_cold = false;
        for _ in 0..80 {
            let row = store.clips_pending_cold_upload(8, None).await.unwrap();
            if !row.iter().any(|c| c.id == clip_id) {
                got_cold = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        assert!(
            got_cold,
            "pre-enrollment clip should upload when --keep-history was set"
        );
        assert_eq!(backend.put_count(), 1, "exactly one put expected");
    }

    /// Insert a `building` alert clip with its file `<n>.mp4` on disk.
    async fn insert_alert_clip_file(store: &Store, clips_dir: &std::path::Path, n: usize) -> i64 {
        let rel = format!("alert/1/2026-07-17/{n}.mp4");
        tokio::fs::create_dir_all(clips_dir.join("alert/1/2026-07-17"))
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join(&rel), b"alert-bytes")
            .await
            .unwrap();
        store
            .insert_alert_clip(&nexus_store::NewAlertClip {
                camera_id: 1,
                started_at: Utc::now(),
                path: rel,
            })
            .await
            .unwrap()
    }

    /// An alert clip uploads while a motion PUT is still in flight: the
    /// alert uploader neither shares the motion tick nor waits on it.
    #[tokio::test]
    async fn alert_clip_uploads_while_a_motion_put_is_in_flight() {
        let (store, _clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let alert_id = insert_alert_clip_file(&store, &clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 11, Some(&"a".repeat(64)))
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let release = Arc::new(Notify::new());
        let hook_release = release.clone();
        *backend.first_put_hook.lock() = Some(Box::pin(async move {
            hook_release.notified().await;
        }));
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let outbox = Arc::new(TunnelOutbox::new());

        let tick_task = {
            let cfg = announce_cfg(clips_dir.clone(), outbox.clone());
            let (store, registry) = (store.clone(), registry.clone());
            tokio::spawn(async move {
                let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
                let mut healthy = true;
                tick(
                    &cfg,
                    &store,
                    &bus,
                    &registry,
                    &TokenBucket::new(0),
                    &mut healthy,
                )
                .await;
            })
        };
        // Wait until the motion put is recorded (and blocked on the hook).
        for _ in 0..200 {
            if !backend.put_paths.lock().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(backend.put_paths.lock().len(), 1, "motion put in flight");

        let cfg = announce_cfg(clips_dir, outbox);
        tokio::time::timeout(
            Duration::from_secs(5),
            alert_upload_pass(&cfg, &store, &registry),
        )
        .await
        .expect("alert pass must not wait on the in-flight motion put");

        let paths = backend.put_paths.lock().clone();
        assert_eq!(paths.len(), 2, "motion put + alert put: {paths:?}");
        assert!(
            paths[1].contains(&format!("alert-{alert_id}")),
            "alert put must land while the motion put is blocked: {paths:?}"
        );
        release.notify_one();
        tick_task.await.unwrap();
    }

    /// One pass drains a backlog larger than a single `ALERT_COLD_BATCH`.
    #[tokio::test]
    async fn alert_upload_pass_drains_past_one_batch() {
        let (store, _clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let n = ALERT_COLD_BATCH as usize + 1;
        for i in 0..n {
            let id = insert_alert_clip_file(&store, &clips_dir, i).await;
            store
                .mark_alert_clip_ready(id, 1000, 11, Some(&"a".repeat(64)))
                .await
                .unwrap();
        }
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));

        alert_upload_pass(&cfg, &store, &registry).await;

        let alert_puts = backend
            .put_paths
            .lock()
            .iter()
            .filter(|p| p.contains("alert-"))
            .count();
        assert_eq!(alert_puts, n, "every ready alert clip uploads in one pass");
    }

    /// The uploader task wakes on its kick, ships a ready clip, and stops
    /// on shutdown.
    #[tokio::test]
    async fn alert_uploader_ships_a_kicked_clip_and_stops() {
        let (store, _clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let cfg = announce_cfg(clips_dir.clone(), Arc::new(TunnelOutbox::new()));
        let kick = Arc::new(Notify::new());
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(run_alert_clip_uploader(
            cfg,
            store.clone(),
            registry,
            kick.clone(),
            async {
                let _ = stop_rx.await;
            },
        ));
        // Let the boot pass run with nothing pending, so only the kick
        // (not the 60 s backstop) can ship the clip below.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let alert_id = insert_alert_clip_file(&store, &clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 11, Some(&"a".repeat(64)))
            .await
            .unwrap();
        kick.notify_one();

        let alert = format!("alert-{alert_id}");
        let shipped = || backend.put_paths.lock().iter().any(|p| p.contains(&alert));
        for _ in 0..200 {
            if shipped() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(shipped(), "the kicked clip must upload");
        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("uploader must stop on shutdown")
            .unwrap();
    }

    /// One motion tick against `backend`, outside the task loop.
    async fn run_tick(store: &Arc<Store>, clips_dir: &std::path::Path, backend: &Arc<MockBackend>) {
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let cfg = ColdReplicatorConfig {
            clips_dir: clips_dir.to_path_buf(),
            kick: None,
            outbox: None,
            max_cold_upload_bytes: 512 * 1024 * 1024,
            motion_clips_retention_days: 30,
            stills: Default::default(),
        };
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(8));
        let mut healthy = true;
        tick(
            &cfg,
            store,
            &bus,
            &registry,
            &TokenBucket::new(0),
            &mut healthy,
        )
        .await;
    }

    /// Core counters of the 1 h window just after the real clock.
    async fn hour_counters(store: &Store) -> nexus_store::SourceCounters {
        let snap = store
            .recording_delivery_stats(|| Utc::now() + ChronoDuration::minutes(2), None)
            .await
            .unwrap();
        snap.windows[0].core
    }

    /// SPEC-090 — a failed transfer counts its bytes and a failure; the
    /// retry counts its bytes again as a retry, and delivery counts once.
    #[tokio::test]
    async fn recording_delivery_counts_attempts_failures_and_one_delivery() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        backend.set_fail(true);
        run_tick(&store, &clips_dir, &backend).await;

        let c = hour_counters(&store).await.ordinary;
        assert_eq!(
            (c.attempted_bytes, c.failure_count, c.retry_count),
            (10, 1, 0)
        );
        assert_eq!(c.delivered_bytes, 0);
        assert_eq!(c.generated_bytes, 10, "finalization was counted at close");

        backend.set_fail(false);
        sqlx::query("UPDATE motion_clips SET cold_next_attempt_at = NULL WHERE id = ?")
            .bind(clip_id)
            .execute(store.pool())
            .await
            .unwrap();
        run_tick(&store, &clips_dir, &backend).await;
        run_tick(&store, &clips_dir, &backend).await;

        let c = hour_counters(&store).await;
        assert_eq!(backend.put_count(), 2);
        assert_eq!(
            c.ordinary.attempted_bytes, 20,
            "the retry's bytes count too"
        );
        assert_eq!(c.ordinary.retry_count, 1);
        assert_eq!(c.ordinary.failure_count, 1);
        assert_eq!(c.ordinary.delivered_bytes, 10, "delivered once");
        assert_eq!(c.alert, nexus_store::DeliveryCounters::default());
    }

    /// SPEC-090 — a transient write failure on the attempt counter, then a
    /// successful delivery: every window overlapping the failure reads
    /// incomplete, never complete with attempted 0 / delivered 10.
    #[tokio::test]
    async fn recording_delivery_failed_attempt_write_marks_windows_incomplete() {
        let (store, _clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        // Accounting began long ago, so only a gap can make a window incomplete.
        sqlx::query("UPDATE recording_delivery_baseline SET accounting_since = ?")
            .bind((Utc::now() - ChronoDuration::days(1)).to_rfc3339())
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query(
            "CREATE TRIGGER fail_attempt BEFORE INSERT ON recording_minute_buckets
             WHEN NEW.attempted_bytes > 0
             BEGIN SELECT RAISE(ABORT, 'disk I/O error'); END",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        run_tick(&store, &clips_dir, &backend).await;
        assert_eq!(backend.put_count(), 1, "the upload went ahead");

        let snap = store
            .recording_delivery_stats(|| Utc::now() + ChronoDuration::minutes(2), None)
            .await
            .unwrap();
        let c = snap.windows[0].core.ordinary;
        assert_eq!((c.attempted_bytes, c.delivered_bytes), (0, 10));
        for w in &snap.windows {
            assert!(
                !w.complete,
                "the {} s window overlaps the gap",
                w.window_seconds
            );
        }
    }

    /// Acknowledgement retries of one upload leave the counters unchanged.
    #[tokio::test]
    async fn recording_delivery_counters_hold_across_ack_retries() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        *backend.with_url.lock() = true;
        let outbox = Arc::new(TunnelOutbox::new());
        let tunnel = Arc::new(CapturingTunnel::default());
        outbox.set_handle(Some(tunnel.clone()));
        enroll(&store, CORE_A, Utc::now() - ChronoDuration::hours(1), None).await;
        let cfg = announce_cfg(clips_dir, outbox);
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        upload_one(
            &cfg,
            &store,
            &*backend,
            &TokenBucket::new(0),
            "mock",
            &clip,
            None,
        )
        .await
        .unwrap();
        let once = hour_counters(&store).await;
        assert_eq!(once.ordinary.delivered_bytes, 10);
        for h in 1..=3 {
            reannounce(&cfg, &store, Utc::now() + ChronoDuration::hours(h)).await;
        }
        assert_eq!(
            tunnel.sent.lock().len(),
            4,
            "announced then re-sent unacked"
        );
        assert_eq!(hour_counters(&store).await, once);
        let id = tunnel.sent.lock()[0].meta.id.clone();
        store
            .record_clip_announce_ack(&id, Utc::now(), None)
            .await
            .unwrap();
        assert_eq!(hour_counters(&store).await, once);
    }

    /// A missing hot file is a failed attempt with no transfer: a failure,
    /// no attempted bytes, and the clip moves to backoff.
    #[tokio::test]
    async fn recording_delivery_missing_hot_file_counts_failure_not_transfer() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        tokio::fs::remove_file(clips_dir.join("1/clip_0001.mp4"))
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        run_tick(&store, &clips_dir, &backend).await;

        assert_eq!(backend.put_count(), 0);
        let c = hour_counters(&store).await.ordinary;
        assert_eq!((c.failure_count, c.attempted_bytes), (1, 0));
        let parts = store
            .upload_queue_partitions(nexus_store::RecordingSource::Ordinary, Utc::now(), None)
            .await
            .unwrap();
        assert_eq!(parts, vec![(clip_id, nexus_store::QueuePartition::Backoff)]);
    }

    /// The alert uploader counts its own transfer and delivery, apart
    /// from the ordinary queue.
    #[tokio::test]
    async fn recording_delivery_counts_alert_upload_separately() {
        let (store, _clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let alert_id = insert_alert_clip_file(&store, &clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 11, Some(&"a".repeat(64)))
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));

        alert_upload_pass(&cfg, &store, &registry).await;

        let c = hour_counters(&store).await;
        assert_eq!(c.alert.attempted_bytes, 11);
        assert_eq!(c.alert.delivered_bytes, 11);
        assert_eq!(c.alert.generated_bytes, 11);
        assert_eq!(c.ordinary.attempted_bytes, 0, "no motion tick ran");
    }

    /// Codex review 9 — the evictor unlinks an alert clip (cutoff `now`, as
    /// the storage-pressure ladder passes) while its PUT is in flight with
    /// the bytes already read. The PUT still lands, so the clip counts
    /// delivered and not lost.
    #[tokio::test]
    async fn recording_delivery_alert_clip_evicted_mid_upload_counts_delivered_not_lost() {
        let (store, _clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let alert_id = insert_alert_clip_file(&store, &clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 11, Some(&"a".repeat(64)))
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let release = Arc::new(Notify::new());
        let hook_release = release.clone();
        *backend.first_put_hook.lock() = Some(Box::pin(async move {
            hook_release.notified().await;
        }));
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let upload = {
            let cfg = announce_cfg(clips_dir.clone(), Arc::new(TunnelOutbox::new()));
            let store = store.clone();
            tokio::spawn(async move { alert_upload_pass(&cfg, &store, &registry).await })
        };
        for _ in 0..200 {
            if !backend.put_paths.lock().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(backend.put_paths.lock().len(), 1, "alert put in flight");

        let evicted = crate::alert_clip_evict::reclaim_evictable_alert_clips(
            &store,
            &clips_dir,
            Utc::now(),
            10,
        )
        .await;
        assert_eq!(evicted, 1, "the hot file is reclaimed mid-upload");
        release.notify_one();
        upload.await.unwrap();

        let c = hour_counters(&store).await.alert;
        assert_eq!(c.delivered_bytes, 11);
        assert_eq!(
            (c.evicted_before_upload_bytes, c.evicted_before_upload_count),
            (0, 0),
            "delivered, so not lost"
        );
    }

    #[tokio::test]
    async fn pressure_cannot_destroy_an_in_flight_motion_upload() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        sqlx::query("UPDATE motion_clips SET ended_at = ? WHERE id = ?")
            .bind((Utc::now() - ChronoDuration::hours(1)).to_rfc3339())
            .bind(clip_id)
            .execute(store.pool())
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let evictor = store.clone();
        let root = clips_dir.clone();
        *backend.first_put_hook.lock() = Some(Box::pin(async move {
            let bus: Arc<dyn nexus_bus::Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
            assert!(
                !crate::storage_safety::evict_one(&evictor, &root, &bus, &mut Default::default())
                    .await
                    .unwrap(),
                "pressure must not delete an owned upload"
            );
            assert!(evictor.get_clip(clip_id).await.unwrap().is_some());
        }));
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));
        upload_one(
            &cfg,
            &store,
            &*backend,
            &TokenBucket::new(0),
            "mock",
            &clip,
            None,
        )
        .await
        .unwrap();
        assert!(store
            .get_clip(clip_id)
            .await
            .unwrap()
            .unwrap()
            .cold_handle
            .is_some());
    }

    /// PR #404 review — the evictor deletes a motion clip's row (counting it
    /// lost) while its PUT is in flight with the bytes already read. The PUT
    /// still lands, with or without a blob URL to announce, so the clip
    /// counts delivered and not lost.
    #[tokio::test]
    async fn recording_delivery_motion_clip_evicted_mid_upload_counts_delivered_not_lost() {
        for with_url in [false, true] {
            let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
            let backend = MockBackend::new("mock", HealthStatus::Ok);
            *backend.with_url.lock() = with_url;
            let evictor = store.clone();
            *backend.first_put_hook.lock() = Some(Box::pin(async move {
                evictor.cascade_delete_clip_metadata(clip_id).await.unwrap();
            }));
            let clip = store.get_clip(clip_id).await.unwrap().unwrap();
            let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));
            upload_one(
                &cfg,
                &store,
                &*backend,
                &TokenBucket::new(0),
                "mock",
                &clip,
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("with_url={with_url}: {e}"));

            let c = hour_counters(&store).await.ordinary;
            assert_eq!(c.delivered_bytes, 10, "with_url={with_url}");
            assert_eq!(
                (c.evicted_before_upload_bytes, c.evicted_before_upload_count),
                (0, 0),
                "with_url={with_url}: delivered, so not lost"
            );
        }
    }

    /// PR #404 review — the camera is deleted (the cascade drops the clip
    /// rows after counting them lost) while a motion and an alert PUT are in
    /// flight with blob URLs to announce. Both PUTs land, so both clips
    /// count delivered and not lost.
    #[tokio::test]
    async fn recording_delivery_camera_deleted_mid_upload_counts_delivered_not_lost() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let alert_id = insert_alert_clip_file(&store, &clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 11, Some(&"a".repeat(64)))
            .await
            .unwrap();
        let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));

        // The alert PUT is held in flight...
        let alert_backend = MockBackend::new("mock", HealthStatus::Ok);
        *alert_backend.with_url.lock() = true;
        let release = Arc::new(Notify::new());
        let hook_release = release.clone();
        *alert_backend.first_put_hook.lock() = Some(Box::pin(async move {
            hook_release.notified().await;
        }));
        let registry = Registry::new();
        registry.replace_all([alert_backend.clone() as Arc<dyn ColdBackend>]);
        let alert_upload = {
            let (cfg, store) = (cfg.clone(), store.clone());
            tokio::spawn(async move { alert_upload_pass(&cfg, &store, &registry).await })
        };
        for _ in 0..200 {
            if !alert_backend.put_paths.lock().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            alert_backend.put_paths.lock().len(),
            1,
            "alert put in flight"
        );

        // ...and the camera is deleted during the motion PUT.
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        *backend.with_url.lock() = true;
        let deleter = store.clone();
        *backend.first_put_hook.lock() = Some(Box::pin(async move {
            deleter.delete_camera(1).await.unwrap();
        }));
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        upload_one(
            &cfg,
            &store,
            &*backend,
            &TokenBucket::new(0),
            "mock",
            &clip,
            None,
        )
        .await
        .unwrap();
        release.notify_one();
        alert_upload.await.unwrap();

        let c = hour_counters(&store).await;
        for (c, delivered, what) in [(c.ordinary, 10, "ordinary"), (c.alert, 11, "alert")] {
            assert_eq!(
                (
                    c.delivered_bytes,
                    c.evicted_before_upload_bytes,
                    c.evicted_before_upload_count
                ),
                (delivered, 0, 0),
                "{what}: delivered, so not lost"
            );
        }
    }

    /// PR #404 review — the backend already holds the clip, but neither the
    /// hot file's size nor the stored size is known: the delivery counts as
    /// one of unknown size, never as a known 0 bytes.
    #[tokio::test]
    async fn recording_delivery_existing_copy_of_unknown_size_counts_unknown() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        sqlx::query("UPDATE motion_clips SET size_bytes = 0 WHERE id = ?")
            .bind(clip_id)
            .execute(store.pool())
            .await
            .unwrap();
        tokio::fs::remove_file(clips_dir.join("1/clip_0001.mp4"))
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        backend.existing.lock().insert(format!("1/{clip_id}.mp4"));
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));
        upload_one(
            &cfg,
            &store,
            &*backend,
            &TokenBucket::new(0),
            "mock",
            &clip,
            None,
        )
        .await
        .unwrap();

        let c = hour_counters(&store).await.ordinary;
        assert_eq!((c.delivered_bytes, c.delivered_unknown_size_count), (0, 1));
    }

    /// SPEC-090 — while its PUT is in flight a clip is marked in flight
    /// and still counted in `ready`; once its completion commits it is in
    /// neither.
    #[tokio::test]
    async fn recording_delivery_marks_the_clip_in_transfer() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        let release = Arc::new(Notify::new());
        let hook_release = release.clone();
        *backend.first_put_hook.lock() = Some(Box::pin(async move {
            hook_release.notified().await;
        }));
        let tick_task = {
            let (store, backend) = (store.clone(), backend.clone());
            tokio::spawn(async move { run_tick(&store, &clips_dir, &backend).await })
        };
        for _ in 0..200 {
            if !backend.put_paths.lock().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(backend.put_paths.lock().len(), 1, "motion put in flight");

        let snap = store
            .recording_delivery_stats(Utc::now, None)
            .await
            .unwrap();
        let f = snap
            .ordinary
            .in_flight
            .expect("the uploader tracks transfers");
        assert_eq!((f.count, f.known_bytes), (1, 10));
        assert_eq!(snap.ordinary.ready.count, 1, "still where it was selected");

        release.notify_one();
        tick_task.await.unwrap();
        let snap = store
            .recording_delivery_stats(Utc::now, None)
            .await
            .unwrap();
        assert_eq!(snap.ordinary.in_flight.unwrap().count, 0);
        assert_eq!(snap.ordinary.ready.count, 0);
        assert!(store
            .get_clip(clip_id)
            .await
            .unwrap()
            .unwrap()
            .cold_handle
            .is_some());
    }

    /// SPEC-090 — a successful upload counts the bytes it sent as
    /// delivered, even when the stored size is unknown (0), and only once.
    #[tokio::test]
    async fn recording_delivery_counts_uploaded_payload_when_size_unknown() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join("1/clip_0001.mp4"), vec![7u8; 1 << 20])
            .await
            .unwrap();
        let alert_id = insert_alert_clip_file(&store, &clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 0, Some(&"a".repeat(64)))
            .await
            .unwrap();
        sqlx::query("UPDATE motion_clips SET size_bytes = 0 WHERE id = ?")
            .bind(clip_id)
            .execute(store.pool())
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        run_tick(&store, &clips_dir, &backend).await;
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));
        alert_upload_pass(&cfg, &store, &registry).await;

        let c = hour_counters(&store).await;
        assert_eq!(c.ordinary.attempted_bytes, 1 << 20);
        assert_eq!(c.ordinary.delivered_bytes, 1 << 20, "not the stored 0");
        assert_eq!(c.alert.delivered_bytes, 11, "alert-bytes, not the stored 0");

        // A duplicate completion leaves the count where it was.
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        store
            .mark_cold_replicated(
                clip_id,
                &ClipColdMark {
                    cold_handle: "mock".into(),
                    cold_path: clip.cold_path.unwrap(),
                    cold_uploaded_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let marked: i64 =
            sqlx::query_scalar("SELECT acct_delivered FROM motion_clips WHERE id = ?")
                .bind(clip_id)
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert_eq!(marked, 1);
        assert_eq!(
            hour_counters(&store).await.ordinary.delivered_bytes,
            1 << 20
        );
    }

    /// SPEC-090 — a copy the backend already holds (its PUT succeeded, then
    /// the engine restarted before the completion was recorded) delivers
    /// that copy's size, not the unknown stored size (0), on both queues.
    #[tokio::test]
    async fn recording_delivery_counts_an_existing_copy_when_size_unknown() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join("1/clip_0001.mp4"), vec![7u8; 1 << 20])
            .await
            .unwrap();
        sqlx::query("UPDATE motion_clips SET size_bytes = 0 WHERE id = ?")
            .bind(clip_id)
            .execute(store.pool())
            .await
            .unwrap();
        let alert_id = insert_alert_clip_file(&store, &clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 0, Some(&"a".repeat(64)))
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        backend.existing.lock().extend([
            format!("1/{clip_id}.mp4"),
            format!("alert/1/2026-07-17/alert-{alert_id}.mp4"),
        ]);
        run_tick(&store, &clips_dir, &backend).await;
        let registry = Registry::new();
        registry.replace_all([backend.clone() as Arc<dyn ColdBackend>]);
        let cfg = announce_cfg(clips_dir, Arc::new(TunnelOutbox::new()));
        alert_upload_pass(&cfg, &store, &registry).await;

        assert_eq!(backend.put_count(), 0, "both copies were already there");
        let c = hour_counters(&store).await;
        assert_eq!(c.ordinary.delivered_bytes, 1 << 20, "not the stored 0");
        assert_eq!(c.alert.delivered_bytes, 11, "alert-bytes, not the stored 0");
        assert_eq!(c.ordinary.attempted_bytes + c.alert.attempted_bytes, 0);
    }

    /// SPEC-090 — an uploader stopped mid-transfer (its task dropped, as on
    /// a restart) leaves nothing marked in flight: the clip is back to
    /// plain `ready`, and the restarted uploader's set holds only its own
    /// transfers.
    #[tokio::test]
    async fn recording_delivery_in_flight_clears_across_an_uploader_restart() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        *backend.first_put_hook.lock() = Some(Box::pin(std::future::pending()));
        let tick_task = {
            let (store, backend, clips_dir) = (store.clone(), backend.clone(), clips_dir.clone());
            tokio::spawn(async move { run_tick(&store, &clips_dir, &backend).await })
        };
        for _ in 0..200 {
            if !backend.put_paths.lock().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let snap = || async {
            store
                .recording_delivery_stats(Utc::now, None)
                .await
                .unwrap()
        };
        assert_eq!(snap().await.ordinary.in_flight.unwrap().count, 1);

        tick_task.abort();
        assert!(tick_task.await.unwrap_err().is_cancelled());
        let stopped = snap().await;
        assert_eq!(stopped.ordinary.in_flight.unwrap().count, 0, "not stale");
        assert_eq!(stopped.ordinary.ready.count, 1, "still queued");
        assert!(
            store.clip_operation_lock(clip_id).try_write_owned().is_ok(),
            "cancellation releases the source ownership guard"
        );

        run_tick(&store, &clips_dir, &backend).await;
        let restarted = snap().await;
        assert_eq!(restarted.ordinary.in_flight.unwrap().count, 0);
        assert_eq!(restarted.ordinary.ready.count, 0);
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        assert!(
            clip.cold_handle.is_some(),
            "the restarted uploader delivered it"
        );
    }

    /// Fail `n` ticks in a row against a healthy-looking backend whose
    /// writes fail, forcing the persisted due time between ticks instead
    /// of waiting out the backoff.
    async fn fail_ticks(
        store: &Arc<Store>,
        clips_dir: &std::path::Path,
        backend: &Arc<MockBackend>,
        n: usize,
    ) {
        backend.set_fail(true);
        for _ in 0..n {
            sqlx::query("UPDATE motion_clips SET cold_next_attempt_at = NULL")
                .execute(store.pool())
                .await
                .unwrap();
            run_tick(store, clips_dir, backend).await;
        }
    }

    /// BUG-395 — a valid clip whose backend probes healthy but whose writes
    /// fail for more than eight attempts stays retryable, uploads once the
    /// backend recovers, and is never treated as corrupt media on the way.
    #[tokio::test]
    async fn recoverable_upload_failures_remain_retryable_after_eight_attempts() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        fail_ticks(&store, &clips_dir, &backend, 9).await;

        let row = store.get_clip(clip_id).await.unwrap().unwrap();
        assert!(
            !row.cold_quarantined,
            "retry exhaustion is not evidence of corrupt media"
        );
        assert_eq!(row.cold_attempts, 9, "every failure was recorded");
        assert!(
            row.cold_next_attempt_at.is_some_and(|t| t > Utc::now()),
            "retry stays on the capped backoff"
        );
        assert_eq!(
            store.cold_replica_stats(None).await.unwrap().pending_count,
            1,
            "still counted as pending backlog"
        );

        backend.set_fail(false);
        sqlx::query("UPDATE motion_clips SET cold_next_attempt_at = NULL")
            .execute(store.pool())
            .await
            .unwrap();
        run_tick(&store, &clips_dir, &backend).await;
        let row = store.get_clip(clip_id).await.unwrap().unwrap();
        assert!(
            row.cold_handle.is_some(),
            "uploaded after the backend recovered"
        );
        assert_eq!(
            store.cold_replica_stats(None).await.unwrap().pending_count,
            0
        );
    }

    /// BUG-395 — retry exhaustion must not put a clip on the corrupt-media
    /// tier of the pressure ladder; an outage still hits ordinary retention.
    #[tokio::test]
    async fn retry_exhaustion_is_not_corrupt_priority_eviction() {
        let (store, clip_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        fail_ticks(&store, &clips_dir, &backend, 9).await;

        assert!(
            store
                .find_largest_quarantined_hot_clip()
                .await
                .unwrap()
                .is_none(),
            "a retry-only failure is not corrupt-priority eviction"
        );
        let ordinary = store
            .find_hard_evict_candidate(1, Utc::now() + ChronoDuration::days(1))
            .await
            .unwrap();
        assert_eq!(
            ordinary.map(|c| c.id),
            Some(clip_id),
            "ordinary retention can still reclaim it"
        );
    }

    /// BUG-395 — a clip past eight failures sits out its backoff window
    /// without blocking a healthy clip queued behind it.
    #[tokio::test]
    async fn exhausted_failing_clip_does_not_block_a_healthy_clip() {
        let (store, bad_id, clips_dir, _dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                Some("mock"),
                0,
                nexus_store::UploadSelection::All,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let backend = MockBackend::new("mock", HealthStatus::Ok);
        fail_ticks(&store, &clips_dir, &backend, 9).await;

        let now = Utc::now();
        let rel = "1/clip_0002.mp4".to_string();
        let good_id = store
            .open_clip(&NewClip {
                camera_id: 1,
                started_at: now - ChronoDuration::seconds(30),
                hot_path: rel.clone(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join(&rel), b"clip-bytes")
            .await
            .unwrap();
        store
            .close_clip(
                good_id,
                &ClipClose {
                    ended_at: now,
                    duration_ms: 1000,
                    size_bytes: 10,
                    hot_path: Some(rel),
                    sha256: Some(format!("{:064x}", good_id)),
                },
            )
            .await
            .unwrap();

        backend.set_fail(false);
        let puts_before = backend.put_count();
        run_tick(&store, &clips_dir, &backend).await;
        assert_eq!(
            backend.put_count(),
            puts_before + 1,
            "only the healthy clip is attempted; the failing one waits out its backoff"
        );
        let good = store.get_clip(good_id).await.unwrap().unwrap();
        assert!(good.cold_handle.is_some());
        let bad = store.get_clip(bad_id).await.unwrap().unwrap();
        assert!(bad.cold_handle.is_none() && !bad.cold_quarantined);
    }

    // ── SPEC-203: held clips and the held-state report ──────────────

    use nexus_cloud_protocol::v1::{ClipHeldPayload, HeldClipsStatePayload};

    /// The seeded clip, held: `rule_matches` with no alert, enrolled as
    /// `CORE_A` an hour ago, and a connected tunnel.
    async fn seed_held_clip() -> (
        Arc<Store>,
        i64,
        ColdReplicatorConfig,
        Arc<CapturingTunnel>,
        tempfile::TempDir,
    ) {
        let (store, clip_id, clips_dir, dir) = seed_one_pending_clip().await;
        store
            .write_cold_replica(
                None,
                0,
                nexus_store::UploadSelection::RuleMatches,
                Utc::now() - ChronoDuration::days(1),
            )
            .await
            .unwrap();
        enroll(&store, CORE_A, Utc::now() - ChronoDuration::hours(1), None).await;
        let tunnel = Arc::new(CapturingTunnel::default());
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.set_handle(Some(tunnel.clone()));
        (store, clip_id, announce_cfg(clips_dir, outbox), tunnel, dir)
    }

    fn held_sent(tunnel: &CapturingTunnel) -> Vec<(String, ClipHeldPayload)> {
        tunnel
            .sent
            .lock()
            .iter()
            .filter_map(|e| match &e.body {
                EnvelopeBody::ClipHeld(p) => Some((e.meta.id.clone(), p.clone())),
                _ => None,
            })
            .collect()
    }

    fn states_sent(tunnel: &CapturingTunnel) -> Vec<HeldClipsStatePayload> {
        tunnel
            .sent
            .lock()
            .iter()
            .filter_map(|e| match &e.body {
                EnvelopeBody::HeldClipsState(p) => Some(p.clone()),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn reannounce_sends_clip_held_for_a_held_clip_and_backs_off() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        let now = Utc::now();

        reannounce(&cfg, &store, now).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0].1,
            ClipHeldPayload {
                camera_id: 1,
                duration_ms: 1000,
                edge_clip_id: clip_id.to_string(),
                sha256_hex: format!("{clip_id:064x}"),
                size_bytes: 10,
                started_at: clip.started_at.to_rfc3339(),
                still_interval_ms: None,
                stills_blob_url: None,
            }
        );
        assert!(
            tunnel
                .sent
                .lock()
                .iter()
                .all(|e| !matches!(e.body, EnvelopeBody::ClipReplicated(_))),
            "a held clip is never announced as replicated"
        );

        reannounce(&cfg, &store, now + ChronoDuration::minutes(1)).await;
        assert_eq!(held_sent(&tunnel).len(), 1, "inside the backoff");
        reannounce(&cfg, &store, now + ChronoDuration::minutes(5)).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 2, "unacked: re-sent once the backoff elapses");

        store
            .record_clip_announce_ack(&sent[1].0, Utc::now(), None)
            .await
            .unwrap();
        reannounce(&cfg, &store, now + ChronoDuration::days(1)).await;
        assert_eq!(held_sent(&tunnel).len(), 2, "an acked clip is not re-sent");
    }

    #[tokio::test]
    async fn reannounce_sends_held_clips_state_when_it_changed() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let clip = store.get_clip(clip_id).await.unwrap().unwrap();
        let now = Utc::now();
        let mut last = None;

        report_held_state(&cfg, &store, now, &mut last).await;
        let started = clip.started_at.to_rfc3339();
        assert_eq!(
            states_sent(&tunnel),
            vec![HeldClipsStatePayload {
                cameras: vec![nexus_cloud_protocol::v1::HeldCameraState {
                    camera_id: 1,
                    held_bytes: 10,
                    held_count: 1,
                    oldest_held_started_at: Some(started.clone()),
                    oldest_local_started_at: Some(started),
                }],
                pressure_deleted_24h: 0,
                retention_days: 30,
                upload_selection: nexus_cloud_protocol::v1::UploadSelection::RuleMatches,
            }]
        );

        report_held_state(&cfg, &store, now + ChronoDuration::minutes(5), &mut last).await;
        assert_eq!(states_sent(&tunnel).len(), 1, "unchanged: not re-sent");

        store
            .record_held_pressure_delete(1, Utc::now())
            .await
            .unwrap();
        report_held_state(&cfg, &store, now + ChronoDuration::minutes(10), &mut last).await;
        let states = states_sent(&tunnel);
        assert_eq!(states.len(), 2, "changed: sent");
        assert_eq!(states[1].pressure_deleted_24h, 1);
    }

    #[tokio::test]
    async fn reannounce_resends_unchanged_state_after_an_hour() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let now = Utc::now();
        let mut last = None;
        report_held_state(&cfg, &store, now, &mut last).await;
        report_held_state(&cfg, &store, now + ChronoDuration::minutes(59), &mut last).await;
        assert_eq!(states_sent(&tunnel).len(), 1);
        report_held_state(&cfg, &store, now + ChronoDuration::minutes(60), &mut last).await;
        assert_eq!(states_sent(&tunnel).len(), 2, "re-sent hourly");
    }

    // ── SPEC-211: preview stills with the held announcement ─────────

    /// Records every stills upload; answers with a signed URL, or fails.
    /// Each upload moves the runtime's clock on by `delay`.
    #[derive(Default)]
    struct FakeStills {
        calls: Mutex<Vec<(String, Vec<u8>)>>,
        fail: bool,
        delay: Duration,
    }

    #[async_trait]
    impl StillsUploader for FakeStills {
        async fn upload(&self, edge_clip_id: &str, bytes: Vec<u8>) -> Result<String, String> {
            self.calls.lock().push((edge_clip_id.to_string(), bytes));
            if !self.delay.is_zero() {
                tokio::time::pause();
                tokio::time::advance(self.delay).await;
                tokio::time::resume();
            }
            if self.fail {
                return Err("injected stills failure".into());
            }
            Ok(format!(
                "https://blob.test/stills/{edge_clip_id}.stills?sv=x&sig=SECRET"
            ))
        }
    }

    fn install_stills(cfg: &ColdReplicatorConfig, fail: bool) -> Arc<FakeStills> {
        let fake = Arc::new(FakeStills {
            fail,
            ..Default::default()
        });
        *cfg.stills.write() = Some(fake.clone() as Arc<dyn StillsUploader>);
        fake
    }

    /// Two stills beside the seeded clip's file; returns the file's bytes.
    async fn write_stills(cfg: &ColdReplicatorConfig) -> Vec<u8> {
        write_stills_beside(cfg, "1/clip_0001.mp4").await
    }

    async fn write_stills_beside(cfg: &ColdReplicatorConfig, rel: &str) -> Vec<u8> {
        let bytes = b"\0\0\0\x02j1\0\0\0\x02j2".to_vec();
        let path = nexus_pipeline::stills::stills_path(&cfg.clips_dir.join(rel));
        tokio::fs::write(path, &bytes).await.unwrap();
        bytes
    }

    /// `n` more held clips beside the seeded one, each with a stills file.
    async fn add_held_clips_with_stills(store: &Store, cfg: &ColdReplicatorConfig, n: usize) {
        for k in 0..n {
            let rel = format!("1/clip_held_{k}.mp4");
            let started_at = Utc::now() - ChronoDuration::seconds(50 - k as i64);
            let id = store
                .open_clip(&NewClip {
                    camera_id: 1,
                    started_at,
                    hot_path: rel.clone(),
                    codec: "stub".into(),
                    container: "mp4".into(),
                    hot_handle: "local".into(),
                    frame_width: 960,
                    frame_height: 540,
                })
                .await
                .unwrap();
            tokio::fs::write(cfg.clips_dir.join(&rel), b"clip-bytes")
                .await
                .unwrap();
            store
                .close_clip(
                    id,
                    &ClipClose {
                        ended_at: started_at + ChronoDuration::seconds(1),
                        duration_ms: 1000,
                        size_bytes: 10,
                        hot_path: Some(rel.clone()),
                        sha256: Some(format!("{id:064x}")),
                    },
                )
                .await
                .unwrap();
            write_stills_beside(cfg, &rel).await;
        }
    }

    /// After one failed stills upload, the rest of the pass uploads no
    /// stills but still announces every held clip, without a URL.
    #[tokio::test]
    async fn one_failed_stills_upload_stops_stills_for_the_rest_of_the_pass() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, true);
        write_stills(&cfg).await;
        add_held_clips_with_stills(&store, &cfg, 2).await;
        reannounce(&cfg, &store, Utc::now()).await;
        assert_eq!(fake.calls.lock().len(), 1, "no upload after the failure");
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 3, "every held clip is announced");
        assert!(sent.iter().all(|(_, p)| p.stills_blob_url.is_none()));
    }

    /// Once the uploads of a pass have taken 60 s, no further one starts;
    /// the clips after it are announced without a URL.
    #[tokio::test]
    async fn no_stills_upload_starts_once_the_pass_has_spent_its_budget() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = Arc::new(FakeStills {
            delay: Duration::from_secs(35),
            ..Default::default()
        });
        *cfg.stills.write() = Some(fake.clone() as Arc<dyn StillsUploader>);
        write_stills(&cfg).await;
        add_held_clips_with_stills(&store, &cfg, 2).await;
        reannounce(&cfg, &store, Utc::now()).await;
        // 35 s, then 70 s: the third upload never starts.
        assert_eq!(fake.calls.lock().len(), 2);
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 3);
        assert_eq!(
            sent.iter()
                .filter(|(_, p)| p.stills_blob_url.is_some())
                .count(),
            2
        );
    }

    /// Alert clips are announced before held clips, so a slow stills
    /// upload never holds an alert announcement back.
    #[tokio::test]
    async fn alert_clips_are_announced_before_a_slow_stills_upload() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let alert_id = insert_alert_clip_file(&store, &cfg.clips_dir, 1).await;
        store
            .mark_alert_clip_ready(alert_id, 1000, 11, Some(&"a".repeat(64)))
            .await
            .unwrap();
        sqlx::query(
            "UPDATE alert_clips SET cloud_blob_url = 'https://blob.test/alert.mp4',
                    cold_uploaded_at = ?, cloud_announce_core_id = ? WHERE id = ?",
        )
        .bind(Utc::now().to_rfc3339())
        .bind(CORE_A)
        .bind(alert_id)
        .execute(store.pool())
        .await
        .unwrap();
        let fake = Arc::new(FakeStills {
            delay: Duration::from_secs(3600),
            ..Default::default()
        });
        *cfg.stills.write() = Some(fake.clone() as Arc<dyn StillsUploader>);
        write_stills(&cfg).await;
        reannounce(&cfg, &store, Utc::now()).await;
        let kinds: Vec<&str> = tunnel
            .sent
            .lock()
            .iter()
            .filter_map(|e| match &e.body {
                EnvelopeBody::ClipReplicated(p) if p.is_alert_clip == Some(true) => Some("alert"),
                EnvelopeBody::ClipHeld(_) => Some("held"),
                _ => None,
            })
            .collect();
        assert_eq!(kinds, vec!["alert", "held"]);
    }

    #[tokio::test]
    async fn a_held_clip_with_a_stills_file_uploads_it_once_and_announces_the_url() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, false);
        let bytes = write_stills(&cfg).await;
        let now = Utc::now();
        let url = format!("https://blob.test/stills/{clip_id}.stills");

        reannounce(&cfg, &store, now).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.stills_blob_url.as_deref(), Some(url.as_str()));
        assert_eq!(sent[0].1.still_interval_ms, Some(10_000));
        assert_eq!(fake.calls.lock().len(), 1);
        assert_eq!(fake.calls.lock()[0].1, bytes);

        // Unacked, so re-sent: with the stored URL and no second upload.
        reannounce(&cfg, &store, now + ChronoDuration::minutes(5)).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[1].1.stills_blob_url.as_deref(), Some(url.as_str()));
        assert_eq!(fake.calls.lock().len(), 1, "uploaded once");
    }

    /// The cloud finds the file by the id the core asked for it under,
    /// so that id is the one the announcement carries.
    #[tokio::test]
    async fn the_stills_upload_uses_the_announced_edge_clip_id() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, false);
        write_stills(&cfg).await;
        reannounce(&cfg, &store, Utc::now()).await;
        let sent = held_sent(&tunnel);
        assert_eq!(fake.calls.lock()[0].0, sent[0].1.edge_clip_id);
    }

    #[tokio::test]
    async fn a_failed_stills_upload_still_announces_the_clip_without_a_url() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, true);
        write_stills(&cfg).await;
        let now = Utc::now();
        reannounce(&cfg, &store, now).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.stills_blob_url, None);
        assert_eq!(sent[0].1.still_interval_ms, None);
        assert_eq!(fake.calls.lock().len(), 1);
        let due = store
            .held_clips_pending_cloud_announce(10, now + ChronoDuration::days(1), None)
            .await
            .unwrap();
        assert_eq!(due[0].1, None, "no URL stored for a failed upload");
    }

    // ── SPEC-249: stills that missed the acknowledged announcement ──

    #[tokio::test]
    async fn stills_that_arrive_after_the_ack_are_uploaded_and_announced_on_a_later_pass() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, false);
        let now = Utc::now();
        reannounce(&cfg, &store, now).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.stills_blob_url, None, "no stills file yet");
        store
            .record_clip_announce_ack(&sent[0].0, now, None)
            .await
            .unwrap();

        let bytes = write_stills(&cfg).await;
        reannounce(&cfg, &store, now + ChronoDuration::minutes(5)).await;
        assert_eq!(fake.calls.lock().len(), 1);
        assert_eq!(fake.calls.lock()[0].1, bytes);
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 2, "announced again");
        let url = format!("https://blob.test/stills/{clip_id}.stills");
        assert_eq!(sent[1].1.stills_blob_url.as_deref(), Some(url.as_str()));
        assert_eq!(sent[1].1.still_interval_ms, Some(10_000));

        store
            .record_clip_announce_ack(&sent[1].0, now, None)
            .await
            .unwrap();
        reannounce(&cfg, &store, now + ChronoDuration::minutes(10)).await;
        assert_eq!(fake.calls.lock().len(), 1, "uploaded once");
        assert_eq!(held_sent(&tunnel).len(), 2, "acked with stills: done");
    }

    #[tokio::test]
    async fn a_clip_with_no_stills_file_is_checked_and_left_alone() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, false);
        let now = Utc::now();
        reannounce(&cfg, &store, now).await;
        let sent = held_sent(&tunnel);
        store
            .record_clip_announce_ack(&sent[0].0, now, None)
            .await
            .unwrap();
        for minutes in [5, 10] {
            reannounce(&cfg, &store, now + ChronoDuration::minutes(minutes)).await;
        }
        assert!(fake.calls.lock().is_empty());
        assert_eq!(held_sent(&tunnel).len(), 1, "not announced again");
        let still_listed: Vec<i64> = store
            .held_clips_announced_without_stills(ANNOUNCE_BATCH, now - LATE_STILLS_WINDOW, None)
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(still_listed, vec![clip_id], "left as it was");
    }

    #[tokio::test]
    async fn late_stills_share_the_pass_budget_and_stop_after_one_failure() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let now = Utc::now();
        // No uploader yet: the first announce goes out without stills.
        reannounce(&cfg, &store, now).await;
        let sent = held_sent(&tunnel);
        store
            .record_clip_announce_ack(&sent[0].0, now, None)
            .await
            .unwrap();
        write_stills(&cfg).await;
        add_held_clips_with_stills(&store, &cfg, 2).await;

        let fake = install_stills(&cfg, true);
        reannounce(&cfg, &store, now + ChronoDuration::minutes(5)).await;
        let calls = fake.calls.lock().clone();
        assert_eq!(calls.len(), 1, "no upload after the failure");
        assert_eq!(calls[0].0, clip_id.to_string(), "late stills go first");
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 3, "the two new held clips are announced");
        assert!(sent.iter().all(|(_, p)| p.stills_blob_url.is_none()));
        assert!(
            sent[1..]
                .iter()
                .all(|(_, p)| p.edge_clip_id != clip_id.to_string()),
            "a failed late upload does not reopen the announce"
        );
    }

    #[tokio::test]
    async fn a_held_clip_without_a_stills_file_announces_without_a_url() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, false);
        reannounce(&cfg, &store, Utc::now()).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.stills_blob_url, None);
        assert_eq!(sent[0].1.still_interval_ms, None);
        assert!(fake.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn stills_are_not_uploaded_for_a_selected_clip() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        // Expedited, so the selection uploads it in full.
        assert!(store.bump_clip_priority(clip_id, 1).await.unwrap());
        let fake = install_stills(&cfg, false);
        write_stills(&cfg).await;
        reannounce(&cfg, &store, Utc::now()).await;
        assert!(held_sent(&tunnel).is_empty());
        assert!(fake.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn a_stills_file_over_20_mb_is_not_uploaded() {
        let (store, _clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let fake = install_stills(&cfg, false);
        let path = nexus_pipeline::stills::stills_path(&cfg.clips_dir.join("1/clip_0001.mp4"));
        // One well-formed record that makes the file a byte over 20 MB.
        let size: u32 = 20 * 1024 * 1024 + 1;
        std::fs::write(&path, (size - 4).to_be_bytes()).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(u64::from(size))
            .unwrap();
        reannounce(&cfg, &store, Utc::now()).await;
        let sent = held_sent(&tunnel);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.stills_blob_url, None);
        assert!(fake.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn nothing_is_sent_while_the_tunnel_is_down() {
        let (store, clip_id, cfg, tunnel, _dir) = seed_held_clip().await;
        let outbox = cfg.outbox.clone().unwrap();
        outbox.set_handle(None);
        let now = Utc::now();
        let mut last = None;
        reannounce(&cfg, &store, now).await;
        report_held_state(&cfg, &store, now, &mut last).await;
        assert_eq!(
            store
                .held_clips_pending_cloud_announce(10, now, None)
                .await
                .unwrap()
                .iter()
                .map(|(c, _, attempts)| (c.id, *attempts))
                .collect::<Vec<_>>(),
            vec![(clip_id, 0)],
            "no attempt burned"
        );

        outbox.set_handle(Some(tunnel.clone()));
        reannounce(&cfg, &store, now).await;
        report_held_state(&cfg, &store, now, &mut last).await;
        assert_eq!(held_sent(&tunnel).len(), 1);
        assert_eq!(states_sent(&tunnel).len(), 1, "the report was not lost");
    }
}
