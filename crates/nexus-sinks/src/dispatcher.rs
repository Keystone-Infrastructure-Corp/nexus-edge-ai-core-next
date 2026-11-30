//! M7 Phase 1 Step 3 — alert-sink dispatcher.
//!
//! Single background task that drains `alert_sink_outbox`. One per
//! engine process. Rows are grouped by sink and the groups run
//! concurrently, while rows *within* one sink stay strictly sequential
//! — that keeps each sink's retry queue coherent (no thundering herd
//! when a flapping endpoint comes back online) without letting one slow
//! sink hold up every other sink's deliveries (BUG-054).
//!
//! State machine — for every pending row:
//!
//! ```text
//!   pending ──policy──Suppressed──>  suppressed   (terminal)
//!       │
//!       ├──policy──Deliver──> sink.deliver()
//!       │                          ├─Ok ─────────> sent     (terminal)
//!       │                          └─Err
//!       │                              ├─attempts < MAX ─> failed→pending
//!       │                              └─attempts ≥ MAX ─> dead   (terminal)
//!       │
//!       └──registry-missing (sink deleted out from under a stale row)
//!                              └────────────────> dead   (terminal)
//! ```
//!
//! `event_missing` (the events row vanished — most likely because
//! a clip eviction cascaded through `events.clip_id`) is also
//! terminal-dead, on the principle that an alert with no payload
//! cannot be delivered and is not worth retrying.
//!
//! The delivery-policy evaluation is gated through the
//! [`DeliveryPolicy`] trait; M7 Phase 1 Step 3 ships
//! [`AllowAllPolicy`] (the default) and Step 4 will swap in the
//! real `delivery_settings` + per-rule cascade. Keeping the
//! decision point isolated behind the trait lets us add the
//! schedule + global-toggle logic without touching the dispatcher
//! loop.
//!
//! Tests live in `crates/nexus-engine/tests/dispatcher.rs` (they
//! need a live `Store`, a tempdir, and a tokio runtime, so they
//! belong in `tests/`, not `mod tests {}`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use nexus_bus::{topic, Bus, BusExt};
use nexus_store::{OutboxRow, OutboxStatus, Store, SuppressionReason};
use nexus_types::AlertEvent;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::{backoff_for, SinkError, SinkId, SinkRegistry};

/// A delivery outcome worth telling the rest of the process about.
///
/// Only the two transitions that cannot be recovered by sampling
/// `alert_sink_outbox`: [`Self::FirstFailure`] because a retrying row is
/// written back as `pending` (see [`Store::outbox_mark_failed`]) and is
/// only distinguishable by `attempts`, for the 500 ms until its first
/// retry; [`Self::Dead`] because `outbox_counts_since` buckets on
/// `created_at`, not on when the row died.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkDeliveryOutcome {
    /// The row's first `deliver()` call failed. Deliberately not every
    /// failed attempt: the retry schedule allows 8 per row, so a
    /// per-attempt signal reports one outage eight times.
    FirstFailure,
    /// The row was dead-lettered — retries exhausted, or a permanent
    /// rejection. The alert will never be delivered.
    Dead,
}

/// Payload of [`topic::SINK_DELIVERY_OUTCOME`].
///
/// An id and an enum. The row's `last_error` is free-form text from a
/// remote endpoint and the sink's URL / mailbox is a credential-adjacent
/// local secret; neither belongs anywhere a cloud bridge can pick it up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SinkDeliveryOutcomeEvent {
    pub sink_id: String,
    pub outcome: SinkDeliveryOutcome,
}

/// Best-effort publish of one delivery outcome. A bus with no
/// subscriber (no cloud tunnel) is the normal single-site case, so a
/// publish error is debug-level and never affects the row's fate.
///
/// `sink_id` arrives as the raw `alert_sink_outbox.sink_id` column, so it
/// is re-parsed here rather than trusted: the dead-letter path that fires
/// on an unparseable id would otherwise publish across the tunnel exactly
/// the value it just rejected as malformed. A row whose id will not parse
/// cannot be attributed to a sink, so there is nothing to report about it
/// and it is dropped. One choke point covers both call sites.
async fn publish_outcome(bus: Option<&Arc<dyn Bus>>, sink_id: &str, outcome: SinkDeliveryOutcome) {
    let Some(bus) = bus else { return };
    let Some(parsed) = SinkId::parse(sink_id) else {
        debug!(
            sink_id,
            "sink dispatcher: unparseable sink_id, not publishing a delivery outcome for it"
        );
        return;
    };
    let event = SinkDeliveryOutcomeEvent {
        sink_id: parsed.as_str().to_string(),
        outcome,
    };
    if let Err(e) = bus.publish(topic::SINK_DELIVERY_OUTCOME, &event).await {
        debug!(error = %e, sink_id, "sink dispatcher: outcome publish failed");
    }
}

/// Default time between drain sweeps when the outbox is quiet. The
/// dispatcher also wakes immediately when [`SinkDispatcher::notify`]
/// is signalled (boot kick; eventually a bus subscription on alert
/// publish — wired in Step 5).
pub const TICK_INTERVAL: Duration = Duration::from_secs(1);

/// Grace window (seconds since the alert's outbox row was written)
/// during which an event with no linked clip is treated as "clip link
/// still pending" — a transient retry — rather than "this alert
/// genuinely has no clip" — deliver clip-less.
///
/// The supervisor commits the `alert_sink_outbox` row inside
/// `record_event_and_enqueue`, then only links the clip a few frames
/// later (after `recorder.open` runs). A dispatcher tick that lands in
/// that sub-second window sees `get_event_clip_id → Ok(None)` even
/// though a link is imminent, and would otherwise ship a clip-less
/// alarm with no retry — the intermittent "SureView alert missing its
/// clip" bug. We wait out this grace window before concluding an alert
/// truly has no surrounding clip.
///
/// Clip waits are rescheduled via [`schedule_clip_wait`], which does
/// NOT consume the delivery retry budget, so this window is bounded
/// purely by wall-clock age and is independent of `MAX_ATTEMPTS`.
pub const CLIP_LINK_GRACE_SECS: i64 = 10;

/// How long the dispatcher waits for a linked **alert clip** to finish
/// building (decode + burn-in + re-encode) before delivering the alarm
/// clip-less. Sized above the builder's own `build_timeout_secs` cap
/// (default 30 s) so a normally-building clip is always awaited. Only
/// consulted for events that carry an `alert_clip_id` (armed while
/// `clips.alert_clips.enabled`).
///
/// As with [`CLIP_LINK_GRACE_SECS`], waiting is rescheduled without
/// bumping `attempts`, so this window does not eat into the retry
/// budget reserved for delivery failures.
pub const ALERT_CLIP_BUILD_GRACE_SECS: i64 = 45;

/// Delay before re-examining a row that is waiting on a local artifact
/// (clip link, alert-clip build, recorder flush).
///
/// A flat poll rather than an exponential backoff: the wait is bounded
/// by a wall-clock grace window, not by an attempt count, and the
/// artifact typically becomes available at an unpredictable point
/// inside that window. Polling at the dispatcher's own tick rate
/// delivers the alarm promptly once the clip lands, instead of
/// stalling behind a doubling backoff that can add tens of seconds of
/// avoidable latency after the clip is already on disk.
pub const CLIP_WAIT_POLL_SECS: i64 = 1;

/// Max outbox rows pulled per sweep. Keeps a single pass bounded so
/// a large backfill (e.g. delivery globally re-enabled after a long
/// outage) doesn't monopolise the task — the next tick picks up the
/// remainder.
pub const BATCH_SIZE: i64 = 64;

/// Hard ceiling on one [`crate::AlertSink::deliver`] call.
///
/// A backstop against a delivery future that never resolves, not a
/// per-sink SLA. Issue #338: an SMTP peer completed the TCP handshake and
/// then never sent its `220` banner; lettre's async transport applies
/// its configured `timeout` to the TCP connect only (there is no async
/// equivalent of the blocking transport's `set_timeout`, which arms the
/// socket's read/write deadlines), so the banner read had no deadline at
/// all and `deliver()` parked forever. [`tick`] joins every sink group
/// before fetching the next batch, so that one future stopped **all**
/// alert delivery — and graceful shutdown — for fifteen days, silently.
///
/// Deliberately a single dispatcher-level constant rather than a
/// function of the sink's own `timeout_secs`: the whole point is to
/// bound the dispatcher's exposure to a sink whose configured timeout
/// does not cover the hang, which is exactly what happened. Deriving the
/// ceiling from the sink would let the broken party set its own bound.
///
/// Sized well above the slowest *legitimate* delivery, because a false
/// elapse costs one of [`crate::backoff::MAX_ATTEMPTS`] and eight of them
/// dead-letter an alert that was deliverable — losing an alarm is worse
/// than delaying one. Derived from what sinks configure, not from an
/// assumed link speed: every sink's `timeout_secs` defaults to 10–15 s
/// (see `nexus_config`), and 300 s is twenty times the largest of them.
/// A delivery still in flight after five minutes is a fault, not
/// slowness. A deployment where that is wrong — a very slow uplink with
/// clip attachments near `mail_attach::MAX_CLIP_BYTES` — raises it via
/// [`SinkDispatcherConfig::deliver_timeout`] rather than by changing this.
///
/// The cost is that while a sink really is hung, every other sink's next
/// batch waits on the per-group budget in [`tick`], which bounds a tick
/// at two ceilings rather than one. That is a bounded delay during a
/// fault the outbox now reports loudly, which is the trade being made.
///
pub const DELIVER_TIMEOUT: Duration = Duration::from_secs(300);

/// Verdict from a [`DeliveryPolicy`]. The dispatcher branches on
/// this AFTER reading the outbox row but BEFORE resolving the sink
/// — a `Suppressed` verdict short-circuits HTTP entirely and writes
/// the suppression row directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryVerdict {
    Deliver,
    Suppressed(SuppressionReason),
}

/// Decision point the dispatcher consults for every outbox row.
///
/// Step 3 shipped [`AllowAllPolicy`]; Step 5 replaces it in
/// production with `nexus_sinks::policy::CascadingPolicy` (full
/// `delivery_settings` + per-rule `delivery_policy_json` cascade,
/// see `docs/M7_DELIVERY.md`). Anything that needs to evaluate
/// "should this alert × sink leave the box right now" goes
/// through this trait — there is no other gate.
///
/// The dispatcher fetches the [`AlertEvent`] for the row *before*
/// invoking the policy so the impl can branch on `event.rule_id`
/// (the per-rule policy lookup) and `event.severity` (future
/// extension). The cost is one extra `events` read on the
/// suppression-short-circuit path — acceptable because
/// suppression is the exception, not the norm, and the happy
/// path needs the event anyway for `sink.deliver()`.
#[async_trait]
pub trait DeliveryPolicy: Send + Sync {
    /// Resolve the verdict for one outbox row. Pure read; never
    /// mutates state. The dispatcher passes `now` so unit tests
    /// can pin time, and the already-hydrated `event` so the
    /// impl doesn't have to re-read the store.
    async fn evaluate(
        &self,
        row: &OutboxRow,
        event: &AlertEvent,
        now: chrono::DateTime<Utc>,
    ) -> DeliveryVerdict;
}

/// No-op policy used as the default in M7 Step 3 and as a test
/// fixture. Every row resolves to `Deliver`; the real cascade
/// lives in `nexus_sinks::policy::CascadingPolicy` (Step 5).
pub struct AllowAllPolicy;

#[async_trait]
impl DeliveryPolicy for AllowAllPolicy {
    async fn evaluate(
        &self,
        _row: &OutboxRow,
        _event: &AlertEvent,
        _now: chrono::DateTime<Utc>,
    ) -> DeliveryVerdict {
        DeliveryVerdict::Deliver
    }
}

/// Owned configuration for the dispatcher task. All fields are
/// `Arc`/`Clone` so the spawn site can move into the task body.
#[derive(Clone)]
pub struct SinkDispatcherConfig {
    pub tick_interval: Duration,
    pub batch_size: i64,
    /// Root directory `motion_clips.hot_path` values are relative to.
    /// Threaded through so the dispatcher can resolve a linked clip's
    /// on-disk MP4 path for sinks that attach it (see
    /// [`crate::AlertSink::wants_clip`]). `None` disables clip
    /// resolution — clip-attaching sinks then behave as if the clip
    /// were unavailable.
    pub clips_dir: Option<std::path::PathBuf>,
    /// Directory holding per-event alert snapshots
    /// (`<snapshots_dir>/<event_id>.jpg`). The snapshot is a shared
    /// resource: several sinks (the cloud audit sink that uploads it,
    /// the SureView email sink that attaches it) point at the same
    /// file via `event.artifacts.snapshot`. Reclaim is centralised
    /// here — the file is deleted only once every outbox row for the
    /// event has reached a terminal state, so a slow sink (e.g. an
    /// email sink that defers until the motion clip finalises) never
    /// has the JPEG deleted out from under it. `None` disables
    /// reclaim (the file is simply left on disk).
    pub snapshots_dir: Option<std::path::PathBuf>,
    /// Ceiling on a single `deliver()` call, and the per-tick budget a
    /// sink group may spend before it stops taking new rows. See
    /// [`DELIVER_TIMEOUT`].
    pub deliver_timeout: Duration,
}

impl Default for SinkDispatcherConfig {
    fn default() -> Self {
        Self {
            tick_interval: TICK_INTERVAL,
            batch_size: BATCH_SIZE,
            clips_dir: None,
            snapshots_dir: None,
            deliver_timeout: DELIVER_TIMEOUT,
        }
    }
}

/// Liveness + throughput counters for the dispatcher loop.
///
/// BUG-054 left every sink wedged for 17.7h while the engine looked
/// perfectly healthy: it logged, served the API, and reported its sinks
/// as registered, because nothing anywhere reported whether the drain
/// loop was still *completing*. These counters make a stalled tick
/// externally visible (see the admin sinks-health endpoint).
///
/// Deliberately cheap and lock-free: the tick updates these on every
/// pass, so they must never be a source of contention.
#[derive(Debug, Default)]
pub struct DispatcherHealth {
    /// Unix millis at which the most recent tick *finished*. `0` means
    /// no tick has completed yet. The gap between this and now is the
    /// signal that matters: it grows without bound iff the loop is
    /// wedged, which is precisely what was unobservable during BUG-054.
    last_tick_completed_ms: AtomicI64,
    /// Unix millis at which the most recent tick *started*. With
    /// `last_tick_completed_ms` this distinguishes "loop is stuck
    /// mid-tick" from "loop is not being scheduled at all".
    last_tick_started_ms: AtomicI64,
    ticks_completed: AtomicU64,
    rows_processed: AtomicU64,
    /// Rows in the most recent batch. Sustained equality with
    /// `batch_size` means the backlog is growing faster than the drain.
    last_batch_rows: AtomicU64,
}

impl DispatcherHealth {
    fn mark_tick_started(&self) {
        self.last_tick_started_ms
            .store(Utc::now().timestamp_millis(), Ordering::Relaxed);
    }

    /// `fetched` is what `outbox_pending` returned (the backlog signal);
    /// `processed` is how many of them a sink group actually reached.
    /// They diverge when a group runs out of its per-tick budget, and
    /// they must stay separate: `rows_processed` is the throughput
    /// counter, so counting skipped rows there would show a healthy
    /// climbing drain rate during exactly the wedge it exists to expose.
    fn mark_tick_completed(&self, fetched: u64, processed: u64) {
        self.last_batch_rows.store(fetched, Ordering::Relaxed);
        self.rows_processed.fetch_add(processed, Ordering::Relaxed);
        self.ticks_completed.fetch_add(1, Ordering::Relaxed);
        // Stored last so an observer that sees a fresh timestamp is
        // guaranteed to also see the counters that go with it.
        self.last_tick_completed_ms
            .store(Utc::now().timestamp_millis(), Ordering::Release);
    }

    /// Unix millis of the last completed tick, or `None` before the
    /// first one finishes.
    pub fn last_tick_completed_ms(&self) -> Option<i64> {
        match self.last_tick_completed_ms.load(Ordering::Acquire) {
            0 => None,
            ms => Some(ms),
        }
    }

    /// Unix millis of the last started tick, or `None` before the first.
    pub fn last_tick_started_ms(&self) -> Option<i64> {
        match self.last_tick_started_ms.load(Ordering::Relaxed) {
            0 => None,
            ms => Some(ms),
        }
    }

    /// Milliseconds since the last completed tick. `None` before the
    /// first tick completes.
    pub fn age_ms(&self, now: chrono::DateTime<Utc>) -> Option<i64> {
        self.last_tick_completed_ms()
            .map(|ms| now.timestamp_millis().saturating_sub(ms))
    }

    pub fn ticks_completed(&self) -> u64 {
        self.ticks_completed.load(Ordering::Relaxed)
    }

    pub fn rows_processed(&self) -> u64 {
        self.rows_processed.load(Ordering::Relaxed)
    }

    pub fn last_batch_rows(&self) -> u64 {
        self.last_batch_rows.load(Ordering::Relaxed)
    }

    /// True when a tick has completed within `stall_after`.
    ///
    /// Before the first tick completes this reports the loop as *not*
    /// live: a dispatcher that never finished a single pass is exactly
    /// the failure being guarded against.
    pub fn is_live(&self, now: chrono::DateTime<Utc>, stall_after: Duration) -> bool {
        self.age_ms(now)
            .is_some_and(|age| age <= stall_after.as_millis() as i64)
    }
}

/// Run the dispatcher loop until `shutdown` resolves.
///
/// Shape mirrors `cold_replicator::run_cold_replicator` — a
/// `select!` over the polling timer and the shutdown future, with a
/// boot kick that runs one immediate tick so any backlog from a
/// previous engine run gets attention without waiting for the first
/// poll interval.
pub async fn run_dispatcher(
    cfg: SinkDispatcherConfig,
    store: Arc<Store>,
    registry: Arc<SinkRegistry>,
    policy: Arc<dyn DeliveryPolicy>,
    health: Arc<DispatcherHealth>,
    bus: Option<Arc<dyn Bus>>,
    shutdown: impl std::future::Future<Output = ()>,
) {
    info!(
        tick_ms = cfg.tick_interval.as_millis() as u64,
        batch_size = cfg.batch_size,
        registered_sinks = registry.len(),
        "sink dispatcher starting"
    );

    let mut interval = tokio::time::interval(cfg.tick_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Consume the immediate first tick so the boot pass below is the
    // actual first action (the tokio default fires `tick()` at t=0).
    interval.tick().await;

    // Boot kick — one tick before entering the select loop.
    tick(&cfg, &store, &registry, &policy, &health, bus.as_ref()).await;

    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => {
                info!("sink dispatcher: shutdown requested");
                return;
            }
            _ = interval.tick() => {
                tick(&cfg, &store, &registry, &policy, &health, bus.as_ref()).await;
            }
        }
    }
}

/// One drain attempt.
///
/// Rows are grouped by `sink_id` and each group runs as its own task, so
/// a sink that blocks (a slow SMTP relay, a wedged tunnel) delays only
/// its own queue. Within a group, rows stay sequential and in `id`
/// order, preserving per-sink retry ordering.
///
/// Each row is independent; we keep ticking even after a malformed row
/// so a single poison-pill can't wedge the queue. A panicking sink task
/// is caught at the join and logged rather than taking down the loop.
async fn tick(
    cfg: &SinkDispatcherConfig,
    store: &Arc<Store>,
    registry: &Arc<SinkRegistry>,
    policy: &Arc<dyn DeliveryPolicy>,
    health: &Arc<DispatcherHealth>,
    bus: Option<&Arc<dyn Bus>>,
) {
    health.mark_tick_started();

    let rows = match store.outbox_pending(cfg.batch_size).await {
        Ok(r) => r,
        Err(e) => {
            warn!(error = %e, "sink dispatcher: outbox_pending failed");
            // Not a completed drain — leave the liveness clock alone so a
            // persistently failing query still reads as a stall.
            return;
        }
    };

    let n_rows = rows.len();

    // BTreeMap keeps the per-sink spawn order deterministic, which keeps
    // test output stable; ordering across sinks is not otherwise
    // meaningful since they run concurrently.
    let mut by_sink: BTreeMap<String, Vec<OutboxRow>> = BTreeMap::new();
    for row in rows {
        by_sink.entry(row.sink_id.clone()).or_default().push(row);
    }

    debug!(
        n = n_rows,
        sinks = by_sink.len(),
        "sink dispatcher: draining batch"
    );

    let mut tasks = tokio::task::JoinSet::new();
    for (sink_id, sink_rows) in by_sink {
        let store = Arc::clone(store);
        let registry = Arc::clone(registry);
        let policy = Arc::clone(policy);
        let clips_dir = cfg.clips_dir.clone();
        let snapshots_dir = cfg.snapshots_dir.clone();
        let bus = bus.cloned();
        let deliver_timeout = cfg.deliver_timeout;
        tasks.spawn(async move {
            // Rows in a group are strictly sequential, and `tick` joins
            // every group before the next batch is fetched — so without a
            // budget a sink that times out on every row costs
            // `batch_size * deliver_timeout` (64 x 5 min) of tick wall
            // clock, and that is every *other* sink's next batch too.
            //
            // The budget is checked AFTER each row, so the first row
            // always runs (a group always makes progress) and a row that
            // starts just under the deadline still gets its full ceiling:
            // the real bound is two ceilings, not one. Cutting a row's
            // own timeout short to make it exactly one would turn a slow
            // but succeeding delivery into a retry, which is the cost
            // `DELIVER_TIMEOUT` is deliberately sized to avoid.
            //
            // This bounds tick *duration*; it does not give cross-sink
            // fairness. `outbox_pending`'s LIMIT is global, so a sink that
            // has just wedged can still own a whole batch and keep another
            // sink's rows out of it until its own pick up a
            // `next_attempt_at`. Rows left behind here are untouched and
            // still `pending`, so the next tick re-selects them and no row
            // is ever delivered twice.
            let budget = tokio::time::Instant::now() + deliver_timeout;
            let mut processed = 0u64;
            for row in sink_rows {
                process_row(
                    &store,
                    &registry,
                    &*policy,
                    clips_dir.as_deref(),
                    snapshots_dir.as_deref(),
                    bus.as_ref(),
                    deliver_timeout,
                    row,
                )
                .await;
                processed += 1;
                if tokio::time::Instant::now() >= budget {
                    debug!(
                        sink_id,
                        processed,
                        "sink dispatcher: sink group out of tick budget; \
                         remaining rows deferred to the next tick"
                    );
                    break;
                }
            }
            processed
        });
    }

    let mut processed = 0u64;
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(n) => processed += n,
            Err(e) => warn!(error = %e, "sink dispatcher: sink task failed"),
        }
    }

    health.mark_tick_completed(n_rows as u64, processed);
}

/// Reclaim the shared alert snapshot once every sink for this event has
/// reached a terminal outcome.
///
/// The JPEG at `<snapshots_dir>/<event_id>.jpg` is shared by every sink
/// that reads it (the cloud audit sink uploads it; the SureView email
/// sink attaches it). Deleting it per individual delivery races a slower
/// sink — e.g. an email sink that defers until the motion clip finalises
/// would find the file gone. So reclaim is centralised here and only
/// fires when no `pending` rows remain for the event. `None`
/// `snapshots_dir` disables reclaim entirely.
async fn reclaim_snapshot_if_drained(
    store: &Arc<Store>,
    snapshots_dir: Option<&std::path::Path>,
    event_id: &str,
) {
    let Some(dir) = snapshots_dir else {
        return;
    };
    match store.outbox_for_event(event_id).await {
        Ok(rows) => {
            if rows.iter().any(|r| r.status == OutboxStatus::Pending) {
                // Another sink still needs the snapshot; leave it.
                return;
            }
            let path = dir.join(format!("{event_id}.jpg"));
            match tokio::fs::remove_file(&path).await {
                Ok(()) => {
                    debug!(event = %event_id, "reclaimed alert snapshot");
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    debug!(event = %event_id, error = %e, "reclaim snapshot: remove_file failed");
                }
            }
        }
        Err(e) => {
            debug!(event = %event_id, error = %e, "reclaim snapshot: outbox_for_event failed");
        }
    }
}

/// Whether an alert is still young enough that a not-yet-available
/// clip might still resolve. Covers three transient conditions:
///
///   * the supervisor hasn't written the clip link yet (it does so a
///     few frames after enqueueing the outbox row);
///   * the recorder hasn't flushed the hot MP4 to disk yet;
///   * a disk-pressure eviction raced the clip close.
///
/// Past this window we stop waiting and deliver clip-less rather than
/// hold the alarm forever.
fn within_clip_grace(row: &OutboxRow) -> bool {
    within_grace(row, CLIP_LINK_GRACE_SECS)
}

/// Whether an alert is still young enough to keep waiting for its alert
/// clip to finish building. See [`ALERT_CLIP_BUILD_GRACE_SECS`].
fn within_alert_clip_grace(row: &OutboxRow) -> bool {
    within_grace(row, ALERT_CLIP_BUILD_GRACE_SECS)
}

/// Shared age test behind the two clip grace windows.
///
/// Age is measured from the outbox row's `created_at` — when the alert
/// was recorded — not from the event's `captured_at`. Both waits cover
/// work that starts after the row is written (the clip link a few
/// frames later; the alert-clip build, whose cap runs from its own
/// start), so measuring from the frame's capture time would shorten
/// each wait by the pipeline's capture-to-evaluation lag. `created_at`
/// is SQLite's whole-second `CURRENT_TIMESTAMP`, so a wait can end up to
/// one second early — a bound that does not grow with the lag, at the
/// same granularity as the dispatcher's one-second poll.
///
/// Since clip waits no longer consume the `attempts` budget (see
/// [`schedule_clip_wait`]), this wall-clock window is the ONLY thing
/// bounding a wait — so it must never be satisfiable indefinitely. A
/// `created_at` in the future (a clock stepped back after the row was
/// written) yields a negative age, which a naive `age < grace` test
/// would treat as "still young" forever, wedging the alarm until the
/// clock caught up.
///
/// Requiring a non-negative age closes that: a future-dated row is
/// treated as past its grace window and delivered immediately,
/// clip-less if need be. Shipping an alarm without a clip is always
/// preferable to never shipping it.
fn within_grace(row: &OutboxRow, grace_secs: i64) -> bool {
    let age = Utc::now().signed_duration_since(row.created_at);
    age >= chrono::Duration::zero() && age < chrono::Duration::seconds(grace_secs)
}

/// Process a single outbox row. Public so the test crate can drive
/// the state machine without booting `run_dispatcher`'s timer loop.
///
/// Order matters:
///
///   1. Re-hydrate the alert payload from `events.payload_json`.
///      A missing event row means a clip eviction cascaded —
///      terminal-dead, see module doc. Done first because the
///      policy needs `event.rule_id` and the sink needs the
///      payload to deliver; doing it once up front halves the
///      store traffic vs. fetching in two branches.
///   2. Policy gate. Suppressed verdict short-circuits HTTP
///      entirely and writes the suppression row directly.
///   3. Resolve the sink. A missing sink id is treated as `dead`:
///      the row points at a sink the operator has since deleted,
///      and retrying buys nothing.
///   4. Actual delivery.
#[allow(clippy::too_many_arguments)] // the dispatcher's whole per-row context
pub async fn process_row(
    store: &Arc<Store>,
    registry: &Arc<SinkRegistry>,
    policy: &dyn DeliveryPolicy,
    clips_dir: Option<&std::path::Path>,
    snapshots_dir: Option<&std::path::Path>,
    bus: Option<&Arc<dyn Bus>>,
    deliver_timeout: Duration,
    row: OutboxRow,
) {
    // Belt-and-suspenders: outbox_pending should already filter
    // these out, but a custom DeliveryPolicy or future scheduler
    // tweak shouldn't be able to land a non-pending row here.
    if row.status != OutboxStatus::Pending {
        warn!(
            outbox_id = row.id,
            status = ?row.status,
            "sink dispatcher: skipping non-pending row"
        );
        return;
    }

    let now = Utc::now();

    // (1) Re-hydrate the event. Missing → terminal-dead.
    let mut event = match store.get_event(&row.event_id).await {
        Ok(Some(ev)) => ev,
        Ok(None) => {
            mark_dead(
                store,
                snapshots_dir,
                bus,
                &row,
                format!("event {} missing (likely clip-evicted)", row.event_id),
            )
            .await;
            return;
        }
        Err(e) => {
            warn!(
                outbox_id = row.id,
                error = %e,
                "sink dispatcher: get_event failed; will retry"
            );
            schedule_retry(
                store,
                snapshots_dir,
                bus,
                &row,
                &format!("store error: {e}"),
            )
            .await;
            return;
        }
    };

    // (2) Policy gate. Uses event.rule_id for the per-rule cascade.
    if let DeliveryVerdict::Suppressed(reason) = policy.evaluate(&row, &event, now).await {
        if let Err(e) = store.outbox_mark_suppressed(row.id, reason).await {
            warn!(
                outbox_id = row.id,
                error = %e,
                "sink dispatcher: outbox_mark_suppressed failed"
            );
        }
        reclaim_snapshot_if_drained(store, snapshots_dir, &row.event_id).await;
        return;
    }

    // (3) Resolve the sink.
    let sink_id = match SinkId::parse(&row.sink_id) {
        Some(id) => id,
        None => {
            mark_dead(
                store,
                snapshots_dir,
                bus,
                &row,
                format!("malformed sink_id: {:?}", row.sink_id),
            )
            .await;
            return;
        }
    };
    let sink = match registry.get(&sink_id) {
        Some(s) => s,
        None => {
            mark_dead(
                store,
                snapshots_dir,
                bus,
                &row,
                format!("no sink registered for {}", row.sink_id),
            )
            .await;
            return;
        }
    };

    // (3.5) Clip resolution. Sinks that attach the surrounding motion
    // clip (e.g. SureView email with `attach_clip`) need the MP4 on
    // disk. The clip is linked to the event AFTER the alert fires and
    // only finishes recording once the post-roll window closes —
    // seconds after the outbox row was enqueued. So for a
    // clip-attaching sink we:
    //   * look up the event's linked clip_id;
    //   * if the clip is still recording (`ended_at IS NULL`),
    //     schedule a transient retry so we wait for the file to
    //     finalise rather than sending a clip-less alarm;
    //   * once closed, stamp the resolved absolute path onto
    //     `event.artifacts.clip` so the sink attaches it.
    // Events with no linked clip fall straight through (nothing to
    // wait for). `payload_json` never carried the clip path because
    // the event is serialised before the clip link, which is exactly
    // why this resolution has to happen here at delivery time.
    //
    // (3.5a) M-Alert-Clip resolution runs FIRST. The short, burned-in
    // alert clip is ready within ~post_secs, so a clip-attaching sink no
    // longer waits out the up-to-5-min motion clip. Only events armed
    // while `clips.alert_clips.enabled` carry an alert_clip_id; when one
    // is present we resolve it (ready → attach; building → transient
    // retry inside the grace window; failed/timed-out → clip-less) and
    // DO NOT fall back to the motion clip. When absent, the motion-clip
    // block (3.5b) below runs exactly as before.
    let mut motion_clip_fallback = true;
    if sink.wants_clip() && event.artifacts.clip.is_none() {
        match store.get_event_alert_clip(&row.event_id).await {
            Ok(Some(alert_clip)) => {
                motion_clip_fallback = false;
                if alert_clip.is_ready() {
                    if let Some(dir) = clips_dir {
                        let abs = dir.join(&alert_clip.path);
                        if tokio::fs::try_exists(&abs).await.unwrap_or(false) {
                            event.artifacts.clip = Some(abs.to_string_lossy().into_owned());
                        } else {
                            warn!(
                                outbox_id = row.id,
                                event_id = %row.event_id,
                                alert_clip_id = alert_clip.id,
                                path = %abs.display(),
                                "alert clip file absent on disk; delivering clip-less"
                            );
                        }
                    }
                } else if alert_clip.state == "failed" {
                    warn!(
                        outbox_id = row.id,
                        event_id = %row.event_id,
                        alert_clip_id = alert_clip.id,
                        "alert clip build failed; delivering clip-less"
                    );
                } else if within_alert_clip_grace(&row) {
                    // Still building — wait; the builder marks it
                    // ready/failed within build_timeout_secs. Waiting
                    // does not spend the delivery retry budget.
                    schedule_clip_wait(store, &row, "alert clip still building").await;
                    return;
                } else {
                    warn!(
                        outbox_id = row.id,
                        event_id = %row.event_id,
                        alert_clip_id = alert_clip.id,
                        state = %alert_clip.state,
                        "alert clip not ready within grace; delivering clip-less"
                    );
                }
            }
            Ok(None) => {
                // No alert clip linked — fall through to the motion clip.
            }
            Err(e) => {
                warn!(
                    outbox_id = row.id,
                    error = %e,
                    "sink dispatcher: get_event_alert_clip failed; will retry"
                );
                schedule_retry(
                    store,
                    snapshots_dir,
                    bus,
                    &row,
                    &format!("alert clip lookup: {e}"),
                )
                .await;
                return;
            }
        }
    }

    // (3.5b) Motion-clip fallback — the pre-existing behaviour, now gated
    // to run only when the event has NO alert clip (feature off).
    if sink.wants_clip() && event.artifacts.clip.is_none() && motion_clip_fallback {
        match store.get_event_clip_id(&row.event_id).await {
            Ok(Some(clip_id)) => match store.get_clip(clip_id).await {
                Ok(Some(clip)) => {
                    if clip.ended_at.is_none() {
                        schedule_clip_wait(
                            store,
                            &row,
                            &format!("clip {clip_id} still recording; awaiting post-roll close"),
                        )
                        .await;
                        return;
                    }
                    match (clips_dir, clip.hot_path.as_deref()) {
                        (Some(dir), Some(rel)) => {
                            let abs = dir.join(rel);
                            // Verify the file is actually on disk before
                            // stamping the path. The DB row can name a
                            // hot_path whose file is either not yet flushed
                            // by the recorder or was soft-evicted under disk
                            // pressure moments ago. Stamping a vanished path
                            // would let the sink's SMTP-time read silently
                            // drop the clip (the re-read eviction window).
                            if tokio::fs::try_exists(&abs).await.unwrap_or(false) {
                                event.artifacts.clip = Some(abs.to_string_lossy().into_owned());
                            } else if within_clip_grace(&row) {
                                schedule_clip_wait(
                                    store,
                                    &row,
                                    "clip hot file not yet on disk; awaiting recorder flush",
                                )
                                .await;
                                return;
                            } else {
                                debug!(
                                    outbox_id = row.id,
                                    clip_id,
                                    path = %abs.display(),
                                    "clip hot file absent after grace; delivering without clip"
                                );
                            }
                        }
                        _ => {
                            // Clip closed but no hot copy in the DB
                            // (soft-evicted to cold, or clips_dir unset).
                            // Cold lives only in the cloud — there is no
                            // local file to attach. Retry inside the grace
                            // window in case an eviction raced the close;
                            // after that, deliver clip-less rather than hold
                            // the alarm forever.
                            if clips_dir.is_some() && within_clip_grace(&row) {
                                schedule_clip_wait(
                                    store,
                                    &row,
                                    "clip has no hot path yet; awaiting recorder finalize",
                                )
                                .await;
                                return;
                            }
                            debug!(
                                outbox_id = row.id,
                                clip_id, "clip has no hot path; delivering without clip"
                            );
                        }
                    }
                }
                Ok(None) => {
                    debug!(
                        outbox_id = row.id,
                        clip_id, "linked clip row missing; delivering without clip"
                    );
                }
                Err(e) => {
                    warn!(
                        outbox_id = row.id,
                        error = %e,
                        "sink dispatcher: get_clip failed; will retry"
                    );
                    schedule_retry(
                        store,
                        snapshots_dir,
                        bus,
                        &row,
                        &format!("get_clip error: {e}"),
                    )
                    .await;
                    return;
                }
            },
            Ok(None) => {
                // No clip linked *yet*. The supervisor writes the clip
                // link a few frames after it enqueues the outbox row
                // (recorder.open has to run first), so a dispatcher tick
                // that lands in that window sees no link even though one
                // is imminent. Distinguish "link still pending" from
                // "this alert genuinely has no clip" by the event's age:
                // inside the grace window, retry; once it has elapsed the
                // link would certainly have been written, so deliver
                // clip-less rather than block the alarm forever.
                if within_clip_grace(&row) {
                    schedule_clip_wait(
                        store,
                        &row,
                        "clip link pending; awaiting supervisor clip link",
                    )
                    .await;
                    return;
                }
                debug!(
                    outbox_id = row.id,
                    "no clip linked within grace window; delivering without clip"
                );
            }
            Err(e) => {
                warn!(
                    outbox_id = row.id,
                    error = %e,
                    "sink dispatcher: get_event_clip_id failed; will retry"
                );
                schedule_retry(
                    store,
                    snapshots_dir,
                    bus,
                    &row,
                    &format!("clip lookup error: {e}"),
                )
                .await;
                return;
            }
        }
    }

    // (3.6) Camera name, for sinks that put it in operator-facing text.
    // The event carries only the numeric edge id, a SQLite rowid that
    // rarely matches the site's own camera numbering, so the current
    // configured name is looked up here, after any clip wait so a
    // waiting row does not repeat the read. Stamped on this row's own
    // copy of the event, never persisted. A failed lookup or a deleted
    // camera delivers with the id alone: naming the camera is not worth
    // delaying the alarm.
    if sink.wants_camera_name() {
        match store.camera_name(event.camera_id).await {
            Ok(Some(name)) => {
                event.context.insert(
                    crate::CAMERA_NAME_CONTEXT_KEY.to_string(),
                    serde_json::Value::String(name),
                );
            }
            Ok(None) => {}
            Err(e) => {
                warn!(
                    outbox_id = row.id,
                    camera_id = event.camera_id,
                    error = %e,
                    "sink dispatcher: camera name lookup failed; sending the camera id only"
                );
            }
        }
    }

    // (4) Actual delivery, bounded. A sink is not trusted to return:
    // `tick` joins every sink group before fetching the next batch, so an
    // unbounded `deliver()` future stops the whole drain loop and the
    // graceful-shutdown branch with it (issue #338). An elapse is reported as
    // `Transient` so the row takes the ordinary retry path below —
    // `attempts` climbs, `last_error` is written, backoff applies, and the
    // row eventually dead-letters. That is also the point of the bound: a
    // hang used to leave the row at `attempts = 0, last_error IS NULL`,
    // which is why fifteen days of outage produced no evidence anywhere.
    //
    // The ceiling can in principle fire after the peer has already taken
    // ownership of the alert, duplicating it on retry. That is the
    // pre-existing semantics of every transient failure here, and
    // `DELIVER_TIMEOUT` is sized so it takes a genuine fault to get there.
    let delivered = match tokio::time::timeout(deliver_timeout, sink.deliver(&event)).await {
        Ok(result) => result,
        Err(_elapsed) => {
            warn!(
                outbox_id = row.id,
                sink_id = %row.sink_id,
                timeout_ms = deliver_timeout.as_millis() as u64,
                "sink dispatcher: deliver() exceeded the delivery ceiling; \
                 cancelling it and retrying the row"
            );
            Err(SinkError::Transient(format!(
                "deliver() timed out after {}s",
                deliver_timeout.as_secs()
            )))
        }
    };

    match delivered {
        Ok(()) => {
            if let Err(e) = store.outbox_mark_sent(row.id).await {
                warn!(
                    outbox_id = row.id,
                    error = %e,
                    "sink dispatcher: outbox_mark_sent failed"
                );
            }
            reclaim_snapshot_if_drained(store, snapshots_dir, &row.event_id).await;
        }
        Err(SinkError::Permanent(msg)) => {
            // 4xx-class: don't burn retries on something that
            // will never succeed.
            report_first_failure(bus, &row).await;
            mark_dead(store, snapshots_dir, bus, &row, format!("permanent: {msg}")).await;
        }
        Err(SinkError::Transient(msg)) => {
            report_first_failure(bus, &row).await;
            schedule_retry(
                store,
                snapshots_dir,
                bus,
                &row,
                &format!("transient: {msg}"),
            )
            .await;
        }
    }
}

/// Publish [`SinkDeliveryOutcome::FirstFailure`] iff this `deliver()` call
/// was the row's first. `attempts` is the pre-bump value the dispatcher
/// read with the row, so zero means nothing has been tried yet.
async fn report_first_failure(bus: Option<&Arc<dyn Bus>>, row: &OutboxRow) {
    if row.attempts == 0 {
        publish_outcome(bus, &row.sink_id, SinkDeliveryOutcome::FirstFailure).await;
    }
}

async fn schedule_retry(
    store: &Arc<Store>,
    snapshots_dir: Option<&std::path::Path>,
    bus: Option<&Arc<dyn Bus>>,
    row: &OutboxRow,
    msg: &str,
) {
    // `attempts + 1` is what the column will hold after
    // `outbox_mark_failed` bumps it; backoff_for takes the
    // post-bump value to schedule the next-try delay.
    let next_attempts = (row.attempts as u32).saturating_add(1);
    match backoff_for(next_attempts) {
        Some(delay) => {
            let next_at = Utc::now()
                + chrono::Duration::from_std(delay)
                    .unwrap_or_else(|_| chrono::Duration::seconds(60));
            if let Err(e) = store.outbox_mark_failed(row.id, msg, next_at).await {
                warn!(
                    outbox_id = row.id,
                    error = %e,
                    "sink dispatcher: outbox_mark_failed failed"
                );
            }
        }
        None => {
            // Retries exhausted.
            mark_dead(
                store,
                snapshots_dir,
                bus,
                row,
                format!("max retries exceeded ({msg})"),
            )
            .await;
        }
    }
}

/// Defer a row that is waiting on a local artifact, WITHOUT consuming
/// the delivery retry budget.
///
/// The `attempts` counter exists to bound how many times we hammer a
/// remote endpoint. Waiting for our own pipeline to finish writing a
/// clip is not a delivery attempt — no `deliver()` call happens — so
/// it must not spend that budget. Callers gate every clip wait on a
/// wall-clock grace window (`within_clip_grace` /
/// `within_alert_clip_grace`) measured from the row's `created_at`, which
/// is what bounds the wait; once the window elapses the caller falls
/// through and delivers clip-less.
///
/// Before this split, a slow alert-clip build (up to
/// `ALERT_CLIP_BUILD_GRACE_SECS`) burned five or six of the eight
/// attempts, leaving almost nothing for the SMTP/HTTP handoff — so a
/// single transient endpoint blip on top of a slow build killed an
/// alarm that should have been retried.
async fn schedule_clip_wait(store: &Arc<Store>, row: &OutboxRow, msg: &str) {
    let next_at = Utc::now() + chrono::Duration::seconds(CLIP_WAIT_POLL_SECS);
    if let Err(e) = store.outbox_mark_waiting(row.id, msg, next_at).await {
        warn!(
            outbox_id = row.id,
            error = %e,
            "sink dispatcher: outbox_mark_waiting failed"
        );
    }
}

async fn mark_dead(
    store: &Arc<Store>,
    snapshots_dir: Option<&std::path::Path>,
    bus: Option<&Arc<dyn Bus>>,
    row: &OutboxRow,
    msg: String,
) {
    if let Err(e) = store.outbox_mark_dead(row.id, &msg).await {
        warn!(
            outbox_id = row.id,
            error = %e,
            "sink dispatcher: outbox_mark_dead failed"
        );
    }
    publish_outcome(bus, &row.sink_id, SinkDeliveryOutcome::Dead).await;
    reclaim_snapshot_if_drained(store, snapshots_dir, &row.event_id).await;
}
