//! Storage safety floor — M2.1 Stage A (PR 4).
//!
//! Periodically samples free space under `clips_dir` and, when it
//! drops below the operator-set thresholds, takes two actions:
//!
//! 1. Flips `recorder.set_panic(true)` so no NEW clips are opened
//!    (in-flight clips still close cleanly — see
//!    [`crate::recorder::ClipRecorder`] in nexus-pipeline).
//! 2. Walks `cameras_with_clips` round-robin and deletes their
//!    oldest clip until either free space recovers past
//!    `low_watermark_pct + HYSTERESIS_PCT` or there are no clips
//!    left to evict.
//!
//! This is the *safety floor*. It is intentionally aggressive: when
//! the disk is hot, retention semantics get suspended in favour of
//! "do not lock the device". The retention sweeper (PR 6) is the
//! polite, configurable cousin that runs once a day in steady state.
//!
//! Design split for testability:
//!
//! * [`FreeSpaceProbe`] — trait. Real impl is [`StatvfsProbe`]
//!   under `cfg(unix)`. Tests use the inline `MockProbe`.
//! * [`WatermarkController`] — pure FSM. No I/O. All hysteresis
//!   logic lives here so it can be exhaustively tested.
//! * [`run_storage_safety`] — the background loop. Glues probe →
//!   controller → recorder + store + bus.
//!
//! The whole thing lives in nexus-engine (binary crate) because it
//! needs the wired Store / Recorder / Bus and nothing else
//! consumes it.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;
use nexus_bus::{topic, Bus, BusExt};
use nexus_pipeline::ClipRecorder;
use nexus_store::{motion::PressureDelete, Store};
use nexus_types::CameraId;
use serde::{Deserialize, Serialize};
use tokio::time::interval;
use tracing::{debug, error, info, warn};

/// How far above `low_watermark_pct` we have to climb before clearing
/// panic mode. Prevents flapping when eviction frees just enough to
/// dip back under the threshold.
pub const HYSTERESIS_PCT: u8 = 5;

/// Upload lag does not make recently finished footage disposable, even in panic.
const FINISHED_CLIP_GRACE_MINUTES: i64 = 30;

/// Under disk pressure the rolling host-metrics buffer is coarsened
/// hard: everything older than this is dropped outright (vs the
/// steady-state 24h/60min two-tier retention). The cloud console keeps
/// its own copy, so a tight local box need not hoard 24h of telemetry.
const PRESSURE_METRICS_KEEP: Duration = Duration::from_secs(2 * 60 * 60);

/// Max alert clips / orphan snapshots reclaimed per pressure tick.
/// Bounds one tick so a large backlog can't monopolise the loop; the
/// next tick continues down the ladder (footage is still evicted last).
const PRESSURE_RECLAIM_BATCH: i64 = 64;

/// Chunks (of [`PRESSURE_RECLAIM_BATCH`] snapshots) one ladder step may
/// examine before moving on. Bounds a step to a few hundred filenames in
/// memory and DB lookups; the cursor resumes where it stopped.
const SNAPSHOT_CHUNKS_PER_STEP: usize = 8;

/// Sweeps one ladder step may run while none frees anything and the scan
/// is incomplete (16 x 512 = 8192 names). Past it the step falls through
/// to footage so the disk-safety deadline stays bounded.
const SNAPSHOT_SWEEPS_PER_STEP: usize = 16;

/// A rowless snapshot younger than this is pending publication: the
/// supervisor writes the JPEG before it commits the `events` row.
const SNAPSHOT_PUBLISH_GRACE: Duration = Duration::from_secs(120);

/// Max reclaim ladder steps run in a single sample tick. A single
/// step per tick can't keep up with a fleet ingesting many clips per
/// sample interval, so we drain a bounded batch each tick. The cap
/// keeps one tick's work bounded; the next tick resumes if still under
/// pressure.
pub(crate) const MAX_RECLAIM_STEPS_PER_TICK: u32 = 64;

/// Within a reclaim batch, re-probe free space every N steps so we
/// stop as soon as the disk recovers instead of over-evicting the full
/// batch.
const RECLAIM_REPROBE_EVERY: u32 = 8;

#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[cfg(unix)]
    #[error("statvfs: {0}")]
    Statvfs(#[from] nix::errno::Errno),
}

/// What the watermark sampler asks the OS for. Returns the percent
/// of bytes FREE under the path (0..=100).
#[async_trait]
pub trait FreeSpaceProbe: Send + Sync {
    async fn free_pct(&self) -> Result<f32, ProbeError>;
}

/// Real implementation. Reads `statvfs(path)` and returns
/// `bavail * frsize / (blocks * frsize) * 100` — i.e. the percent
/// of *user-available* bytes free, NOT raw free-bytes (those count
/// reserved-for-root space).
#[cfg(unix)]
pub struct StatvfsProbe {
    pub path: PathBuf,
}

#[cfg(unix)]
#[async_trait]
impl FreeSpaceProbe for StatvfsProbe {
    async fn free_pct(&self) -> Result<f32, ProbeError> {
        // statvfs is blocking (single syscall, but blocking). Run on
        // the blocking pool so we don't stall the runtime.
        let path = self.path.clone();
        let stat = tokio::task::spawn_blocking(move || nix::sys::statvfs::statvfs(path.as_path()))
            .await
            .map_err(|e| ProbeError::Io(std::io::Error::other(format!("spawn_blocking: {e}"))))??;
        let blocks = stat.blocks() as f64;
        let avail = stat.blocks_available() as f64;
        if blocks <= 0.0 {
            return Ok(0.0);
        }
        Ok(((avail / blocks) * 100.0) as f32)
    }
}

/// Non-unix fallback: never reports low space. Logs once at
/// construction so operators see why no eviction is happening.
#[cfg(not(unix))]
pub struct StatvfsProbe {
    pub path: PathBuf,
}

#[cfg(not(unix))]
#[async_trait]
impl FreeSpaceProbe for StatvfsProbe {
    async fn free_pct(&self) -> Result<f32, ProbeError> {
        Ok(100.0)
    }
}

#[cfg(not(unix))]
impl StatvfsProbe {
    pub fn warn_once_about_platform(&self) {
        warn!(
            path = %self.path.display(),
            "watermark sampler is a no-op on this platform; clips_dir will fill until manually cleaned"
        );
    }
}

// ---------------------------------------------------------------------------
// Watermark FSM
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatermarkLevel {
    Ok,
    Low,
    Panic,
}

impl WatermarkLevel {
    fn as_u8(self) -> u8 {
        match self {
            WatermarkLevel::Ok => 0,
            WatermarkLevel::Low => 1,
            WatermarkLevel::Panic => 2,
        }
    }
    fn from_u8(v: u8) -> Self {
        match v {
            0 => WatermarkLevel::Ok,
            1 => WatermarkLevel::Low,
            _ => WatermarkLevel::Panic,
        }
    }
}

/// Cheap-to-clone shared signal of the current watermark level,
/// surfaced for the M2.2 Phase 4 cold-read cache: cache jobs read
/// [`WatermarkSignal::level`] before starting and `select!` on
/// [`WatermarkSignal::pressure_notified`] mid-stream so an in-flight
/// rehydrate is cancelled when the disk tips into Low or Panic.
///
/// Internally an `AtomicU8` (lock-free read on the hot path) and a
/// `tokio::sync::Notify` that is `notify_waiters()`-pinged ONLY on
/// transitions INTO Low or Panic. Recovery transitions are silent —
/// readers re-check `level()` next time.
#[derive(Clone, Default)]
pub struct WatermarkSignal {
    inner: Arc<WatermarkSignalInner>,
}

#[derive(Default)]
struct WatermarkSignalInner {
    level: std::sync::atomic::AtomicU8,
    pressure: tokio::sync::Notify,
    /// Free-space percentage as milli-percent (`free_pct * 1000`,
    /// rounded) so it fits an `AtomicU32` without a lock. ADR-075 Tier
    /// 2 — the cloud tunnel publisher reads this alongside `level()`
    /// to build the `bus_event` payload; the cold-read cache never
    /// touches it.
    free_pct_millis: std::sync::atomic::AtomicU32,
}

impl WatermarkSignal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Current level. Lock-free.
    pub fn level(&self) -> WatermarkLevel {
        WatermarkLevel::from_u8(self.inner.level.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// `true` iff the disk is healthy enough to start new cold-read
    /// cache work. Convenience wrapper.
    pub fn is_ok(&self) -> bool {
        matches!(self.level(), WatermarkLevel::Ok)
    }

    /// Future that resolves the next time the level transitions
    /// into Low or Panic. Use in `select!` arms to cancel
    /// long-running cache jobs.
    pub async fn pressure_notified(&self) {
        self.inner.pressure.notified().await
    }

    /// Update the stored level and wake any pressure waiters when
    /// the new level is Low or Panic. Called by
    /// [`run_storage_safety`] after every `observe()`. Public
    /// only because tests construct + drive the signal directly.
    pub fn set(&self, level: WatermarkLevel) {
        let prev = self
            .inner
            .level
            .swap(level.as_u8(), std::sync::atomic::Ordering::Release);
        if level != WatermarkLevel::Ok && WatermarkLevel::from_u8(prev) != level {
            // Edge-trigger waiters only on Ok→Low, Ok→Panic, or
            // Low→Panic — repeating the same non-Ok level is a
            // steady state and shouldn't re-wake.
            self.inner.pressure.notify_waiters();
        }
    }

    /// Current free-space percentage, milli-percent-rounded (see
    /// [`Self::set_free_pct`]). ADR-075 Tier 2's `pump_storage_events`
    /// reads this — alongside [`Self::level`] — on every (re)connect so
    /// the published watermark state is never stale-by-construction.
    pub fn free_pct(&self) -> f32 {
        self.inner
            .free_pct_millis
            .load(std::sync::atomic::Ordering::Relaxed) as f32
            / 1000.0
    }

    /// Record the latest observed free-space percentage. Called
    /// alongside [`Self::set`] from [`run_storage_safety`]'s sample
    /// loop — every tick, not only on transitions, so
    /// [`Self::free_pct`] is never more than one `sample_interval`
    /// stale.
    pub fn set_free_pct(&self, free_pct: f32) {
        let millis = (free_pct * 1000.0).round().clamp(0.0, u32::MAX as f32) as u32;
        self.inner
            .free_pct_millis
            .store(millis, std::sync::atomic::Ordering::Relaxed);
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Transition {
    /// No level change this tick.
    Stable,
    /// Crossed into a more-severe level.
    Entered(WatermarkLevel),
    /// Recovered to a less-severe level.
    Exited(WatermarkLevel),
}

/// Pure, deterministic FSM. Inputs: free%, low%, panic%. Output:
/// the current level + whether this tick changed it.
///
/// Hysteresis rules (the WHY for ops):
/// * Ok → Low when free <= low_pct.
/// * Low → Panic when free <= panic_pct.
/// * Panic → Low only when free >= low_pct + HYSTERESIS_PCT.
/// * Low → Ok only when free >= low_pct + HYSTERESIS_PCT.
///
/// The two recoveries use the SAME hysteresis floor on purpose:
/// the controller never re-enters a less-severe level just because
/// free pct nudged a hair above the threshold, which would make the
/// recorder-panic flag flap and the bus event re-fire.
#[derive(Debug, Clone)]
pub struct WatermarkController {
    low_pct: u8,
    panic_pct: u8,
    level: WatermarkLevel,
}

impl WatermarkController {
    pub fn new(low_pct: u8, panic_pct: u8) -> Self {
        debug_assert!(panic_pct <= low_pct, "panic_pct must be <= low_pct");
        Self {
            low_pct,
            panic_pct,
            level: WatermarkLevel::Ok,
        }
    }

    pub fn level(&self) -> WatermarkLevel {
        self.level
    }

    pub fn observe(&mut self, free_pct: f32) -> Transition {
        let recovery_floor = (self.low_pct + HYSTERESIS_PCT) as f32;
        let new_level = match self.level {
            WatermarkLevel::Ok => {
                if free_pct <= self.panic_pct as f32 {
                    WatermarkLevel::Panic
                } else if free_pct <= self.low_pct as f32 {
                    WatermarkLevel::Low
                } else {
                    WatermarkLevel::Ok
                }
            }
            WatermarkLevel::Low => {
                if free_pct <= self.panic_pct as f32 {
                    WatermarkLevel::Panic
                } else if free_pct >= recovery_floor {
                    WatermarkLevel::Ok
                } else {
                    WatermarkLevel::Low
                }
            }
            WatermarkLevel::Panic => {
                if free_pct >= recovery_floor {
                    // Skip past Low and go straight to Ok if we have
                    // climbed far enough. Otherwise drop one notch.
                    WatermarkLevel::Ok
                } else if free_pct > self.panic_pct as f32 {
                    WatermarkLevel::Low
                } else {
                    WatermarkLevel::Panic
                }
            }
        };

        if new_level == self.level {
            Transition::Stable
        } else {
            let trans = if Self::severity(new_level) > Self::severity(self.level) {
                Transition::Entered(new_level)
            } else {
                Transition::Exited(new_level)
            };
            self.level = new_level;
            trans
        }
    }

    fn severity(l: WatermarkLevel) -> u8 {
        match l {
            WatermarkLevel::Ok => 0,
            WatermarkLevel::Low => 1,
            WatermarkLevel::Panic => 2,
        }
    }
}

// ---------------------------------------------------------------------------
// Bus payload
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoragePanicEvent {
    pub level: WatermarkLevel,
    pub free_pct: f32,
    pub low_pct: u8,
    pub panic_pct: u8,
    pub clips_dir: PathBuf,
}

// ---------------------------------------------------------------------------
// Background task
// ---------------------------------------------------------------------------

/// Configuration plumbed in from `RuntimeConfig.clips`.
#[derive(Debug, Clone)]
pub struct StorageSafetyConfig {
    pub clips_dir: PathBuf,
    /// Where alert snapshots (`<event_id>.jpg`) live. The pressure
    /// ladder reaps orphaned snapshots (event already cascade-deleted)
    /// from here. `None` disables the snapshot sweep.
    pub snapshots_dir: Option<PathBuf>,
    pub low_watermark_pct: u8,
    pub panic_watermark_pct: u8,
    pub sample_interval: Duration,
}

/// Run the watermark sampler + eviction loop until the runtime
/// shuts down. Spawned by `nexus-engine::main` once the store +
/// recorder + bus are wired. Returns only on probe error or when
/// the runtime is dropped.
///
/// `signal` is the shared [`WatermarkSignal`] read by the M2.2
/// cold-read cache to gate rehydrate jobs. The loop updates it
/// after every `observe()`; tests that don't care about the signal
/// can pass `WatermarkSignal::new()` (a fresh, ignored handle).
pub async fn run_storage_safety(
    cfg: StorageSafetyConfig,
    probe: Arc<dyn FreeSpaceProbe>,
    recorder: Arc<dyn ClipRecorder>,
    store: Arc<Store>,
    bus: Arc<dyn Bus>,
    signal: WatermarkSignal,
) -> Result<()> {
    info!(
        clips_dir = %cfg.clips_dir.display(),
        low_pct = cfg.low_watermark_pct,
        panic_pct = cfg.panic_watermark_pct,
        interval_secs = cfg.sample_interval.as_secs(),
        "storage safety loop starting"
    );

    let mut controller = WatermarkController::new(cfg.low_watermark_pct, cfg.panic_watermark_pct);
    let mut tick = interval(cfg.sample_interval);
    // First tick fires immediately so we don't wait a whole interval
    // before noticing a disk that booted already-full.
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut rr_cursor = EvictionCursor::default();
    let mut snapshot_cursor = String::new();
    loop {
        tick.tick().await;
        let free_pct = match probe.free_pct().await {
            Ok(p) => p,
            Err(e) => {
                error!(error = %e, "free-space probe failed; assuming Ok this tick");
                continue;
            }
        };
        if controller.level() == WatermarkLevel::Ok {
            // A new low-disk episode scans before it touches unique footage.
            rr_cursor.orphan_scan_after = None;
            rr_cursor.scan_ended_tick = false;
        }
        let trans = controller.observe(free_pct);
        debug!(free_pct, level = ?controller.level(), ?trans, "watermark tick");

        // Mirror the new level into the shared signal for the cold-
        // read cache. Cheap atomic store; only wakes pressure
        // waiters on Ok→Low / Ok→Panic / Low→Panic transitions.
        // ADR-075 Tier 2: also mirror free_pct so pump_storage_events
        // can republish current state on reconnect without a probe.
        signal.set(controller.level());
        signal.set_free_pct(free_pct);

        match trans {
            Transition::Entered(WatermarkLevel::Panic) => {
                recorder.set_panic(true);
                warn!(
                    free_pct,
                    low_pct = cfg.low_watermark_pct,
                    panic_pct = cfg.panic_watermark_pct,
                    "PANIC: storage below panic_watermark_pct — refusing new clips + evicting"
                );
                publish_storage_event(&bus, &cfg, controller.level(), free_pct).await;
            }
            Transition::Exited(WatermarkLevel::Ok) => {
                recorder.set_panic(false);
                info!(free_pct, "storage recovered to Ok — clearing panic flag");
                publish_storage_event(&bus, &cfg, controller.level(), free_pct).await;
            }
            Transition::Entered(WatermarkLevel::Low) | Transition::Exited(WatermarkLevel::Low) => {
                publish_storage_event(&bus, &cfg, controller.level(), free_pct).await;
            }
            _ => {}
        }

        // One-shot per pressure episode: the moment we tip into
        // Low/Panic, reclaim the cheapest SQLite bloat. WAL truncate
        // returns freed pages to the FS; the metrics prune drops all
        // but the last couple of hours of the rolling host-metrics
        // buffer. Both are idempotent no-ops once done, so gating on
        // the *transition* (not the level) runs them once per episode
        // rather than every tick.
        if matches!(
            trans,
            Transition::Entered(WatermarkLevel::Low | WatermarkLevel::Panic)
        ) {
            run_pressure_oneshot(&store).await;
        }

        // Reclaim ladder: at Low or Panic, reclaim the cheapest,
        // most-disposable bytes FIRST and only fall through to
        // deleting the operator's camera footage when nothing cheaper
        // remains. Each ladder step is bounded, but a SINGLE step per
        // tick can't keep up with a busy fleet (many cameras ingesting
        // faster than one clip / sample_interval evicts), so the disk
        // creeps toward panic and never recovers. Drain a bounded
        // BATCH per tick instead: keep stepping until the ladder is
        // exhausted (`Ok(false)`), a per-tick cap is hit, or a periodic
        // re-probe shows free space climbed back out of the pressure
        // band. The cap keeps one tick's work bounded.
        if matches!(
            controller.level(),
            WatermarkLevel::Low | WatermarkLevel::Panic
        ) {
            for step in 0..MAX_RECLAIM_STEPS_PER_TICK {
                match pressure_reclaim(&cfg, &store, &bus, &mut rr_cursor, &mut snapshot_cursor)
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => break, // ladder exhausted this tick
                    Err(e) => {
                        warn!(error = %e, "pressure reclaim step failed");
                        break;
                    }
                }
                // Re-probe periodically so we stop as soon as free
                // space recovers, rather than over-evicting a full
                // batch every tick.
                if step % RECLAIM_REPROBE_EVERY == RECLAIM_REPROBE_EVERY - 1 {
                    if let Ok(p) = probe.free_pct().await {
                        let lvl = controller.observe(p);
                        signal.set(controller.level());
                        signal.set_free_pct(p);
                        if matches!(lvl, Transition::Exited(WatermarkLevel::Ok)) {
                            recorder.set_panic(false);
                            info!(free_pct = p, "storage recovered to Ok during reclaim batch");
                            publish_storage_event(&bus, &cfg, controller.level(), p).await;
                        }
                        if controller.level() == WatermarkLevel::Ok {
                            break;
                        }
                    }
                }
            }
        }
    }
}

async fn publish_storage_event(
    bus: &Arc<dyn Bus>,
    cfg: &StorageSafetyConfig,
    level: WatermarkLevel,
    free_pct: f32,
) {
    let payload = StoragePanicEvent {
        level,
        free_pct,
        low_pct: cfg.low_watermark_pct,
        panic_pct: cfg.panic_watermark_pct,
        clips_dir: cfg.clips_dir.clone(),
    };
    if let Err(e) = bus.publish(topic::STORAGE_PANIC, &payload).await {
        warn!(error = %e, "failed to publish storage.panic event");
    }
}

/// One-shot SQLite reclaim, run once per pressure episode (on the
/// transition into Low/Panic). Cheap, non-footage, needs no scratch
/// space — safe even when the disk is already tight.
async fn run_pressure_oneshot(store: &Arc<Store>) {
    match store.checkpoint_wal_truncate().await {
        Ok(()) => debug!("pressure: WAL checkpoint (TRUNCATE) done"),
        Err(e) => warn!(error = %e, "pressure: wal_checkpoint(TRUNCATE) failed"),
    }
    let keep = chrono::Duration::from_std(PRESSURE_METRICS_KEEP)
        .unwrap_or_else(|_| chrono::Duration::hours(2));
    let cutoff_ms = (Utc::now() - keep).timestamp_millis();
    match store.prune_metrics_samples_older_than(cutoff_ms).await {
        Ok(0) => {}
        Ok(n) => info!(
            pruned = n,
            "pressure: aggressively pruned rolling metrics buffer"
        ),
        Err(e) => warn!(error = %e, "pressure: metrics prune failed"),
    }
}

/// One step down the pressure reclaim ladder, in strict priority
/// (cheapest / most-disposable first). Acts on the FIRST tier that has
/// something to reclaim and returns — so the operator's camera footage
/// (the final tier) is only touched once every cheaper tier is
/// exhausted this tick:
///
///   1. Delivered alert clips — grace dropped (cutoff = now); the
///      delivery-drained gate still protects in-flight evidence.
///   2. Orphaned alert snapshots — the event was already
///      cascade-deleted, so the `<event_id>.jpg` is dead weight.
///   3. Redundant motion copies — globally oldest first.
///   4. Files no row references, such as a removed camera's.
///   5. Grace-eligible unique footage — corrupt first, then round-robin.
///
/// Returns `Ok(true)` for reclamation or bounded candidate-search progress,
/// so the caller can continue after its periodic free-space probe. `Ok(false)`
/// means no further safe progress this tick.
async fn pressure_reclaim(
    cfg: &StorageSafetyConfig,
    store: &Arc<Store>,
    bus: &Arc<dyn Bus>,
    rr_cursor: &mut EvictionCursor,
    snapshot_cursor: &mut String,
) -> anyhow::Result<bool> {
    // Tier 1 — delivered alert clips, cold-grace dropped.
    let n = crate::alert_clip_evict::reclaim_evictable_alert_clips(
        store,
        &cfg.clips_dir,
        Utc::now(),
        PRESSURE_RECLAIM_BATCH,
    )
    .await;
    if n > 0 {
        info!(reclaimed = n, "pressure: reclaimed delivered alert clips");
        return Ok(true);
    }

    // Tier 2 — orphaned alert snapshots.
    if let Some(dir) = cfg.snapshots_dir.as_deref() {
        // Keep sweeping from the cursor until something is freed, the scan
        // wraps, or the budget is spent: footage is evicted only after that.
        let mut complete = false;
        for _ in 0..SNAPSHOT_SWEEPS_PER_STEP {
            let sweep = sweep_orphan_snapshots(store, dir, snapshot_cursor).await?;
            if sweep.reclaimed > 0 {
                info!(
                    reclaimed = sweep.reclaimed,
                    "pressure: reclaimed orphaned alert snapshots"
                );
                return Ok(true);
            }
            complete = sweep.complete;
            if complete {
                break;
            }
        }
        if !complete {
            // Not "nothing to reclaim": the cursor resumes on the next step.
            info!("pressure: snapshot sweep budget spent; resuming next step");
        }
    }

    // Redundant motion copies precede every destructive motion cleanup.
    evict_one(store, &cfg.clips_dir, bus, rr_cursor).await
}

/// Outcome of one [`sweep_orphan_snapshots`] step.
struct SnapshotSweep {
    reclaimed: usize,
    /// The scan reached the end of the directory (cursor wrapped). When
    /// false, more snapshots remain unexamined.
    complete: bool,
}

/// Reclaim alert-snapshot JPEGs whose `events` row no longer exists
/// (cascade-deleted with their clip). Each call makes ONE directory scan
/// that keeps the [`SNAPSHOT_CHUNKS_PER_STEP`] x [`PRESSURE_RECLAIM_BATCH`]
/// smallest names above `cursor` (the last name reaped; empty = start),
/// then checks them in 64-name DB chunks, so a stable prefix of live
/// snapshots cannot hide a later orphan. Memory stays at that bounded set.
// shortcut: one O(n) directory scan per step (names only, no stat), so a
// huge directory costs a readdir per step; upgrade to an on-disk index if
// snapshot directories reach millions of entries.
/// A snapshot for a live event, or one younger than
/// [`SNAPSHOT_PUBLISH_GRACE`] (pending its event row), is never touched.
/// The cursor moves only after a chunk was reaped without error.
async fn sweep_orphan_snapshots(
    store: &Arc<Store>,
    dir: &Path,
    cursor: &mut String,
) -> anyhow::Result<SnapshotSweep> {
    let limit = SNAPSHOT_CHUNKS_PER_STEP * PRESSURE_RECLAIM_BATCH as usize;
    let Some((names, more)) = scan_snapshot_names(dir, cursor, limit).await? else {
        cursor.clear();
        return Ok(SnapshotSweep {
            reclaimed: 0,
            complete: true,
        });
    };
    if names.is_empty() {
        cursor.clear();
        return Ok(SnapshotSweep {
            reclaimed: 0,
            complete: true,
        });
    }
    let names: Vec<String> = names.into_iter().collect();
    let mut reclaimed = 0;
    let mut chunks = names.chunks(PRESSURE_RECLAIM_BATCH as usize).peekable();
    while let Some(chunk) = chunks.next() {
        reclaimed += reap_orphan_chunk(store, dir, chunk.to_vec()).await?;
        let last = chunks.peek().is_none();
        if last && !more {
            cursor.clear();
            return Ok(SnapshotSweep {
                reclaimed,
                complete: true,
            });
        }
        if let Some(name) = chunk.last() {
            cursor.clone_from(name);
        }
        if reclaimed > 0 {
            break;
        }
    }
    Ok(SnapshotSweep {
        reclaimed,
        complete: false,
    })
}

/// Stream `dir` once and return the `limit` smallest `.jpg` stems greater
/// than `cursor`, plus whether more exist. `None` when `dir` is missing.
async fn scan_snapshot_names(
    dir: &Path,
    cursor: &str,
    limit: usize,
) -> anyhow::Result<Option<(std::collections::BTreeSet<String>, bool)>> {
    let mut rd = match tokio::fs::read_dir(dir).await {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut names = std::collections::BTreeSet::new();
    let mut more = false;
    while let Some(entry) = rd.next_entry().await? {
        let file_name = entry.file_name();
        let Some(stem) = file_name.to_str().and_then(|n| n.strip_suffix(".jpg")) else {
            continue;
        };
        if stem <= cursor {
            continue;
        }
        names.insert(stem.to_string());
        if names.len() > limit {
            names.pop_last();
            more = true;
        }
    }
    Ok(Some((names, more)))
}

/// Delete the orphans among `ids` (snapshot stems in `dir`); returns the
/// number removed.
async fn reap_orphan_chunk(
    store: &Arc<Store>,
    dir: &Path,
    ids: Vec<String>,
) -> anyhow::Result<usize> {
    let live = store.existing_event_ids(&ids).await?;
    let mut stale = Vec::new();
    for id in ids.into_iter().filter(|id| !live.contains(id)) {
        let path = dir.join(format!("{id}.jpg"));
        match tokio::fs::metadata(&path).await {
            Ok(m) => {
                // An unreadable mtime is treated as fresh: keep the file.
                let age = m.modified().ok().and_then(|t| t.elapsed().ok());
                if age.is_some_and(|a| a >= SNAPSHOT_PUBLISH_GRACE) {
                    stale.push(id);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!(path = %path.display(), error = %e, "pressure: snapshot stat failed"),
        }
    }
    // Re-confirm at deletion time: the row may have landed since the first lookup.
    let live = store.existing_event_ids(&stale).await?;
    let mut reclaimed = 0;
    for id in stale.into_iter().filter(|id| !live.contains(id)) {
        let path = dir.join(format!("{id}.jpg"));
        match tokio::fs::remove_file(&path).await {
            Ok(()) => {
                debug!(event = %id, "pressure: reclaimed orphan snapshot");
                reclaimed += 1;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!(path = %path.display(), error = %e, "pressure: snapshot unlink failed"),
        }
    }
    Ok(reclaimed)
}

/// Continuations survive the bounded work of a pressure step. Completed camera
/// scans reset so ownership release and newly eligible earlier rows are revisited.
#[derive(Default)]
pub(crate) struct EvictionCursor {
    camera: usize,
    pending_after: i64,
    quarantine_after: Option<(i64, nexus_store::ClipId)>,
    /// Earliest next orphan scan; `None` scans on the next step that needs one.
    orphan_scan_after: Option<tokio::time::Instant>,
    /// The last orphan scan ended its tick, so the next step must not scan again.
    scan_ended_tick: bool,
    hard_after: std::collections::BTreeMap<CameraId, (chrono::DateTime<Utc>, nexus_store::ClipId)>,
}

const PRESSURE_CANDIDATE_BATCH: i64 = 128;
/// Wait between orphan scans, as each walks the whole clip tree. Short, because
/// a camera removed meanwhile leaves files that should go before unique footage.
const ORPHAN_SCAN_WAIT: Duration = Duration::from_secs(60);

/// Global oldest-first redundant copies, then last-resort hard round-robin.
pub(crate) async fn evict_one(
    store: &Arc<Store>,
    clips_dir: &Path,
    bus: &Arc<dyn Bus>,
    rr_cursor: &mut EvictionCursor,
) -> anyhow::Result<bool> {
    let scope = PressureScope::new(store, clips_dir).await?;
    // Bound stale-pointer cleanup so cancellation and free-space probes continue.
    for _ in 0..128 {
        let Some(clip) = store
            .pressure_soft_candidates(&scope.handles, None, 1)
            .await?
            .pop()
        else {
            break;
        };
        let Ok(_guard) = store.clip_operation_lock(clip.id).try_write_owned() else {
            return Ok(false);
        };
        let Some(current) = store.get_clip(clip.id).await? else {
            continue;
        };
        if current.hot_path != clip.hot_path || current.cold_handle.is_none() {
            continue;
        }
        let abs = scope.clip_path(&clip)?;
        let bytes = match std::fs::metadata(&abs) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        match tokio::fs::remove_file(&abs).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                warn!(clip_id = clip.id, camera_id = clip.camera_id, error = %e,
                    path = %abs.display(), "soft-evict unlink blocked; preserving unique footage");
                return Ok(false);
            }
        }
        crate::retention::remove_stills(&abs).await;
        if store.clear_hot_pointer(clip.id).await? > 0 {
            let payload = serde_json::json!({
                "clip_id": clip.id, "camera_id": clip.camera_id,
                "cold_handle": clip.cold_handle, "cold_path": clip.cold_path,
                "freed_bytes": bytes,
            });
            if let Err(e) = bus.publish(topic::CLIP_HOT_EVICTED, &payload).await {
                warn!(error = %e, "publish CLIP_HOT_EVICTED failed");
            }
        }
        if bytes > 0 {
            return Ok(true);
        }
    }
    if !store
        .pressure_soft_candidates(&scope.handles, None, 1)
        .await?
        .is_empty()
    {
        return Ok(true);
    }
    // Resume already claimed footage before destroying another unique clip.
    // A failed unlink stays pending and blocks further claims on this disk.
    let mut pending = store
        .pending_clip_deletion_ids(rr_cursor.pending_after, 100)
        .await?;
    if pending.is_empty() && rr_cursor.pending_after != 0 {
        rr_cursor.pending_after = 0;
        pending = store.pending_clip_deletion_ids(0, 100).await?;
    }
    let pending_page_full = pending.len() == 100;
    for id in pending {
        rr_cursor.pending_after = id;
        let Ok(guard) = store.clip_operation_lock(id).try_write_owned() else {
            continue;
        };
        let Some(pending) = store.pending_clip_deletion(id).await? else {
            continue;
        };
        if !pending
            .clip
            .hot_handle
            .as_ref()
            .is_some_and(|handle| scope.handles.contains(handle))
        {
            continue;
        }
        scope.clip_path(&pending.clip)?;
        let step = crate::retention::continue_clip_deletion(store, clips_dir, id, &guard).await?;
        return Ok(step.child_rows > 0 || step.deleted || step.freed_bytes > 0);
    }
    if pending_page_full {
        return Ok(true);
    }
    rr_cursor.pending_after = 0;
    if store.has_pending_clip_deletions(&scope.handles).await? {
        return Ok(false);
    }
    // Waiting from here, not from the scan, lets reclaim run whatever the tick interval:
    // a lasting fault or a trickle of new orphans must not let the disk fill.
    if std::mem::take(&mut rr_cursor.scan_ended_tick) {
        rr_cursor.orphan_scan_after = Some(tokio::time::Instant::now() + ORPHAN_SCAN_WAIT);
    }
    // Removing a camera deletes its rows but not its files, so no query above sees them.
    if rr_cursor
        .orphan_scan_after
        .is_none_or(|at| at <= tokio::time::Instant::now())
    {
        // Read first: a purge that ends during the scan has just freed more files.
        let purging: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM deleted_cameras)")
            .fetch_one(store.pool())
            .await?;
        let min_age = crate::retention::ORPHAN_MIN_AGE;
        let swept = crate::retention::sweep_orphans_once(store, clips_dir, min_age).await;
        // Ending the tick makes the next one measure free space before unique footage.
        rr_cursor.scan_ended_tick = match swept {
            Ok(swept) if swept.orphans > 0 => {
                info!(
                    reclaimed = swept.orphans,
                    "pressure: reclaimed unreferenced files"
                );
                true
            }
            Ok(_) => purging,
            Err(e) => {
                warn!(error = %e, "pressure: orphan scan failed; will retry");
                true
            }
        };
        if rr_cursor.scan_ended_tick {
            return Ok(false);
        }
        rr_cursor.orphan_scan_after = Some(tokio::time::Instant::now() + ORPHAN_SCAN_WAIT);
    }
    let cutoff = Utc::now() - chrono::Duration::minutes(FINISHED_CLIP_GRACE_MINUTES);
    let quarantined = store
        .pressure_quarantined_candidates(
            cutoff,
            &scope.handles,
            rr_cursor.quarantine_after,
            PRESSURE_CANDIDATE_BATCH,
        )
        .await?;
    let quarantine_page_full = quarantined.len() == PRESSURE_CANDIDATE_BATCH as usize;
    for clip in quarantined {
        match hard_evict(store, &scope, bus, &clip, cutoff, "quarantined").await? {
            PressureDelete::Deleted { .. } => {
                rr_cursor.quarantine_after = None;
                return Ok(true);
            }
            PressureDelete::Pending => return Ok(false),
            PressureDelete::SoftAvailable => {
                rr_cursor.quarantine_after = None;
                return Ok(false);
            }
            PressureDelete::Owned | PressureDelete::Changed => {
                rr_cursor.quarantine_after = Some((clip.size_bytes, clip.id));
            }
        }
    }
    if quarantine_page_full {
        // Search is incomplete, not proof that healthy footage is the last resort.
        return Ok(true);
    }
    rr_cursor.quarantine_after = None;

    let cams: Vec<CameraId> = store.cameras_with_clips().await?;
    rr_cursor
        .hard_after
        .retain(|camera, _| cams.contains(camera));
    let mut remaining = PRESSURE_CANDIDATE_BATCH;
    let first_camera = rr_cursor.camera;
    for offset in 0..cams.len() {
        let idx = (first_camera + offset) % cams.len();
        let camera = cams[idx];
        let candidates = store
            .pressure_hard_candidates(
                camera,
                cutoff,
                &scope.handles,
                rr_cursor.hard_after.get(&camera).copied(),
                remaining,
            )
            .await?;
        let page_full = candidates.len() == remaining as usize;
        for clip in candidates {
            remaining -= 1;
            match hard_evict(store, &scope, bus, &clip, cutoff, "disk_pressure").await? {
                PressureDelete::Deleted { .. } => {
                    rr_cursor.hard_after.remove(&camera);
                    rr_cursor.camera = idx + 1;
                    return Ok(true);
                }
                PressureDelete::SoftAvailable | PressureDelete::Pending => return Ok(false),
                PressureDelete::Owned | PressureDelete::Changed => {
                    rr_cursor
                        .hard_after
                        .insert(camera, (clip.started_at, clip.id));
                }
            }
        }
        rr_cursor.camera = idx + 1;
        if !page_full {
            rr_cursor.hard_after.remove(&camera);
        }
        if remaining == 0 {
            // Resume this camera later, while giving the next camera its turn.
            return Ok(true);
        }
    }
    Ok(false)
}

async fn hard_evict(
    store: &Arc<Store>,
    scope: &PressureScope,
    bus: &Arc<dyn Bus>,
    clip: &nexus_store::ClipRow,
    cutoff: chrono::DateTime<Utc>,
    reason: &str,
) -> anyhow::Result<PressureDelete> {
    scope.clip_path(clip)?;
    let outcome = store
        .pressure_delete_clip(clip, cutoff, &scope.handles)
        .await?;
    let PressureDelete::Deleted { deleted, guard } = &outcome else {
        return Ok(outcome);
    };
    let step = crate::retention::continue_clip_deletion(store, &scope.root, clip.id, guard).await?;
    let freed = step.freed_bytes;
    info!(
        clip_id = clip.id,
        camera_id = clip.camera_id,
        reason,
        age_seconds = (Utc::now() - clip.started_at).num_seconds(),
        size_bytes = deleted.size_bytes,
        freed_bytes = freed,
        pressure = "below_low_watermark",
        child_rows = step.child_rows,
        physically_deleted = step.deleted,
        "pressure: claimed unique clip deletion"
    );
    let payload = serde_json::json!({
        "clip_id": clip.id, "camera_id": clip.camera_id,
        "freed_bytes": freed, "reason": reason,
    });
    if let Err(e) = bus.publish(topic::CLIP_HARD_EVICTED, &payload).await {
        warn!(error = %e, "publish CLIP_HARD_EVICTED failed");
    }
    Ok(outcome)
}

/// Hot paths already include USB mount_relpath; never join a backend root twice.
struct PressureScope {
    root: PathBuf,
    device: u64,
    handles: Vec<String>,
}

impl PressureScope {
    async fn new(store: &Store, clips_dir: &Path) -> anyhow::Result<Self> {
        let root = std::fs::canonicalize(clips_dir)?;
        let device = filesystem_device(&root)?;
        let mut scope = Self {
            root,
            device,
            handles: Vec::new(),
        };
        for backend in store.list_storage_backends().await? {
            let path = match backend.kind.as_str() {
                "local" => scope.root.clone(),
                "usb" => {
                    let cfg: serde_json::Value = serde_json::from_str(&backend.config_json)?;
                    let rel = cfg["mount_relpath"]
                        .as_str()
                        .ok_or_else(|| anyhow::anyhow!("USB backend has no mount_relpath"))?;
                    scope.relative_path(rel)?
                }
                _ => continue,
            };
            match filesystem_device(&path) {
                Ok(dev) if dev == device => scope.handles.push(backend.handle),
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(scope)
    }

    fn relative_path(&self, rel: &str) -> anyhow::Result<PathBuf> {
        anyhow::ensure!(
            !rel.is_empty()
                && Path::new(rel)
                    .components()
                    .all(|c| matches!(c, std::path::Component::Normal(_))),
            "unsafe hot path"
        );
        Ok(self.root.join(rel))
    }

    fn clip_path(&self, clip: &nexus_store::ClipRow) -> anyhow::Result<PathBuf> {
        let path = self.relative_path(
            clip.hot_path
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("missing hot path"))?,
        )?;
        let mut ancestor = path.as_path();
        loop {
            match std::fs::canonicalize(ancestor) {
                Ok(real) => {
                    anyhow::ensure!(real.starts_with(&self.root), "hot path escapes clip root");
                    anyhow::ensure!(
                        filesystem_device(&real)? == self.device,
                        "hot path is on another filesystem"
                    );
                    return Ok(path);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    ancestor = ancestor.parent().ok_or(e)?;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}

#[cfg(unix)]
fn filesystem_device(path: &Path) -> std::io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(std::fs::metadata(path)?.dev())
}

#[cfg(not(unix))]
fn filesystem_device(_path: &Path) -> std::io::Result<u64> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "filesystem identity unavailable",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- WatermarkController ---

    #[test]
    fn ok_to_low_at_low_pct() {
        let mut c = WatermarkController::new(15, 5);
        assert_eq!(c.observe(50.0), Transition::Stable);
        assert_eq!(c.observe(15.0), Transition::Entered(WatermarkLevel::Low));
        assert_eq!(c.level(), WatermarkLevel::Low);
    }

    #[test]
    fn low_to_panic_at_panic_pct() {
        let mut c = WatermarkController::new(15, 5);
        let _ = c.observe(15.0); // -> Low
        assert_eq!(c.observe(5.0), Transition::Entered(WatermarkLevel::Panic));
        assert_eq!(c.level(), WatermarkLevel::Panic);
    }

    #[test]
    fn panic_does_not_recover_until_above_low_plus_hysteresis() {
        let mut c = WatermarkController::new(15, 5);
        let _ = c.observe(2.0); // straight to Panic from Ok (free < panic)
        assert_eq!(c.level(), WatermarkLevel::Panic);
        // Bouncing right back to 6% (just above panic) shouldn't
        // fully recover — has to stay at Low at most.
        assert_eq!(c.observe(6.0), Transition::Exited(WatermarkLevel::Low));
        assert_eq!(c.level(), WatermarkLevel::Low);
        // Right at low_pct still stays in Low (recovery needs >= 20%).
        assert_eq!(c.observe(15.0), Transition::Stable);
        assert_eq!(c.level(), WatermarkLevel::Low);
        // Cross hysteresis floor -> Ok.
        assert_eq!(c.observe(20.0), Transition::Exited(WatermarkLevel::Ok));
    }

    #[test]
    fn ok_jumps_straight_to_panic_when_free_below_panic() {
        let mut c = WatermarkController::new(15, 5);
        assert_eq!(c.observe(3.0), Transition::Entered(WatermarkLevel::Panic));
    }

    #[test]
    fn panic_jumps_straight_to_ok_when_recovery_is_dramatic() {
        let mut c = WatermarkController::new(15, 5);
        let _ = c.observe(2.0); // Panic
        assert_eq!(c.observe(80.0), Transition::Exited(WatermarkLevel::Ok));
    }

    #[test]
    fn flapping_around_low_pct_stays_in_low_after_first_entry() {
        let mut c = WatermarkController::new(15, 5);
        assert_eq!(c.observe(15.0), Transition::Entered(WatermarkLevel::Low));
        // Bobbing in 16-19 stays Low (below recovery floor of 20).
        assert_eq!(c.observe(18.0), Transition::Stable);
        assert_eq!(c.observe(14.0), Transition::Stable);
        assert_eq!(c.observe(19.0), Transition::Stable);
    }

    // --- Probe ---

    #[cfg(unix)]
    #[tokio::test]
    async fn statvfs_probe_returns_sane_value_for_temp_dir() {
        let dir = tempfile::tempdir().unwrap();
        let probe = StatvfsProbe {
            path: dir.path().to_path_buf(),
        };
        let pct = probe.free_pct().await.unwrap();
        assert!(
            (0.0..=100.0).contains(&pct),
            "free pct should be in 0..=100, got {pct}"
        );
    }

    // --- End-to-end: panic -> evict -> recover ---

    use nexus_bus::BroadcastBus;
    use nexus_config::{CameraConfig, StoreConfig};
    use nexus_pipeline::{ClipRecorder, StubClipRecorder};
    use nexus_store::NewClip;
    use parking_lot::Mutex;
    use std::collections::VecDeque;
    use url::Url;

    /// Returns the next pre-programmed value each call. When the
    /// queue runs dry, repeats the last value forever — keeps the
    /// loop deterministic without panicking.
    struct MockProbe(Mutex<VecDeque<f32>>, Mutex<f32>);

    impl MockProbe {
        fn new(values: Vec<f32>) -> Self {
            let last = *values.last().unwrap_or(&50.0);
            Self(Mutex::new(values.into()), Mutex::new(last))
        }
    }

    #[async_trait]
    impl FreeSpaceProbe for MockProbe {
        async fn free_pct(&self) -> Result<f32, ProbeError> {
            let mut q = self.0.lock();
            if let Some(v) = q.pop_front() {
                *self.1.lock() = v;
                Ok(v)
            } else {
                Ok(*self.1.lock())
            }
        }
    }

    async fn build_store_with_camera() -> (Arc<Store>, tempfile::TempDir, PathBuf) {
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
        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "front".into(),
                ingest: nexus_config::CameraIngest {
                    url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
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
        let clips_dir = dir.path().join("clips");
        tokio::fs::create_dir_all(&clips_dir).await.unwrap();
        (store, dir, clips_dir)
    }

    /// Drives the full FSM: starts at 50% (Ok), drops to 2% (Panic
    /// + evict), recovers to 80% (back to Ok). Verifies recorder
    /// panic flag flips at each transition AND that an oldest clip
    /// got evicted in the panic tick.
    #[tokio::test]
    async fn watermark_panic_evict_recover_cycle() {
        let (store, _dir, clips_dir) = build_store_with_camera().await;
        let recorder: Arc<dyn ClipRecorder> =
            Arc::new(StubClipRecorder::new(store.clone(), clips_dir.clone()));
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));

        // Seed two clips so eviction has something to chew on.
        let id1 = store
            .open_clip(&NewClip {
                camera_id: 1,
                started_at: chrono::Utc::now() - chrono::Duration::hours(2),
                hot_path: "cam1/oldest.mp4".into(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        let id2 = store
            .open_clip(&NewClip {
                camera_id: 1,
                started_at: chrono::Utc::now() - chrono::Duration::hours(1),
                hot_path: "cam1/newer.mp4".into(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        for id in [id1, id2] {
            store
                .close_clip(
                    id,
                    &nexus_store::ClipClose {
                        ended_at: Utc::now() - chrono::Duration::minutes(45),
                        duration_ms: 1_000,
                        size_bytes: 1,
                        hot_path: None,
                        sha256: Some("ab".repeat(32)),
                    },
                )
                .await
                .unwrap();
        }
        // Materialise the on-disk files so the eviction's
        // remove_file actually has a target.
        tokio::fs::create_dir_all(clips_dir.join("cam1"))
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join("cam1/oldest.mp4"), b"x")
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join("cam1/newer.mp4"), b"x")
            .await
            .unwrap();

        let cfg = StorageSafetyConfig {
            clips_dir: clips_dir.clone(),
            snapshots_dir: None,
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
            sample_interval: Duration::from_millis(20),
        };
        // Tick 1: 50% -> Ok. Tick 2: 2% -> Panic + evict.
        // Tick 3: 80% -> Ok (clears panic). The MockProbe will
        // repeat 80.0 forever after that, so the loop stays Ok.
        let probe = Arc::new(MockProbe::new(vec![50.0, 2.0, 80.0])) as Arc<dyn FreeSpaceProbe>;

        let recorder_for_loop = recorder.clone();
        let store_for_loop = store.clone();
        let bus_for_loop = bus.clone();
        let handle = tokio::spawn(async move {
            let _ = run_storage_safety(
                cfg,
                probe,
                recorder_for_loop,
                store_for_loop,
                bus_for_loop,
                WatermarkSignal::new(),
            )
            .await;
        });

        // Wait for at least the panic tick to land. Recorder panic
        // flag goes true, then false again.
        let mut saw_panic = false;
        for _ in 0..200 {
            if recorder.is_panic() {
                saw_panic = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            saw_panic,
            "recorder.is_panic should have flipped true on the 2% tick"
        );

        // Then it should clear once the 80% tick lands.
        let mut saw_recover = false;
        for _ in 0..200 {
            if !recorder.is_panic() {
                saw_recover = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            saw_recover,
            "recorder.is_panic should have cleared on the 80% tick"
        );

        // Oldest clip must be gone (file + row). The newer clip
        // may or may not be — depends on timing; we only assert
        // the deterministic invariant.
        // Wait briefly for the eviction's DB delete to commit.
        let mut evicted = false;
        for _ in 0..200 {
            if !clips_dir.join("cam1/oldest.mp4").exists() {
                evicted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            evicted,
            "oldest clip file should have been evicted in the panic tick"
        );

        handle.abort();
    }

    /// Helper for the round-robin + crash-mid-eviction tests:
    /// build a store with three cameras and seed `(cam_id, count)`
    /// clips per camera, oldest-first. Returns a function that maps
    /// camera_id -> remaining clip count.
    async fn build_store_with_three_cams_and_clips(
        seeds: [(CameraId, usize); 3],
    ) -> (Arc<Store>, tempfile::TempDir, PathBuf) {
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
        tokio::fs::create_dir_all(&clips_dir).await.unwrap();
        let now = chrono::Utc::now() - chrono::Duration::hours(1);
        for (cam_id, count) in seeds {
            store
                .upsert_camera(&CameraConfig {
                    id: cam_id,
                    name: format!("cam{cam_id}"),
                    ingest: nexus_config::CameraIngest {
                        url: Url::parse(&format!("rtsp://127.0.0.1/stream{cam_id}")).unwrap(),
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
            tokio::fs::create_dir_all(clips_dir.join(format!("{cam_id}")))
                .await
                .unwrap();
            for i in 0..count {
                let path_rel = format!("{cam_id}/clip_{i:04}.mp4");
                let clip_id = store
                    .open_clip(&NewClip {
                        camera_id: cam_id,
                        // Older i = older started_at; oldest_clip_for_camera
                        // returns the smallest started_at first.
                        started_at: now - chrono::Duration::seconds((count - i) as i64 * 60),
                        hot_path: path_rel.clone(),
                        codec: "stub".into(),
                        container: "mp4".into(),
                        hot_handle: "local".into(),
                        frame_width: 960,
                        frame_height: 540,
                    })
                    .await
                    .unwrap();
                tokio::fs::write(clips_dir.join(&path_rel), b"x")
                    .await
                    .unwrap();
                // Close so `ended_at` is set. These fixtures stand in
                // for clips the recorder has already finished; leaving
                // them open would make them in-flight, and hard-evict
                // deliberately skips those (BUG-170).
                store
                    .close_clip(
                        clip_id,
                        &nexus_store::ClipClose {
                            ended_at: now,
                            duration_ms: 1000,
                            size_bytes: 1,
                            hot_path: Some(path_rel.clone()),
                            sha256: Some(format!("{cam_id:032x}{i:032x}")),
                        },
                    )
                    .await
                    .unwrap();
            }
        }
        (store, dir, clips_dir)
    }

    /// Audit fix #8: per-camera round-robin must be FAIR. Three
    /// cameras seeded with skewed clip counts (10, 5, 20) all lose
    /// exactly one clip per round of three eviction calls, no
    /// matter how lopsided the on-disk distribution is.
    #[tokio::test]
    async fn bounded_pressure_resumes_one_claim_without_overclaiming_unique_footage() {
        let (store, _dir, clips_dir) =
            build_store_with_three_cams_and_clips([(1, 2), (2, 0), (3, 0)]).await;
        let first = store.oldest_clip_for_camera(1).await.unwrap().unwrap();
        sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 1025) INSERT INTO motion_events (camera_id, clip_id, track_id, kind, captured_at, bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence) SELECT 1, ?, x, 'updated', '2026-01-01', 0, 0, 1, 1, 'person', 0.9 FROM n")
            .bind(first.id).execute(store.pool()).await.unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        assert!(evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap());
        assert!(clips_dir.join(first.hot_path.as_ref().unwrap()).exists());
        let pending = store
            .pending_clip_deletion(first.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.reason, "pressure");
        for _ in 0..8 {
            let claims: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clip_deletions")
                .fetch_one(store.pool())
                .await
                .unwrap();
            assert_eq!(
                claims, 1,
                "child progress is not permission to destroy another unique clip"
            );
            if store
                .pending_clip_deletion(first.id)
                .await
                .unwrap()
                .is_none()
            {
                break;
            }
            evict_one(&store, &clips_dir, &bus, &mut cursor)
                .await
                .unwrap();
        }
        assert!(store
            .pending_clip_deletion(first.id)
            .await
            .unwrap()
            .is_none());
        assert!(!clips_dir.join(first.hot_path.as_ref().unwrap()).exists());
        assert!(store.oldest_clip_for_camera(1).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn evict_one_round_robin_is_fair() {
        let (store, _dir, clips_dir) =
            build_store_with_three_cams_and_clips([(1, 10), (2, 5), (3, 20)]).await;

        async fn count_for(store: &Arc<Store>, cam: CameraId) -> i64 {
            store
                .per_camera_clip_stats()
                .await
                .unwrap()
                .into_iter()
                .find(|s| s.camera_id == cam)
                .map(|s| s.clip_count)
                .unwrap_or(0)
        }

        // Snapshot pre-eviction counts.
        let before = [
            count_for(&store, 1).await,
            count_for(&store, 2).await,
            count_for(&store, 3).await,
        ];
        assert_eq!(before, [10, 5, 20]);

        // Three eviction calls = one full round.
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        for _ in 0..3 {
            evict_one(&store, &clips_dir, &bus, &mut cursor)
                .await
                .unwrap();
        }
        let after = [
            count_for(&store, 1).await,
            count_for(&store, 2).await,
            count_for(&store, 3).await,
        ];
        assert_eq!(
            after,
            [9, 4, 19],
            "round-robin must drop exactly one clip per camera per round; got {after:?} from {before:?}"
        );

        // Run two more full rounds to confirm fairness holds even
        // after the cursor wraps.
        for _ in 0..6 {
            evict_one(&store, &clips_dir, &bus, &mut cursor)
                .await
                .unwrap();
        }
        let after_three = [
            count_for(&store, 1).await,
            count_for(&store, 2).await,
            count_for(&store, 3).await,
        ];
        assert_eq!(
            after_three,
            [7, 2, 17],
            "after 3 full rounds each camera should have lost exactly 3 clips; got {after_three:?}"
        );
    }

    /// Audit fix #1 + #8: the eviction is metadata-FIRST. Even if
    /// the file-unlink step "fails" (here we simulate by pointing
    /// the metadata at a nonexistent file), the metadata row MUST
    /// still be cascade-deleted. The orphan-file scanner reaps any
    /// genuinely-orphaned files on a later sweep.
    #[tokio::test]
    async fn evict_one_metadata_first_survives_missing_file() {
        let (store, _dir, clips_dir) =
            build_store_with_three_cams_and_clips([(1, 1), (2, 0), (3, 0)]).await;
        // Cam 1 has 1 clip; nuke its file BEFORE eviction to
        // simulate an externally-deleted clip whose row outlived
        // the bytes.
        let oldest = store.oldest_clip_for_camera(1).await.unwrap().unwrap();
        let abs = clips_dir.join(oldest.hot_path.as_deref().unwrap());
        assert!(abs.exists(), "fixture clip file must exist before nuke");
        tokio::fs::remove_file(&abs).await.unwrap();
        assert!(!abs.exists());

        // Run one eviction. The file-unlink will return NotFound
        // (logged at debug, swallowed). The metadata MUST be gone
        // regardless.
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();

        // Row is GONE.
        assert!(
            store.get_clip(oldest.id).await.unwrap().is_none(),
            "metadata-first eviction must cascade-delete the row even when the file unlink is a no-op"
        );
        // No leftover row for cam 1.
        let remaining = store.per_camera_clip_stats().await.unwrap();
        assert!(
            remaining.iter().find(|s| s.camera_id == 1).is_none()
                || remaining
                    .iter()
                    .find(|s| s.camera_id == 1)
                    .unwrap()
                    .clip_count
                    == 0,
            "cam 1 must have zero remaining clips after eviction; got {remaining:?}"
        );
    }

    // ---------------------------------------------------------------
    // B6 acceptance test — drive the *real* StatvfsProbe against an
    // operator-prepared low-disk filesystem (tmpfs on Linux,
    // hdiutil-backed RAM disk on macOS, or any small partition).
    //
    // Skipped by default. To run:
    //
    //   # Linux
    //   sudo mkdir -p /mnt/nexus-test-tmpfs
    //   sudo mount -t tmpfs -o size=64M tmpfs /mnt/nexus-test-tmpfs
    //   sudo chown $USER /mnt/nexus-test-tmpfs
    //   NEXUS_LOW_DISK_TEST_DIR=/mnt/nexus-test-tmpfs \
    //     cargo test -p nexus-engine -- --ignored \
    //       tmpfs_acceptance_panic_then_recover --nocapture
    //
    //   # macOS (creates an in-memory 64MB HFS+ disk)
    //   DEV=$(hdiutil attach -nomount ram://131072 | xargs)
    //   diskutil erasevolume HFS+ nexus-test "$DEV"
    //   NEXUS_LOW_DISK_TEST_DIR=/Volumes/nexus-test \
    //     cargo test -p nexus-engine -- --ignored \
    //       tmpfs_acceptance_panic_then_recover --nocapture
    //
    // The test refuses to run on a filesystem ≥ 1 GiB so a misset
    // env var can never fill someone's real disk.
    // ---------------------------------------------------------------

    /// Wall-clock budget for the panic / recovery transitions. The
    /// loop's sample interval is 200ms, so 3s gives us ~15 ticks of
    /// slack — more than enough on a busy CI runner without
    /// masking real bugs.
    const TMPFS_TRANSITION_BUDGET: Duration = Duration::from_secs(3);

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "requires NEXUS_LOW_DISK_TEST_DIR pointing at a small (<1 GiB) tmpfs / ramdisk"]
    async fn tmpfs_acceptance_panic_then_recover() {
        let Ok(raw) = std::env::var("NEXUS_LOW_DISK_TEST_DIR") else {
            eprintln!(
                "skip: set NEXUS_LOW_DISK_TEST_DIR=<small-tmpfs-mountpoint> to run this acceptance test"
            );
            return;
        };
        let test_dir = PathBuf::from(raw);
        assert!(
            test_dir.is_dir(),
            "{} must exist and be a directory",
            test_dir.display()
        );

        // Hard refuse on anything that looks like a real disk. tmpfs
        // / ramdisk for this test should be tens of MiB, not gigs.
        let stat0 = nix::sys::statvfs::statvfs(test_dir.as_path()).unwrap();
        let frag = stat0.fragment_size() as u64;
        let blocks = stat0.blocks() as u64;
        let avail_blocks = stat0.blocks_available() as u64;
        let total_bytes = blocks * frag;
        let avail_bytes = avail_blocks * frag;
        assert!(
            total_bytes < 1024 * 1024 * 1024,
            "NEXUS_LOW_DISK_TEST_DIR points at a {} byte fs; expected < 1 GiB so we don't fill a real disk",
            total_bytes
        );
        assert!(
            avail_bytes > 64 * 1024,
            "test fs needs at least 64 KiB free to seed the sentinel file; only {} bytes free",
            avail_bytes
        );

        // Spin up store + recorder + bus rooted at the test fs so
        // sqlite's WAL also lives on the small mount (matches the
        // production layout — clips_dir + db share a partition).
        let db_path = test_dir.join("nexus-acceptance.db");
        let _ = tokio::fs::remove_file(&db_path).await;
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
        let clips_dir = test_dir.join("acceptance-clips");
        let _ = tokio::fs::remove_dir_all(&clips_dir).await;
        tokio::fs::create_dir_all(&clips_dir).await.unwrap();

        let recorder: Arc<dyn ClipRecorder> =
            Arc::new(StubClipRecorder::new(store.clone(), clips_dir.clone()));
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
        let probe: Arc<dyn FreeSpaceProbe> = Arc::new(StatvfsProbe {
            path: test_dir.clone(),
        });

        // Sample fast so the test runs end-to-end in seconds.
        let cfg = StorageSafetyConfig {
            clips_dir: clips_dir.clone(),
            snapshots_dir: None,
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
            sample_interval: Duration::from_millis(200),
        };

        let recorder_for_loop = recorder.clone();
        let store_for_loop = store.clone();
        let bus_for_loop = bus.clone();
        let cfg_for_loop = cfg.clone();
        let probe_for_loop = probe.clone();
        let handle = tokio::spawn(async move {
            let _ = run_storage_safety(
                cfg_for_loop,
                probe_for_loop,
                recorder_for_loop,
                store_for_loop,
                bus_for_loop,
                WatermarkSignal::new(),
            )
            .await;
        });

        // Baseline: tmpfs is fresh, free pct should be > panic
        // threshold, and the recorder must not be in panic mode
        // after the first sample tick.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(
            !recorder.is_panic(),
            "recorder should NOT be panicked at baseline (free fs just mounted)"
        );

        // Flood the fs to <= 2% free. Reserve a small headroom
        // below total so the kernel's tmpfs accounting doesn't
        // refuse the write outright (we want the *engine* to
        // observe panic via statvfs, not get an ENOSPC mid-write).
        let sentinel_path = test_dir.join("nexus-acceptance.fill");
        let target_consume = avail_bytes.saturating_sub(total_bytes / 100); // leave ~1% headroom
        write_sentinel(&sentinel_path, target_consume).await;

        // Within one sample interval (with slack), the loop must
        // observe the new free% and flip the recorder.
        let panicked = wait_for(TMPFS_TRANSITION_BUDGET, || recorder.is_panic()).await;
        assert!(
            panicked,
            "recorder.is_panic() never became true after filling fs to <{}% within {:?}",
            cfg.panic_watermark_pct, TMPFS_TRANSITION_BUDGET
        );

        // Drop the sentinel — free space jumps back. Eviction may
        // also be running in the background and removing test
        // clips, but with no clips seeded it's a no-op.
        tokio::fs::remove_file(&sentinel_path).await.unwrap();
        let recovered = wait_for(TMPFS_TRANSITION_BUDGET, || !recorder.is_panic()).await;
        assert!(
            recovered,
            "recorder.is_panic() never cleared after freeing the sentinel within {:?}",
            TMPFS_TRANSITION_BUDGET
        );

        handle.abort();

        // Best-effort cleanup so the operator's tmpfs is left tidy
        // for the next run.
        let _ = tokio::fs::remove_dir_all(&clips_dir).await;
        let _ = tokio::fs::remove_file(&db_path).await;
        let _ = tokio::fs::remove_file(test_dir.join("nexus-acceptance.db-wal")).await;
        let _ = tokio::fs::remove_file(test_dir.join("nexus-acceptance.db-shm")).await;
    }

    /// Write `bytes` zeroes to `path`. Uses 1 MiB chunks so we
    /// don't allocate a giant buffer for multi-MiB sentinels.
    async fn write_sentinel(path: &Path, bytes: u64) {
        use tokio::io::AsyncWriteExt;
        let mut f = tokio::fs::File::create(path).await.unwrap();
        let chunk = vec![0u8; 1024 * 1024];
        let mut remaining = bytes;
        while remaining > 0 {
            let n = remaining.min(chunk.len() as u64) as usize;
            f.write_all(&chunk[..n]).await.unwrap();
            remaining -= n as u64;
        }
        f.flush().await.unwrap();
        // sync_all so statvfs sees the new occupancy on the next
        // sample. Without this the kernel may still be lazily
        // accounting the writes when the loop ticks.
        f.sync_all().await.unwrap();
    }

    /// Polls `pred` every 50ms up to `budget`. Returns whether the
    /// predicate ever returned true.
    async fn wait_for<F: Fn() -> bool>(budget: Duration, pred: F) -> bool {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            if pred() {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // ===================================================================
    // M2.2 — soft / hard eviction fork
    // ===================================================================

    use nexus_store::ClipColdMark;
    use tokio_stream::StreamExt as _;

    /// Helper: build a store + clips_dir, register a `lan-test`
    /// backend in `storage_backends`, then for `cam` open `count`
    /// clips. The first `cold_count` of them get a cold pointer
    /// stamped via `mark_cold_replicated` so they are eligible for
    /// soft-evict; the rest are hot-only and only the hard-evict
    /// path can touch them.
    async fn build_store_with_mixed_clips(
        cam: CameraId,
        cold_count: usize,
        hot_only_count: usize,
    ) -> (Arc<Store>, tempfile::TempDir, PathBuf) {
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
        tokio::fs::create_dir_all(&clips_dir).await.unwrap();
        store
            .upsert_camera(&CameraConfig {
                id: cam,
                name: format!("cam{cam}"),
                ingest: nexus_config::CameraIngest {
                    url: Url::parse(&format!("rtsp://127.0.0.1/stream{cam}")).unwrap(),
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
            .upsert_storage_backend("lan-test", "lan", "{\"root\":\"/tmp/unused\"}")
            .await
            .unwrap();
        tokio::fs::create_dir_all(clips_dir.join(format!("{cam}")))
            .await
            .unwrap();
        let now = chrono::Utc::now() - chrono::Duration::hours(1);
        let total = cold_count + hot_only_count;
        // Order them oldest-first so the cold-replicated ones are
        // the OLDEST — matching the natural replicator ordering
        // where older clips get cold-stamped first.
        for i in 0..total {
            let path_rel = format!("{cam}/clip_{i:04}.mp4");
            let clip_id = store
                .open_clip(&NewClip {
                    camera_id: cam,
                    started_at: now - chrono::Duration::seconds((total - i) as i64 * 60),
                    hot_path: path_rel.clone(),
                    codec: "stub".into(),
                    container: "mp4".into(),
                    hot_handle: "local".into(),
                    frame_width: 960,
                    frame_height: 540,
                })
                .await
                .unwrap();
            tokio::fs::write(clips_dir.join(&path_rel), b"x")
                .await
                .unwrap();
            // Close so ended_at is set (clips_pending_cold_upload
            // filters on ended_at IS NOT NULL — same gate the
            // replicator uses).
            store
                .close_clip(
                    clip_id,
                    &nexus_store::ClipClose {
                        ended_at: now,
                        duration_ms: 1000,
                        size_bytes: 1,
                        hot_path: Some(path_rel.clone()),
                        sha256: Some(format!("{:064x}", i)),
                    },
                )
                .await
                .unwrap();
            if i < cold_count {
                store
                    .mark_cold_replicated(
                        clip_id,
                        &ClipColdMark {
                            cold_handle: "lan-test".into(),
                            cold_path: path_rel.clone(),
                            cold_uploaded_at: now,
                        },
                    )
                    .await
                    .unwrap();
            }
        }
        (store, dir, clips_dir)
    }

    #[tokio::test]
    async fn global_soft_eviction_precedes_every_camera_hard_candidate() {
        for first_uploaded in [false, true] {
            let (store, _dir, clips_dir) = build_store_with_mixed_clips(
                1,
                usize::from(first_uploaded),
                usize::from(!first_uploaded),
            )
            .await;
            sqlx::query("UPDATE motion_clips SET started_at = ?1, ended_at = ?1 WHERE id = 1")
                .bind((Utc::now() - chrono::Duration::minutes(1)).to_rfc3339())
                .execute(store.pool())
                .await
                .unwrap();
            let mut camera = store.list_cameras().await.unwrap().remove(0);
            camera.id = 2;
            store.upsert_camera(&camera).await.unwrap();
            let old = store
                .open_clip(&NewClip {
                    camera_id: 2,
                    started_at: Utc::now() - chrono::Duration::days(5),
                    hot_path: "old.mp4".into(),
                    codec: "stub".into(),
                    container: "mp4".into(),
                    hot_handle: "local".into(),
                    frame_width: 960,
                    frame_height: 540,
                })
                .await
                .unwrap();
            store
                .mark_cold_replicated(
                    old,
                    &ClipColdMark {
                        cold_handle: "lan-test".into(),
                        cold_path: "old.mp4".into(),
                        cold_uploaded_at: Utc::now(),
                    },
                )
                .await
                .unwrap();
            tokio::fs::write(clips_dir.join("old.mp4"), b"old")
                .await
                .unwrap();
            let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
            assert!(
                evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                    .await
                    .unwrap()
            );
            assert!(
                store
                    .get_clip(old)
                    .await
                    .unwrap()
                    .unwrap()
                    .hot_path
                    .is_none(),
                "global oldest uploaded clip must be evicted first"
            );
            assert!(store.get_clip(1).await.unwrap().unwrap().hot_path.is_some());
        }
    }

    async fn quarantine_priority_fixture(blocker: &str) {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 3).await;
        sqlx::query(
            "UPDATE motion_clips SET cold_quarantined = 1, size_bytes = id * 100 WHERE id IN (2,3)",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let owner = if blocker == "owned" {
            Some(store.clip_operation_lock(3).read_owned().await)
        } else {
            None
        };
        match blocker {
            "recent" => {
                sqlx::query("UPDATE motion_clips SET ended_at = ? WHERE id = 3")
                    .bind(Utc::now().to_rfc3339())
                    .execute(store.pool())
                    .await
                    .unwrap();
            }
            "foreign" => {
                tokio::fs::create_dir_all(clips_dir.join("usb"))
                    .await
                    .unwrap();
                #[cfg(unix)]
                std::os::unix::fs::symlink("/dev", clips_dir.join("usb/foreign")).unwrap();
                store
                    .upsert_storage_backend(
                        "usb-foreign",
                        "usb",
                        r#"{"mount_relpath":"usb/foreign"}"#,
                    )
                    .await
                    .unwrap();
                sqlx::query("UPDATE motion_clips SET hot_handle = 'usb-foreign', hot_path = 'usb/foreign/never-created-nexus-clip.mp4' WHERE id = 3")
                    .execute(store.pool()).await.unwrap();
            }
            _ => {}
        }
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .unwrap()
        );
        assert!(
            store.get_clip(2).await.unwrap().is_none(),
            "smaller eligible quarantine must precede healthy loss when largest is {blocker}"
        );
        assert!(
            store.get_clip(1).await.unwrap().is_some(),
            "healthy footage must survive"
        );
        assert!(store.get_clip(3).await.unwrap().is_some());
        drop(owner);
    }

    #[tokio::test]
    async fn quarantine_selection_skips_recent_largest() {
        quarantine_priority_fixture("recent").await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn quarantine_selection_skips_foreign_largest() {
        quarantine_priority_fixture("foreign").await;
    }

    #[tokio::test]
    async fn quarantine_selection_skips_owned_largest() {
        quarantine_priority_fixture("owned").await;
    }

    #[tokio::test]
    async fn quarantine_selection_resumes_before_healthy_loss() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 131).await;
        sqlx::query(
            "UPDATE motion_clips SET cold_quarantined = 1, size_bytes = 1000 - id WHERE id > 1",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let mut owners = Vec::new();
        for id in 2..131 {
            owners.push(store.clip_operation_lock(id).read_owned().await);
        }
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        for _ in 0..3 {
            evict_one(&store, &clips_dir, &bus, &mut cursor)
                .await
                .unwrap();
            if store.get_clip(131).await.unwrap().is_none() {
                break;
            }
        }
        assert!(
            store.get_clip(131).await.unwrap().is_none(),
            "quarantine keyset must resume past owned page"
        );
        assert!(
            store.get_clip(1).await.unwrap().is_some(),
            "incomplete quarantine search must not fall through to healthy loss"
        );
    }

    #[tokio::test]
    async fn hard_selection_skips_owned_oldest() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 2).await;
        let _owner = store.clip_operation_lock(1).read_owned().await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .unwrap(),
            "one owned oldest must not block the only camera"
        );
        assert!(store.get_clip(1).await.unwrap().is_some());
        assert!(store.get_clip(2).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn hard_selection_resumes_beyond_owned_page() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 130).await;
        let mut owners = Vec::new();
        for id in 1..130 {
            owners.push(store.clip_operation_lock(id).read_owned().await);
        }
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        for _ in 0..3 {
            evict_one(&store, &clips_dir, &bus, &mut cursor)
                .await
                .unwrap();
        }
        assert!(
            store.get_clip(130).await.unwrap().is_none(),
            "bounded scans must resume past a full owned page"
        );
        assert!(store.get_clip(1).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn hard_selection_revisits_earlier_owner_after_completed_scan() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 130).await;
        let mut owners = Vec::new();
        for id in 1..=130 {
            owners.push(store.clip_operation_lock(id).read_owned().await);
        }
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        for _ in 0..2 {
            evict_one(&store, &clips_dir, &bus, &mut cursor)
                .await
                .unwrap();
        }
        drop(owners.remove(0));
        assert!(evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap());
        assert!(
            store.get_clip(1).await.unwrap().is_none(),
            "completed scan must revisit earlier newly unowned clips"
        );
    }

    #[tokio::test]
    async fn soft_unlink_failure_blocks_hard_loss() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 1, 1).await;
        let path = clips_dir.join("1/clip_0000.mp4");
        tokio::fs::remove_file(&path).await.unwrap();
        tokio::fs::create_dir(&path).await.unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            !evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .unwrap()
        );
        assert!(store.get_clip(1).await.unwrap().unwrap().hot_path.is_some());
        assert!(store.get_clip(2).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn missing_soft_file_clears_pointer_and_continues_to_next_redundant_copy() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 2, 1).await;
        tokio::fs::remove_file(clips_dir.join("1/clip_0000.mp4"))
            .await
            .unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .unwrap()
        );
        for id in [1, 2] {
            let row = store.get_clip(id).await.unwrap().unwrap();
            assert!(row.hot_path.is_none());
            assert!(row.cold_path.is_some());
        }
        assert!(store.get_clip(3).await.unwrap().is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn another_filesystem_does_not_supply_or_block_local_reclaim() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 1).await;
        assert_ne!(
            filesystem_device(&clips_dir).unwrap(),
            filesystem_device(Path::new("/dev")).unwrap()
        );
        tokio::fs::create_dir_all(clips_dir.join("usb"))
            .await
            .unwrap();
        std::os::unix::fs::symlink("/dev", clips_dir.join("usb/foreign")).unwrap();
        store
            .upsert_storage_backend("usb-foreign", "usb", r#"{"mount_relpath":"usb/foreign"}"#)
            .await
            .unwrap();
        let id = store
            .open_clip(&NewClip {
                camera_id: 1,
                started_at: Utc::now() - chrono::Duration::days(5),
                hot_path: format!(
                    "usb/foreign/nexus-test-nonexistent-{}.mp4",
                    uuid::Uuid::now_v7()
                ),
                hot_handle: "usb-foreign".into(),
                codec: "stub".into(),
                container: "mp4".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        store
            .mark_cold_replicated(
                id,
                &ClipColdMark {
                    cold_handle: "lan-test".into(),
                    cold_path: "foreign.mp4".into(),
                    cold_uploaded_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .unwrap()
        );
        assert!(store.get_clip(1).await.unwrap().is_none());
        assert!(store
            .get_clip(id)
            .await
            .unwrap()
            .unwrap()
            .hot_path
            .is_some());
    }

    #[tokio::test]
    async fn pressure_refuses_a_hot_path_outside_the_clip_root() {
        let (store, dir, clips_dir) = build_store_with_mixed_clips(1, 1, 0).await;
        let outside = dir.path().join("outside.mp4");
        tokio::fs::write(&outside, b"keep").await.unwrap();
        sqlx::query("UPDATE motion_clips SET hot_path = '../outside.mp4' WHERE id = 1")
            .execute(store.pool())
            .await
            .unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .is_err()
        );
        assert!(outside.exists(), "unsafe paths must never be unlinked");
    }

    #[tokio::test]
    async fn pressure_preserves_just_finished_clips() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 1).await;
        sqlx::query("UPDATE motion_clips SET ended_at = ? WHERE id = 1")
            .bind(Utc::now().to_rfc3339())
            .execute(store.pool())
            .await
            .unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            !evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .unwrap(),
            "finished clips need thirty minutes before unique footage destruction"
        );
        assert!(store.get_clip(1).await.unwrap().is_some());
    }

    /// Remove camera 1 after giving it a motion clip and an alert clip, and
    /// return their files. Its rows stay until [`purge_removed_camera`].
    async fn removed_camera_files(store: &Store, clips_dir: &Path) -> [PathBuf; 2] {
        let mut camera = store.list_cameras().await.unwrap().remove(0);
        camera.id = 1;
        store.upsert_camera(&camera).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO motion_clips(camera_id,started_at,ended_at,hot_handle,hot_path)
               VALUES (1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'local','1/motion.mp4');
             INSERT INTO alert_clips(camera_id,started_at,path,state)
               VALUES (1,CURRENT_TIMESTAMP,'alert/1/alert.mp4','ready');",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let files = ["1/motion.mp4", "alert/1/alert.mp4"].map(|rel| clips_dir.join(rel));
        for file in &files {
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, b"x").unwrap();
            age_snapshot(file);
        }
        store.delete_camera(1).await.unwrap();
        files
    }

    async fn purge_removed_camera(store: &Store, files: &[PathBuf; 2]) {
        while store.cleanup_camera_batch().await.unwrap() {}
        assert!(files.iter().all(|f| f.exists()), "the purge leaves files");
    }

    /// Leaves an aged stray file whenever it reports the given free space.
    struct StrayProbe(MockProbe, PathBuf, f32);

    #[async_trait]
    impl FreeSpaceProbe for StrayProbe {
        async fn free_pct(&self) -> Result<f32, ProbeError> {
            let pct = self.0.free_pct().await?;
            if pct == self.2 {
                std::fs::write(&self.1, b"x").unwrap();
                age_snapshot(&self.1);
            }
            Ok(pct)
        }
    }

    /// Driven through the loop: only the next tick's probe sees the freed space,
    /// and a second low-disk episode must scan first as well.
    #[tokio::test]
    async fn freed_orphans_are_measured_before_unique_footage_is_touched() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 3).await;
        let files = removed_camera_files(&store, &clips_dir).await;
        purge_removed_camera(&store, &files).await;
        let stray = clips_dir.join("2/stray.mp4");
        let cfg = StorageSafetyConfig {
            clips_dir: clips_dir.clone(),
            snapshots_dir: None,
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
            sample_interval: Duration::from_millis(20),
        };
        let run = run_storage_safety(
            cfg,
            Arc::new(StrayProbe(
                MockProbe::new(vec![10.0, 80.0, 10.0, 80.0]),
                stray.clone(),
                10.0,
            )),
            Arc::new(StubClipRecorder::new(store.clone(), clips_dir.clone())),
            store.clone(),
            Arc::new(BroadcastBus::new(64)),
            WatermarkSignal::new(),
        );
        let _ = tokio::time::timeout(Duration::from_secs(1), run).await;
        assert!(!stray.exists(), "the second episode did not scan");
        assert!(files.iter().all(|f| !f.exists()));
        let clips: i64 = store
            .per_camera_clip_stats()
            .await
            .unwrap()
            .iter()
            .map(|s| s.clip_count)
            .sum();
        assert_eq!(
            clips, 3,
            "unique footage was destroyed after the scan had freed the disk"
        );
    }

    /// An empty scan's wait must not carry into the next low-disk episode, even
    /// when the disk recovers in the middle of a reclaim batch.
    #[tokio::test]
    async fn a_new_low_disk_episode_scans_despite_a_recent_empty_scan() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 12).await;
        let cfg = StorageSafetyConfig {
            clips_dir: clips_dir.clone(),
            snapshots_dir: None,
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
            sample_interval: Duration::from_millis(20),
        };
        // The second reading is the re-probe after RECLAIM_REPROBE_EVERY evictions.
        let run = run_storage_safety(
            cfg,
            Arc::new(StrayProbe(
                MockProbe::new(vec![10.0, 80.0, 10.0, 80.0]),
                clips_dir.join("2/stray.mp4"),
                80.0,
            )),
            Arc::new(StubClipRecorder::new(store.clone(), clips_dir.clone())),
            store.clone(),
            Arc::new(BroadcastBus::new(64)),
            WatermarkSignal::new(),
        );
        let _ = tokio::time::timeout(Duration::from_secs(1), run).await;
        let clips: i64 = store
            .per_camera_clip_stats()
            .await
            .unwrap()
            .iter()
            .map(|s| s.clip_count)
            .sum();
        assert_eq!(
            clips,
            12 - RECLAIM_REPROBE_EVERY as i64,
            "the second episode evicted unique footage before scanning"
        );
    }

    #[tokio::test]
    async fn orphan_tier_waits_for_an_unfinished_camera_purge() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 1).await;
        let files = removed_camera_files(&store, &clips_dir).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        // The alert file is free at once; the motion file waits for its row.
        for _ in 0..2 {
            assert!(
                !evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                    .await
                    .unwrap()
            );
        }
        assert_eq!(files.each_ref().map(|f| f.exists()), [true, false]);
        while store.cleanup_camera_batch().await.unwrap() {}
        evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
            .await
            .unwrap();
        assert!(files.iter().all(|f| !f.exists()));
        assert!(store.get_clip(1).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn orphan_tier_spares_young_files_and_waits_for_uploaded_copies() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 1, 0).await;
        let files = removed_camera_files(&store, &clips_dir).await;
        purge_removed_camera(&store, &files).await;
        let young = clips_dir.join("2/young.mp4");
        std::fs::write(&young, b"x").unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        assert!(evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap());
        assert!(!clips_dir.join("2/clip_0000.mp4").exists());
        assert!(
            files.iter().all(|f| f.exists()),
            "redundant uploaded copies go first"
        );
        assert!(!evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap());
        assert!(files.iter().all(|f| !f.exists()));
        assert!(young.exists(), "a file may still be registering its row");
    }

    #[tokio::test]
    async fn empty_orphan_scan_is_not_repeated_within_the_cooldown() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 3).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        // A camera removed right after an empty scan must not wait long for the next.
        let wait = cursor.orphan_scan_after.unwrap() - tokio::time::Instant::now();
        assert!(wait <= Duration::from_secs(60), "waits {wait:?}");
        let stray = clips_dir.join("2/stray.mp4");
        std::fs::write(&stray, b"x").unwrap();
        age_snapshot(&stray);
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        assert!(
            stray.exists(),
            "walked the clip tree for every evicted clip"
        );
        assert!(!clips_dir.join("2/clip_0001.mp4").exists());
        cursor.orphan_scan_after = Some(tokio::time::Instant::now());
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        assert!(!stray.exists(), "the scan resumes after the cooldown");
        assert!(clips_dir.join("2/clip_0002.mp4").exists());
    }

    /// A scan that keeps failing must not stop reclaim: a full disk stops recording.
    #[tokio::test]
    async fn failed_orphan_scan_skips_one_step_then_evicts() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 1).await;
        sqlx::query("ALTER TABLE alert_clips RENAME COLUMN path TO broken")
            .execute(store.pool())
            .await
            .unwrap();
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        assert!(!evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap());
        assert!(store.get_clip(1).await.unwrap().is_some());
        // A tick interval longer than the retry wait has always outlasted it.
        cursor.orphan_scan_after = Some(tokio::time::Instant::now());
        assert!(evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap());
        assert!(store.get_clip(1).await.unwrap().is_none());
    }

    /// Files pass the minimum age one by one; each must not end another tick.
    #[tokio::test]
    async fn trickling_orphans_do_not_hold_off_reclaim() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 1).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        let stray = clips_dir.join("2/stray.mp4");
        for evicts in [false, true] {
            std::fs::write(&stray, b"x").unwrap();
            age_snapshot(&stray);
            assert_eq!(
                evict_one(&store, &clips_dir, &bus, &mut cursor)
                    .await
                    .unwrap(),
                evicts
            );
            assert_eq!(stray.exists(), evicts);
        }
        assert!(store.get_clip(1).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn removed_camera_files_are_reclaimed_before_unique_footage() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 1).await;
        let files = removed_camera_files(&store, &clips_dir).await;
        purge_removed_camera(&store, &files).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(
            !evict_one(&store, &clips_dir, &bus, &mut EvictionCursor::default())
                .await
                .unwrap()
        );
        assert!(
            clips_dir.join("2/clip_0000.mp4").exists()
                && store.get_clip(1).await.unwrap().is_some(),
            "unique footage was destroyed while unreferenced files remained"
        );
        assert!(files.iter().all(|f| !f.exists()));
    }

    /// SPEC-202 — a hard evict of a held clip is a pressure delete of a
    /// held clip, not a loss; a hard evict of a selected one is neither.
    #[tokio::test]
    async fn evict_one_counts_a_held_clip_as_a_pressure_delete() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 3).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let t0 = chrono::Utc::now() - chrono::Duration::minutes(1);
        store
            .write_cold_replica(
                None,
                0,
                nexus_store::UploadSelection::RuleMatches,
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let mut cursor = EvictionCursor::default();

        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        assert_eq!(store.held_pressure_deleted_since(t0).await.unwrap(), 1);

        let next = store
            .find_hard_evict_candidate(2, chrono::Utc::now())
            .await
            .unwrap()
            .unwrap();
        assert!(store.bump_clip_priority(next.id, 1).await.unwrap());
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        assert!(store.get_clip(next.id).await.unwrap().is_none());
        assert_eq!(store.held_pressure_deleted_since(t0).await.unwrap(), 1);
    }

    /// Soft-evict prefers cold-replicated clips: file is removed,
    /// the row + its motion_events stay (none here) and `hot_path`
    /// is cleared. The matching CLIP_HOT_EVICTED bus event fires
    /// exactly once.
    #[tokio::test]
    async fn evict_one_soft_evicts_cold_replicated_first() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 2, 1).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut sub = bus
            .subscribe::<serde_json::Value>(topic::CLIP_HOT_EVICTED)
            .await
            .unwrap();

        // Snapshot file paths and ids BEFORE the evict.
        let stats_before = store.per_camera_clip_stats().await.unwrap();
        let total_before = stats_before
            .iter()
            .find(|s| s.camera_id == 1)
            .unwrap()
            .clip_count;
        assert_eq!(total_before, 3, "fixture must seed 3 clips total");

        let mut cursor = EvictionCursor::default();
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();

        // The OLDEST cold-replicated clip (0) had its file removed.
        let oldest_path = clips_dir.join("1/clip_0000.mp4");
        assert!(
            !oldest_path.exists(),
            "soft-evict should have unlinked the oldest cold-replicated clip's file"
        );

        // Row count UNCHANGED — soft-evict preserves the row.
        let stats_after = store.per_camera_clip_stats().await.unwrap();
        let total_after = stats_after
            .iter()
            .find(|s| s.camera_id == 1)
            .unwrap()
            .clip_count;
        assert_eq!(
            total_after, total_before,
            "soft-evict must NOT delete the row"
        );

        // The row's hot_path is now NULL.
        let clip_after = store
            .find_hard_evict_candidate(
                1,
                Utc::now() - chrono::Duration::minutes(FINISHED_CLIP_GRACE_MINUTES),
            )
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("the hot-only clip should still be hard-evict eligible"));
        // The hard-evict candidate is the one we did NOT cold-replicate
        // (clip index 2 — the newest hot-only one), NOT the
        // soft-evicted clip.
        assert_eq!(
            clip_after.hot_path.as_deref(),
            Some("1/clip_0002.mp4"),
            "soft-evict shouldn't touch hot-only candidates"
        );

        // CLIP_HOT_EVICTED fired exactly once.
        let evt = tokio::time::timeout(Duration::from_millis(500), sub.next())
            .await
            .expect("CLIP_HOT_EVICTED should fire within 500ms")
            .expect("subscriber stream returned None")
            .expect("subscriber stream returned an Err");
        assert_eq!(evt.get("camera_id").and_then(|v| v.as_i64()), Some(1));
    }

    /// SPEC-211 — a soft evict and a hard evict each take the clip's
    /// preview stills with the clip file.
    #[tokio::test]
    async fn evict_one_deletes_the_clip_stills_file() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 1, 1).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let stills: Vec<PathBuf> = ["1/clip_0000.mp4", "1/clip_0001.mp4"]
            .iter()
            .map(|rel| nexus_pipeline::stills::stills_path(&clips_dir.join(rel)))
            .collect();
        for path in &stills {
            tokio::fs::write(path, b"\0\0\0\x01j").await.unwrap();
        }
        let mut cursor = EvictionCursor::default();
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        assert!(!stills[0].exists(), "soft evict removes the stills");
        assert!(stills[1].exists());
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        assert!(!stills[1].exists(), "hard evict removes the stills");
    }

    /// When NO cold-replicated clips remain for a camera, the
    /// safety floor falls back to hard-evict (cascade-delete the
    /// metadata + unlink the file). CLIP_HARD_EVICTED fires.
    #[tokio::test]
    async fn evict_one_falls_back_to_hard_evict_when_no_soft_candidate() {
        // 0 cold, 2 hot-only — Pass 1 finds nothing, Pass 2 fires.
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(2, 0, 2).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut sub = bus
            .subscribe::<serde_json::Value>(topic::CLIP_HARD_EVICTED)
            .await
            .unwrap();

        let mut cursor = EvictionCursor::default();
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();

        // The hard-evicted clip's file is gone.
        let oldest_path = clips_dir.join("2/clip_0000.mp4");
        assert!(
            !oldest_path.exists(),
            "hard-evict should have unlinked the oldest hot-only clip's file"
        );

        // Row count DROPS by exactly 1 (cascade-delete).
        let stats_after = store.per_camera_clip_stats().await.unwrap();
        let count_after = stats_after
            .iter()
            .find(|s| s.camera_id == 2)
            .map(|s| s.clip_count)
            .unwrap_or(0);
        assert_eq!(count_after, 1, "hard-evict must cascade-delete the row");

        let evt = tokio::time::timeout(Duration::from_millis(500), sub.next())
            .await
            .expect("CLIP_HARD_EVICTED should fire within 500ms")
            .expect("subscriber stream returned None")
            .expect("subscriber stream returned an Err");
        assert_eq!(evt.get("camera_id").and_then(|v| v.as_i64()), Some(2));
    }

    /// BUG-170 regression: a clip the recorder is STILL WRITING must
    /// never be hard-evicted.
    ///
    /// An in-flight clip has `ended_at IS NULL`, and because the cold
    /// replicator only uploads once `close_clip` stamps the sha256, it
    /// also has `cold_handle IS NULL` — so it used to match the
    /// hard-evict candidate query. On a box whose replicator is
    /// healthy (every closed clip already cold) it was frequently the
    /// ONLY match, so a disk-pressure episode cascade-deleted the row
    /// out from under the running supervisor and every subsequent
    /// `insert_motion_event` failed the `motion_events.clip_id`
    /// foreign key until the next rotation.
    #[tokio::test]
    async fn evict_one_never_hard_evicts_an_in_flight_clip() {
        // No closed clips at all — the in-flight one is the only row,
        // which is exactly the shape that used to get evicted.
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(4, 0, 0).await;
        let now = Utc::now();
        let path_rel = "4/inflight.mp4".to_string();
        store
            .open_clip(&NewClip {
                camera_id: 4,
                started_at: now,
                hot_path: path_rel.clone(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join(&path_rel), b"x")
            .await
            .unwrap();

        // The candidate query skips it while it is genuinely live.
        assert!(
            store
                .find_hard_evict_candidate(
                    4,
                    now - chrono::Duration::minutes(FINISHED_CLIP_GRACE_MINUTES)
                )
                .await
                .unwrap()
                .is_none(),
            "an in-flight clip must not be a hard-evict candidate"
        );

        // ...and the ladder leaves both row and file alone under pressure.
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();

        let count_after = store
            .per_camera_clip_stats()
            .await
            .unwrap()
            .iter()
            .find(|s| s.camera_id == 4)
            .map(|s| s.clip_count)
            .unwrap_or(0);
        assert_eq!(
            count_after, 1,
            "evict_one must not cascade-delete a clip that is still recording"
        );
        assert!(
            clips_dir.join(&path_rel).exists(),
            "evict_one must not unlink a clip that is still recording"
        );

        // Age alone cannot prove abandonment: task 3 reconciles previous-process rows.
        let orphan_rel = "4/orphan.mp4".to_string();
        store
            .open_clip(&NewClip {
                camera_id: 4,
                started_at: now - chrono::Duration::minutes(20),
                hot_path: orphan_rel.clone(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        assert!(
            store
                .find_hard_evict_candidate(4, Utc::now())
                .await
                .unwrap()
                .is_none(),
            "even an old open row needs ownership reconciliation"
        );
    }

    /// Cold-only clips (hot pointer cleared, cold pointer set) MUST
    /// NOT be touched by either eviction pass. This is the
    /// "hard-evicting a cold-replicated clip is forbidden" invariant
    /// from the M2.2 plan.
    #[tokio::test]
    async fn evict_one_refuses_cold_only_clips() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(3, 1, 0).await;
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();

        // First pass: soft-evicts the one cold-replicated clip
        // (drops hot pointer; row stays).
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        // Row still there.
        let count_after_first = store
            .per_camera_clip_stats()
            .await
            .unwrap()
            .iter()
            .find(|s| s.camera_id == 3)
            .map(|s| s.clip_count)
            .unwrap_or(0);
        assert_eq!(count_after_first, 1, "soft-evict must not delete the row");

        // Second pass: the only remaining clip is cold-only (no
        // hot pointer). Pass 1 (soft) finds nothing because
        // hot_handle is now NULL; Pass 2 (hard) finds nothing
        // because cold_handle is NOT NULL. evict_one returns Ok
        // without touching anything.
        evict_one(&store, &clips_dir, &bus, &mut cursor)
            .await
            .unwrap();
        let count_after_second = store
            .per_camera_clip_stats()
            .await
            .unwrap()
            .iter()
            .find(|s| s.camera_id == 3)
            .map(|s| s.clip_count)
            .unwrap_or(0);
        assert_eq!(
            count_after_second, 1,
            "cold-only clip MUST survive a second eviction pass"
        );
    }

    /// Backdate a file past [`SNAPSHOT_PUBLISH_GRACE`] and the orphan grace.
    fn age_snapshot(path: &Path) {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(2 * 3600))
            .unwrap();
    }

    /// The pressure ladder's snapshot tier reaps only JPEGs whose
    /// `events` row is gone; a snapshot for a live event is kept.
    #[tokio::test]
    async fn sweep_orphan_snapshots_reaps_only_dead_events() {
        use nexus_store::EventStore as _;
        use nexus_types::{AlertEvent, Artifacts, Severity};

        let (store, dir, _clips_dir) = build_store_with_mixed_clips(1, 0, 0).await;
        let snaps = dir.path().join("snapshots");
        tokio::fs::create_dir_all(&snaps).await.unwrap();

        let live = uuid::Uuid::now_v7();
        let ev = AlertEvent {
            event_id: live,
            camera_id: 1,
            rule_id: "r1".into(),
            track_id: Some(1),
            label: "person".into(),
            severity: Severity::High,
            bbox: None,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            trace_id: "t".into(),
            artifacts: Artifacts::default(),
            context: serde_json::Map::new(),
            frame_w: 0,
            frame_h: 0,
        };
        store.record_event(&ev).await.unwrap();

        let orphan = uuid::Uuid::now_v7();
        tokio::fs::write(snaps.join(format!("{live}.jpg")), b"x")
            .await
            .unwrap();
        tokio::fs::write(snaps.join(format!("{orphan}.jpg")), b"x")
            .await
            .unwrap();

        age_snapshot(&snaps.join(format!("{orphan}.jpg")));
        let sweep = sweep_orphan_snapshots(&store, &snaps, &mut String::new())
            .await
            .unwrap();
        assert_eq!(sweep.reclaimed, 1, "only the orphan snapshot is reclaimed");
        assert!(sweep.complete, "a short directory is fully scanned");
        assert!(
            snaps.join(format!("{live}.jpg")).exists(),
            "live event's snapshot is kept"
        );
        assert!(
            !snaps.join(format!("{orphan}.jpg")).exists(),
            "orphan snapshot removed"
        );
    }

    /// BUG-393: more live snapshots than one pass's candidate budget
    /// must not hide a later orphan. Directory order is unspecified, so
    /// the live files vastly outnumber the budget and the orphan must
    /// still be reached by repeated sweeps.
    #[tokio::test]
    async fn snapshot_sweep_advances_past_live_prefix() {
        use nexus_store::EventStore as _;
        use nexus_types::{AlertEvent, Artifacts, Severity};

        let (store, dir, _clips_dir) = build_store_with_mixed_clips(1, 0, 0).await;
        let snaps = dir.path().join("snapshots");
        tokio::fs::create_dir_all(&snaps).await.unwrap();

        let mut live_ids = Vec::new();
        for _ in 0..1000 {
            let id = uuid::Uuid::now_v7();
            let ev = AlertEvent {
                event_id: id,
                camera_id: 1,
                rule_id: "r1".into(),
                track_id: Some(1),
                label: "person".into(),
                severity: Severity::High,
                bbox: None,
                frame_id: 1,
                captured_at: chrono::Utc::now(),
                trace_id: "t".into(),
                artifacts: Artifacts::default(),
                context: serde_json::Map::new(),
                frame_w: 0,
                frame_h: 0,
            };
            store.record_event(&ev).await.unwrap();
            tokio::fs::write(snaps.join(format!("{id}.jpg")), b"x")
                .await
                .unwrap();
            live_ids.push(id);
        }
        let orphan = uuid::Uuid::now_v7();
        let orphan_path = snaps.join(format!("{orphan}.jpg"));
        tokio::fs::write(&orphan_path, b"x").await.unwrap();
        age_snapshot(&orphan_path);

        let mut cursor = String::new();
        for _ in 0..40 {
            sweep_orphan_snapshots(&store, &snaps, &mut cursor)
                .await
                .unwrap();
        }
        assert!(
            !orphan_path.exists(),
            "orphan behind >64 live snapshots is eventually reclaimed"
        );
        for id in live_ids {
            assert!(snaps.join(format!("{id}.jpg")).exists(), "live {id} kept");
        }
    }

    /// The supervisor writes the JPEG before it commits the event row, so
    /// a just-written snapshot with no row yet is pending publication,
    /// not an orphan; an old one with no row is reclaimed.
    #[tokio::test]
    async fn snapshot_sweep_preserves_pending_publication() {
        let (store, dir, _clips_dir) = build_store_with_mixed_clips(1, 0, 0).await;
        let snaps = dir.path().join("snapshots");
        tokio::fs::create_dir_all(&snaps).await.unwrap();

        let pending = snaps.join(format!("{}.jpg", uuid::Uuid::now_v7()));
        let stale = snaps.join(format!("{}.jpg", uuid::Uuid::now_v7()));
        tokio::fs::write(&pending, b"x").await.unwrap();
        tokio::fs::write(&stale, b"x").await.unwrap();
        age_snapshot(&stale);

        sweep_orphan_snapshots(&store, &snaps, &mut String::new())
            .await
            .unwrap();
        assert!(pending.exists(), "snapshot pending its event row is kept");
        assert!(!stale.exists(), "stale rowless snapshot is reclaimed");
    }

    /// Tier 3 of the reclaim ladder: a quarantined (corrupt) clip is
    /// hard-evicted — row cascade-deleted AND hot file unlinked.
    #[tokio::test]
    async fn pressure_reclaim_hard_evicts_quarantined_clip() {
        let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 0).await;
        let now = chrono::Utc::now() - chrono::Duration::hours(1);
        let rel = "1/quarantined.mp4".to_string();
        let id = store
            .open_clip(&NewClip {
                camera_id: 1,
                started_at: now,
                hot_path: rel.clone(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        store
            .close_clip(
                id,
                &nexus_store::ClipClose {
                    ended_at: now,
                    duration_ms: 1_000,
                    size_bytes: 2_000_000_000,
                    hot_path: Some(rel.clone()),
                    sha256: Some("q".into()),
                },
            )
            .await
            .unwrap();
        store
            .quarantine_clip(id, now, "size ceiling")
            .await
            .unwrap();
        tokio::fs::create_dir_all(clips_dir.join("1"))
            .await
            .unwrap();
        tokio::fs::write(clips_dir.join(&rel), b"x").await.unwrap();

        let cfg = StorageSafetyConfig {
            clips_dir: clips_dir.clone(),
            snapshots_dir: None,
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
            sample_interval: Duration::from_millis(20),
        };
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut cursor = EvictionCursor::default();
        pressure_reclaim(&cfg, &store, &bus, &mut cursor, &mut String::new())
            .await
            .unwrap();

        assert!(
            !clips_dir.join(&rel).exists(),
            "quarantined clip file removed"
        );
        assert!(
            store
                .find_largest_quarantined_hot_clip()
                .await
                .unwrap()
                .is_none(),
            "quarantined row cascade-deleted"
        );
    }

    /// A reclaimable snapshot is taken before any footage is evicted, and
    /// a directory error is an `Err`, not a "nothing to reclaim" result.
    #[tokio::test]
    async fn pressure_reclaim_takes_snapshots_before_footage() {
        let (store, dir, clips_dir) = build_store_with_mixed_clips(1, 0, 1).await;
        let snaps = dir.path().join("snapshots");
        tokio::fs::create_dir_all(&snaps).await.unwrap();
        let orphan = snaps.join(format!("{}.jpg", uuid::Uuid::now_v7()));
        tokio::fs::write(&orphan, b"x").await.unwrap();
        age_snapshot(&orphan);

        let cfg = StorageSafetyConfig {
            clips_dir,
            snapshots_dir: Some(snaps.clone()),
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
            sample_interval: Duration::from_millis(20),
        };
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        let mut rr = EvictionCursor::default();
        let mut cur = String::new();
        assert!(pressure_reclaim(&cfg, &store, &bus, &mut rr, &mut cur)
            .await
            .unwrap());
        assert!(!orphan.exists(), "orphan snapshot reclaimed first");
        assert!(
            store
                .find_hard_evict_candidate(1, Utc::now())
                .await
                .unwrap()
                .is_some(),
            "footage untouched while a snapshot was reclaimable"
        );

        let not_a_dir = dir.path().join("file");
        tokio::fs::write(&not_a_dir, b"x").await.unwrap();
        assert!(sweep_orphan_snapshots(&store, &not_a_dir, &mut cur)
            .await
            .is_err());
    }

    /// A DB error mid-sweep must not advance the cursor past names that
    /// were never reaped.
    #[tokio::test]
    async fn snapshot_sweep_db_error_leaves_cursor_unmoved() {
        let (store, dir, _clips_dir) = build_store_with_mixed_clips(1, 0, 0).await;
        let snaps = dir.path().join("snapshots");
        tokio::fs::create_dir_all(&snaps).await.unwrap();
        for _ in 0..200 {
            tokio::fs::write(snaps.join(format!("{}.jpg", uuid::Uuid::now_v7())), b"x")
                .await
                .unwrap();
        }
        store.pool().close().await;
        let mut cursor = String::new();
        assert!(sweep_orphan_snapshots(&store, &snaps, &mut cursor)
            .await
            .is_err());
        assert!(cursor.is_empty(), "cursor unmoved after a DB error");
    }

    /// Selection is the smallest names above the cursor regardless of
    /// directory order (tests-after: the original RED was order-dependent).
    #[tokio::test]
    async fn scan_snapshot_names_returns_smallest_above_cursor() {
        let dir = tempfile::tempdir().unwrap();
        for n in ["e", "b", "d", "a", "c", "f"] {
            tokio::fs::write(dir.path().join(format!("{n}.jpg")), b"x")
                .await
                .unwrap();
        }
        tokio::fs::write(dir.path().join("a.txt"), b"x")
            .await
            .unwrap();
        let (names, more) = scan_snapshot_names(dir.path(), "a", 3)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(names.into_iter().collect::<Vec<_>>(), ["b", "c", "d"]);
        assert!(more);
        let (names, more) = scan_snapshot_names(dir.path(), "d", 3)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(names.into_iter().collect::<Vec<_>>(), ["e", "f"]);
        assert!(!more);
    }

    /// A snapshot that vanishes between scan and stat (concurrent removal
    /// by the sink dispatcher) is tolerated.
    #[tokio::test]
    async fn reap_orphan_chunk_tolerates_vanished_file() {
        let (store, dir, _clips_dir) = build_store_with_mixed_clips(1, 0, 0).await;
        let n = reap_orphan_chunk(&store, dir.path(), vec!["gone".into()])
            .await
            .unwrap();
        assert_eq!(n, 0);
    }

    /// More live snapshots than one sweep's 512-name budget must not push
    /// the ladder into footage eviction while an orphan is still ahead.
    #[tokio::test]
    async fn pressure_reclaim_keeps_sweeping_before_evicting_footage() {
        use nexus_store::EventStore as _;
        use nexus_types::{AlertEvent, Artifacts, Severity};

        let (store, dir, clips_dir) = build_store_with_mixed_clips(1, 0, 1).await;
        let snaps = dir.path().join("snapshots");
        tokio::fs::create_dir_all(&snaps).await.unwrap();
        for _ in 0..1100 {
            let id = uuid::Uuid::now_v7();
            store
                .record_event(&AlertEvent {
                    event_id: id,
                    camera_id: 1,
                    rule_id: "r1".into(),
                    track_id: Some(1),
                    label: "person".into(),
                    severity: Severity::High,
                    bbox: None,
                    frame_id: 1,
                    captured_at: chrono::Utc::now(),
                    trace_id: "t".into(),
                    artifacts: Artifacts::default(),
                    context: serde_json::Map::new(),
                    frame_w: 0,
                    frame_h: 0,
                })
                .await
                .unwrap();
            tokio::fs::write(snaps.join(format!("{id}.jpg")), b"x")
                .await
                .unwrap();
        }
        let orphan = snaps.join(format!("{}.jpg", uuid::Uuid::now_v7()));
        tokio::fs::write(&orphan, b"x").await.unwrap();
        age_snapshot(&orphan);

        let cfg = StorageSafetyConfig {
            clips_dir,
            snapshots_dir: Some(snaps),
            low_watermark_pct: 15,
            panic_watermark_pct: 5,
            sample_interval: Duration::from_millis(20),
        };
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
        assert!(pressure_reclaim(
            &cfg,
            &store,
            &bus,
            &mut EvictionCursor::default(),
            &mut String::new()
        )
        .await
        .unwrap());
        assert!(!orphan.exists(), "orphan reclaimed in the first step");
        assert!(
            store
                .find_hard_evict_candidate(1, Utc::now())
                .await
                .unwrap()
                .is_some(),
            "no footage evicted while the sweep was incomplete"
        );
    }
}
