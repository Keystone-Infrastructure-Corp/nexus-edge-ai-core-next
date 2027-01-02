//! One place where every ORT [`Session`] in the engine is built.
//!
//! Why this module exists
//! ----------------------
//! Each detector / encoder / extractor used to call
//! `Session::builder()` itself and set only the optimization level and
//! the EP list. Everything else took ORT's defaults, and two of those
//! defaults are actively hostile to a multi-camera edge box:
//!
//! 1. **Intra-op thread count defaults to the logical core count** —
//!    *per session*. The engine opens several sessions in one process
//!    (`[inference] workers = N` builds N detector sessions plus one
//!    more for the `fail_soft` fallback, and `[reid]` adds another).
//!    On an 8-core box with `workers = 2` that is 8 × 4 = 32 ORT
//!    compute threads, on top of ~5 GStreamer threads per camera.
//!
//! 2. **Thread-pool spinning is enabled.** ORT's pool busy-waits with
//!    `SpinPause()` at fork-join barriers rather than blocking. That is
//!    a good trade when a session owns the machine and runs
//!    back-to-back inferences. It is a catastrophic one when the pool
//!    is oversubscribed: the shard that hasn't finished gets preempted
//!    by an unrelated pipeline thread, and its N-1 peers burn a full
//!    scheduler timeslice spinning on a thread that isn't even
//!    running — while occupying the cores it needs to be rescheduled
//!    onto. Observed in production as `SpinPause()` accounting for 56%
//!    of all CPU cycles on a saturated box, versus 15% for the actual
//!    GEMM kernel.
//!
//! Both are now set explicitly for every session, on every hardware
//! profile. This is deliberately **not** NPU-specific: a box that runs
//! the detector on an Intel iGPU, a CUDA GPU, or a Hailo-8 still opens
//! CPU-EP sessions for whatever the accelerator didn't take (re-ID, in
//! particular), and those sessions oversubscribe exactly the same way.
//!
//! Auto-sizing
//! -----------
//! [`SessionTuning::intra_threads`] left as `None` resolves via
//! [`auto_intra_threads`]:
//!
//! * **An accelerator EP attached** → [`ACCELERATED_INTRA_THREADS`].
//!   The heavy math is off-CPU; the intra-op pool only services nodes
//!   the accelerator rejected, so a large pool is pure contention.
//! * **CPU-only** → `cores / concurrent_sessions`, floored at 1. The
//!   sessions in a process share the box rather than each assuming
//!   they own it.
//!
//! Shared WebGPU context
//! ---------------------
//! ORT's WebGPU EP gives every session that brings no device of its own
//! the same default context, and that context is not safe to use from
//! two threads at once. [`OrtSession`] serialises commit, run and
//! release across every WebGPU-backed session in the process; sessions
//! on other EPs are untouched (#363).
//!
//! Out-of-process prewarm
//! ----------------------
//! Intel's `libopencl-clang` reads a heap block after freeing it inside
//! `Compile()`, which OpenVINO's GPU plugin calls whenever it compiles
//! kernels that are not yet in the on-disk NEO compiler cache. The
//! engine runs with `MALLOC_ARENA_MAX=2` (BUG-036), and with arenas
//! shared another thread can reclaim the freed chunk first, so the stale
//! read returns garbage and the process segfaults — measured at ~70% of
//! cold compiles (BUG-277, edge #360). A binary can therefore register a
//! hook ([`register_out_of_process_prewarm`]) that builds each
//! OpenVINO-routed session once in a child process without the cap; that
//! fills the cache, and the in-process build that follows normally never
//! reaches `Compile()`. It still can when the child failed partway, or
//! when the NEO cache is disabled or unwritable, which leaves this
//! process no worse off than before the prewarm existed. Nothing in this
//! crate spawns a process: with no hook registered, every session builds
//! exactly as it did before.

#![cfg(feature = "ort")]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use crate::execution_providers;
use ort::session::{builder::GraphOptimizationLevel, Session, SessionInputs, SessionOutputs};
use ort::value::Outlet;
use parking_lot::{Mutex, MutexGuard};
use tracing::{debug, error, warn};

/// How long an accelerator-backed session build may run before the
/// chain is abandoned and rebuilt on the CPU EP.
///
/// Sized against the slowest *legitimate* build, not the fastest. A cold
/// TensorRT engine build for a detector graph runs into minutes on a
/// modest GPU — we register `TensorRTExecutionProvider::default()` with
/// no engine cache, so every process start pays it — and `tensorrt` is in
/// `default_ep_priority()`. A budget tuned to OpenVINO's "compiles in
/// seconds" would abandon working NVIDIA boxes and pin them to the CPU
/// EP, which is this bug's own failure mode inverted.
///
/// The budget only has to be shorter than *forever*: OpenVINO's GPU
/// plugin on Intel Gen9 LP hangs `commit_from_file` indefinitely, and
/// because the whole chain is handed to ORT as one provider list, the
/// trailing `"cpu"` entry is never reached (BUG-120).
pub const ACCELERATED_BUILD_TIMEOUT: Duration = Duration::from_secs(600);

/// Set once an accelerator chain has wedged in this process.
///
/// A process builds several sessions serially — one per detector worker,
/// one more for the `fail_soft` fallback, one per model layer, one for
/// re-ID — and every one of them would otherwise pay the budget again.
/// One wedge is enough evidence for the whole process, so the worst-case
/// startup delay is one budget rather than a multiple of it.
static ACCELERATOR_WEDGED: AtomicBool = AtomicBool::new(false);

/// True iff the chain asks for anything other than the CPU EP.
fn requests_accelerator(ep_priority: &[String]) -> bool {
    ep_priority.iter().any(|e| !e.starts_with("cpu"))
}

/// How an out-of-process session build ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrewarmOutcome {
    /// The child built the session, so the NEO compiler cache now holds
    /// its kernels.
    Built,
    /// The child exited without building it — an error, or the crash the
    /// prewarm exists to absorb. The reason is for the log.
    Failed(String),
    /// The child was still running at the deadline and was killed. This
    /// is the BUG-120 wedge, seen one process earlier.
    NeverReturned,
}

/// Build the session for `model` against `ep_priority` in a separate
/// process, within the given budget. See the module docs for why.
pub type Prewarm = fn(&Path, &[String], Duration) -> PrewarmOutcome;

/// [`Prewarm`] as [`build_or_demote_to_cpu`] takes it, so a test can hand
/// it a capturing closure where the binary hands it a `fn`.
type DynPrewarm = dyn Fn(&Path, &[String], Duration) -> PrewarmOutcome;

/// The binary's prewarm, if it registered one.
///
/// A process-global rather than a `build_session` argument because
/// sessions are built from half a dozen crates that should not each have
/// to carry it, and the choice belongs to the executable: only it knows
/// how to re-invoke itself.
static PREWARM: OnceLock<Prewarm> = OnceLock::new();

/// Route every OpenVINO-backed session build in this process through
/// `prewarm` first.
///
/// The first registration wins and later calls are ignored, so a test or
/// library cannot swap the hook out from under a running engine.
pub fn register_out_of_process_prewarm(prewarm: Prewarm) {
    let _ = PREWARM.set(prewarm);
}

/// True iff the chain can put OpenVINO's GPU plugin, and with it
/// opencl-clang, to work.
///
/// Normalised the way [`execution_providers::selected_for_priority`]
/// normalises entries, so an entry that reaches the plugin is never
/// missed here. `"npu"` is deliberately absent: the NPU compiler does not
/// go through opencl-clang. `"openvino"` is included because `OV_DEVICE`
/// may point it at the GPU.
fn routes_through_openvino(ep_priority: &[String]) -> bool {
    ep_priority
        .iter()
        .map(|e| e.trim().to_ascii_lowercase())
        .any(|e| e == "gpu" || e == "openvino")
}

/// Run `f` on a throwaway thread, giving up after `timeout`.
///
/// The thread is **abandoned, not cancelled**. A provider wedged inside
/// an FFI call cannot be interrupted, so the choice is between leaking
/// one parked thread for the life of the process and never starting the
/// engine at all.
///
/// The three ways this fails are reported separately because the whole
/// point of the fix is that a stuck build says so.
fn run_with_deadline<T, F>(timeout: Duration, f: F) -> Result<T, &'static str>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    if std::thread::Builder::new()
        .name("ort-session-build".to_owned())
        .spawn(move || {
            // Buffered, so an abandoned thread completes and exits
            // rather than parking forever on a dropped receiver.
            let _ = tx.send(f());
        })
        .is_err()
    {
        return Err("could not spawn a thread to build the session");
    }
    match rx.recv_timeout(timeout) {
        Ok(v) => Ok(v),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err("execution provider never returned"),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            Err("session build panicked without returning")
        }
    }
}

/// Intra-op pool size for a session that got a real accelerator EP.
///
/// Not 1: ORT still runs any node the accelerator's plugin refused on
/// the CPU EP, and forcing those onto a single thread can serialise a
/// surprisingly large fallback subgraph. Not `cores` either, for the
/// oversubscription reasons in the module docs.
pub const ACCELERATED_INTRA_THREADS: usize = 2;

/// How an ORT session's thread pools should be configured.
///
/// `Default` is "one session, auto-size, no spinning" — correct for
/// tests and one-shot admin-side sessions.
#[derive(Debug, Clone, Copy)]
pub struct SessionTuning {
    /// Explicit intra-op pool size, or `None` to auto-size.
    pub intra_threads: Option<usize>,
    /// Whether pool workers may busy-wait before blocking.
    pub allow_spinning: bool,
    /// How many ORT sessions share this process, used as the divisor
    /// when auto-sizing.
    pub concurrent_sessions: usize,
    /// Fail the build if any part of the model would run on the CPU instead
    /// of the requested provider. For measuring a device; leave `cpu` out of
    /// `ep_priority`, which ORT refuses beside this.
    pub no_cpu_fallback: bool,
}

impl Default for SessionTuning {
    fn default() -> Self {
        Self {
            intra_threads: None,
            allow_spinning: false,
            concurrent_sessions: 1,
            no_cpu_fallback: false,
        }
    }
}

impl SessionTuning {
    /// Build from the operator-facing config triple.
    pub fn new(
        intra_threads: Option<usize>,
        allow_spinning: bool,
        concurrent_sessions: usize,
    ) -> Self {
        Self {
            intra_threads,
            allow_spinning,
            concurrent_sessions: concurrent_sessions.max(1),
            no_cpu_fallback: false,
        }
    }
}

/// Logical core count, or a conservative guess when the platform
/// won't say.
fn available_cores() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4)
}

/// True iff any EP that attached is something other than the CPU EP.
///
/// `names` comes from [`execution_providers::selected_for_priority`],
/// which labels the implicit terminal fallback `"cpu(fallback)"` and an
/// operator-requested CPU entry `"cpu"`. Anything else — `openvino`,
/// `npu`, `gpu`, `cuda`, `tensorrt`, `coreml`, `vulkan(webgpu)`, … —
/// means real work should be leaving the CPU.
fn has_accelerator(names: &[String]) -> bool {
    names.iter().any(|n| !n.starts_with("cpu"))
}

/// True iff `names` registered the WebGPU EP, so the session lands on
/// ORT's shared default WebGPU context.
fn shares_webgpu_context(names: &[String]) -> bool {
    names
        .iter()
        .any(|n| n == execution_providers::WEBGPU_EP_NAME)
}

/// Resolve the intra-op pool size for one session.
pub fn auto_intra_threads(concurrent_sessions: usize, accelerated: bool) -> usize {
    if accelerated {
        return ACCELERATED_INTRA_THREADS;
    }
    (available_cores() / concurrent_sessions.max(1)).max(1)
}

/// ORT's WebGPU EP gives every session that brings no device of its own
/// the same default `WebGpuContext` (context id 0), and that context's
/// per-run state — command encoder, buffer and program managers, the
/// pending-kernel list — is not synchronised. Two WebGPU sessions in
/// flight at once corrupt it: heap corruption and SIGSEGV inside
/// `libonnxruntime`, and GPU command-stream faults that end in a ring
/// reset (#363). Every commit, run and release of a WebGPU-backed
/// session holds this lock; sessions on any other EP never take it.
static SHARED_WEBGPU_CONTEXT: Mutex<()> = Mutex::new(());

/// Hold [`SHARED_WEBGPU_CONTEXT`] when `shared` is true.
fn lock_shared_webgpu_context(shared: bool) -> Option<MutexGuard<'static, ()>> {
    shared.then(|| SHARED_WEBGPU_CONTEXT.lock())
}

/// An ORT [`Session`] that serialises itself against every other
/// session on ORT's shared WebGPU context. It exposes `run`
/// and the declared shapes only, and releases the session under the
/// same lock, so no caller can reach the underlying session without
/// it. Don't keep an owned output past the `OrtSession`: it keeps the
/// ORT session alive, and the final release would then happen outside
/// the lock.
pub struct OrtSession {
    /// `Some` until [`Drop`] releases it under the lock.
    session: Option<Session>,
    shares_webgpu_context: bool,
}

impl OrtSession {
    /// [`Session::run`], holding the shared WebGPU context lock for the
    /// duration of the ORT call when this session is on the WebGPU EP.
    /// The outputs come back as host tensors, so reading and dropping
    /// them after the lock is released does not touch the context.
    #[expect(
        clippy::expect_used,
        reason = "`session` is Some from construction and is only taken in Drop, so it is present for every `run`"
    )]
    pub fn run<'s, 'i, 'v: 'i, const N: usize>(
        &'s mut self,
        input_values: impl Into<SessionInputs<'i, 'v, N>>,
    ) -> ort::Result<SessionOutputs<'s>> {
        let _context = lock_shared_webgpu_context(self.shares_webgpu_context);
        self.session
            .as_mut()
            .expect("an OrtSession holds its session until it is dropped")
            .run(input_values)
    }

    /// The dimensions the model declares for its first input and first
    /// output, `-1` where one is dynamic. `None` when either is missing or is
    /// not a tensor. Reads metadata only: nothing runs on the provider.
    pub fn declared_shapes(&self) -> Option<(Vec<i64>, Vec<i64>)> {
        let session = self.session.as_ref()?;
        let dims = |o: &[Outlet]| Some(o.first()?.dtype().tensor_shape()?.to_vec());
        Some((dims(session.inputs())?, dims(session.outputs())?))
    }
}

impl Drop for OrtSession {
    /// Releasing a WebGPU session frees its buffers back into the shared
    /// context's buffer managers, which a concurrent run also mutates.
    fn drop(&mut self) {
        let _context = lock_shared_webgpu_context(self.shares_webgpu_context);
        // Release while `_context` is held. Leaving it to the field drop
        // would run after the guard is gone.
        drop(self.session.take());
    }
}

/// A committed session plus the diagnostics its caller wants to log.
pub struct BuiltSession {
    pub session: OrtSession,
    /// EP labels that were registered, in priority order.
    pub ep_names: Vec<String>,
    /// The intra-op pool size actually applied.
    pub intra_threads: usize,
}

/// Build and commit an ORT session for `model_path`.
///
/// Every ORT session in the workspace goes through here so the
/// threading policy is applied uniformly. Errors are returned as
/// `String` because callers wrap them in their own crate-local error
/// types (`InferenceError::ModelLoad`, `ExtractorError::ModelLoad`).
///
/// A chain that names an accelerator is built under
/// [`ACCELERATED_BUILD_TIMEOUT`] and demoted to the CPU EP if the
/// provider never returns, so a wedged provider degrades the box
/// instead of bricking it (BUG-120).
///
/// A chain that reaches OpenVINO is first built out of process when the
/// binary registered a prewarm (#360).
pub fn build_session(
    model_path: &Path,
    ep_priority: &[String],
    tuning: &SessionTuning,
) -> Result<BuiltSession, String> {
    let path = model_path.to_path_buf();
    let cfg = *tuning;
    build_or_demote_to_cpu(
        model_path,
        ep_priority,
        ACCELERATED_BUILD_TIMEOUT,
        &ACCELERATOR_WEDGED,
        // Only where OpenVINO can attach at all, the same test
        // `selected_for_priority` applies: elsewhere the child would build
        // the rest of the chain cold — a TensorRT engine behind the default
        // `openvino` entry on an NVIDIA box — and buy nothing for it.
        PREWARM
            .get()
            .filter(|_| {
                cfg!(feature = "ep-openvino") && execution_providers::openvino_runtime_available()
            })
            .map(|p| p as &DynPrewarm),
        move |chain| commit(&path, &chain, &cfg),
    )
}

/// Run `build` against `ep_priority` under `timeout`, retrying on the
/// CPU EP alone if it never returns.
///
/// Generic over the build step so the demotion policy is exercisable
/// without ORT — the failure this exists for cannot be reproduced from
/// a test on any hardware we own. `wedged` and `prewarm` are passed in
/// rather than read from the globals for the same reason.
///
/// A build that *returns* an error is passed through, not demoted: an EP
/// that says no has already let ORT resolve the rest of the chain. A
/// build that never returns — or dies without returning — is demoted,
/// and latches `wedged` so later sessions skip the accelerator entirely.
/// A prewarm that never returns counts as exactly that.
fn build_or_demote_to_cpu<T, F>(
    model_path: &Path,
    ep_priority: &[String],
    timeout: Duration,
    wedged: &AtomicBool,
    prewarm: Option<&DynPrewarm>,
    build: F,
) -> Result<T, String>
where
    T: Send + 'static,
    F: Fn(Vec<String>) -> Result<T, String> + Send + Sync + 'static,
{
    // Checked before the CPU-only short-circuit below. Once anything in this
    // process has wedged, even a `["cpu"]` chain needs the bound: the thread
    // abandoned by that wedge may hold an ORT process-global lock, so the
    // unbounded path would hang startup outright rather than fail (BUG-133).
    if wedged.load(Ordering::Relaxed) {
        debug!(
            model = %model_path.display(),
            "an earlier session in this process wedged; building on the CPU EP directly"
        );
        // Still bounded. The thread abandoned by the earlier wedge is
        // parked in the provider's FFI to this day, so if it holds an
        // ORT process-global lock this build is *more* exposed than the
        // first demotion was, not less.
        return bounded_cpu_build(model_path, timeout, build, "an earlier session wedged");
    }
    if !requests_accelerator(ep_priority) {
        return build(ep_priority.to_vec());
    }

    // Before the in-process build, so the child's compile fills the NEO
    // cache and this process — which runs under the arena cap — never
    // calls opencl-clang's `Compile()` (#360).
    if let Some(prewarm) = prewarm.filter(|_| routes_through_openvino(ep_priority)) {
        match prewarm(model_path, ep_priority, timeout) {
            PrewarmOutcome::Built => {}
            PrewarmOutcome::Failed(why) => warn!(
                model = %model_path.display(),
                ep_priority = ?ep_priority,
                reason = %why,
                "the out-of-process session build failed; this process compiles \
                 the GPU kernels cold itself"
            ),
            PrewarmOutcome::NeverReturned => {
                // Trying the accelerator again here would pay the budget a
                // second time and then wedge in a thread that can't be
                // killed, where the child at least could be (BUG-120).
                wedged.store(true, Ordering::Relaxed);
                error!(
                    model = %model_path.display(),
                    ep_priority = ?ep_priority,
                    timeout_secs = timeout.as_secs(),
                    "the out-of-process session build never returned; building on \
                     the CPU EP, and every later session in this process goes \
                     straight to the CPU EP"
                );
                return bounded_cpu_build(
                    model_path,
                    timeout,
                    build,
                    "the out-of-process build never returned",
                );
            }
        }
    }

    let build = std::sync::Arc::new(build);
    let requested = ep_priority.to_vec();
    let attempt = std::sync::Arc::clone(&build);
    let why = match run_with_deadline(timeout, move || attempt(requested)) {
        Ok(res) => return res,
        Err(why) => why,
    };

    wedged.store(true, Ordering::Relaxed);
    error!(
        model = %model_path.display(),
        ep_priority = ?ep_priority,
        timeout_secs = timeout.as_secs(),
        reason = why,
        "abandoning the accelerator session build and rebuilding on the CPU EP; \
         every later session in this process goes straight to the CPU EP"
    );
    bounded_cpu_build(model_path, timeout, move |c| build(c), why)
}

/// Build on the CPU EP alone, under `timeout`.
///
/// `after` says what led here, so the error an operator sees names the
/// original cause rather than only the fallback's failure.
fn bounded_cpu_build<T, F>(
    model_path: &Path,
    timeout: Duration,
    build: F,
    after: &str,
) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce(Vec<String>) -> Result<T, String> + Send + 'static,
{
    run_with_deadline(timeout, move || build(vec!["cpu".to_owned()])).unwrap_or_else(|why| {
        Err(format!(
            "load {}: {after}, and the CPU fallback then {why} within {}s",
            model_path.display(),
            timeout.as_secs()
        ))
    })
}

/// Configure and commit one session against `ep_priority`, with no
/// time bound of its own.
fn commit(
    model_path: &Path,
    ep_priority: &[String],
    tuning: &SessionTuning,
) -> Result<BuiltSession, String> {
    let (eps, ep_names) = execution_providers::selected_for_priority(ep_priority);
    let accelerated = has_accelerator(&ep_names);
    if tuning.no_cpu_fallback && !accelerated {
        return Err(format!(
            "none of {ep_priority:?} is available, and the CPU is not allowed"
        ));
    }
    let intra_threads = tuning
        .intra_threads
        .filter(|n| *n > 0)
        .unwrap_or_else(|| auto_intra_threads(tuning.concurrent_sessions, accelerated));

    debug!(
        model = %model_path.display(),
        intra_threads,
        allow_spinning = tuning.allow_spinning,
        concurrent_sessions = tuning.concurrent_sessions,
        accelerated,
        explicit = tuning.intra_threads.is_some(),
        "configuring ORT session thread pools"
    );

    // A commit builds on the shared WebGPU context too, and not only at
    // startup: the YOLOE image encoder is committed on the first
    // visual-prompt upload, while the detectors are running. The lock is
    // not re-entrant: nothing may run or drop an `OrtSession` while it
    // is held here.
    let webgpu = shares_webgpu_context(&ep_names);
    let _context = lock_shared_webgpu_context(webgpu);
    let mut builder = Session::builder().map_err(|e| format!("session builder: {e}"))?;
    if tuning.no_cpu_fallback {
        // The OpenVINO provider reads this too: without it, a model its NPU
        // compiler rejects is compiled for OpenVINO's own CPU device.
        builder = builder
            .with_config_entry("session.disable_cpu_ep_fallback", "1")
            .map_err(|e| format!("disable CPU fallback: {e}"))?;
    }
    let session = builder
        // ORT_ENABLE_ALL (99) — valid on every ONNX Runtime ABI.
        // NOT `Level3`: in ort 2.0-rc that maps to ORT_ENABLE_LAYOUT (3),
        // a level introduced in ONNX Runtime 1.22 that the ROCm 1.21
        // runtime rejects with "graph_optimization_level is not valid".
        .with_optimization_level(GraphOptimizationLevel::All)
        .map_err(|e| format!("opt level: {e}"))?
        .with_intra_threads(intra_threads)
        .map_err(|e| format!("intra threads: {e}"))?
        // Inter-op only applies with parallel execution mode, which we
        // never enable — pin it to 1 so ORT doesn't stand up a second
        // idle pool per session.
        .with_inter_threads(1)
        .map_err(|e| format!("inter threads: {e}"))?
        .with_intra_op_spinning(tuning.allow_spinning)
        .map_err(|e| format!("intra spin: {e}"))?
        .with_inter_op_spinning(tuning.allow_spinning)
        .map_err(|e| format!("inter spin: {e}"))?
        .with_execution_providers(eps)
        .map_err(|e| format!("EP register: {e}"))?
        .commit_from_file(model_path)
        .map_err(|e| format!("load {}: {e}", model_path.display()))?;

    Ok(BuiltSession {
        session: OrtSession {
            session: Some(session),
            shares_webgpu_context: webgpu,
        },
        ep_names,
        intra_threads,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SPEC-289 — a chain with no accelerator is refused outright, which is
    /// also what stops a wedged build being demoted to a CPU session.
    #[test]
    fn a_session_that_may_not_use_the_cpu_is_refused_without_an_accelerator() {
        let tuning = SessionTuning {
            no_cpu_fallback: true,
            ..Default::default()
        };
        let Err(why) = build_session(Path::new("unused.onnx"), &["cpu".to_owned()], &tuning) else {
            panic!("a CPU session was built");
        };
        assert!(why.contains("the CPU is not allowed"), "{why}");
    }

    /// The defect BUG-120 was filed for: a provider that never returns
    /// must still leave the caller with a CPU-backed session.
    #[test]
    fn a_wedged_accelerator_still_yields_a_cpu_backed_session() {
        let attempts = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = std::sync::Arc::clone(&attempts);
        let started = std::time::Instant::now();

        let built = build_or_demote_to_cpu(
            Path::new("/models/detector.onnx"),
            &["gpu".to_owned(), "cpu".to_owned()],
            Duration::from_millis(150),
            &AtomicBool::new(false),
            None,
            move |chain| {
                seen.lock().expect("attempt log").push(chain.join(","));
                if chain.iter().any(|e| e == "gpu") {
                    // Stands in for OpenVINO's GPU plugin wedging inside
                    // `commit_from_file` — it never returns at all.
                    std::thread::sleep(Duration::from_secs(60));
                }
                Ok(chain.join(","))
            },
        );

        assert_eq!(
            built,
            Ok("cpu".to_owned()),
            "a wedged accelerator must still produce a CPU-backed session"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "took {:?}, so the build is not bounded",
            started.elapsed()
        );
        let attempts = attempts.lock().expect("attempt log");
        assert_eq!(attempts.len(), 2, "exactly one retry, got {attempts:?}");
        assert_eq!(
            attempts.last().map(String::as_str),
            Some("cpu"),
            "the retry must drop the accelerator, not re-offer the same chain"
        );
    }

    /// Once one session has wedged, the rest of the process must not pay
    /// the budget again — several sessions are built serially at startup.
    ///
    /// The call counter is what makes this load-bearing. Asserting only
    /// on the returned value passes even with the short-circuit deleted,
    /// because the accelerator attempt would then panic on the assert
    /// below, latch, and retry on the CPU EP with the same result.
    #[test]
    fn a_wedge_demotes_every_later_session_in_the_process() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = std::sync::Arc::clone(&calls);
        let wedged = AtomicBool::new(true);
        let started = std::time::Instant::now();

        let built = build_or_demote_to_cpu(
            Path::new("/models/detector.onnx"),
            &["gpu".to_owned(), "cpu".to_owned()],
            Duration::from_secs(600),
            &wedged,
            None,
            move |chain| {
                counted.fetch_add(1, Ordering::Relaxed);
                Ok(chain.join(","))
            },
        );

        assert_eq!(built, Ok("cpu".to_owned()));
        assert_eq!(
            calls.load(Ordering::Relaxed),
            1,
            "a process that already wedged must go straight to the CPU EP, \
             not attempt the accelerator and fall back"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the budget was paid a second time"
        );
    }

    /// A build that *returns* an error has already let ORT resolve the
    /// rest of the chain, so the error is the answer. Widening the
    /// demotion to cover errors would silently mask a broken accelerator.
    #[test]
    fn a_provider_that_returns_an_error_is_not_demoted() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = std::sync::Arc::clone(&calls);
        let wedged = AtomicBool::new(false);

        let built: Result<String, String> = build_or_demote_to_cpu(
            Path::new("/models/detector.onnx"),
            &["gpu".to_owned(), "cpu".to_owned()],
            Duration::from_secs(30),
            &wedged,
            None,
            move |_| {
                counted.fetch_add(1, Ordering::Relaxed);
                Err("EP register: no device".to_owned())
            },
        );

        assert_eq!(built, Err("EP register: no device".to_owned()));
        assert_eq!(
            calls.load(Ordering::Relaxed),
            1,
            "a returned error is not a wedge and must not trigger a second build"
        );
        assert!(
            !wedged.load(Ordering::Relaxed),
            "a returned error must not demote the rest of the process"
        );
    }

    #[test]
    fn a_cpu_only_chain_is_built_on_the_calling_thread() {
        let on = std::thread::current().id();
        let built = build_or_demote_to_cpu(
            Path::new("/models/detector.onnx"),
            &["cpu".to_owned()],
            Duration::from_millis(1),
            &AtomicBool::new(false),
            None,
            move |_| Ok(std::thread::current().id()),
        );
        assert_eq!(
            built,
            Ok(on),
            "a chain with no accelerator must not pay for a thread or a deadline"
        );
    }

    /// Once anything in the process has wedged, even a CPU-only chain needs the
    /// deadline: the abandoned thread may hold an ORT process-global lock, so
    /// the unbounded path hangs startup outright instead of failing. Reachable
    /// because the fail-soft fallback is built with `["cpu"]` (BUG-133).
    #[test]
    fn a_cpu_only_chain_is_still_bounded_once_the_process_has_wedged() {
        let started = std::time::Instant::now();
        let built = build_or_demote_to_cpu(
            Path::new("/models/detector.onnx"),
            &["cpu".to_owned()],
            Duration::from_millis(100),
            &AtomicBool::new(true),
            None,
            move |_| {
                std::thread::sleep(Duration::from_secs(60));
                Ok("never delivered")
            },
        );
        assert!(
            built.is_err(),
            "a wedged process built a CPU-only chain without a bound"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the deadline did not apply; took {:?}",
            started.elapsed()
        );
    }

    /// Records every prewarm and every in-process build, in order, so a
    /// test can assert both that the prewarm ran and that it ran first.
    type CallLog = std::sync::Arc<std::sync::Mutex<Vec<String>>>;

    /// An in-process build that logs its chain and returns it joined.
    fn logging_build(log: &CallLog) -> impl Fn(Vec<String>) -> Result<String, String> {
        let log = std::sync::Arc::clone(log);
        move |chain| {
            let joined = chain.join(",");
            log.lock()
                .expect("call log")
                .push(format!("build:{joined}"));
            Ok(joined)
        }
    }

    /// A prewarm hook that logs its chain and answers `outcome`.
    fn logging_prewarm(
        log: &CallLog,
        outcome: PrewarmOutcome,
    ) -> impl Fn(&Path, &[String], Duration) -> PrewarmOutcome {
        let log = std::sync::Arc::clone(log);
        move |_, chain, _| {
            log.lock()
                .expect("call log")
                .push(format!("prewarm:{}", chain.join(",")));
            outcome.clone()
        }
    }

    fn build_with_prewarm(
        chain: &[&str],
        outcome: PrewarmOutcome,
        wedged: &AtomicBool,
    ) -> (Result<String, String>, Vec<String>) {
        let log = CallLog::default();
        let prewarm = logging_prewarm(&log, outcome);
        let chain: Vec<String> = chain.iter().map(|e| (*e).to_owned()).collect();
        let built = build_or_demote_to_cpu(
            Path::new("/models/detector.onnx"),
            &chain,
            Duration::from_secs(30),
            wedged,
            Some(&prewarm),
            logging_build(&log),
        );
        let calls = log.lock().expect("call log").clone();
        (built, calls)
    }

    /// The point of the prewarm (#360): the out-of-process compile has to
    /// fill the NEO cache *before* this process compiles, or this process
    /// still runs opencl-clang under the arena cap.
    #[test]
    fn an_openvino_chain_is_prewarmed_once_before_the_in_process_build() {
        let wedged = AtomicBool::new(false);
        let (built, calls) = build_with_prewarm(&["gpu", "cpu"], PrewarmOutcome::Built, &wedged);
        assert_eq!(built, Ok("gpu,cpu".to_owned()));
        assert_eq!(
            calls,
            ["prewarm:gpu,cpu", "build:gpu,cpu"],
            "the prewarm must run exactly once, and before the in-process build"
        );
        assert!(!wedged.load(Ordering::Relaxed));
    }

    /// Only the OpenVINO GPU plugin compiles kernels through opencl-clang.
    /// Prewarming any other chain doubles its startup cost for nothing.
    #[test]
    fn chains_that_do_not_reach_the_openvino_gpu_plugin_are_not_prewarmed() {
        for chain in [&["cpu"][..], &["npu"], &["npu", "cpu"], &["cuda", "cpu"]] {
            let (built, calls) = build_with_prewarm(
                chain,
                PrewarmOutcome::NeverReturned,
                &AtomicBool::new(false),
            );
            assert_eq!(built, Ok(chain.join(",")), "chain {chain:?}");
            assert_eq!(
                calls,
                [format!("build:{}", chain.join(","))],
                "chain {chain:?} was prewarmed"
            );
        }
    }

    /// A prewarm that fails leaves this process no worse off than before
    /// the prewarm existed: it compiles cold itself, on the chain asked for.
    #[test]
    fn a_failed_prewarm_still_builds_the_requested_chain_in_process() {
        let wedged = AtomicBool::new(false);
        let (built, calls) = build_with_prewarm(
            &["gpu", "cpu"],
            PrewarmOutcome::Failed("signal 11 (SIGSEGV)".to_owned()),
            &wedged,
        );
        assert_eq!(built, Ok("gpu,cpu".to_owned()));
        assert_eq!(calls, ["prewarm:gpu,cpu", "build:gpu,cpu"]);
        assert!(
            !wedged.load(Ordering::Relaxed),
            "a crashed prewarm is not a wedge and must not demote the process"
        );
    }

    /// A prewarm that never returned is the BUG-120 wedge observed one
    /// process earlier. Trying the accelerator again in-process would pay
    /// the budget a second time and then wedge with no way out.
    #[test]
    fn a_prewarm_that_never_returned_demotes_like_an_in_process_wedge() {
        let wedged = AtomicBool::new(false);
        let (built, calls) =
            build_with_prewarm(&["gpu", "cpu"], PrewarmOutcome::NeverReturned, &wedged);
        assert_eq!(built, Ok("cpu".to_owned()));
        assert_eq!(
            calls,
            ["prewarm:gpu,cpu", "build:cpu"],
            "the accelerator chain must not be tried in-process after the prewarm wedged"
        );
        assert!(
            wedged.load(Ordering::Relaxed),
            "later sessions must skip the accelerator too"
        );
    }

    /// Once the process has wedged, an OpenVINO chain goes straight to the
    /// CPU EP: prewarming it would spend a child on an accelerator this
    /// process has already given up on.
    #[test]
    fn a_wedged_process_skips_the_prewarm() {
        let (built, calls) = build_with_prewarm(
            &["gpu", "cpu"],
            PrewarmOutcome::Built,
            &AtomicBool::new(true),
        );
        assert_eq!(built, Ok("cpu".to_owned()));
        assert_eq!(calls, ["build:cpu"], "a wedged process must not prewarm");
    }

    #[test]
    fn only_gpu_and_openvino_entries_route_through_openvino() {
        assert!(routes_through_openvino(&["gpu".into(), "cpu".into()]));
        assert!(routes_through_openvino(&[" GPU ".into()]));
        assert!(routes_through_openvino(&["OpenVINO".into(), "cpu".into()]));
        assert!(routes_through_openvino(&["cuda".into(), "openvino".into()]));
        assert!(!routes_through_openvino(&["npu".into(), "cpu".into()]));
        assert!(!routes_through_openvino(&["cpu".into()]));
        assert!(!routes_through_openvino(&[
            "cuda".into(),
            "tensorrt".into()
        ]));
        assert!(!routes_through_openvino(&["gpu0".into()]));
        assert!(!routes_through_openvino(&[]));
    }

    #[test]
    fn a_build_that_never_returns_is_abandoned_at_the_deadline() {
        let started = std::time::Instant::now();
        let got = run_with_deadline(Duration::from_millis(100), || {
            std::thread::sleep(Duration::from_secs(60));
            "never delivered"
        });
        assert_eq!(
            got,
            Err("execution provider never returned"),
            "a wedged build must not be waited on forever"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "gave up after {:?}, so the deadline is not bounding the wait",
            started.elapsed()
        );
    }

    #[test]
    fn a_build_that_finishes_returns_its_value() {
        assert_eq!(
            run_with_deadline(Duration::from_secs(30), || 7u8),
            Ok(7),
            "a healthy build must pass its result through unchanged"
        );
    }

    /// A panicking provider must be reported as a panic, not as a
    /// provider that is still running — the diagnostic is the point.
    #[test]
    fn a_build_that_panics_is_not_reported_as_a_wedge() {
        assert_eq!(
            run_with_deadline(Duration::from_secs(30), || -> u8 {
                panic!("plugin exploded")
            }),
            Err("session build panicked without returning"),
        );
    }

    #[test]
    fn only_chains_naming_an_accelerator_are_time_bounded() {
        assert!(!requests_accelerator(&["cpu".into()]));
        assert!(requests_accelerator(&["gpu".into(), "cpu".into()]));
        assert!(requests_accelerator(&["npu".into(), "cpu".into()]));
        assert!(requests_accelerator(&["hailo".into(), "cpu".into()]));
    }

    #[test]
    fn accelerator_detection_ignores_cpu_entries() {
        assert!(!has_accelerator(&["cpu(fallback)".into()]));
        assert!(!has_accelerator(&["cpu".into()]));
        assert!(has_accelerator(&["openvino(NPU)".into(), "cpu".into()]));
        assert!(has_accelerator(&["cuda".into(), "cpu(fallback)".into()]));
        assert!(has_accelerator(&["vulkan(webgpu)".into()]));
    }

    #[test]
    fn only_the_webgpu_ep_shares_the_webgpu_context() {
        assert!(shares_webgpu_context(&[
            "vulkan(webgpu)".into(),
            "cpu(fallback)".into()
        ]));
        assert!(!shares_webgpu_context(&["cpu".into()]));
        assert!(!shares_webgpu_context(&[
            "openvino(NPU)".into(),
            "cpu".into()
        ]));
        assert!(!shares_webgpu_context(&[
            "cuda".into(),
            "cpu(fallback)".into()
        ]));
    }

    /// The defect #363 was filed for: two WebGPU sessions on two detector
    /// workers were inside ORT at once. The race itself needs a GPU (the
    /// harness on the issue reproduced it on an AMD 680M), so this pins
    /// the lock that prevents it. That `run` and `drop` take it is pinned
    /// by `a_webgpu_session_runs_and_releases_only_under_the_lock`; that
    /// `commit` does is not, because only a WebGPU EP sets the flag there.
    #[test]
    fn webgpu_sessions_never_overlap_and_other_sessions_are_not_held_back() {
        fn peak_overlap(shared: bool) -> usize {
            let inside = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let peak = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let start = std::sync::Arc::new(std::sync::Barrier::new(4));
            let workers: Vec<_> = (0..4)
                .map(|_| {
                    let (inside, peak, start) = (inside.clone(), peak.clone(), start.clone());
                    std::thread::spawn(move || {
                        start.wait();
                        for _ in 0..25 {
                            let _context = lock_shared_webgpu_context(shared);
                            let now = inside.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            std::thread::sleep(Duration::from_millis(2));
                            inside.fetch_sub(1, Ordering::SeqCst);
                        }
                    })
                })
                .collect();
            for w in workers {
                w.join().expect("worker");
            }
            peak.load(Ordering::SeqCst)
        }

        assert_eq!(
            peak_overlap(true),
            1,
            "two WebGPU sessions were inside ORT together"
        );
        assert!(
            peak_overlap(false) > 1,
            "sessions on other EPs were serialised"
        );
    }

    /// `y = Neg(x)` over a float `[1, 1]` tensor, encoded by hand so the
    /// test below needs no model file.
    fn neg_model() -> Vec<u8> {
        fn varint(mut v: u64, out: &mut Vec<u8>) {
            loop {
                let byte = (v & 0x7f) as u8;
                v >>= 7;
                if v == 0 {
                    out.push(byte);
                    return;
                }
                out.push(byte | 0x80);
            }
        }
        fn int(field: u64, v: u64, out: &mut Vec<u8>) {
            varint(field << 3, out);
            varint(v, out);
        }
        fn bytes(field: u64, v: &[u8], out: &mut Vec<u8>) {
            varint((field << 3) | 2, out);
            varint(v.len() as u64, out);
            out.extend_from_slice(v);
        }

        // TensorShapeProto.Dimension { dim_value: 1 }, twice.
        let mut dim = Vec::new();
        int(1, 1, &mut dim);
        let mut shape = Vec::new();
        bytes(1, &dim, &mut shape);
        bytes(1, &dim, &mut shape);
        // TypeProto { tensor_type: { elem_type: FLOAT, shape } }.
        let mut tensor = Vec::new();
        int(1, 1, &mut tensor);
        bytes(2, &shape, &mut tensor);
        let mut ty = Vec::new();
        bytes(1, &tensor, &mut ty);
        let value_info = |name: &[u8]| {
            let mut v = Vec::new();
            bytes(1, name, &mut v);
            bytes(2, &ty, &mut v);
            v
        };
        let mut node = Vec::new();
        bytes(1, b"x", &mut node);
        bytes(2, b"y", &mut node);
        bytes(4, b"Neg", &mut node);
        let mut graph = Vec::new();
        bytes(1, &node, &mut graph);
        bytes(2, b"g", &mut graph);
        bytes(11, &value_info(b"x"), &mut graph);
        bytes(12, &value_info(b"y"), &mut graph);
        let mut opset = Vec::new();
        int(2, 13, &mut opset);
        // ModelProto { ir_version: 8, graph, opset_import: [13] }.
        let mut model = Vec::new();
        int(1, 8, &mut model);
        bytes(7, &graph, &mut model);
        bytes(8, &opset, &mut model);
        model
    }

    /// Pins that `OrtSession::run` and its `Drop` both wait for the
    /// shared WebGPU context lock. Only the flag decides whether the lock
    /// is taken, so a CPU session with the flag set stands in for a WebGPU
    /// one. Needs the ORT library, which CI loads only in the system-libs
    /// job (`ORT_DYLIB_PATH`), so it runs on PRs labelled `system-libs`
    /// and on pushes to main; elsewhere it returns early.
    #[test]
    fn a_webgpu_session_runs_and_releases_only_under_the_lock() {
        use std::sync::mpsc::RecvTimeoutError;

        if std::env::var_os("ORT_DYLIB_PATH").is_none() {
            eprintln!("skipped: ORT_DYLIB_PATH is not set");
            return;
        }
        let name = format!("nexus-neg-{}.onnx", std::process::id());
        let model = std::env::temp_dir().join(name);
        std::fs::write(&model, neg_model()).expect("write model");
        let cpu = ["cpu".to_owned()];
        let tuning = SessionTuning::default();
        let mut built = commit(&model, &cpu, &tuning).expect("commit");
        let _ = std::fs::remove_file(&model);
        built.session.shares_webgpu_context = true;

        let (done_tx, done) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel::<()>();
        let held = SHARED_WEBGPU_CONTEXT.lock();
        let worker = std::thread::spawn(move || {
            use ort::value::TensorRef;
            let mut session = built.session;
            let x = ndarray::Array2::<f32>::ones((1, 1));
            let input = TensorRef::from_array_view(x.view()).expect("tensor");
            session.run(ort::inputs![input]).expect("run");
            done_tx.send("ran").expect("send");
            release.recv().expect("release signal");
            drop(session);
            done_tx.send("released").expect("send");
        });

        let wait = Duration::from_millis(300);
        assert_eq!(
            done.recv_timeout(wait),
            Err(RecvTimeoutError::Timeout),
            "run did not wait for the lock"
        );
        drop(held);
        assert_eq!(done.recv_timeout(Duration::from_secs(10)), Ok("ran"));

        let held = SHARED_WEBGPU_CONTEXT.lock();
        release_tx.send(()).expect("send");
        assert_eq!(
            done.recv_timeout(wait),
            Err(RecvTimeoutError::Timeout),
            "drop did not wait for the lock"
        );
        drop(held);
        assert_eq!(done.recv_timeout(Duration::from_secs(10)), Ok("released"));
        worker.join().expect("worker");
    }

    #[test]
    fn accelerated_sessions_get_a_small_pool() {
        assert_eq!(auto_intra_threads(1, true), ACCELERATED_INTRA_THREADS);
        assert_eq!(auto_intra_threads(8, true), ACCELERATED_INTRA_THREADS);
    }

    #[test]
    fn cpu_sessions_split_the_box_and_never_hit_zero() {
        let cores = available_cores();
        assert_eq!(auto_intra_threads(1, false), cores);
        // More sessions than cores must still leave each one a thread.
        assert_eq!(auto_intra_threads(cores * 4, false), 1);
    }

    #[test]
    fn concurrent_sessions_is_floored_at_one() {
        assert_eq!(SessionTuning::new(None, false, 0).concurrent_sessions, 1);
    }
}
