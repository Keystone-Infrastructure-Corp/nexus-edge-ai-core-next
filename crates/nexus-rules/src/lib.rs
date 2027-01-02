//! Rule evaluator. Currently a single backend ([`CelEngine`]) behind a
//! [`RuleEngine`] trait so future engines (Wasm, hosted JS, etc.) can
//! drop in without churn at the call site.
//!
//! Pipeline behaviour (gates, cooldowns, per-track state) is handled by
//! [`RuleEvaluator`] — the engine implementations only answer "does this
//! object match the predicate?".

#![forbid(unsafe_code)]

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use async_trait::async_trait;
use cel_interpreter::objects::{Key, Map as CelMap};
use cel_interpreter::{Context, Program, Value as CelValue};
use chrono::{DateTime, Datelike, Timelike, Utc};
use chrono_tz::Tz;
use nexus_config::{
    AlertScope, CameraConfig, RuleConfig, RulesBackendKind, RulesConfig, ZoneConfig,
};
use nexus_types::{
    AlertEvent, Artifacts, BBox, CameraId, FrameId, Severity, TraceId, TrackedObject,
};
use parking_lot::Mutex;
use serde_json::Value as JsonValue;
use thiserror::Error;
use tracing::{debug, warn};
use uuid::Uuid;

mod plate_list;
#[cfg(test)]
mod plate_tests;

use plate_list::{plate_list_of, tried_states, PlateState};
pub use plate_list::{
    stamp_plate_list, PlateListGate, PlateListValue, PlateRead, TrackFinal, TrackPlateState,
    END_GRACE, HOLD_AFTER_THRESHOLD, HOLD_MAX, HOLD_WITHOUT_PLATE, PLATE_LIST_ID_KEY,
    PLATE_LIST_KEY, PLATE_LIST_LATE_KEY, PLATE_LIST_POSSIBLE_KEY, PLATE_LIST_SUPERSEDES_KEY,
    PLATE_LIST_SUPPRESSED_KEY, STABLE_AGE_FRAMES, STALL_AFTER,
};

const STATIC_ALERT_EPOCH_ATTRIBUTE_KEY: &str = "tracker.static_alert_epoch";
/// Set by the parking-lot static filter on a track it is hiding.
const STATIC_ATTRIBUTE_KEY: &str = "tracker.is_static";

#[derive(Debug, Error)]
pub enum RulesError {
    #[error("compile: rule {0}: {1}")]
    Compile(String, String),
    #[error("evaluate: rule {0}: {1}")]
    Evaluate(String, String),
}

// ---------------------------------------------------------------------------
// Trait
// ---------------------------------------------------------------------------

#[async_trait]
pub trait RuleEngine: Send + Sync {
    /// Compile a rule. Called once per rule on load / reload.
    fn compile(&self, rule: &RuleConfig) -> Result<CompiledRule, RulesError>;

    /// Evaluate a compiled rule against an object. Pure — no side effects.
    fn matches(
        &self,
        compiled: &CompiledRule,
        object: &TrackedObject,
        camera_id: CameraId,
    ) -> Result<bool, RulesError>;

    fn kind(&self) -> RulesBackendKind;
}

/// Output of `compile`. Holds the parsed program alongside the original
/// config — the pipeline needs the gates.
pub struct CompiledRule {
    pub config: RuleConfig,
    /// SPEC-255: the rule reads `plate_list`, so it waits for a vehicle's plate.
    pub uses_plate_list: bool,
    /// See [`tried_states`]; empty for a rule that does not read `plate_list`.
    plate_states: Vec<PlateState>,
    program: ProgramRepr,
}

impl CompiledRule {
    /// SPEC-255: the state of `plate_states` that stands for `plate`: a list the
    /// rule does not name is like none.
    fn stands_for(&self, (value, list, possible): PlateState) -> PlateState {
        // Only a watch match can be possible.
        let possible = possible && value == PlateListValue::Watch;
        let named = self.plate_states.contains(&(value, list, possible));
        (value, list.filter(|_| named), possible)
    }

    /// SPEC-255: it runs on this camera and waits for plates.
    fn waits_on(&self, camera_id: CameraId) -> bool {
        let filter = self.config.gates.camera_filter.as_ref();
        self.uses_plate_list && self.config.enabled && filter.is_none_or(|f| f.contains(&camera_id))
    }
}

enum ProgramRepr {
    Cel(Program),
}

// ---------------------------------------------------------------------------
// CEL engine
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct CelEngine;

impl CelEngine {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl RuleEngine for CelEngine {
    fn compile(&self, rule: &RuleConfig) -> Result<CompiledRule, RulesError> {
        let prog = Program::compile(&rule.predicate.when)
            .map_err(|e| RulesError::Compile(rule.id.clone(), e.to_string()))?;
        let uses_plate_list = rule.predicate.when.contains(PLATE_LIST_KEY);
        Ok(CompiledRule {
            config: rule.clone(),
            uses_plate_list,
            plate_states: if uses_plate_list {
                tried_states(&rule.predicate.when)
            } else {
                Vec::new()
            },
            program: ProgramRepr::Cel(prog),
        })
    }

    fn matches(
        &self,
        compiled: &CompiledRule,
        object: &TrackedObject,
        camera_id: CameraId,
    ) -> Result<bool, RulesError> {
        let mut ctx = cel_context(camera_id, Tz::UTC);
        ctx.add_variable_from_value("object", object_to_cel(object));
        run_program(compiled, &ctx)
    }

    fn kind(&self) -> RulesBackendKind {
        RulesBackendKind::Cel
    }
}

/// A CEL scope with `camera` and `now` bound; the caller binds `object`.
fn cel_context(camera_id: CameraId, tz: Tz) -> Context<'static> {
    let mut ctx = Context::default();
    ctx.add_variable_from_value("camera", camera_to_cel(camera_id));
    ctx.add_variable_from_value("now", now_to_cel(Utc::now(), tz));
    ctx
}

fn run_program(compiled: &CompiledRule, ctx: &Context) -> Result<bool, RulesError> {
    let ProgramRepr::Cel(program) = &compiled.program;
    match program.execute(ctx) {
        Ok(CelValue::Bool(b)) => Ok(b),
        Ok(other) => Err(RulesError::Evaluate(
            compiled.config.id.clone(),
            format!("rule did not return Bool, got {:?}", other),
        )),
        Err(e) => Err(RulesError::Evaluate(
            compiled.config.id.clone(),
            e.to_string(),
        )),
    }
}

/// The key names of the binding's two fixed maps, in the order
/// `object_to_cel` supplies their values. Built once: `Key::from(&str)`
/// allocates a `String` and an `Arc`, 26 allocations per object per frame,
/// while cloning a built `Key` only bumps its refcount.
static BOX_KEYS: LazyLock<[Key; 6]> =
    LazyLock::new(|| ["x1", "y1", "x2", "y2", "width", "height"].map(Key::from));
static OBJECT_KEYS: LazyLock<[Key; 7]> = LazyLock::new(|| {
    [
        "label",
        "confidence",
        "track_id",
        "age_ms",
        "age_frames",
        "box",
        "attributes",
    ]
    .map(Key::from)
});

/// Most attribute names a thread keeps a built `Key` for. The names are data,
/// so the table stops growing here; a name past it gets a `Key` of its own
/// per object, as every name did before.
const ATTRIBUTE_KEYS_MAX: usize = 256;

thread_local! {
    /// The attribute names this thread has bound, each built into a `Key`
    /// once. The annotator stamps the same names on every object on every
    /// frame, and each `Key::from` allocates a `String` and an `Arc`. Per
    /// thread, so reading and filling it takes no lock.
    static ATTRIBUTE_KEYS: RefCell<HashMap<String, Key>> = RefCell::new(HashMap::new());
}

fn attribute_key(keys: &mut HashMap<String, Key>, name: &str) -> Key {
    if let Some(key) = keys.get(name) {
        return key.clone();
    }
    let key = Key::from(name);
    if keys.len() < ATTRIBUTE_KEYS_MAX {
        keys.insert(name.to_owned(), key.clone());
    }
    key
}

/// Bind an object for CEL straight from its typed fields. Produces exactly
/// what the former `json!` -> `serde_json::Value` -> CEL round trip did (see
/// the differential test), without building the intermediate tree.
fn object_to_cel(o: &TrackedObject) -> CelValue {
    let b = &o.bbox;
    let bbox = cel_map(
        &BOX_KEYS,
        [
            f32_to_cel(b.x1),
            f32_to_cel(b.y1),
            f32_to_cel(b.x2),
            f32_to_cel(b.y2),
            f32_to_cel(b.width()),
            f32_to_cel(b.height()),
        ],
    );
    let attributes: HashMap<Key, CelValue> = ATTRIBUTE_KEYS.with_borrow_mut(|keys| {
        o.attributes
            .iter()
            .map(|(k, v)| (attribute_key(keys, k), json_to_cel(v)))
            .collect()
    });
    cel_map(
        &OBJECT_KEYS,
        [
            CelValue::String(Arc::new(o.label.clone())),
            f32_to_cel(o.confidence),
            u64_to_cel(o.track_id),
            u64_to_cel(o.age_ms),
            CelValue::Int(o.age_frames.into()),
            bbox,
            CelValue::Map(CelMap {
                map: Arc::new(attributes),
            }),
        ],
    )
}

fn cel_map<const N: usize>(keys: &[Key; N], values: [CelValue; N]) -> CelValue {
    CelValue::Map(CelMap {
        map: Arc::new(keys.iter().cloned().zip(values).collect()),
    })
}

/// serde_json widens a finite f32 to an f64 number and has no NaN/inf, which
/// became `Null`.
fn f32_to_cel(f: f32) -> CelValue {
    if f.is_finite() {
        CelValue::Float(f as f64)
    } else {
        CelValue::Null
    }
}

/// A JSON number past `i64::MAX` came back as `UInt`, everything else `Int`.
fn u64_to_cel(u: u64) -> CelValue {
    i64::try_from(u).map_or(CelValue::UInt(u), CelValue::Int)
}

fn camera_to_cel(id: CameraId) -> CelValue {
    json_to_cel(&serde_json::json!({ "id": id }))
}

/// `hour` and `day_of_week` (1 Monday to 7 Sunday) are UTC; the `local_`
/// pair is the same instant in `tz` (SPEC-221).
fn now_to_cel(now: DateTime<Utc>, tz: Tz) -> CelValue {
    let local = now.with_timezone(&tz);
    json_to_cel(&serde_json::json!({
        "unix_ms": now.timestamp_millis(),
        "hour": now.format("%H").to_string().parse::<i64>().unwrap_or(0),
        "day_of_week": now.format("%u").to_string().parse::<i64>().unwrap_or(0),
        "local_hour": local.hour(),
        "local_day_of_week": local.weekday().number_from_monday(),
    }))
}

fn json_to_cel(v: &JsonValue) -> CelValue {
    // cel-interpreter 0.10 does not implement `From<serde_json::Value>` for
    // `Value`, so walk the tree manually. Mapping is straightforward: numbers
    // become Int/UInt/Float depending on shape, objects become Maps keyed by
    // string. Anything we can't represent (e.g. JSON `null`) becomes
    // `CelValue::Null`.
    match v {
        JsonValue::Null => CelValue::Null,
        JsonValue::Bool(b) => CelValue::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                CelValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                CelValue::UInt(u)
            } else if let Some(f) = n.as_f64() {
                CelValue::Float(f)
            } else {
                CelValue::Null
            }
        }
        JsonValue::String(s) => CelValue::String(std::sync::Arc::new(s.clone())),
        JsonValue::Array(items) => {
            let converted: Vec<CelValue> = items.iter().map(json_to_cel).collect();
            CelValue::from(converted)
        }
        JsonValue::Object(map) => {
            let entries: std::collections::HashMap<String, CelValue> = map
                .iter()
                .map(|(k, val)| (k.clone(), json_to_cel(val)))
                .collect();
            CelValue::from(entries)
        }
    }
}

// ---------------------------------------------------------------------------
// Pipeline-facing wrapper: gates, cooldowns, per-track state, hot-reload.
// ---------------------------------------------------------------------------

#[derive(Default, Clone)]
struct StaticAlertState {
    epoch: u64,
    consecutive_hits: u32,
    emitted: bool,
}

#[derive(Default, Clone)]
struct TrackState {
    consecutive_hits: u32,
    /// Frame the streak last saw; a repeat of it is not new evidence.
    last_frame: Option<FrameId>,
    /// Capture stamp of the frame the last alert fired on.
    last_emitted: Option<Instant>,
    static_alerts: HashMap<u64, StaticAlertState>,
    /// SPEC-218 — objects this rule alerted on, under `alert_scope: object`.
    alerted: Vec<AlertedObject>,
    /// SPEC-218 — tracks that joined an entry through its static window, with
    /// the box each joined at and the entry's `last_seen` before it joined.
    /// Bounded by the entries' track ids.
    absorbed: Vec<(u64, BBox, Instant)>,
    /// SPEC-255: per vehicle track, for a rule that reads `plate_list` only.
    plates: HashMap<u64, PlateMemory>,
    /// SPEC-255: the last frame's `live` tracks, for a vehicle that alerts
    /// after it left. Same rules only.
    live: Vec<(u64, String)>,
}

/// SPEC-255: vehicle tracks remembered per rule and camera, and for how long
/// one is kept that is no longer seen.
const PLATE_TRACKS_CAP: usize = 256;
const PLATE_TRACK_UNSEEN: Duration = Duration::from_secs(30);
/// Two births further apart than this are two vehicles under one track id.
const SAME_BIRTH: Duration = Duration::from_millis(250);

/// SPEC-255: a vehicle as it passed a rule's gates, with the `now` rules read
/// on that frame: a rule for the night decides on when it was seen.
struct SeenObject {
    object: TrackedObject,
    now: CelValue,
}

/// SPEC-255: what a rule that reads `plate_list` remembers of a vehicle track.
#[derive(Clone)]
struct PlateMemory {
    /// When the track began, in capture time; `None` while unknown.
    birth: Option<Instant>,
    /// Real time, so a capture stamp that jumps does not drop the track.
    last_seen: Instant,
    /// It passed the gates on this frame.
    judged: bool,
    /// The last object that passed the gates.
    last: Arc<SeenObject>,
    /// By state of `CompiledRule::plate_states`: the last object the rule was
    /// not true for as it was, and is with that state.
    would: Vec<(PlateState, Arc<SeenObject>)>,
    /// The state the rule was last false on, or settled on. `None` once it is
    /// true on that same state, or `TrackState::ruled`: no state keeps it quiet.
    decided: Option<PlateState>,
    /// The rule held this vehicle and has not decided since.
    owed: bool,
    /// It raised an alert and has not been false since.
    fired: bool,
    /// The static epoch it last alerted in.
    alerted_epoch: Option<u64>,
    /// The suppression event, and whether a late alert has replaced it.
    suppressed: Option<(Uuid, bool)>,
}

impl PlateMemory {
    fn new(birth: Option<Instant>, now: Instant, seen: &Arc<SeenObject>) -> Self {
        Self {
            birth,
            last_seen: now,
            judged: true,
            last: seen.clone(),
            would: Vec::new(),
            decided: None,
            owed: false,
            fired: false,
            alerted_epoch: None,
            suppressed: None,
        }
    }

    fn decide(&mut self, plate: PlateState) {
        self.owed = false;
        self.decided = Some(plate);
    }

    /// The rule still has to decide this vehicle on `plate`.
    fn unsettled(&self, plate: PlateState) -> bool {
        self.owed || (!self.fired && self.decided.is_some_and(|d| d != plate))
    }

    fn would(&self, plate: PlateState) -> Option<&Arc<SeenObject>> {
        let (_, seen) = self.would.iter().find(|(state, _)| *state == plate)?;
        Some(seen)
    }

    fn remember(&mut self, plate: PlateState, seen: &Arc<SeenObject>) {
        self.would.retain(|(state, _)| *state != plate);
        self.would.push((plate, seen.clone()));
    }
}

/// When the track of `o` began. A capture clock that jumped back leaves a
/// track of several frames with age 0, which says nothing.
fn birth(o: &TrackedObject, captured_mono: Instant) -> Option<Instant> {
    if o.age_ms == 0 && o.age_frames > 1 {
        return None;
    }
    captured_mono.checked_sub(Duration::from_millis(o.age_ms))
}

/// SPEC-255: one vehicle of a frame for the rules that read `plate_list`.
struct PlateObject {
    seen: Arc<SeenObject>,
    /// The object again, to put a state on.
    other: TrackedObject,
    /// The binding with each state that a rule was tried on so far.
    with: Vec<(PlateState, CelValue)>,
}

impl PlateObject {
    fn new(o: &TrackedObject, ctx: &Context) -> Self {
        Self {
            seen: Arc::new(SeenObject {
                object: o.clone(),
                now: ctx.get_variable("now").unwrap_or(CelValue::Null),
            }),
            other: o.clone(),
            with: Vec::new(),
        }
    }

    fn with(&mut self, plate: PlateState) -> CelValue {
        if let Some((_, binding)) = self.with.iter().find(|(state, _)| *state == plate) {
            return binding.clone();
        }
        stamp_plate_list(&mut self.other, plate.0, plate.1, plate.2);
        let binding = object_to_cel(&self.other);
        self.with.push((plate, binding.clone()));
        binding
    }
}

/// The frame an event is raised on.
struct FrameStamp<'a> {
    camera_id: CameraId,
    frame_id: FrameId,
    captured_at: DateTime<Utc>,
    captured_mono: Instant,
    trace_id: &'a TraceId,
    width: u32,
    height: u32,
}

/// SPEC-218 — the memory holds at most this many objects per rule and camera.
const ALERTED_OBJECTS_CAP: usize = 64;
/// SPEC-218 — an entry that has moved matches a new box only this long.
const MOVED_MATCH_WINDOW: Duration = Duration::from_secs(15);
/// Track ids kept per entry; older ids of the same object still match by box.
const ALERTED_TRACK_IDS_CAP: usize = 8;

#[derive(Clone)]
struct AlertedObject {
    label_group: String,
    track_ids: Vec<u64>,
    first_box: BBox,
    last_box: BBox,
    last_seen: Instant,
    last_alerted: Instant,
}

impl AlertedObject {
    /// Moved by more than its own box size since it was first seen.
    fn moved(&self) -> bool {
        moved_from(&self.first_box, &self.last_box)
    }
}

/// The centre moved from `from` to `to` by more than `from`'s own size.
fn moved_from(from: &BBox, to: &BBox) -> bool {
    let ((fx, fy), (lx, ly)) = (from.center(), to.center());
    (lx - fx).abs() > from.width() || (ly - fy).abs() > from.height()
}

/// Every `vehicle.*` label is one group: the detector flips car and truck.
fn label_group(label: &str) -> &str {
    if label.starts_with("vehicle.") {
        "vehicle"
    } else {
        label
    }
}

/// SPEC-218 — the remembered object `o` (detected at `b`) is, if any: by track
/// id, else the best overlapping entry of its label group inside its window.
/// A static entry's window is `realert_after_ms`, or 30 minutes when that is
/// `0`. `live` holds the frame's detected tracks: an entry one of them owns by
/// id is not open to another track by overlap.
fn find_alerted(
    memory: &[AlertedObject],
    o: &TrackedObject,
    b: &BBox,
    now: Instant,
    realert_after_ms: u64,
    live: &[(u64, &str)],
) -> Option<usize> {
    // A camera restart resets the tracker's ids, so an id counts only for a
    // same-group entry seen within the moved window.
    let owns = |e: &AlertedObject, id: u64, group: &str| {
        e.track_ids.contains(&id)
            && e.label_group == group
            && now.saturating_duration_since(e.last_seen) <= MOVED_MATCH_WINDOW
    };
    let group = label_group(&o.label);
    if let Some(i) = memory.iter().position(|e| owns(e, o.track_id, group)) {
        return Some(i);
    }
    let static_window = Duration::from_millis(match realert_after_ms {
        0 => nexus_config::DEFAULT_REALERT_AFTER_MS,
        ms => ms,
    });
    let (cx, cy) = b.center();
    memory
        .iter()
        .enumerate()
        .filter(|(_, e)| e.label_group == group)
        .filter(|(_, e)| {
            let window = if e.moved() {
                MOVED_MATCH_WINDOW
            } else {
                static_window
            };
            now.saturating_duration_since(e.last_seen) <= window
        })
        .filter(|(_, e)| {
            !live
                .iter()
                .any(|&(id, g)| id != o.track_id && owns(e, id, g))
        })
        .map(|(i, e)| (i, e, e.last_box.iou(b)))
        .filter(|(_, e, iou)| {
            let l = &e.last_box;
            *iou >= 0.3 || (l.x1..=l.x2).contains(&cx) && (l.y1..=l.y2).contains(&cy)
        })
        .max_by(|a, b| a.2.total_cmp(&b.2))
        .map(|(i, _, _)| i)
}

/// SPEC-223: a zone id a rule names that a camera in its scope does not
/// have. The rule matches nothing on that camera.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct UnresolvedZone {
    pub camera_id: CameraId,
    pub zone_id: String,
}

/// SPEC-223: the zone ids `rule` names that each camera its camera filter
/// admits does not define, in camera then rule order. Disabled rules and
/// cameras are included: this is the configured scope, not only what runs.
pub fn unresolved_zones(rule: &RuleConfig, cameras: &[CameraConfig]) -> Vec<UnresolvedZone> {
    let ids = rule.gates.zones.as_deref().unwrap_or_default();
    cameras
        .iter()
        .filter(|c| {
            rule.gates
                .camera_filter
                .as_ref()
                .is_none_or(|f| f.contains(&c.id))
        })
        .flat_map(|c| {
            ids.iter()
                .enumerate()
                .filter(|&(i, id)| !ids[..i].contains(id) && !c.zones.iter().any(|z| &z.id == id))
                .map(|(_, id)| UnresolvedZone {
                    camera_id: c.id,
                    zone_id: id.clone(),
                })
        })
        .collect()
}

pub struct RuleEvaluator {
    engine: Arc<dyn RuleEngine>,
    rules: ArcSwap<Vec<Arc<CompiledRule>>>,
    /// (rule_id, camera_id, _) -> per-(rule, camera) debounce +
    /// cooldown state. The third tuple element is a fixed `0`: the
    /// debounce ladder (`consecutive_frames`) and the `cooldown_ms`
    /// suppression window are scoped per rule-per-camera, NOT per
    /// track — keying on `track_id` let the tracker's ID churn
    /// (a new id for the same real object after an occlusion /
    /// re-entry) bypass the cooldown and flood alerts.
    track_state: Mutex<HashMap<(String, CameraId, u64), TrackState>>,
    /// The delivery settings' IANA name and the zone it resolved to (UTC
    /// when unknown); `now.local_*` is computed in it.
    timezone: ArcSwap<(String, Tz)>,
    /// SPEC-223: the zone ids each (rule, camera) last warned as missing, so
    /// a missing zone warns once per change, not per frame. A reload clears it.
    zone_warnings: Mutex<HashMap<(String, CameraId), Vec<String>>>,
}

impl RuleEvaluator {
    pub fn new(cfg: &RulesConfig, rules: &[RuleConfig]) -> Result<Self, RulesError> {
        let engine: Arc<dyn RuleEngine> = match cfg.backend {
            RulesBackendKind::Cel => Arc::new(CelEngine::new()),
        };
        let compiled = compile_all(&*engine, rules)?;
        Ok(Self {
            engine,
            rules: ArcSwap::from_pointee(compiled),
            track_state: Mutex::new(HashMap::new()),
            timezone: ArcSwap::from_pointee(("UTC".to_owned(), Tz::UTC)),
            zone_warnings: Mutex::new(HashMap::new()),
        })
    }

    /// Set the delivery settings' timezone that rules read as `now.local_hour`
    /// and `now.local_day_of_week`. An unknown or empty name falls back to UTC
    /// and warns once: only a changed name is parsed again.
    pub fn set_timezone(&self, name: &str) {
        if self.timezone.load().0 == name {
            return;
        }
        let tz = name.parse::<Tz>().unwrap_or_else(|e| {
            warn!(timezone = name, error = %e, "rules: unknown timezone, now.local_* falls back to UTC");
            Tz::UTC
        });
        self.timezone.store(Arc::new((name.to_owned(), tz)));
    }

    /// [`RuleEngine::matches`] with `now.local_*` in this evaluator's
    /// timezone, so the rule preview agrees with live evaluation. No gates,
    /// no debounce.
    pub fn matches_in_timezone(
        &self,
        compiled: &CompiledRule,
        object: &TrackedObject,
        camera_id: CameraId,
    ) -> Result<bool, RulesError> {
        let mut ctx = cel_context(camera_id, self.timezone.load().1);
        ctx.add_variable_from_value("object", object_to_cel(object));
        run_program(compiled, &ctx)
    }

    /// Atomic hot-reload. Atomic from readers' POV; per-track state is preserved.
    pub fn reload(&self, rules: &[RuleConfig]) -> Result<(), RulesError> {
        let compiled = Arc::new(compile_all(&*self.engine, rules)?);
        self.rules.store(compiled.clone());
        // A rule that no longer waits for plates decides no vehicle it held.
        for ((id, camera, _), state) in self.track_state.lock().iter_mut() {
            let waits = |r: &Arc<CompiledRule>| r.config.id == *id && r.waits_on(*camera);
            if !compiled.iter().any(waits) {
                state.plates.clear();
            }
        }
        self.zone_warnings.lock().clear();
        Ok(())
    }

    /// SPEC-223: warn once per zone when the zones `rule` names that `camera`
    /// lacks differ from the last set warned for that pair.
    fn warn_unresolved_zones(&self, rule: &str, camera: CameraId, missing: &[&String]) {
        let mut warned = self.zone_warnings.lock();
        if missing.is_empty() && warned.is_empty() {
            return;
        }
        let key = (rule.to_owned(), camera);
        let unchanged = warned.get(&key).map_or(missing.is_empty(), |prev| {
            prev.iter().eq(missing.iter().copied())
        });
        if unchanged {
            return;
        }
        for zone in missing {
            warn!(rule, camera, zone = %zone,
                "rules: rule names a zone this camera does not have; it matches nothing on this camera");
        }
        if missing.is_empty() {
            warned.remove(&key);
        } else {
            warned.insert(key, missing.iter().map(|z| (*z).clone()).collect());
        }
    }

    pub fn engine_kind(&self) -> RulesBackendKind {
        self.engine.kind()
    }

    /// M7 per-rule sink routing — return the configured `sinks`
    /// allow-list for `rule_id` from the live (hot-reloaded) rule
    /// set. `Some(vec![])` means the rule exists and routes to every
    /// configured sink (the default); `Some(non-empty)` restricts to
    /// the named sink ids; `None` means no rule with that id is
    /// currently loaded. Reads the same `ArcSwap` snapshot as
    /// [`Self::evaluate`], so a concurrent [`Self::reload`] is
    /// observed atomically.
    pub fn sinks_for(&self, rule_id: &str) -> Option<Vec<String>> {
        let rules = self.rules.load();
        rules
            .iter()
            .find(|r| r.config.id == rule_id)
            .map(|r| r.config.sinks.clone())
    }

    /// ADR-095 — the rule's talk-down action and its `verify` flag from the live
    /// rule set; `None` when the rule is unknown or has no `talk_down`.
    pub fn talk_down_for(&self, rule_id: &str) -> Option<(nexus_config::RuleTalkDown, bool)> {
        let rules = self.rules.load();
        let c = &rules.iter().find(|r| r.config.id == rule_id)?.config;
        Some((c.talk_down.clone()?, c.verify))
    }

    /// Evaluate every rule against every tracked object on a frame.
    /// Returns the events that should be persisted + published.
    ///
    /// `frame_width` / `frame_height` are the pixel dimensions of the
    /// frame the objects were detected on; they're needed so the
    /// per-rule zone gate can normalise the object's bbox centre
    /// before doing point-in-polygon. The supervisor already has
    /// these in `Frame.width` / `Frame.height` — pass them through
    /// rather than threading the whole `Frame`, so this crate stays
    /// free of any frame/image dependency.
    ///
    /// `captured_at` and `captured_mono` are the frame's two capture
    /// stamps (`Frame::captured_at`, `Frame::captured_mono`). An alert
    /// carries `captured_at`; `cooldown_ms` is measured on
    /// `captured_mono`, so neither a backlog drained in a burst nor a
    /// step of the wall clock moves it.
    ///
    /// `camera_zones` is the **full** zone list configured on the
    /// camera that produced `objects`. Zones are looked up by `id`
    /// against `rule.zones` (the rule stores only ids); a rule with
    /// no `zones` set is unaffected by this argument.
    ///
    /// `objects` is any cloneable iterator, walked once after a clone counts
    /// it: the supervisor passes every tracked object without copying it,
    /// and a `&[TrackedObject]` or `&Vec` works as before. A track the
    /// parking-lot static filter is hiding (`tracker.is_static`) is not
    /// evaluated, but passing it keeps its alert episode while it is hidden.
    #[allow(clippy::too_many_arguments)] // 10 args is the natural shape: rule eval inherently needs frame
                                         // stamps + dims + zones + identifiers; bundling them would just
                                         // push the boilerplate to every caller.
    pub fn evaluate<'a>(
        &self,
        camera_id: CameraId,
        frame_id: FrameId,
        captured_at: DateTime<Utc>,
        captured_mono: Instant,
        trace_id: &TraceId,
        frame_width: u32,
        frame_height: u32,
        camera_zones: &[ZoneConfig],
        objects: impl IntoIterator<Item = &'a TrackedObject, IntoIter: Clone>,
    ) -> Vec<AlertEvent> {
        self.evaluate_frame(
            true,
            camera_id,
            frame_id,
            captured_at,
            captured_mono,
            trace_id,
            frame_width,
            frame_height,
            camera_zones,
            objects,
        )
    }

    /// [`Self::evaluate`] for a frame whose detector may have been skipped
    /// (crowd skip policy). `detector_ran == false` means the frame carries no
    /// detection evidence, so the ordinary debounce streak neither advances nor
    /// resets, like a frame that never reaches the evaluator.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_frame<'a>(
        &self,
        detector_ran: bool,
        camera_id: CameraId,
        frame_id: FrameId,
        captured_at: DateTime<Utc>,
        captured_mono: Instant,
        trace_id: &TraceId,
        frame_width: u32,
        frame_height: u32,
        camera_zones: &[ZoneConfig],
        objects: impl IntoIterator<Item = &'a TrackedObject, IntoIter: Clone>,
    ) -> Vec<AlertEvent> {
        let rules = self.rules.load();
        let tz = self.timezone.load().1;
        let mut out = Vec::new();
        let mut state = self.track_state.lock();

        // Pre-resolve frame dims into f32 once; the per-object
        // normalise math doesn't need anything else.
        let fw = frame_width.max(1) as f32;
        let fh = frame_height.max(1) as f32;

        let now = Instant::now();
        let frame = FrameStamp {
            camera_id,
            frame_id,
            captured_at,
            captured_mono,
            trace_id,
            width: frame_width,
            height: frame_height,
        };

        // One CEL scope, and one binding per object, shared by every rule of
        // this frame and built on first use. `now` is therefore bound once:
        // it is constant across every rule and object in this evaluation.
        // Each binding is kept beside its object, so a rule only ever reads
        // the binding of the object it is evaluating.
        let mut cel: Option<Context<'static>> = None;
        // The third part is for rules that read `plate_list` only.
        type Shared<'a> = (
            &'a TrackedObject,
            Option<CelValue>,
            Option<Box<PlateObject>>,
        );
        let mut objects: Vec<Shared> = {
            let objects = objects.into_iter();
            let mut v = Vec::with_capacity(objects.clone().count());
            v.extend(objects.map(|o| (o, None, None)));
            v
        };
        // SPEC-218 — the frame's detected, evaluated tracks, for the object
        // memory only; empty unless a rule uses `alert_scope: object`.
        let live: Vec<(u64, &str)> = if rules
            .iter()
            .any(|r| r.config.debounce.alert_scope == AlertScope::Object)
        {
            objects
                .iter()
                .filter(|(o, ..)| {
                    o.detection_bbox.is_some()
                        && o.attributes
                            .get(STATIC_ATTRIBUTE_KEY)
                            .and_then(JsonValue::as_bool)
                            != Some(true)
                })
                .map(|(o, ..)| (o.track_id, label_group(&o.label)))
                .collect()
        } else {
            Vec::new()
        };

        for rule in rules.iter() {
            let cfg = &rule.config;
            if !cfg.enabled {
                continue;
            }
            if let Some(filter) = &cfg.gates.camera_filter {
                if !filter.contains(&camera_id) {
                    continue;
                }
            }

            // Resolve the rule's zone allow-list into the actual
            // polygons exactly once per (rule, frame) — not per
            // (rule, object). The allow-list is typically tiny
            // (<10 entries) but we still pay an O(rules * objects)
            // multiplier in the inner loop without this.
            //
            // Tri-state encoding:
            //   * `None`     ⇒ no zone gate (rule fires anywhere)
            //   * `Some(vs)` ⇒ object must fall inside at least one
            //                  zone in `vs` (may be empty if every
            //                  configured id failed to resolve —
            //                  see below).
            //
            // Missing ids are skipped per-id and warned once per change
            // (SPEC-223) so misconfigurations are visible.
            // But if `cfg.zones` was set + non-empty AND every id
            // failed to resolve (e.g. the operator deleted every
            // referenced zone), we keep `Some(vec![])` rather than
            // collapsing to `None` — otherwise the rule would
            // silently widen to fire on the whole frame, which is
            // the worst possible failure mode (false-positive
            // security alerts). Empty Vec ⇒ inside-any test
            // returns false ⇒ rule suppresses everywhere on this
            // camera until the operator fixes the config.
            let rule_zones: Option<Vec<&ZoneConfig>> = match &cfg.gates.zones {
                None => None,
                Some(ids) if ids.is_empty() => None,
                Some(ids) => {
                    let mut resolved: Vec<&ZoneConfig> = Vec::with_capacity(ids.len());
                    let mut missing: Vec<&String> = Vec::new();
                    for id in ids {
                        if let Some(z) = camera_zones.iter().find(|z| &z.id == id) {
                            resolved.push(z);
                        } else if !missing.contains(&id) {
                            missing.push(id);
                        }
                    }
                    self.warn_unresolved_zones(&cfg.id, camera_id, &missing);
                    Some(resolved)
                }
            };

            // Cooldown + debounce are scoped per (rule, camera), not per
            // track: the fixed `0` collapses every track on this camera
            // onto one debounce entry so tracker ID churn can't bypass
            // `cooldown_ms`. Looked up once per rule, not per object.
            let entry = state.entry((cfg.id.clone(), camera_id, 0u64)).or_default();
            entry
                .static_alerts
                .retain(|track_id, _| objects.iter().any(|(o, ..)| o.track_id == *track_id));
            // A join lasts while an entry holds its id, so a new id for the
            // same track (an id switch) can take it over.
            let alerted = &entry.alerted;
            entry
                .absorbed
                .retain(|(id, ..)| alerted.iter().any(|e| e.track_ids.contains(id)));
            // The ordinary streak counts frames: one step per frame with an
            // eligible match, a reset on a frame with none. Object order must
            // not matter, so the reset waits until every object is judged.
            let repeated = entry.last_frame == Some(frame_id);
            if detector_ran {
                entry.last_frame = Some(frame_id);
            }
            // A repeat or a detector-skipped frame is no new evidence.
            let no_evidence = repeated || !detector_ran;
            let mut frame_matched = false;
            // A vehicle whose plate is pending was skipped on this frame.
            let mut held = false;
            if rule.uses_plate_list {
                let ctx = cel.get_or_insert_with(|| cel_context(camera_id, tz));
                entry.live = match cfg.debounce.alert_scope {
                    AlertScope::Object => live.iter().map(|&(id, g)| (id, g.into())).collect(),
                    _ => Vec::new(),
                };
                for (o, ..) in &objects {
                    let Some(mem) = entry.plates.get_mut(&o.track_id) else {
                        continue;
                    };
                    let born = birth(o, captured_mono);
                    let younger = o.age_frames < mem.last.object.age_frames;
                    if younger
                        || mem.birth.zip(born).is_some_and(|(a, b)| {
                            a.saturating_duration_since(b) > SAME_BIRTH
                                || b.saturating_duration_since(a) > SAME_BIRTH
                        })
                    {
                        out.extend(forget(entry, rule, &frame, ctx, o.track_id, &live));
                        // Epochs count from 0 on each track.
                        entry.static_alerts.remove(&o.track_id);
                        continue;
                    }
                    mem.birth = mem.birth.or(born);
                    mem.last_seen = now;
                    mem.judged = false;
                }
                let unseen: Vec<u64> = entry
                    .plates
                    .iter()
                    .filter(|(_, m)| {
                        now.saturating_duration_since(m.last_seen) > PLATE_TRACK_UNSEEN
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for id in unseen {
                    out.extend(forget(entry, rule, &frame, ctx, id, &live));
                }
            }

            for (o, binding, plate_object) in objects.iter_mut() {
                let o: &TrackedObject = o;
                if o.attributes
                    .get(STATIC_ATTRIBUTE_KEY)
                    .and_then(JsonValue::as_bool)
                    == Some(true)
                {
                    continue;
                }
                // Rules fire on evidence from THIS frame only. A
                // predicted-only ("coasting") track carries no
                // detection on this frame — ByteTrack keeps emitting
                // it for up to `max_lost_frames` ticks after the
                // detector last saw it, parked at its stale
                // EMA-smoothed position with a frozen confidence.
                // Evaluating those produced "trailing" alerts: a fresh
                // event every `cooldown_ms` for an object that had
                // already left, whose snapshot burned the stale box
                // onto an empty frame while the alert clip — which
                // already gates on `detection_bbox` — correctly showed
                // nothing. `detection_bbox` is `Some` iff the tracker
                // matched a real detection this frame, so it is both
                // the gate and the box we report.
                let Some(detection_bbox) = o.detection_bbox else {
                    continue;
                };
                if o.age_ms < cfg.debounce.min_track_age_ms {
                    continue;
                }

                // Zone gate (if any): object's bbox centre, normalised
                // by the current frame dims, must fall inside at least
                // one of the rule's allow-listed zones on this camera.
                if let Some(zones) = &rule_zones {
                    let (cx, cy) = o.bbox.center();
                    let nx = (cx / fw).clamp(0.0, 1.0);
                    let ny = (cy / fh).clamp(0.0, 1.0);
                    let inside_any = zones.iter().any(|z| point_in_polygon(nx, ny, &z.polygon));
                    if !inside_any {
                        continue;
                    }
                }

                let plate = if rule.uses_plate_list {
                    plate_list_of(o)
                } else {
                    None
                };
                if plate.is_some() {
                    let ctx = cel.get_or_insert_with(|| cel_context(camera_id, tz));
                    let p = plate_object.get_or_insert_with(|| Box::new(PlateObject::new(o, ctx)));
                    if entry.plates.len() >= PLATE_TRACKS_CAP
                        && !entry.plates.contains_key(&o.track_id)
                    {
                        let oldest = entry.plates.iter().min_by_key(|(_, m)| m.last_seen);
                        if let Some(id) = oldest.map(|(id, _)| *id) {
                            out.extend(forget(entry, rule, &frame, ctx, id, &live));
                        }
                    }
                    let mem = entry.plates.entry(o.track_id).or_insert_with(|| {
                        let mut mem = PlateMemory::new(birth(o, captured_mono), now, &p.seen);
                        // It may have alerted before the rule read `plate_list`.
                        let alerted = entry.static_alerts.get(&o.track_id);
                        mem.alerted_epoch = alerted.filter(|a| a.emitted).map(|a| a.epoch);
                        mem
                    });
                    mem.judged = true;
                    mem.last = p.seen.clone();
                }
                let pending = plate.is_some_and(|p| p.0 == PlateListValue::Pending);

                let ctx = cel.get_or_insert_with(|| cel_context(camera_id, tz));
                let result = if pending {
                    Ok(false)
                } else {
                    let object = binding.get_or_insert_with(|| object_to_cel(o));
                    ctx.add_variable_from_value("object", object.clone());
                    run_program(rule, ctx)
                };

                // A frame the rule is true on is for the streak and the
                // cooldown alone to decide.
                let open = plate.filter(|_| !matches!(result, Ok(true)));
                let mem = entry.plates.get_mut(&o.track_id);
                if let (Some(plate), Some(mem), Some(p)) = (open, mem, plate_object.as_deref_mut())
                {
                    let mut any = false;
                    let as_it_is = rule.stands_for(plate);
                    for state in rule.plate_states.iter().filter(|s| **s != as_it_is) {
                        ctx.add_variable_from_value("object", p.with(*state));
                        if matches!(run_program(rule, ctx), Ok(true)) {
                            mem.remember(*state, &p.seen);
                            any = true;
                        }
                    }
                    if pending {
                        mem.owed = true;
                        held = true;
                        // The tracker may give a remembered object a new id
                        // while it is held.
                        if any && remembers_objects(rule, o) {
                            join_alerted(entry, rule, &frame, o, detection_bbox, &live);
                        }
                        continue;
                    }
                }

                let matched = match result {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(rule = %cfg.id, "rule eval failed: {e}");
                        if let Some(mem) = entry.plates.get_mut(&o.track_id) {
                            // Settled below, like one the gates hide.
                            mem.judged = false;
                        }
                        continue;
                    }
                };

                if let Some((plate, mem)) = plate.zip(entry.plates.get_mut(&o.track_id)) {
                    let value = plate.0;
                    if matched {
                        // A match that still waits for frames decides nothing:
                        // a state that changed stays unsettled.
                        mem.decided = mem.decided.filter(|d| *d != plate);
                    } else {
                        let quieted = value == PlateListValue::Allow
                            && mem.suppressed.is_none()
                            && mem
                                .would((PlateListValue::Unlisted, None, false))
                                .is_some_and(|w| Arc::ptr_eq(w, &mem.last));
                        let unsettled = mem.unsettled(plate);
                        mem.decide(plate);
                        mem.fired = false;
                        if quieted {
                            out.push(suppress(mem, rule, &frame, o));
                        }
                        // It may have matched on an earlier frame, while it
                        // was held or an allow list kept it quiet.
                        if unsettled {
                            out.extend(settle(entry, rule, &frame, ctx, o.track_id, plate, &live));
                        }
                    }
                }

                let static_alert_epoch = static_alert_epoch(o);

                if let Some(epoch) = static_alert_epoch {
                    let static_alert = entry.static_alerts.entry(o.track_id).or_default();
                    if static_alert.epoch != epoch {
                        *static_alert = StaticAlertState {
                            epoch,
                            ..StaticAlertState::default()
                        };
                    }
                    if static_alert.emitted || no_evidence {
                        if static_alert.emitted {
                            entry.ruled(o.track_id);
                        }
                        continue;
                    }
                    if !matched {
                        static_alert.consecutive_hits = 0;
                        continue;
                    }
                    static_alert.consecutive_hits = static_alert.consecutive_hits.saturating_add(1);
                    if static_alert.consecutive_hits < cfg.debounce.consecutive_frames {
                        continue;
                    }
                } else {
                    if !matched {
                        continue;
                    }
                    if !no_evidence && !frame_matched {
                        entry.consecutive_hits = entry.consecutive_hits.saturating_add(1);
                    }
                    frame_matched = true;
                    if entry.consecutive_hits < cfg.debounce.consecutive_frames {
                        continue;
                    }
                }
                if repeated {
                    continue;
                }
                out.extend(raise(entry, rule, &frame, o, detection_bbox, &live));
                entry.ruled(o.track_id);
            }
            // A vehicle the rule cannot judge on this frame, hidden by the
            // gates, would otherwise alert late or never.
            if rule.uses_plate_list {
                let ctx = cel.get_or_insert_with(|| cel_context(camera_id, tz));
                for (o, ..) in &objects {
                    let Some(plate) = plate_list_of(o).filter(|p| p.0 != PlateListValue::Pending)
                    else {
                        continue;
                    };
                    let mem = entry.plates.get(&o.track_id);
                    if mem.is_some_and(|m| !m.judged && m.unsettled(plate)) {
                        out.extend(settle(entry, rule, &frame, ctx, o.track_id, plate, &live));
                    }
                }
            }
            if !no_evidence && !frame_matched && !held {
                entry.consecutive_hits = 0;
            }
        }
        out
    }

    /// SPEC-255: whether an enabled rule reads `plate_list`.
    pub fn any_rule_uses_plate_list(&self) -> bool {
        self.rules
            .load()
            .iter()
            .any(|r| r.uses_plate_list && r.config.enabled)
    }

    /// SPEC-255: decide the vehicles that left, each on its last read, for the
    /// rules that held them or last decided on another value. Call it after
    /// [`Self::evaluate_frame`] with every vehicle track that left; the events
    /// belong to the current frame and carry no box.
    #[allow(clippy::too_many_arguments)] // The frame's stamps, as in `evaluate`.
    pub fn finish_tracks(
        &self,
        camera_id: CameraId,
        finals: &[TrackFinal],
        frame_id: FrameId,
        captured_at: DateTime<Utc>,
        captured_mono: Instant,
        trace_id: &TraceId,
        frame_width: u32,
        frame_height: u32,
    ) -> Vec<AlertEvent> {
        let mut out = Vec::new();
        if finals.is_empty() {
            return out;
        }
        let frame = FrameStamp {
            camera_id,
            frame_id,
            captured_at,
            captured_mono,
            trace_id,
            width: frame_width,
            height: frame_height,
        };
        let rules = self.rules.load();
        let ctx = cel_context(camera_id, self.timezone.load().1);
        let mut state = self.track_state.lock();
        for rule in rules.iter() {
            let cfg = &rule.config;
            if !rule.waits_on(camera_id) {
                continue;
            }
            let Some(entry) = state.get_mut(&(cfg.id.clone(), camera_id, 0)) else {
                continue;
            };
            let owners = std::mem::take(&mut entry.live);
            let live: Vec<(u64, &str)> = owners.iter().map(|(id, g)| (*id, g.as_str())).collect();
            for f in finals {
                let plate = (f.value(), f.list_id(), f.possible());
                let mem = entry.plates.get(&f.track_id);
                if mem.is_some_and(|m| m.unsettled(plate)) {
                    out.extend(settle(entry, rule, &frame, &ctx, f.track_id, plate, &live));
                }
                if !f.in_view {
                    entry.plates.remove(&f.track_id);
                }
            }
            entry.live = owners;
        }
        out
    }
}

impl TrackState {
    /// The streak, the cooldown or the episode has ruled on this vehicle.
    fn ruled(&mut self, track_id: u64) {
        if let Some(mem) = self.plates.get_mut(&track_id) {
            mem.owed = false;
            mem.decided = None;
        }
    }
}

fn static_alert_epoch(o: &TrackedObject) -> Option<u64> {
    o.attributes
        .get(STATIC_ALERT_EPOCH_ATTRIBUTE_KEY)
        .and_then(JsonValue::as_u64)
}

/// SPEC-218 — whether `o` is looked up in the object memory of `rule`.
fn remembers_objects(rule: &CompiledRule, o: &TrackedObject) -> bool {
    rule.config.debounce.alert_scope == AlertScope::Object && static_alert_epoch(o).is_none()
}

/// SPEC-218 — the remembered object `o` is, if any, with this sighting of it
/// taken down.
fn join_alerted(
    entry: &mut TrackState,
    rule: &CompiledRule,
    frame: &FrameStamp,
    o: &TrackedObject,
    detection_bbox: BBox,
    live: &[(u64, &str)],
) -> Option<usize> {
    let captured_mono = frame.captured_mono;
    let i = find_alerted(
        &entry.alerted,
        o,
        &detection_bbox,
        captured_mono,
        rule.config.debounce.realert_after_ms,
        live,
    )?;
    let e = &mut entry.alerted[i];
    // A track that joined through the static window may be a
    // new object on a still one's box: the entry keeps its
    // place, and the track is new once it moves away, unless
    // it already alerted as the still object.
    // The newest join wins: older ones may be another
    // object's under a reused id, or a stale sighting.
    let joined = entry
        .absorbed
        .iter()
        .rev()
        .find(|(id, ..)| *id == o.track_id && e.track_ids.contains(id));
    if let Some(&(_, _, seen)) =
        joined.filter(|(_, at, seen)| e.last_alerted <= *seen && moved_from(at, &detection_bbox))
    {
        // It was not a sighting of the still object.
        e.last_seen = seen;
        e.track_ids.retain(|&id| id != o.track_id);
        entry.absorbed.retain(|(id, ..)| *id != o.track_id);
        return None;
    }
    if joined.is_none() {
        let gap = captured_mono.saturating_duration_since(e.last_seen);
        let held = entry
            .absorbed
            .iter()
            .rev()
            .find(|(id, ..)| e.track_ids.contains(id))
            .map(|&(_, at, seen)| (at, seen));
        // One join per id: a reused id drops its old one.
        entry.absorbed.retain(|(id, ..)| *id != o.track_id);
        if gap > MOVED_MATCH_WINDOW {
            entry
                .absorbed
                .push((o.track_id, detection_bbox, e.last_seen));
        } else if let Some((at, seen)) = held {
            // An id switch on an absorbed track.
            entry.absorbed.push((o.track_id, at, seen));
        } else {
            e.last_box = detection_bbox;
        }
    }
    e.last_seen = captured_mono;
    if !e.track_ids.contains(&o.track_id) {
        if e.track_ids.len() == ALERTED_TRACK_IDS_CAP {
            e.track_ids.remove(0);
        }
        e.track_ids.push(o.track_id);
    }
    Some(i)
}

/// The rule matched `o` and its gates and streak let it alert: raise the alert
/// unless the object memory or the cooldown stops it.
fn raise(
    entry: &mut TrackState,
    rule: &CompiledRule,
    frame: &FrameStamp,
    o: &TrackedObject,
    detection_bbox: BBox,
    live: &[(u64, &str)],
) -> Option<AlertEvent> {
    let cfg = &rule.config;
    let captured_mono = frame.captured_mono;
    let static_alert_epoch = static_alert_epoch(o);
    // SPEC-218 — a remembered object alerts again only after
    // `realert_after_ms`; a parking episode keeps its own path.
    let per_object = remembers_objects(rule, o);
    let mut remembered = None;
    if per_object {
        remembered = join_alerted(entry, rule, frame, o, detection_bbox, live);
        if let Some(i) = remembered {
            let realert_ms = cfg.debounce.realert_after_ms;
            let since = captured_mono.saturating_duration_since(entry.alerted[i].last_alerted);
            if realert_ms == 0 || since < Duration::from_millis(realert_ms) {
                return None;
            }
        }
    }
    let cooldown = Duration::from_millis(cfg.debounce.cooldown_ms);
    if entry
        .last_emitted
        .is_some_and(|last| captured_mono.saturating_duration_since(last) < cooldown)
    {
        return None;
    }
    entry.last_emitted = Some(captured_mono);
    if let Some(epoch) = static_alert_epoch {
        let static_alert = entry.static_alerts.entry(o.track_id).or_default();
        static_alert.epoch = epoch;
        static_alert.emitted = true;
    }
    if let Some(i) = remembered {
        entry.alerted[i].last_alerted = captured_mono;
    } else if per_object {
        if entry.alerted.len() == ALERTED_OBJECTS_CAP {
            if let Some(oldest) =
                (0..entry.alerted.len()).min_by_key(|&i| entry.alerted[i].last_seen)
            {
                entry.alerted.swap_remove(oldest);
            }
        }
        entry.alerted.push(AlertedObject {
            label_group: label_group(&o.label).to_string(),
            track_ids: vec![o.track_id],
            first_box: detection_bbox,
            last_box: detection_bbox,
            last_seen: captured_mono,
            last_alerted: captured_mono,
        });
    }

    debug!(rule = %cfg.id, label = %o.label, "rule fired");
    // Stamp the detector confidence and the rule's
    // display name into `context` so consumers (live
    // SSE ticker, /events recall, audit exports) can
    // surface them without doing a side lookup against
    // the rules catalog. `context` is a free-form
    // serde_json map serialised verbatim into the
    // events table's `payload_json` column, so this
    // costs no schema change.
    let mut context = serde_json::Map::with_capacity(3);
    context.insert(
        "confidence".into(),
        serde_json::Number::from_f64(o.confidence as f64)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
    );
    context.insert("rule_name".into(), JsonValue::String(cfg.name.clone()));
    // Phase 8 — mark alerts from a verify-opt-in rule so the
    // cloud sink projects `verification_state = candidate` for
    // the cloud VLM to adjudicate (default rules fire `verified`).
    if cfg.verify {
        context.insert("verify".into(), JsonValue::Bool(true));
    }
    plate_context(o, &mut context);
    let mem = entry.plates.get_mut(&o.track_id);
    if let Some(mem) = mem.filter(|_| rule.uses_plate_list) {
        mem.fired = true;
        // This alert stands for every frame so far.
        mem.would.clear();
        mem.alerted_epoch = static_alert_epoch.or(mem.alerted_epoch);
        if let Some((event_id, replaced @ false)) = &mut mem.suppressed {
            *replaced = true;
            context.insert(PLATE_LIST_LATE_KEY.into(), JsonValue::Bool(true));
            context.insert(
                PLATE_LIST_SUPERSEDES_KEY.into(),
                JsonValue::String(event_id.to_string()),
            );
        }
    }
    Some(event(rule, frame, o, context))
}

/// The audit event for an alert an allow list stopped, recorded on the track.
fn suppress(
    mem: &mut PlateMemory,
    rule: &CompiledRule,
    frame: &FrameStamp,
    o: &TrackedObject,
) -> AlertEvent {
    let mut context = serde_json::Map::with_capacity(4);
    context.insert(PLATE_LIST_SUPPRESSED_KEY.into(), JsonValue::Bool(true));
    context.insert(
        "rule_name".into(),
        JsonValue::String(rule.config.name.clone()),
    );
    plate_context(o, &mut context);
    let event = event(rule, frame, o, context);
    mem.suppressed = Some((event.event_id, false));
    event
}

/// Copy a vehicle's plate state into an event, unless it is still pending.
fn plate_context(o: &TrackedObject, context: &mut serde_json::Map<String, JsonValue>) {
    let value = o.attributes.get(PLATE_LIST_KEY);
    if value.is_none_or(|v| v == PlateListValue::Pending.as_str()) {
        return;
    }
    for key in [PLATE_LIST_KEY, PLATE_LIST_ID_KEY, PLATE_LIST_POSSIBLE_KEY] {
        if let Some(v) = o.attributes.get(key) {
            context.insert(key.into(), v.clone());
        }
    }
}

fn event(
    rule: &CompiledRule,
    frame: &FrameStamp,
    o: &TrackedObject,
    context: serde_json::Map<String, JsonValue>,
) -> AlertEvent {
    AlertEvent {
        event_id: Uuid::now_v7(),
        camera_id: frame.camera_id,
        rule_id: rule.config.id.clone(),
        track_id: Some(o.track_id),
        label: o.label.clone(),
        severity: parse_severity(&rule.config.predicate.severity),
        // The frame-aligned raw detection box (fixes the alert
        // snapshot drifting ahead/behind the object). Never the
        // smoothed box: predicted-only tracks never get here, so
        // there is no stale fallback to draw.
        bbox: o.detection_bbox,
        frame_id: frame.frame_id,
        captured_at: frame.captured_at,
        trace_id: frame.trace_id.clone(),
        frame_w: frame.width,
        frame_h: frame.height,
        artifacts: Artifacts::default(),
        context,
    }
}

/// SPEC-255: decide a vehicle the rule cannot judge on this frame, on the
/// plate state it ended with and the objects it was remembered by. The streak
/// is not asked: the vehicle was held. The event carries no box.
fn settle(
    entry: &mut TrackState,
    rule: &CompiledRule,
    frame: &FrameStamp,
    ctx: &Context,
    track_id: u64,
    plate: PlateState,
    live: &[(u64, &str)],
) -> Option<AlertEvent> {
    let mem = entry.plates.get_mut(&track_id)?;
    let value = plate.0;
    mem.decide(plate);
    let first_match = |mem: &PlateMemory, with: PlateState| {
        let remembered = [mem.would(rule.stands_for(with)), Some(&mem.last)];
        remembered.into_iter().flatten().find_map(|seen| {
            let mut o = seen.object.clone();
            stamp_plate_list(&mut o, with.0, with.1, with.2);
            let mut ctx = ctx.new_inner_scope();
            ctx.add_variable_from_value("now", seen.now.clone());
            ctx.add_variable_from_value("object", object_to_cel(&o));
            match run_program(rule, &ctx) {
                Ok(matched) => matched.then_some(o),
                Err(e) => {
                    warn!(rule = %rule.config.id, "rule eval failed: {e}");
                    None
                }
            }
        })
    };
    let mut event = if let Some(o) = first_match(mem, plate) {
        let epoch = static_alert_epoch(&o);
        if epoch.is_some() && epoch == mem.alerted_epoch {
            return None;
        }
        raise(entry, rule, frame, &o, o.detection_bbox?, live)?
    } else {
        if value != PlateListValue::Allow || mem.suppressed.is_some() {
            return None;
        }
        let mut o = first_match(mem, (PlateListValue::Unlisted, None, false))?;
        stamp_plate_list(&mut o, value, plate.1, plate.2);
        suppress(mem, rule, frame, &o)
    };
    event.bbox = None;
    Some(event)
}

/// SPEC-255: drop a vehicle track nobody will report the end of. One that is
/// still held is decided first, as unreadable, so it cannot be lost.
fn forget(
    entry: &mut TrackState,
    rule: &CompiledRule,
    frame: &FrameStamp,
    ctx: &Context,
    track_id: u64,
    live: &[(u64, &str)],
) -> Option<AlertEvent> {
    let owed = entry.plates.get(&track_id).is_some_and(|m| m.owed);
    let unreadable = (PlateListValue::Unreadable, None, false);
    let event = owed
        .then(|| settle(entry, rule, frame, ctx, track_id, unreadable, live))
        .flatten();
    entry.plates.remove(&track_id);
    event
}

/// Even-odd winding test on a normalised (0..1) polygon. Returns
/// false if the polygon has fewer than 3 vertices. Duplicated here
/// instead of pulled from `nexus-tracker` so the dependency graph
/// stays `rules ← {config, types}` only — `nexus-tracker` already
/// depends on `nexus-rules` indirectly via the pipeline, and we do
/// not want a cycle.
fn point_in_polygon(x: f32, y: f32, poly: &[(f32, f32)]) -> bool {
    if poly.len() < 3 {
        return false;
    }
    let mut inside = false;
    let n = poly.len();
    let xd = x as f64;
    let yd = y as f64;
    for i in 0..n {
        let (p1x, p1y) = poly[i];
        let (p2x, p2y) = poly[(i + 1) % n];
        let p1x = p1x as f64;
        let p1y = p1y as f64;
        let p2x = p2x as f64;
        let p2y = p2y as f64;
        let intersects = ((p1y > yd) != (p2y > yd))
            && (xd < ((p2x - p1x) * (yd - p1y) / ((p2y - p1y) + 1e-9) + p1x));
        if intersects {
            inside = !inside;
        }
    }
    inside
}

fn compile_all(
    engine: &dyn RuleEngine,
    rules: &[RuleConfig],
) -> Result<Vec<Arc<CompiledRule>>, RulesError> {
    let mut compiled = Vec::with_capacity(rules.len());
    for r in rules {
        compiled.push(Arc::new(engine.compile(r)?));
    }
    Ok(compiled)
}

fn parse_severity(s: &str) -> Severity {
    match s.to_ascii_lowercase().as_str() {
        "critical" => Severity::Critical,
        "high" => Severity::High,
        "low" => Severity::Low,
        _ => Severity::Medium,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_types::BBox;

    fn obj(label: &str, conf: f32, age_ms: u64) -> TrackedObject {
        let bbox = BBox {
            x1: 0.0,
            y1: 0.0,
            x2: 10.0,
            y2: 10.0,
        };
        TrackedObject {
            track_id: 1,
            label: label.into(),
            confidence: conf,
            bbox,
            detection_bbox: Some(bbox),
            age_frames: 5,
            age_ms,
            attributes: Default::default(),
        }
    }

    #[test]
    fn cel_label_match() {
        let cfg = RuleConfig {
            id: "r1".into(),
            name: "person".into(),
            predicate: nexus_config::RulePredicate {
                when: "object.label == 'person'".into(),
                severity: "high".into(),
            },
            gates: nexus_config::RuleGates {
                camera_filter: None,
                zones: None,
            },
            debounce: nexus_config::RuleDebounce {
                min_track_age_ms: 0,
                consecutive_frames: 1,
                cooldown_ms: 0,
                ..Default::default()
            },
            enabled: true,
            sinks: Vec::new(),
            verify: false,
            talk_down: None,
        };
        let eng = CelEngine::new();
        let compiled = eng.compile(&cfg).unwrap();
        assert!(eng
            .matches(&compiled, &obj("person", 0.9, 1000), 1)
            .unwrap());
        assert!(!eng.matches(&compiled, &obj("dog", 0.9, 1000), 1).unwrap());
    }

    /// SPEC-221 — `now.<field>` as a rule reads it, at a fixed instant.
    fn now_field(at: &str, tz: &str, field: &str) -> i64 {
        let at = DateTime::parse_from_rfc3339(at)
            .unwrap()
            .with_timezone(&Utc);
        let mut ctx = Context::default();
        ctx.add_variable_from_value("now", now_to_cel(at, tz.parse().unwrap()));
        match Program::compile(&format!("now.{field}"))
            .unwrap()
            .execute(&ctx)
        {
            Ok(CelValue::Int(i)) => i,
            other => panic!("now.{field}: {other:?}"),
        }
    }

    /// The UTC fields keep their values; the local ones are a day behind in a
    /// zone west of UTC just after midnight UTC.
    #[test]
    fn local_time_west_of_utc_across_midnight_utc() {
        // Thursday 2026-01-15 03:30 UTC is Wednesday 19:30 in Los Angeles (PST).
        let at = "2026-01-15T03:30:00Z";
        let tz = "America/Los_Angeles";
        assert_eq!(now_field(at, tz, "unix_ms"), 1_768_447_800_000);
        assert_eq!(now_field(at, tz, "hour"), 3);
        assert_eq!(now_field(at, tz, "day_of_week"), 4);
        assert_eq!(now_field(at, tz, "local_hour"), 19);
        assert_eq!(now_field(at, tz, "local_day_of_week"), 3);
        // Sunday 2026-01-18 07:00 UTC is Saturday 23:00 local; Sunday is 7.
        assert_eq!(now_field("2026-01-18T07:00:00Z", tz, "day_of_week"), 7);
        assert_eq!(
            now_field("2026-01-18T07:00:00Z", tz, "local_day_of_week"),
            6
        );
        assert_eq!(
            now_field("2026-01-18T08:00:00Z", tz, "local_day_of_week"),
            7
        );
        assert_eq!(now_field("2026-01-18T08:00:00Z", tz, "local_hour"), 0);
    }

    /// US daylight saving starts 2026-03-08 at 02:00 local (10:00 UTC): the
    /// local hour jumps from 1 to 3 while the UTC hour steps by one.
    #[test]
    fn local_time_follows_a_daylight_saving_change() {
        let tz = "America/Los_Angeles";
        assert_eq!(now_field("2026-03-08T09:30:00Z", tz, "hour"), 9);
        assert_eq!(now_field("2026-03-08T09:30:00Z", tz, "local_hour"), 1);
        assert_eq!(now_field("2026-03-08T10:30:00Z", tz, "hour"), 10);
        assert_eq!(now_field("2026-03-08T10:30:00Z", tz, "local_hour"), 3);
        assert_eq!(
            now_field("2026-03-08T10:30:00Z", tz, "local_day_of_week"),
            7
        );
    }

    /// A rule with `when`, firing on any person.
    fn rule_when(when: &str) -> RuleConfig {
        let mut r = rule_with_zones(None);
        r.predicate.when = when.into();
        r
    }

    fn fires(ev: &RuleEvaluator, frame: u64) -> bool {
        !ev.evaluate(
            1,
            frame,
            Utc::now(),
            Instant::now(),
            &"trace-tz".into(),
            100,
            100,
            &[],
            &[obj("person", 0.9, 1000)],
        )
        .is_empty()
    }

    /// Every rule sees the local fields, in UTC until a zone is set, and a
    /// new zone applies to the next frame without rebuilding the evaluator.
    #[test]
    fn a_timezone_change_applies_to_the_next_frame() {
        let ev = RuleEvaluator::new(
            &unit_rules_cfg(),
            &[rule_when(
                "now.local_hour == now.hour && now.local_day_of_week == now.day_of_week",
            )],
        )
        .unwrap();
        assert!(fires(&ev, 1), "UTC by default: local equals UTC");
        // A fixed offset with no daylight saving: always five hours behind.
        ev.set_timezone("Etc/GMT+5");
        assert!(!fires(&ev, 2), "local time now differs from UTC");
        ev.set_timezone("UTC");
        assert!(fires(&ev, 3));
    }

    /// The rule preview reads local time in the same zone as live rules.
    #[test]
    fn a_preview_match_reads_local_time_in_the_evaluator_timezone() {
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[]).unwrap();
        let compiled = CelEngine::new()
            .compile(&rule_when("now.local_hour != now.hour"))
            .unwrap();
        let person = obj("person", 0.9, 1000);
        assert!(!ev.matches_in_timezone(&compiled, &person, 1).unwrap());
        ev.set_timezone("Etc/GMT+5");
        assert!(ev.matches_in_timezone(&compiled, &person, 1).unwrap());
    }

    /// A captured log, for counting warnings.
    #[derive(Clone, Default)]
    pub(super) struct LogBuf(pub(super) Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// An unknown or empty zone falls back to UTC and warns once per change,
    /// however many frames or repeated settings reloads follow.
    #[test]
    fn an_unknown_timezone_falls_back_to_utc_and_warns_once_per_change() {
        let ev = RuleEvaluator::new(
            &unit_rules_cfg(),
            &[rule_when("now.local_hour == now.hour")],
        )
        .unwrap();
        let log = LogBuf::default();
        let sub = tracing_subscriber::fmt()
            .with_writer({
                let log = log.clone();
                move || log.clone()
            })
            .with_ansi(false)
            .finish();
        let warnings = || {
            String::from_utf8(log.0.lock().clone())
                .unwrap()
                .matches("WARN")
                .count()
        };
        tracing::subscriber::with_default(sub, || {
            ev.set_timezone("Etc/GMT+5");
            assert!(!fires(&ev, 1));
            ev.set_timezone("Not/A_Zone");
            ev.set_timezone("Not/A_Zone");
            assert!(fires(&ev, 2), "unknown zone reads as UTC");
            assert!(fires(&ev, 3));
            assert_eq!(warnings(), 1);
            ev.set_timezone("");
            ev.set_timezone("");
            assert!(fires(&ev, 4), "empty zone reads as UTC");
            assert_eq!(warnings(), 2);
        });
    }

    fn obj_at_pixels(x1: f32, y1: f32, x2: f32, y2: f32) -> TrackedObject {
        let bbox = BBox { x1, y1, x2, y2 };
        TrackedObject {
            track_id: 7,
            label: "person".into(),
            confidence: 0.9,
            bbox,
            detection_bbox: Some(bbox),
            age_frames: 10,
            age_ms: 1000,
            attributes: Default::default(),
        }
    }

    pub(super) fn unit_rules_cfg() -> RulesConfig {
        RulesConfig {
            backend: RulesBackendKind::Cel,
            inline: vec![],
        }
    }

    #[test]
    fn talk_down_for_returns_action_and_verify() {
        let mut with = rule_with_zones(None);
        with.verify = true;
        with.talk_down = Some(
            serde_json::from_value(serde_json::json!({
                "steps": [{ "audio_uid": "0190f3a2-7b1c-7e0a-9c55-3f2a1b4c5d6e" }]
            }))
            .unwrap(),
        );
        let without = RuleConfig {
            id: "plain".into(),
            talk_down: None,
            ..rule_with_zones(None)
        };
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[with.clone(), without]).unwrap();
        assert_eq!(
            ev.talk_down_for("zone_gated"),
            Some((with.talk_down.unwrap(), true))
        );
        assert_eq!(ev.talk_down_for("plain"), None);
        assert_eq!(ev.talk_down_for("missing"), None);
    }

    fn rule_with_zones(zones: Option<Vec<String>>) -> RuleConfig {
        RuleConfig {
            id: "zone_gated".into(),
            name: "zone-gated person".into(),
            predicate: nexus_config::RulePredicate {
                when: "object.label == 'person'".into(),
                severity: "high".into(),
            },
            gates: nexus_config::RuleGates {
                camera_filter: None,
                zones,
            },
            debounce: nexus_config::RuleDebounce {
                min_track_age_ms: 0,
                consecutive_frames: 1,
                cooldown_ms: 0,
                ..Default::default()
            },
            enabled: true,
            sinks: Vec::new(),
            verify: false,
            talk_down: None,
        }
    }

    /// A zone covering the top-left quadrant of a normalised frame
    /// (x:0..0.5, y:0..0.5). Lets the tests verify "object inside
    /// quad" vs "object outside quad" with one shared shape.
    fn top_left_quad_zone() -> ZoneConfig {
        ZoneConfig {
            id: "z_topleft".into(),
            name: "top-left".into(),
            polygon: vec![(0.0, 0.0), (0.5, 0.0), (0.5, 0.5), (0.0, 0.5)],
            kind: nexus_config::ZoneKind::Inclusion,
            min_bbox_area_px_override: None,
        }
    }

    #[test]
    fn zone_gate_fires_when_object_centre_inside_listed_zone() {
        // 100×100 frame, object spans (10,10)-(40,40) so centre is
        // (25,25) → normalised (0.25, 0.25) → inside top-left quad.
        let rule = rule_with_zones(Some(vec!["z_topleft".into()]));
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let zones = vec![top_left_quad_zone()];
        let alerts = ev.evaluate(
            1,
            42,
            Utc::now(),
            Instant::now(),
            &"trace-1".into(),
            100,
            100,
            &zones,
            &[obj_at_pixels(10.0, 10.0, 40.0, 40.0)],
        );
        assert_eq!(alerts.len(), 1, "object inside listed zone should fire");
    }

    #[test]
    fn zone_gate_suppresses_when_object_centre_outside_listed_zone() {
        // Same zone, but object centre is (75,75) — outside top-left.
        let rule = rule_with_zones(Some(vec!["z_topleft".into()]));
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let zones = vec![top_left_quad_zone()];
        let alerts = ev.evaluate(
            1,
            42,
            Utc::now(),
            Instant::now(),
            &"trace-2".into(),
            100,
            100,
            &zones,
            &[obj_at_pixels(60.0, 60.0, 90.0, 90.0)],
        );
        assert!(
            alerts.is_empty(),
            "object outside listed zone should be suppressed, got {:?}",
            alerts
        );
    }

    #[test]
    fn zone_gate_with_none_or_empty_does_not_filter() {
        // No `zones` ⇒ rule fires anywhere.
        let rule_a = rule_with_zones(None);
        let ev_a = RuleEvaluator::new(&unit_rules_cfg(), &[rule_a]).unwrap();
        let zones = vec![top_left_quad_zone()];
        let alerts_a = ev_a.evaluate(
            1,
            1,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &zones,
            &[obj_at_pixels(70.0, 70.0, 80.0, 80.0)],
        );
        assert_eq!(alerts_a.len(), 1, "None zones ⇒ rule fires anywhere");

        // Empty Vec is treated the same as None — the loader and the
        // UI may send either depending on whether the user touched
        // the field; both must mean "no gate".
        let rule_b = rule_with_zones(Some(vec![]));
        let ev_b = RuleEvaluator::new(&unit_rules_cfg(), &[rule_b]).unwrap();
        let alerts_b = ev_b.evaluate(
            1,
            1,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &zones,
            &[obj_at_pixels(70.0, 70.0, 80.0, 80.0)],
        );
        assert_eq!(
            alerts_b.len(),
            1,
            "Empty zones Vec ⇒ rule still fires anywhere"
        );
    }

    #[test]
    fn zone_gate_with_unknown_zone_id_suppresses_everywhere() {
        // Rule references a zone the camera doesn't define — the
        // operator likely deleted it. Better to silently suppress
        // than to fire false-positively over the whole frame.
        let rule = rule_with_zones(Some(vec!["z_ghost".into()]));
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let zones = vec![top_left_quad_zone()]; // no z_ghost
        let alerts = ev.evaluate(
            1,
            1,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &zones,
            &[obj_at_pixels(10.0, 10.0, 40.0, 40.0)], // would fire without gate
        );
        assert!(
            alerts.is_empty(),
            "unresolved zone id ⇒ suppress, not fall back to no-gate"
        );
    }

    fn camera_with_zones(id: CameraId, zones: &[&str]) -> nexus_config::CameraConfig {
        let zones: Vec<ZoneConfig> = zones
            .iter()
            .map(|z| ZoneConfig {
                id: (*z).into(),
                ..top_left_quad_zone()
            })
            .collect();
        serde_json::from_value(serde_json::json!({
            "id": id, "name": "cam", "url": "rtsp://127.0.0.1/s", "zones": zones,
        }))
        .unwrap()
    }

    fn unresolved(rule: &RuleConfig, cameras: &[nexus_config::CameraConfig]) -> Vec<(i64, String)> {
        unresolved_zones(rule, cameras)
            .into_iter()
            .map(|u| (u.camera_id, u.zone_id))
            .collect()
    }

    /// SPEC-223: each zone id a rule names that a camera in its scope lacks
    /// is one (camera, zone) entry; adding the zone clears it.
    #[test]
    fn a_zone_a_camera_lacks_is_reported_until_the_camera_has_it() {
        // A repeated id is one entry.
        let rule = rule_with_zones(Some(vec![
            "z_topleft".into(),
            "z_ghost".into(),
            "z_ghost".into(),
        ]));
        let cameras = [
            camera_with_zones(1, &["z_topleft"]),
            camera_with_zones(2, &[]),
        ];
        assert_eq!(
            unresolved(&rule, &cameras),
            [
                (1, "z_ghost".into()),
                (2, "z_topleft".into()),
                (2, "z_ghost".into())
            ]
        );
        let cameras = [
            camera_with_zones(1, &["z_topleft", "z_ghost"]),
            camera_with_zones(2, &["z_ghost", "z_topleft"]),
        ];
        assert_eq!(unresolved(&rule, &cameras), []);
        assert_eq!(unresolved(&rule_with_zones(None), &cameras[..1]), []);
        assert_eq!(
            unresolved(&rule_with_zones(Some(vec![])), &cameras[..1]),
            []
        );
    }

    /// SPEC-223: a camera the rule's camera filter excludes produces no entry.
    #[test]
    fn a_camera_outside_the_rule_filter_is_not_reported() {
        let mut rule = rule_with_zones(Some(vec!["z_ghost".into()]));
        rule.gates.camera_filter = Some(vec![2]);
        let cameras = [camera_with_zones(1, &[]), camera_with_zones(2, &[])];
        assert_eq!(unresolved(&rule, &cameras), [(2, "z_ghost".into())]);
    }

    /// SPEC-223: an unresolved zone warns once per rule, camera and zone when
    /// rules or zones change, never per frame, and the rule still matches
    /// nothing on that camera.
    #[test]
    fn an_unresolved_zone_warns_once_per_change_not_per_frame() {
        let rule = rule_with_zones(Some(vec![
            "z_topleft".into(),
            "z_ghost".into(),
            "z_ghost".into(),
        ]));
        let ev = RuleEvaluator::new(&unit_rules_cfg(), std::slice::from_ref(&rule)).unwrap();
        let log = LogBuf::default();
        let sub = tracing_subscriber::fmt()
            .with_writer({
                let log = log.clone();
                move || log.clone()
            })
            .with_ansi(false)
            .finish();
        let warnings = || {
            String::from_utf8(log.0.lock().clone())
                .unwrap()
                .matches("WARN")
                .count()
        };
        let frame = |camera: CameraId, frame: u64, zones: &[ZoneConfig]| {
            ev.evaluate(
                camera,
                frame,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                zones,
                &[obj_at_pixels(60.0, 60.0, 90.0, 90.0)],
            )
        };
        let none: Vec<ZoneConfig> = vec![];
        let ghost = ZoneConfig {
            id: "z_ghost".into(),
            polygon: vec![(0.5, 0.5), (1.0, 0.5), (1.0, 1.0), (0.5, 1.0)],
            ..top_left_quad_zone()
        };
        let both = vec![top_left_quad_zone(), ghost];
        tracing::subscriber::with_default(sub, || {
            for f in 1..=5 {
                assert!(frame(1, f, &none).is_empty(), "missing zones match nothing");
            }
            assert_eq!(warnings(), 2, "one per (rule, camera, zone), not per frame");
            let text = String::from_utf8(log.0.lock().clone()).unwrap();
            assert!(
                text.contains("rule=\"zone_gated\" camera=1 zone=z_ghost"),
                "{text}"
            );
            assert!(frame(2, 1, &none).is_empty());
            assert_eq!(warnings(), 4, "another camera warns for itself");
            assert_eq!(frame(1, 6, &both).len(), 1, "the added zone resolves");
            assert_eq!(warnings(), 4, "a resolved reference does not warn");
            assert!(frame(1, 7, &none).is_empty());
            assert_eq!(warnings(), 6, "removing the zones again warns again");
            ev.reload(std::slice::from_ref(&rule)).unwrap();
            assert!(frame(1, 8, &none).is_empty());
            assert!(frame(1, 9, &none).is_empty());
            assert_eq!(warnings(), 8, "a rules change warns once more");
        });
    }

    #[test]
    fn predicted_only_track_never_fires() {
        // A coasting track: the tracker still emits it (ByteTrack keeps
        // `Lost` tracks alive for `max_lost_frames` ticks) but there is
        // no detection on this frame. Firing here produced a fresh
        // "trailing" alert every `cooldown_ms` for an object that had
        // already left the scene, and the alert snapshot burned the
        // stale smoothed box onto an empty frame.
        let rule = rule_with_zones(None);
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let mut coasting = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        coasting.detection_bbox = None;

        let alerts = ev.evaluate(
            1,
            1,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[coasting],
        );
        assert!(
            alerts.is_empty(),
            "predicted-only track must not fire, got {alerts:?}"
        );
    }

    #[test]
    fn a_coasting_track_cannot_re_fire_after_cooldown_expires() {
        // The reported failure mode end to end: one real detection
        // fires once, then the object leaves and the track coasts. Even
        // with the cooldown fully elapsed, no further alert may be
        // produced from the frames where the detector saw nothing.
        let mut rule = rule_with_zones(None);
        rule.debounce.cooldown_ms = 0; // maximally permissive
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();

        let live = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        let first = ev.evaluate(
            1,
            1,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[live],
        );
        assert_eq!(first.len(), 1, "the real detection should fire once");

        let mut coasting = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        coasting.detection_bbox = None;
        for frame_id in 2..32 {
            let alerts = ev.evaluate(
                1,
                frame_id,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                &[coasting.clone()],
            );
            assert!(
                alerts.is_empty(),
                "coasting frame {frame_id} re-fired: {alerts:?}"
            );
        }
    }

    /// A backlogged frame's alert carries the time its frame was captured,
    /// not the time the rule ran.
    #[test]
    fn an_alert_carries_its_frames_capture_time() {
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule_with_zones(None)]).unwrap();
        let captured_at = Utc::now() - chrono::Duration::seconds(5);
        let person = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        let alerts = ev.evaluate(
            1,
            1,
            captured_at,
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[person],
        );
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].captured_at, captured_at);
    }

    /// A backlog drained in a burst: frames captured a second apart are
    /// evaluated back to back. The 500 ms cooldown is measured between their
    /// captures, so every frame fires.
    #[test]
    fn a_burst_after_a_backlog_is_cooled_down_in_capture_time() {
        let mut rule = rule_with_zones(None);
        rule.debounce.cooldown_ms = 500;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let (mono0, wall0) = (Instant::now(), Utc::now());
        let person = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        let fired = (0..4i64)
            .filter(|&i| {
                let alerts = ev.evaluate(
                    1,
                    i as u64,
                    wall0 + chrono::Duration::seconds(i),
                    mono0 + std::time::Duration::from_secs(i as u64),
                    &"t".into(),
                    100,
                    100,
                    &[],
                    std::slice::from_ref(&person),
                );
                !alerts.is_empty()
            })
            .count();
        assert_eq!(fired, 4, "frames a second apart, 500 ms cooldown");
    }

    /// The cooldown is measured on the monotonic stamp, so an hour's step of
    /// the wall clock either way neither ends a 500 ms cooldown early nor
    /// extends it.
    #[test]
    fn a_wall_clock_step_does_not_move_the_cooldown() {
        for step_ms in [3_600_000, -3_600_000] {
            let mut rule = rule_with_zones(None);
            rule.debounce.cooldown_ms = 500;
            let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
            let (mono0, wall0) = (Instant::now(), Utc::now());
            let person = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
            let fires = |frame_id: u64, ms: i64, step_ms: i64| {
                !ev.evaluate(
                    1,
                    frame_id,
                    wall0 + chrono::Duration::milliseconds(ms + step_ms),
                    mono0 + std::time::Duration::from_millis(ms as u64),
                    &"t".into(),
                    100,
                    100,
                    &[],
                    std::slice::from_ref(&person),
                )
                .is_empty()
            };
            assert!(fires(1, 0, 0), "the first match fires");
            assert!(
                !fires(2, 100, step_ms),
                "{step_ms} ms step: 100 ms later is inside the cooldown"
            );
            assert!(
                fires(3, 600, step_ms),
                "{step_ms} ms step: 600 ms later is past the cooldown"
            );
        }
    }

    /// The parking-lot static filter hides a track on frames it sits within
    /// an anchor's radius. Such a track is passed in, so its alert episode
    /// survives the hidden frames, but it is not evaluated (#362).
    #[test]
    fn a_track_hidden_by_the_static_filter_is_not_evaluated_but_keeps_its_episode() {
        let mut rule = rule_with_zones(None);
        rule.predicate.when = "object.label == 'vehicle.car'".into();
        rule.debounce.consecutive_frames = 1;
        rule.debounce.cooldown_ms = 0;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let mut vehicle = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        vehicle.label = "vehicle.car".into();
        vehicle.attributes.insert(
            STATIC_ALERT_EPOCH_ATTRIBUTE_KEY.into(),
            JsonValue::Number(0.into()),
        );
        let mut hidden = vehicle.clone();
        hidden
            .attributes
            .insert("tracker.is_static".into(), JsonValue::Bool(true));
        let alerts = |o: &TrackedObject, frame_id| {
            ev.evaluate(
                1,
                frame_id,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                std::slice::from_ref(o),
            )
            .len()
        };
        assert_eq!(alerts(&hidden, 1), 0, "a hidden track is not evaluated");
        assert_eq!(alerts(&vehicle, 2), 1);
        assert_eq!(alerts(&hidden, 3), 0);
        assert_eq!(
            alerts(&vehicle, 4),
            0,
            "its episode survived the hidden frame"
        );
    }

    #[test]
    fn parking_vehicle_alerts_once_per_static_gate_epoch() {
        let mut rule = rule_with_zones(None);
        rule.predicate.when = "object.label == 'vehicle.car'".into();
        rule.debounce.consecutive_frames = 2;
        rule.debounce.cooldown_ms = 0;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let mut vehicle = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        vehicle.label = "vehicle.car".into();
        vehicle.attributes.insert(
            STATIC_ALERT_EPOCH_ATTRIBUTE_KEY.into(),
            JsonValue::Number(0.into()),
        );

        let first_debounce = ev.evaluate(
            1,
            1,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[vehicle.clone()],
        );
        assert!(first_debounce.is_empty());
        let first_alert = ev.evaluate(
            1,
            2,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[vehicle.clone()],
        );
        assert_eq!(first_alert.len(), 1);

        for frame_id in 3..20 {
            let alerts = ev.evaluate(
                1,
                frame_id,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                &[vehicle.clone()],
            );
            assert!(alerts.is_empty(), "epoch 0 re-fired on frame {frame_id}");
        }

        vehicle.attributes.insert(
            STATIC_ALERT_EPOCH_ATTRIBUTE_KEY.into(),
            JsonValue::Number(1.into()),
        );
        let break_debounce = ev.evaluate(
            1,
            20,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[vehicle.clone()],
        );
        assert!(break_debounce.is_empty());
        let break_alert = ev.evaluate(
            1,
            21,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[vehicle],
        );
        assert_eq!(
            break_alert.len(),
            1,
            "gate break should start a new alert epoch"
        );
    }

    #[test]
    fn simultaneous_parking_vehicles_debounce_independently() {
        let mut rule = rule_with_zones(None);
        rule.predicate.when = "object.label == 'vehicle.car'".into();
        rule.debounce.consecutive_frames = 2;
        rule.debounce.cooldown_ms = 0;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();

        let mut first = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        first.track_id = 10;
        first.label = "vehicle.car".into();
        first.attributes.insert(
            STATIC_ALERT_EPOCH_ATTRIBUTE_KEY.into(),
            JsonValue::Number(0.into()),
        );
        let mut second = first.clone();
        second.track_id = 20;

        let objects = vec![first, second];
        assert!(ev
            .evaluate(
                1,
                1,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                &objects
            )
            .is_empty());
        assert_eq!(
            ev.evaluate(
                1,
                2,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                &objects
            )
            .len(),
            2
        );
        assert!(ev
            .evaluate(
                1,
                3,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                &objects
            )
            .is_empty());
    }

    #[test]
    fn alert_carries_the_raw_detection_box_not_the_smoothed_one() {
        // `bbox` is the EMA-smoothed display box and lags the object;
        // `detection_bbox` is frame-aligned. The event — and therefore
        // the burned-in alert snapshot — must use the latter.
        let rule = rule_with_zones(None);
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let mut o = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        let raw = BBox {
            x1: 18.0,
            y1: 18.0,
            x2: 48.0,
            y2: 48.0,
        };
        o.detection_bbox = Some(raw);

        let alerts = ev.evaluate(
            1,
            1,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            &[o],
        );
        assert_eq!(alerts.len(), 1);
        assert_eq!(
            alerts[0].bbox,
            Some(raw),
            "event must carry the frame-aligned detection box"
        );
    }

    // -----------------------------------------------------------------
    // F1 — the CEL binding is built directly from `TrackedObject`, once
    // per object per frame. The reference below is the pre-F1 conversion
    // verbatim (typed object -> `json!` -> `serde_json::Value` -> CEL),
    // kept here only as the oracle the direct binding must reproduce.
    // -----------------------------------------------------------------

    fn reference_json_to_cel(v: &JsonValue) -> CelValue {
        match v {
            JsonValue::Null => CelValue::Null,
            JsonValue::Bool(b) => CelValue::Bool(*b),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    CelValue::Int(i)
                } else if let Some(u) = n.as_u64() {
                    CelValue::UInt(u)
                } else if let Some(f) = n.as_f64() {
                    CelValue::Float(f)
                } else {
                    CelValue::Null
                }
            }
            JsonValue::String(s) => CelValue::String(Arc::new(s.clone())),
            JsonValue::Array(items) => {
                let converted: Vec<CelValue> = items.iter().map(reference_json_to_cel).collect();
                CelValue::from(converted)
            }
            JsonValue::Object(map) => {
                let entries: HashMap<String, CelValue> = map
                    .iter()
                    .map(|(k, val)| (k.clone(), reference_json_to_cel(val)))
                    .collect();
                CelValue::from(entries)
            }
        }
    }

    fn reference_object_to_cel(o: &TrackedObject) -> CelValue {
        let v = serde_json::json!({
            "label": o.label,
            "confidence": o.confidence,
            "track_id": o.track_id,
            "age_ms": o.age_ms,
            "age_frames": o.age_frames,
            "box": {
                "x1": o.bbox.x1, "y1": o.bbox.y1,
                "x2": o.bbox.x2, "y2": o.bbox.y2,
                "width": o.bbox.width(), "height": o.bbox.height(),
            },
            "attributes": o.attributes,
        });
        reference_json_to_cel(&v)
    }

    /// `CelValue`'s own `==` treats `Int(1)`, `UInt(1)` and `Float(1.0)` as
    /// equal, which would hide exactly the numeric-mapping drift this test
    /// exists to catch. Compare variant-for-variant instead.
    fn assert_same_cel(a: &CelValue, b: &CelValue, path: &str) {
        match (a, b) {
            (CelValue::Map(x), CelValue::Map(y)) => {
                let mut xk: Vec<_> = x.map.keys().collect();
                let mut yk: Vec<_> = y.map.keys().collect();
                xk.sort();
                yk.sort();
                assert_eq!(xk, yk, "{path}: map keys differ");
                for k in xk {
                    assert_same_cel(&x.map[k], &y.map[k], &format!("{path}.{k}"));
                }
            }
            (CelValue::List(x), CelValue::List(y)) => {
                assert_eq!(x.len(), y.len(), "{path}: list lengths differ");
                for (i, (xa, ya)) in x.iter().zip(y.iter()).enumerate() {
                    assert_same_cel(xa, ya, &format!("{path}[{i}]"));
                }
            }
            (CelValue::Int(x), CelValue::Int(y)) => assert_eq!(x, y, "{path}"),
            (CelValue::UInt(x), CelValue::UInt(y)) => assert_eq!(x, y, "{path}"),
            (CelValue::Float(x), CelValue::Float(y)) => {
                assert_eq!(x.to_bits(), y.to_bits(), "{path}: {x} vs {y}")
            }
            (CelValue::String(x), CelValue::String(y)) => assert_eq!(x, y, "{path}"),
            (CelValue::Bool(x), CelValue::Bool(y)) => assert_eq!(x, y, "{path}"),
            (CelValue::Null, CelValue::Null) => {}
            _ => panic!("{path}: variant mismatch: {a:?} vs {b:?}"),
        }
    }

    fn binding_fixture(
        track_id: u64,
        label: &str,
        confidence: f32,
        bbox: BBox,
        attributes: JsonValue,
    ) -> TrackedObject {
        TrackedObject {
            track_id,
            label: label.into(),
            confidence,
            bbox,
            detection_bbox: Some(bbox),
            age_frames: 42,
            age_ms: 1_234,
            attributes: match attributes {
                JsonValue::Object(m) => m.into_iter().map(|(k, v)| (k.into(), v)).collect(),
                other => panic!("fixture attributes must be an object, got {other}"),
            },
        }
    }

    fn binding_fixtures() -> Vec<TrackedObject> {
        let b = BBox {
            x1: 10.25,
            y1: -3.5,
            x2: 110.75,
            y2: 200.0,
        };
        let mut v = vec![
            // Empty attributes, plain fields.
            binding_fixture(1, "person", 0.9, b, serde_json::json!({})),
            // What the tracker + annotator + static filter actually stamp.
            binding_fixture(
                7,
                "vehicle.car",
                0.61,
                b,
                serde_json::json!({
                    "tracking.lifecycle": "confirmed",
                    "tracking.predicted_only": false,
                    "tracking.missed_frames": 0,
                    "tracking.hit_streak": 31,
                    "motion.speed_class": "stationary",
                    "motion.direction": "none",
                    "motion.parked_vehicle": "yes",
                    "motion.dwell_seconds": 12,
                    "motion.zone_state": "inside",
                    "motion.zone_ids": ["parking", "lot-b"],
                    "group.size": 0,
                    "motion.near_static_vehicle_seconds": 3,
                    "motion.tool_in_proximity_confidence": 0.8125_f32,
                    "motion.removed_anchor_ids": [],
                    "tracker.is_static": true,
                    "tracker.movement_ema": 0.35,
                    "tracker.static_frames": 150,
                }),
            ),
            // Every JSON shape and numeric edge the conversion has to map.
            binding_fixture(
                u64::MAX,
                "",
                f32::NAN,
                BBox {
                    x1: 0.0,
                    y1: 0.0,
                    x2: f32::INFINITY,
                    y2: 1.0,
                },
                serde_json::json!({
                    "neg": -5,
                    "zero": 0,
                    "big_u64": u64::MAX,
                    "i64_max": i64::MAX,
                    "i64_min": i64::MIN,
                    "float_integral": 3.0,
                    "float_frac": -0.1,
                    "empty_string": "",
                    "unicode": "persöna \u{1F6B6}",
                    "null": null,
                    "t": true,
                    "empty_array": [],
                    "mixed_array": [1, -2, 2.5, "x", null, false, [3, ["deep"]], {"k": "v"}],
                    "nested": {"a": {"b": [1, 2, {"c": null}], "d": 1.5}, "e": {}},
                }),
            ),
        ];
        // Confidence at the f32 edges and a track id just past i64::MAX.
        v.push(binding_fixture(
            i64::MAX as u64 + 1,
            "dog",
            f32::NEG_INFINITY,
            b,
            serde_json::json!({"x": 1}),
        ));
        v.push(binding_fixture(
            i64::MAX as u64,
            "cat",
            f32::MIN_POSITIVE,
            b,
            serde_json::json!({"x": 1}),
        ));
        v
    }

    /// The second pass binds every attribute name from this thread's table
    /// of built keys rather than building it.
    #[test]
    fn direct_binding_matches_the_json_round_trip_exactly() {
        for pass in 0..2 {
            for o in binding_fixtures() {
                assert_same_cel(
                    &object_to_cel(&o),
                    &reference_object_to_cel(&o),
                    &format!("pass {pass}: object[track {}]", o.track_id),
                );
            }
        }
    }

    /// Attribute names are data, so the table of built keys is bounded. A
    /// name past the cap still binds, with a key of its own.
    #[test]
    fn the_attribute_key_table_stops_growing_at_its_cap() {
        let b = BBox {
            x1: 0.0,
            y1: 0.0,
            x2: 1.0,
            y2: 1.0,
        };
        for i in 0..ATTRIBUTE_KEYS_MAX + 10 {
            let mut attributes = serde_json::Map::new();
            attributes.insert(format!("name-{i}"), i.into());
            let o = binding_fixture(1, "x", 0.5, b, JsonValue::Object(attributes));
            assert_same_cel(
                &object_to_cel(&o),
                &reference_object_to_cel(&o),
                &format!("name-{i}"),
            );
        }
        assert_eq!(ATTRIBUTE_KEYS.with_borrow(HashMap::len), ATTRIBUTE_KEYS_MAX);
    }

    /// The 13 constant keys are shared, not built per object. CEL resolves a
    /// member by hashing a freshly built key, so each shared key must still
    /// resolve through CEL's own lookup, with its own value.
    #[test]
    fn every_constant_binding_key_resolves_through_cel() {
        let rule = fire_every_match(
            "all",
            "object.label == 'person' && object.confidence > 0.89 \
             && object.confidence < 0.91 && object.track_id == 1 \
             && object.age_ms == 1234 && object.age_frames == 42 \
             && object.box.x1 == 10.25 && object.box.y1 == -3.5 \
             && object.box.x2 == 110.75 && object.box.y2 == 200.0 \
             && object.box.width == 100.5 && object.box.height == 203.5 \
             && size(object.attributes) == 0",
        );
        let eng = CelEngine::new();
        let compiled = eng.compile(&rule).unwrap();
        let object = &binding_fixtures()[0];
        assert!(matches!(eng.matches(&compiled, object, 3), Ok(true)));
    }

    fn fire_every_match(id: &str, when: &str) -> RuleConfig {
        let mut r = rule_with_zones(None);
        r.id = id.into();
        r.predicate.when = when.into();
        r.debounce = nexus_config::RuleDebounce {
            min_track_age_ms: 0,
            consecutive_frames: 1,
            cooldown_ms: 0,
            ..Default::default()
        };
        r
    }

    /// The evaluator reuses one `Context` and one binding per object across
    /// every rule of a frame. What fires must be exactly what a fresh,
    /// standalone `CelEngine::matches` says for each (rule, object) pair —
    /// including rules that read attributes, rules that error on a missing
    /// key, and objects evaluated after one that matched.
    #[test]
    fn evaluator_fires_exactly_what_standalone_matches_says() {
        let rules = vec![
            fire_every_match("label", "object.label == 'vehicle.car'"),
            fire_every_match("attr", "object.attributes['motion.dwell_seconds'] >= 10"),
            fire_every_match("list", "'parking' in object.attributes['motion.zone_ids']"),
            fire_every_match("missing", "object.attributes['absent'] == 1"),
            fire_every_match("id", "object.track_id == 1 && camera.id == 3"),
            fire_every_match("box", "object.box.width > 100.0 && object.confidence < 0.7"),
        ];
        // The evaluator skips a track the static filter is hiding; this
        // oracle is about bindings, so no fixture is hidden.
        let objects: Vec<TrackedObject> = binding_fixtures()
            .into_iter()
            .map(|mut o| {
                o.attributes.remove(STATIC_ATTRIBUTE_KEY);
                o
            })
            .collect();
        let eng = CelEngine::new();
        let mut expected: Vec<(String, u64)> = Vec::new();
        for r in &rules {
            let compiled = eng.compile(r).unwrap();
            for o in &objects {
                if matches!(eng.matches(&compiled, o, 3), Ok(true)) {
                    expected.push((r.id.clone(), o.track_id));
                }
            }
        }
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &rules).unwrap();
        let fired: Vec<(String, u64)> = ev
            .evaluate(
                3,
                1,
                Utc::now(),
                Instant::now(),
                &"t".to_string(),
                1000,
                1000,
                &[],
                &objects,
            )
            .into_iter()
            .map(|e| (e.rule_id, e.track_id.unwrap()))
            .collect();
        assert_eq!(fired, expected);
        // Guard against a vacuous oracle: the fixtures must make several
        // distinct rules fire on several distinct objects.
        assert_eq!(
            expected,
            vec![
                ("label".to_string(), 7),
                ("attr".to_string(), 7),
                ("list".to_string(), 7),
                ("id".to_string(), 1),
                ("box".to_string(), 7),
                ("box".to_string(), i64::MAX as u64),
            ]
        );
    }

    /// `evaluate` takes any cloneable iterator. One whose clones do not
    /// replay the same sequence breaks what `Clone` promises, but it must
    /// not make a rule read another object's binding. This one yields its
    /// objects forward or reversed, alternating with every clone.
    #[test]
    fn a_rule_only_reads_the_binding_of_the_object_it_is_evaluating() {
        use std::cell::Cell;
        use std::rc::Rc;

        struct Alternating<'a> {
            objects: &'a [TrackedObject],
            clones: Rc<Cell<u32>>,
            reversed: bool,
            next: usize,
        }
        impl Clone for Alternating<'_> {
            fn clone(&self) -> Self {
                self.clones.set(self.clones.get() + 1);
                Self {
                    objects: self.objects,
                    clones: self.clones.clone(),
                    reversed: self.clones.get() % 2 == 1,
                    next: self.next,
                }
            }
        }
        impl<'a> Iterator for Alternating<'a> {
            type Item = &'a TrackedObject;
            fn next(&mut self) -> Option<&'a TrackedObject> {
                let objects: &'a [TrackedObject] = self.objects;
                let (i, n) = (self.next, objects.len());
                self.next += 1;
                (i < n).then(|| &objects[if self.reversed { n - 1 - i } else { i }])
            }
        }

        let b = BBox {
            x1: 0.0,
            y1: 0.0,
            x2: 10.0,
            y2: 10.0,
        };
        let objects = [
            binding_fixture(1, "a", 0.9, b, serde_json::json!({})),
            binding_fixture(2, "b", 0.9, b, serde_json::json!({})),
        ];
        let rules = [
            fire_every_match("is_a", "object.label == 'a'"),
            fire_every_match("is_b", "object.label == 'b'"),
        ];
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &rules).unwrap();
        let iter = Alternating {
            objects: &objects,
            clones: Rc::default(),
            reversed: false,
            next: 0,
        };
        let fired: Vec<(String, u64)> = ev
            .evaluate(
                3,
                1,
                Utc::now(),
                Instant::now(),
                &"t".to_string(),
                1000,
                1000,
                &[],
                iter,
            )
            .into_iter()
            .map(|e| (e.rule_id, e.track_id.unwrap()))
            .collect();
        assert_eq!(
            fired,
            vec![("is_a".to_string(), 1), ("is_b".to_string(), 2)],
            "a rule fired on an object whose label it never matched"
        );
    }

    // -----------------------------------------------------------------
    // SPEC-113 / BUG-387 — `consecutive_frames` counts consecutive
    // eligible matching FRAMES, not matching objects.
    // -----------------------------------------------------------------

    fn two_frame_rule() -> RuleConfig {
        let mut rule = rule_with_zones(None);
        rule.debounce.consecutive_frames = 2;
        rule.debounce.cooldown_ms = 0;
        rule
    }

    fn person(track_id: u64) -> TrackedObject {
        let mut o = obj_at_pixels(10.0, 10.0, 40.0, 40.0);
        o.track_id = track_id;
        o
    }

    fn dog(track_id: u64) -> TrackedObject {
        let mut o = person(track_id);
        o.label = "dog".into();
        o
    }

    fn coasting(track_id: u64) -> TrackedObject {
        let mut o = person(track_id);
        o.detection_bbox = None;
        o
    }

    fn frame_alerts(ev: &RuleEvaluator, frame_id: FrameId, objects: &[TrackedObject]) -> usize {
        ev.evaluate(
            1,
            frame_id,
            Utc::now(),
            Instant::now(),
            &"t".into(),
            100,
            100,
            &[],
            objects,
        )
        .len()
    }

    #[test]
    fn two_objects_do_not_satisfy_two_frames() {
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[two_frame_rule()]).unwrap();
        assert_eq!(frame_alerts(&ev, 1, &[person(1), person(2)]), 0);
        assert!(frame_alerts(&ev, 2, &[person(1), person(2)]) > 0);
    }

    #[test]
    fn empty_frame_resets_rule_debounce() {
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[two_frame_rule()]).unwrap();
        assert_eq!(frame_alerts(&ev, 1, &[person(1)]), 0);
        assert_eq!(frame_alerts(&ev, 2, &[]), 0);
        assert_eq!(frame_alerts(&ev, 3, &[person(1)]), 0, "match/empty/match");
        assert_eq!(frame_alerts(&ev, 4, &[person(1)]), 1);
    }

    #[test]
    fn ineligible_only_frame_resets_rule_debounce() {
        let mut hidden = person(1);
        hidden
            .attributes
            .insert(STATIC_ATTRIBUTE_KEY.into(), JsonValue::Bool(true));
        let mut young = person(1);
        young.age_ms = 0;
        let mut rule = two_frame_rule();
        rule.debounce.min_track_age_ms = 500;
        for (name, gap) in [
            ("coasting only", coasting(1)),
            ("static-suppressed only", hidden),
            ("too young only", young),
            ("predicate miss only", dog(1)),
        ] {
            let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule.clone()]).unwrap();
            assert_eq!(frame_alerts(&ev, 1, &[person(1)]), 0, "{name}");
            assert_eq!(frame_alerts(&ev, 2, &[gap]), 0, "{name}");
            assert_eq!(frame_alerts(&ev, 3, &[person(1)]), 0, "match/{name}/match");
        }
    }

    #[test]
    fn out_of_zone_only_frame_resets_rule_debounce() {
        let mut rule = two_frame_rule();
        rule.gates.zones = Some(vec!["z_topleft".into()]);
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let zones = [top_left_quad_zone()];
        let alerts = |frame_id: FrameId, o: &TrackedObject| {
            ev.evaluate(
                1,
                frame_id,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &zones,
                std::slice::from_ref(o),
            )
            .len()
        };
        let outside = obj_at_pixels(60.0, 60.0, 90.0, 90.0);
        assert_eq!(alerts(1, &person(1)), 0);
        assert_eq!(alerts(2, &outside), 0);
        assert_eq!(alerts(3, &person(1)), 0, "match/out-of-zone/match");
        assert_eq!(alerts(4, &person(1)), 1);
    }

    #[test]
    fn object_order_does_not_change_debounce() {
        let outcome = |first: [TrackedObject; 2], second: [TrackedObject; 2]| {
            let ev = RuleEvaluator::new(&unit_rules_cfg(), &[two_frame_rule()]).unwrap();
            (frame_alerts(&ev, 1, &first), frame_alerts(&ev, 2, &second))
        };
        let forward = outcome([person(1), dog(2)], [person(1), dog(2)]);
        let reversed = outcome([dog(2), person(1)], [dog(2), person(1)]);
        let mixed = outcome([person(1), dog(2)], [dog(2), person(1)]);
        assert_eq!(forward, (0, 1));
        assert_eq!(reversed, forward);
        assert_eq!(mixed, forward);
    }

    #[test]
    fn a_repeated_frame_does_not_advance_the_streak() {
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[two_frame_rule()]).unwrap();
        assert_eq!(frame_alerts(&ev, 5, &[person(1)]), 0);
        assert_eq!(frame_alerts(&ev, 5, &[person(1)]), 0, "same frame again");
        assert_eq!(frame_alerts(&ev, 5, &[]), 0, "an empty repeat is not a gap");
        assert_eq!(frame_alerts(&ev, 6, &[person(1)]), 1);
        assert_eq!(
            frame_alerts(&ev, 6, &[person(1)]),
            0,
            "a repeat never emits"
        );
    }

    #[test]
    fn cooldown_stays_camera_scoped_across_track_churn_with_frame_debounce() {
        let mut rule = two_frame_rule();
        rule.debounce.cooldown_ms = 60_000;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        let now = Instant::now();
        let at = |frame_id: FrameId, o: &TrackedObject| {
            ev.evaluate(
                1,
                frame_id,
                Utc::now(),
                now,
                &"t".into(),
                100,
                100,
                &[],
                std::slice::from_ref(o),
            )
            .len()
        };
        assert_eq!(at(1, &person(1)), 0);
        assert_eq!(at(2, &person(1)), 1);
        // A new track id for the same object is inside the cooldown.
        assert_eq!(at(3, &person(9)), 0);
        assert_eq!(at(4, &person(9)), 0);
    }

    #[test]
    fn a_detector_skipped_frame_neither_advances_nor_resets_the_streak() {
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[two_frame_rule()]).unwrap();
        let frame = |detector_ran: bool, frame_id: FrameId, objects: &[TrackedObject]| {
            ev.evaluate_frame(
                detector_ran,
                1,
                frame_id,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                objects,
            )
            .len()
        };
        // Alternate frames skip the detector: the tracker only coasts.
        assert_eq!(frame(true, 1, &[person(1)]), 0);
        assert_eq!(frame(false, 2, &[coasting(1)]), 0);
        assert_eq!(
            frame(true, 3, &[person(1)]),
            1,
            "streak reaches 2 across a skip"
        );
        // A coasting-only frame after a real detection still resets.
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[two_frame_rule()]).unwrap();
        assert_eq!(frame_alerts(&ev, 1, &[person(1)]), 0);
        assert_eq!(frame_alerts(&ev, 2, &[coasting(1)]), 0);
        assert_eq!(frame_alerts(&ev, 3, &[person(1)]), 0);
    }

    #[test]
    fn repeated_and_detector_skipped_frames_do_not_advance_a_parking_episode() {
        let mut rule = two_frame_rule();
        rule.predicate.when = "object.label == 'vehicle.car'".into();
        let mut car = person(10);
        car.label = "vehicle.car".into();
        car.attributes.insert(
            STATIC_ALERT_EPOCH_ATTRIBUTE_KEY.into(),
            JsonValue::Number(0.into()),
        );
        let frame = |ev: &RuleEvaluator, detector_ran: bool, frame_id: FrameId| {
            ev.evaluate_frame(
                detector_ran,
                1,
                frame_id,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[],
                std::slice::from_ref(&car),
            )
            .len()
        };
        let mut three = rule.clone();
        three.debounce.consecutive_frames = 3;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[three]).unwrap();
        assert_eq!(frame(&ev, true, 1), 0);
        assert_eq!(frame(&ev, true, 1), 0);
        assert_eq!(frame(&ev, true, 2), 0, "a repeat is not a second frame");
        assert_eq!(frame(&ev, true, 3), 1);

        // A skipped frame that still carries an eligible object is no evidence.
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap();
        assert_eq!(frame(&ev, true, 1), 0);
        assert_eq!(
            frame(&ev, false, 2),
            0,
            "a skipped frame is not a second frame"
        );
        assert_eq!(frame(&ev, true, 3), 1);
    }

    // -----------------------------------------------------------------
    // SPEC-218 — `alert_scope: object` alerts once per real object.
    // -----------------------------------------------------------------

    fn object_scope(realert_after_ms: u64, cooldown_ms: u64) -> RuleEvaluator {
        let mut rule = rule_with_zones(None);
        rule.predicate.when = "object.label != 'none'".into();
        rule.debounce.cooldown_ms = cooldown_ms;
        rule.debounce.alert_scope = nexus_config::AlertScope::Object;
        rule.debounce.realert_after_ms = realert_after_ms;
        RuleEvaluator::new(&unit_rules_cfg(), &[rule]).unwrap()
    }

    fn thing(track_id: u64, label: &str, x1: f32, y1: f32, x2: f32, y2: f32) -> TrackedObject {
        let mut o = obj_at_pixels(x1, y1, x2, y2);
        o.track_id = track_id;
        o.label = label.into();
        o
    }

    /// Alerts on one frame `t_ms` after `base`; frame ids follow the stamp.
    fn alerts_at(ev: &RuleEvaluator, base: Instant, t_ms: u64, objects: &[TrackedObject]) -> usize {
        ev.evaluate(
            1,
            t_ms,
            Utc::now(),
            base + Duration::from_millis(t_ms),
            &"t".into(),
            1000,
            1000,
            &[],
            objects,
        )
        .len()
    }

    #[test]
    fn object_scope_alerts_one_object_once_then_after_realert_after_ms() {
        let ev = object_scope(60_000, 0);
        let base = Instant::now();
        let p = thing(1, "person", 100.0, 100.0, 200.0, 300.0);
        let first_minute: usize = (0..60)
            .map(|s| alerts_at(&ev, base, s * 1000, std::slice::from_ref(&p)))
            .sum();
        assert_eq!(first_minute, 1, "one object on 60 frames alerts once");
        assert_eq!(alerts_at(&ev, base, 60_000, std::slice::from_ref(&p)), 1);
    }

    #[test]
    fn object_scope_realert_zero_never_realerts_while_present() {
        let ev = object_scope(0, 0);
        let base = Instant::now();
        let p = thing(1, "person", 100.0, 100.0, 200.0, 300.0);
        let fired: usize = (0..120)
            .map(|m| alerts_at(&ev, base, m * 60_000, std::slice::from_ref(&p)))
            .sum();
        assert_eq!(fired, 1);
    }

    #[test]
    fn object_scope_a_new_track_id_on_the_same_box_within_15s_does_not_alert() {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        assert_eq!(
            alerts_at(
                &ev,
                base,
                0,
                &[thing(1, "person", 100.0, 100.0, 200.0, 300.0)]
            ),
            1
        );
        // Shifted 20 px: intersection over union about 0.6.
        assert_eq!(
            alerts_at(
                &ev,
                base,
                10_000,
                &[thing(2, "person", 120.0, 100.0, 220.0, 300.0)]
            ),
            0,
            "overlap under a new id"
        );
        // A small box whose centre is inside the last box (IoU under 0.3).
        assert_eq!(
            alerts_at(
                &ev,
                base,
                20_000,
                &[thing(3, "person", 150.0, 180.0, 180.0, 220.0)]
            ),
            0,
            "centre inside under a new id"
        );
    }

    #[test]
    fn object_scope_a_moving_object_lost_for_over_15s_is_new() {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        assert_eq!(
            alerts_at(&ev, base, 0, &[thing(1, "person", 0.0, 0.0, 100.0, 200.0)]),
            1
        );
        // It walks well past its own size, then is lost.
        assert_eq!(
            alerts_at(
                &ev,
                base,
                5_000,
                &[thing(1, "person", 400.0, 0.0, 500.0, 200.0)]
            ),
            0
        );
        assert_eq!(
            alerts_at(
                &ev,
                base,
                21_000,
                &[thing(2, "person", 400.0, 0.0, 500.0, 200.0)]
            ),
            1,
            "outside the 15 s window a moved entry no longer matches"
        );
    }

    #[test]
    fn object_scope_a_second_object_elsewhere_alerts_subject_only_to_cooldown() {
        let ev = object_scope(600_000, 10_000);
        let base = Instant::now();
        let a = thing(1, "person", 100.0, 100.0, 200.0, 300.0);
        let b = thing(2, "person", 700.0, 100.0, 800.0, 300.0);
        assert_eq!(alerts_at(&ev, base, 0, std::slice::from_ref(&a)), 1);
        assert_eq!(
            alerts_at(&ev, base, 1_000, &[a.clone(), b.clone()]),
            0,
            "cooldown still spaces two different objects"
        );
        let both = ev.evaluate(
            1,
            11_000,
            Utc::now(),
            base + Duration::from_millis(11_000),
            &"t".into(),
            1000,
            1000,
            &[],
            &[a.clone(), b.clone()],
        );
        assert_eq!(both.len(), 1);
        assert_eq!(both[0].track_id, Some(2), "the new object, not the first");
    }

    #[test]
    fn object_scope_a_static_object_seen_minutes_apart_alerts_once_per_interval() {
        let ev = object_scope(600_000, 30_000);
        let base = Instant::now();
        // One detection every three minutes, each under a fresh track id,
        // jittering by a few pixels.
        let fired: Vec<u64> = (0..10u64)
            .filter(|&i| {
                let j = (i % 3) as f32 * 3.0;
                let car = thing(100 + i, "person", 300.0 + j, 300.0, 400.0 + j, 500.0);
                alerts_at(&ev, base, i * 180_000, &[car]) == 1
            })
            .map(|i| i * 3)
            .collect();
        assert_eq!(fired, vec![0, 12, 24], "minutes at which it alerted");
    }

    /// A camera restart resets the tracker's ids, so an id seen long ago or
    /// under another label is not proof of the same object.
    #[test]
    fn object_scope_a_reused_track_id_elsewhere_after_a_gap_is_new() {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        assert_eq!(
            alerts_at(
                &ev,
                base,
                0,
                &[thing(3, "person", 100.0, 100.0, 200.0, 300.0)]
            ),
            1
        );
        assert_eq!(
            alerts_at(
                &ev,
                base,
                60_000,
                &[thing(3, "vehicle.car", 600.0, 600.0, 800.0, 700.0)]
            ),
            1,
            "another label under the old id"
        );
        assert_eq!(
            alerts_at(
                &ev,
                base,
                120_000,
                &[thing(3, "person", 700.0, 100.0, 800.0, 300.0)]
            ),
            1,
            "the same label elsewhere after the window"
        );
    }

    /// With `realert_after_ms: 0` a static object seen within 30 minutes is
    /// still present and never re-alerts; unseen for longer it is gone, and
    /// the next object on its box is new.
    #[test]
    fn object_scope_realert_zero_forgets_a_static_object_unseen_for_30_minutes() {
        let ev = object_scope(0, 0);
        let base = Instant::now();
        let car = |id| thing(id, "vehicle.car", 100.0, 100.0, 300.0, 200.0);
        const MIN: u64 = 60_000;
        assert_eq!(alerts_at(&ev, base, 0, &[car(1)]), 1);
        for (i, m) in [10, 20, 30, 40].into_iter().enumerate() {
            assert_eq!(
                alerts_at(&ev, base, m * MIN, &[car(10 + i as u64)]),
                0,
                "seen at {m} min"
            );
        }
        assert_eq!(
            alerts_at(&ev, base, 71 * MIN, &[car(20)]),
            1,
            "31 min unseen"
        );
        assert_eq!(alerts_at(&ev, base, 72 * MIN, &[car(21)]), 0);
    }

    /// The box rule is for id churn. An entry whose own track is detected on
    /// this frame does not take a different track by overlap.
    #[test]
    fn object_scope_a_live_owner_does_not_absorb_a_crossing_track() {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        let a = thing(1, "person", 100.0, 100.0, 200.0, 300.0);
        let b = thing(2, "person", 120.0, 100.0, 220.0, 300.0); // IoU about 0.67
        assert_eq!(alerts_at(&ev, base, 0, std::slice::from_ref(&a)), 1);
        assert_eq!(
            alerts_at(&ev, base, 1_000, &[b.clone(), a.clone()]),
            1,
            "B alerts"
        );
        {
            let state = ev.track_state.lock();
            let memory = &state[&("zone_gated".to_string(), 1, 0)].alerted;
            assert_eq!(memory.len(), 2);
            assert!(
                memory.iter().all(|e| e.track_ids.len() == 1),
                "B not added to A"
            );
        }
        assert_eq!(alerts_at(&ev, base, 2_000, &[a.clone(), b.clone()]), 0);

        // A coasting owner is not live: a new id on its box is churn.
        let ev = object_scope(600_000, 0);
        assert_eq!(alerts_at(&ev, base, 0, std::slice::from_ref(&a)), 1);
        let mut coasting_a = a.clone();
        coasting_a.detection_bbox = None;
        let c = thing(3, "person", 110.0, 100.0, 210.0, 300.0);
        assert_eq!(alerts_at(&ev, base, 5_000, &[coasting_a, c]), 0);
    }

    #[test]
    fn object_scope_car_and_truck_on_the_same_box_are_one_object() {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        assert_eq!(
            alerts_at(
                &ev,
                base,
                0,
                &[thing(1, "vehicle.car", 100.0, 100.0, 300.0, 200.0)]
            ),
            1
        );
        assert_eq!(
            alerts_at(
                &ev,
                base,
                1_000,
                &[thing(2, "vehicle.truck", 100.0, 100.0, 300.0, 200.0)]
            ),
            0
        );
        // Outside the vehicle group the label still separates objects.
        assert_eq!(
            alerts_at(
                &ev,
                base,
                2_000,
                &[thing(3, "person", 100.0, 100.0, 300.0, 200.0)]
            ),
            1
        );
    }

    #[test]
    fn object_scope_memory_holds_64_and_evicts_the_entry_seen_longest_ago() {
        let ev = object_scope(3_600_000, 0);
        let base = Instant::now();
        let cell = |i: u64| {
            let (x, y) = ((i % 10) as f32 * 50.0, (i / 10) as f32 * 50.0);
            thing(i + 1, "person", x, y, x + 20.0, y + 20.0)
        };
        for i in 0..64 {
            assert_eq!(alerts_at(&ev, base, i * 1000, &[cell(i)]), 1, "object {i}");
        }
        // Object 0 is seen again, so object 1 is now the one seen longest ago.
        assert_eq!(alerts_at(&ev, base, 64_000, &[cell(0)]), 0);
        assert_eq!(alerts_at(&ev, base, 65_000, &[cell(64)]), 1, "the 65th");
        assert_eq!(alerts_at(&ev, base, 66_000, &[cell(0)]), 0, "kept");
        assert_eq!(alerts_at(&ev, base, 67_000, &[cell(1)]), 1, "evicted");
    }

    /// The gates ahead of the memory, and the parking episode path, are the
    /// same under object scope.
    #[test]
    fn object_scope_keeps_the_debounce_gates_and_parking_episodes() {
        let mut rule = two_frame_rule();
        rule.debounce.min_track_age_ms = 500;
        rule.debounce.alert_scope = nexus_config::AlertScope::Object;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), std::slice::from_ref(&rule)).unwrap();
        let mut young = person(1);
        young.age_ms = 0;
        assert_eq!(frame_alerts(&ev, 1, &[young]), 0, "too young");
        assert_eq!(frame_alerts(&ev, 2, &[coasting(1)]), 0, "coasting");
        assert_eq!(frame_alerts(&ev, 3, &[person(1)]), 0, "first of two frames");
        assert_eq!(frame_alerts(&ev, 4, &[person(1)]), 1);

        rule.gates.zones = Some(vec!["z_topleft".into()]);
        let ev = RuleEvaluator::new(&unit_rules_cfg(), std::slice::from_ref(&rule)).unwrap();
        let outside = |f: FrameId| {
            ev.evaluate(
                1,
                f,
                Utc::now(),
                Instant::now(),
                &"t".into(),
                100,
                100,
                &[top_left_quad_zone()],
                &[obj_at_pixels(60.0, 60.0, 90.0, 90.0)],
            )
            .len()
        };
        assert_eq!(outside(1) + outside(2) + outside(3), 0, "zone gate");

        // A parking episode alerts once per static epoch, whatever the scope.
        let mut parking = two_frame_rule();
        parking.predicate.when = "object.label == 'vehicle.car'".into();
        parking.debounce.alert_scope = nexus_config::AlertScope::Object;
        let ev = RuleEvaluator::new(&unit_rules_cfg(), &[parking]).unwrap();
        let car = |epoch: u64| {
            let mut c = person(10);
            c.label = "vehicle.car".into();
            c.attributes.insert(
                STATIC_ALERT_EPOCH_ATTRIBUTE_KEY.into(),
                JsonValue::Number(epoch.into()),
            );
            c
        };
        let fired: usize = (1..=4).map(|f| frame_alerts(&ev, f, &[car(0)])).sum();
        assert_eq!(fired, 1);
        assert_eq!(frame_alerts(&ev, 5, &[car(1)]), 0);
        assert_eq!(
            frame_alerts(&ev, 6, &[car(1)]),
            1,
            "a new episode alerts again"
        );
    }

    /// A still person alerts at 100..200 x 100..300 under track 1, then is
    /// lost; a minute later track 2 first appears on that box. Returns the
    /// evaluator and the stamp of track 2's first frame.
    fn still_then_new_track_on_its_box() -> (RuleEvaluator, Instant, u64) {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        let still: usize = (0..5)
            .map(|s| {
                let p = thing(1, "person", 100.0, 100.0, 200.0, 300.0);
                alerts_at(&ev, base, s * 1000, &[p])
            })
            .sum();
        assert_eq!(still, 1);
        let t0 = 60_000;
        assert_eq!(
            alerts_at(
                &ev,
                base,
                t0,
                &[thing(2, "person", 100.0, 100.0, 200.0, 300.0)]
            ),
            0,
            "absorbed on the still box"
        );
        (ev, base, t0)
    }

    /// Track 2 walks 20 px right per second from the still box (100 px wide).
    fn walk(ev: &RuleEvaluator, base: Instant, t0: u64, steps: u64) -> Vec<u64> {
        (1..=steps)
            .filter(|&k| {
                let x = 100.0 + 20.0 * k as f32;
                let p = thing(2, "person", x, 100.0, x + 100.0, 300.0);
                alerts_at(ev, base, t0 + k * 1000, &[p]) == 1
            })
            .collect()
    }

    #[test]
    fn object_scope_a_track_absorbed_as_still_alerts_once_when_it_moves_away() {
        let (ev, base, t0) = still_then_new_track_on_its_box();
        assert_eq!(
            walk(&ev, base, t0, 10),
            vec![6],
            "alerts at the first step past its box width (120 px), only once"
        );
    }

    #[test]
    fn object_scope_the_still_object_stays_remembered_after_a_walker_leaves() {
        let (ev, base, t0) = still_then_new_track_on_its_box();
        walk(&ev, base, t0, 10);
        assert_eq!(
            alerts_at(
                &ev,
                base,
                t0 + 60_000,
                &[thing(3, "person", 102.0, 100.0, 202.0, 300.0)]
            ),
            0,
            "the still object, re-detected at its place inside its interval"
        );
    }

    /// A walker that left was not a sighting of the still object: a second
    /// walker over the box seconds later is judged against the still
    /// object's own last sighting, and alerts too when it moves away.
    #[test]
    fn object_scope_a_second_walker_over_the_still_box_alerts_too() {
        let (ev, base, t0) = still_then_new_track_on_its_box();
        assert_eq!(walk(&ev, base, t0, 6), vec![6]);
        let t1 = t0 + 12_000;
        let second: Vec<u64> = (0..=8u64)
            .filter(|&k| {
                let x = 100.0 + 20.0 * k as f32;
                let p = thing(3, "person", x, 100.0, x + 100.0, 300.0);
                alerts_at(&ev, base, t1 + k * 1000, &[p]) == 1
            })
            .collect();
        assert_eq!(second, vec![6]);
    }

    /// A track that joins a still object when its interval is up alerts as
    /// that object; moving away later is not a second alert for the track,
    /// and the still object keeps its place.
    #[test]
    fn object_scope_a_track_that_alerted_on_joining_does_not_alert_again_on_leaving() {
        let ev = object_scope(60_000, 0);
        let base = Instant::now();
        let at = |id: u64, x: f32| thing(id, "person", x, 100.0, x + 100.0, 300.0);
        let still: usize = (0..50)
            .map(|s| alerts_at(&ev, base, s * 1000, &[at(1, 100.0)]))
            .sum();
        assert_eq!(still, 1);
        assert_eq!(
            alerts_at(&ev, base, 70_000, &[at(2, 100.0)]),
            1,
            "interval up"
        );
        let walked: usize = (1..=10u64)
            .map(|k| {
                alerts_at(
                    &ev,
                    base,
                    70_000 + k * 1000,
                    &[at(2, 100.0 + 20.0 * k as f32)],
                )
            })
            .sum();
        assert_eq!(walked, 0);
        assert_eq!(
            alerts_at(&ev, base, 100_000, &[at(3, 100.0)]),
            0,
            "the still object, at its place inside its interval"
        );
    }

    /// A tracker id switch while an absorbed track still stands on the box
    /// hands the new id the same join: it alerts once when it walks away,
    /// and the still object keeps its place.
    #[test]
    fn object_scope_an_id_switch_on_an_absorbed_track_keeps_its_join() {
        let (ev, base, t0) = still_then_new_track_on_its_box();
        let at = |id: u64, x: f32| thing(id, "person", x, 100.0, x + 100.0, 300.0);
        assert_eq!(alerts_at(&ev, base, t0 + 1000, &[at(2, 100.0)]), 0);
        let walked: Vec<u64> = (0..=8u64)
            .filter(|&k| {
                let p = at(4, 100.0 + 20.0 * k as f32);
                alerts_at(&ev, base, t0 + 4000 + k * 1000, &[p]) == 1
            })
            .collect();
        assert_eq!(
            walked,
            vec![6],
            "the new id alerts once, past its box width"
        );
        assert_eq!(
            alerts_at(&ev, base, t0 + 60_000, &[at(5, 102.0)]),
            0,
            "the still object, at its place inside its interval"
        );
    }

    /// A still object re-detected under several new ids holds several joins;
    /// a walker that inherits one takes the newest, so when it leaves the
    /// still object's last sighting does not go back past its re-detections.
    #[test]
    fn object_scope_a_walker_inherits_the_newest_join() {
        let ev = object_scope(0, 0);
        let base = Instant::now();
        let at = |id: u64, x: f32| thing(id, "person", x, 100.0, x + 100.0, 300.0);
        let still: usize = (0..5)
            .map(|s| alerts_at(&ev, base, s * 1000, &[at(1, 100.0)]))
            .sum();
        assert_eq!(still, 1);
        for (id, t) in [
            (10, 60_000),
            (11, 600_000),
            (12, 1_200_000),
            (13, 1_700_000),
        ] {
            assert_eq!(
                alerts_at(&ev, base, t, &[at(id, 100.0)]),
                0,
                "re-detected at {t}"
            );
        }
        let walked: Vec<u64> = (0..=8u64)
            .filter(|&k| {
                let p = at(20, 100.0 + 20.0 * k as f32);
                alerts_at(&ev, base, 1_705_000 + k * 1000, &[p]) == 1
            })
            .collect();
        assert_eq!(walked, vec![6]);
        assert_eq!(
            alerts_at(&ev, base, 1_900_000, &[at(21, 100.0)]),
            0,
            "seen at 1700 s, inside its 30 min window"
        );
    }

    /// After a camera restart a reused track id names another still object;
    /// the join it held on the first object does not split the second.
    #[test]
    fn object_scope_a_reused_id_does_not_take_a_join_from_another_entry() {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        let at = |id: u64, x: f32| thing(id, "person", x, 100.0, x + 100.0, 300.0);
        let b: usize = (0..5)
            .map(|s| alerts_at(&ev, base, s * 1000, &[at(1, 800.0)]))
            .sum();
        let a: usize = (10..15)
            .map(|s| alerts_at(&ev, base, s * 1000, &[at(3, 100.0)]))
            .sum();
        assert_eq!((a, b), (1, 1));
        assert_eq!(alerts_at(&ev, base, 60_000, &[at(2, 100.0)]), 0);
        assert_eq!(alerts_at(&ev, base, 61_000, &[at(2, 100.0)]), 0);
        let reused: usize = (120..130)
            .map(|s| alerts_at(&ev, base, s * 1000, &[at(2, 800.0)]))
            .sum();
        assert_eq!(reused, 0, "the still person at B, under a reused id");
    }

    /// The parked car again: an absorbed track that stays put, its box
    /// jittering by less than its own size, never alerts.
    #[test]
    fn object_scope_an_absorbed_track_that_stays_put_stays_quiet() {
        let (ev, base, t0) = still_then_new_track_on_its_box();
        let fired: usize = (1..=60u64)
            .map(|k| {
                let dx = [0.0, 40.0, 90.0, -60.0, -95.0][(k % 5) as usize];
                let dy = [0.0, 150.0, -190.0][(k % 3) as usize];
                let p = thing(2, "person", 100.0 + dx, 100.0 + dy, 200.0 + dx, 300.0 + dy);
                alerts_at(&ev, base, t0 + k * 1000, &[p])
            })
            .sum();
        assert_eq!(fired, 0);
    }

    /// A tracker id switch on a moving object (a new id on the last box
    /// within 15 s) keeps today's behaviour: the object never alerts again.
    #[test]
    fn object_scope_an_id_switch_on_a_moving_object_does_not_alert_again() {
        let ev = object_scope(600_000, 0);
        let base = Instant::now();
        let at = |id: u64, x: f32| thing(id, "person", x, 100.0, x + 100.0, 300.0);
        let first: usize = (0..5u64)
            .map(|k| alerts_at(&ev, base, k * 1000, &[at(1, 20.0 * k as f32)]))
            .sum();
        assert_eq!(first, 1);
        // Lost at 80 px; 10 s later a new id there walks 400 px on.
        let fired: usize = (0..20u64)
            .map(|k| {
                alerts_at(
                    &ev,
                    base,
                    14_000 + k * 1000,
                    &[at(2, 80.0 + 20.0 * k as f32)],
                )
            })
            .sum();
        assert_eq!(fired, 0);
    }
}
