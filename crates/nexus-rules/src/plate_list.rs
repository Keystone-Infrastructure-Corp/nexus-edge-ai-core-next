//! SPEC-255: what a plate list says about a vehicle track, and how a tracked
//! object carries it to the rules.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};

use nexus_types::TrackedObject;
use serde_json::Value as JsonValue;
use uuid::Uuid;

use crate::{birth, SAME_BIRTH};

/// The attributes of a vehicle track, and the same keys in an event's context.
pub const PLATE_LIST_KEY: &str = "plate_list";
pub const PLATE_LIST_ID_KEY: &str = "plate_list_id";
pub const PLATE_LIST_POSSIBLE_KEY: &str = "plate_list_possible";

/// Context of the audit event for an alert an allow list stopped.
pub const PLATE_LIST_SUPPRESSED_KEY: &str = "plate_list_suppressed";
/// Context of the alert that replaces such an event, and that event's id.
pub const PLATE_LIST_LATE_KEY: &str = "plate_list_late";
pub const PLATE_LIST_SUPERSEDES_KEY: &str = "plate_list_supersedes";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlateListValue {
    /// No read yet; a rule that reads `plate_list` waits.
    Pending,
    Allow,
    Watch,
    Unlisted,
    Unreadable,
}

impl PlateListValue {
    /// Every value a rule is decided on.
    pub(crate) const DECIDED: [Self; 4] =
        [Self::Allow, Self::Watch, Self::Unlisted, Self::Unreadable];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Allow => "allow",
            Self::Watch => "watch",
            Self::Unlisted => "unlisted",
            Self::Unreadable => "unreadable",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        [Self::Pending]
            .into_iter()
            .chain(Self::DECIDED)
            .find(|v| v.as_str() == s)
    }
}

/// A consensus read of a track's plate and what the lists say about it.
#[derive(Clone)]
pub struct PlateRead {
    pub value: PlateListValue,
    /// A folded watch match.
    pub possible: bool,
    /// The matching list, with `Allow` and `Watch`.
    pub list_id: Option<Uuid>,
    pub sighting_id: Uuid,
    pub is_final: bool,
    /// The exact plate token. Never logged and never in an event.
    pub token_hex: String,
    pub key_version: u32,
    /// When the enrolment that the key came under was stored.
    pub enrolled_at_ms: i64,
}

impl fmt::Debug for PlateRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `token_hex` is left out: a plate token is never logged.
        f.debug_struct("PlateRead")
            .field("value", &self.value)
            .field("possible", &self.possible)
            .field("list_id", &self.list_id)
            .field("sighting_id", &self.sighting_id)
            .field("is_final", &self.is_final)
            .field("key_version", &self.key_version)
            .finish_non_exhaustive()
    }
}

/// The last word on a vehicle track that left, or the word on one still in view
/// that no frame brings.
#[derive(Debug, Clone)]
pub struct TrackFinal {
    pub track_id: u64,
    pub read: Option<PlateRead>,
    /// The track may be seen again: what was decided on it has to be kept.
    pub in_view: bool,
}

impl TrackFinal {
    /// The read's value. A track that is gone cannot wait for one, so without
    /// it the plate is unreadable.
    pub fn value(&self) -> PlateListValue {
        self.read
            .as_ref()
            .map(|r| r.value)
            .filter(|v| *v != PlateListValue::Pending)
            .unwrap_or(PlateListValue::Unreadable)
    }

    pub fn possible(&self) -> bool {
        self.read.as_ref().is_some_and(|r| r.possible)
    }

    pub fn list_id(&self) -> Option<Uuid> {
        self.read.as_ref().and_then(|r| r.list_id)
    }
}

/// Put a plate state on a vehicle track, in place of the one it carries. The
/// list's id goes only with `Allow` and `Watch`.
pub fn stamp_plate_list(
    o: &mut TrackedObject,
    value: PlateListValue,
    list_id: Option<Uuid>,
    possible: bool,
) {
    let listed = matches!(value, PlateListValue::Allow | PlateListValue::Watch);
    for (key, v) in [
        (PLATE_LIST_KEY, Some(value.as_str().into())),
        (
            PLATE_LIST_ID_KEY,
            list_id.filter(|_| listed).map(|id| id.to_string().into()),
        ),
        (PLATE_LIST_POSSIBLE_KEY, possible.then(|| true.into())),
    ] {
        match v {
            Some(v) => o.attributes.insert(key.into(), v),
            None => o.attributes.remove(key),
        };
    }
}

/// Value, list and "possible match", the arguments of [`stamp_plate_list`].
pub(crate) type PlateState = (PlateListValue, Option<Uuid>, bool);

/// Every state a rule is tried on while it is not true for a vehicle as it is:
/// each value without a list, and a match on each list the rule names.
/// shortcut: a list id counts as named when `when` has it written out in full;
/// a rule that builds one from parts is decided on the last frame alone.
pub(crate) fn tried_states(when: &str) -> Vec<PlateState> {
    use PlateListValue::{Allow, Unlisted, Unreadable, Watch};
    let mut states = vec![(Unlisted, None, false), (Unreadable, None, false)];
    let named = (0..when.len())
        .filter_map(|i| when.get(i..i + uuid::fmt::Hyphenated::LENGTH)?.parse().ok());
    for list in std::iter::once(None).chain(named.map(Some)) {
        if !states.contains(&(Allow, list, false)) {
            states.extend([
                (Allow, list, false),
                (Watch, list, false),
                (Watch, list, true),
            ]);
        }
    }
    states
}

/// What [`stamp_plate_list`] put on `o`; `None` for anything else.
pub(crate) fn plate_list_of(o: &TrackedObject) -> Option<PlateState> {
    let text = |key| o.attributes.get(key).and_then(JsonValue::as_str);
    Some((
        text(PLATE_LIST_KEY).and_then(PlateListValue::parse)?,
        text(PLATE_LIST_ID_KEY).and_then(|id| id.parse().ok()),
        o.attributes.get(PLATE_LIST_POSSIBLE_KEY) == Some(&JsonValue::Bool(true)),
    ))
}

/// How long a rule waits for a vehicle's plate once the plate is wide enough to
/// read, and when it never is.
pub const HOLD_AFTER_THRESHOLD: Duration = Duration::from_secs(2);
pub const HOLD_WITHOUT_PLATE: Duration = Duration::from_secs(10);
/// No vehicle is held longer than this after its track became stable where the
/// rules can see it: one that comes out of an excluded zone waits from there.
pub const HOLD_MAX: Duration = HOLD_AFTER_THRESHOLD.saturating_add(HOLD_WITHOUT_PLATE);
/// How long a track that left waits for its final read.
pub const END_GRACE: Duration = Duration::from_secs(2);
/// Frames a track must have been seen before its wait starts.
pub const STABLE_AGE_FRAMES: u32 = 5;
/// Without a frame for this long the stream has stopped.
pub const STALL_AFTER: Duration = Duration::from_secs(1);

/// What the plate worker knows of one track, as of now.
#[derive(Debug, Clone)]
pub struct TrackPlateState {
    pub track_id: u64,
    /// When the track began, in capture time: an id can be used again.
    pub born: Instant,
    /// The capture time of the first frame whose plate was wide enough to read.
    pub threshold_at: Option<Instant>,
    pub read: Option<PlateRead>,
}

/// Births further apart than this are two tracks. The worker and the gate each
/// take it from the age on a frame, which is cut to a whole ms.
const SAME_TRACK: Duration = Duration::from_millis(100);

fn apart(a: Instant, b: Instant) -> Duration {
    a.saturating_duration_since(b)
        .max(b.saturating_duration_since(a))
}

/// One moment on both clocks: capture stamps can stand still or jump, and real
/// time alone would hold a vehicle longer when frames arrive late.
#[derive(Clone, Copy)]
struct Mark {
    captured: Instant,
    real: Instant,
}

impl Mark {
    /// The real time at which the stream has stopped, if this frame is the last.
    fn stalled(self) -> Instant {
        self.real.checked_add(STALL_AFTER).unwrap_or(self.real)
    }

    /// The real time at which `wait` has passed on either clock, if the capture
    /// clock runs on from `last`.
    fn ends(self, wait: Duration, last: Mark) -> Instant {
        let passed = last.captured.saturating_duration_since(self.captured);
        let after = |from: Instant, wait| from.checked_add(wait).unwrap_or(from);
        after(self.real, wait).min(after(last.real, wait.saturating_sub(passed)))
    }
}

/// A vehicle track in view, or one that left and waits for its final read.
struct GateTrack {
    /// See [`birth`]; `None` while unknown.
    born: Option<Instant>,
    age_frames: u32,
    /// The frame it became stable on; its first frame until then.
    start: Mark,
    stable: bool,
    /// The capture time of the threshold frame and when it was first reported.
    threshold: Option<Mark>,
    read: Option<PlateRead>,
    /// The rules have had a value other than `Pending`: it never waits again.
    decided: bool,
    left: Option<Mark>,
}

impl GateTrack {
    fn is_another(&self, o: &TrackedObject, born: Option<Instant>) -> bool {
        let moved = self.born.zip(born).map(|(a, b)| apart(a, b));
        o.age_frames < self.age_frames || moved.is_some_and(|d| d > SAME_BIRTH)
    }

    /// Take what the worker knows now, in place of what it knew before.
    fn update(&mut self, id: u64, states: &[TrackPlateState], now: Instant, last: Mark) {
        let state = states.iter().find(|s| {
            let same = |born| apart(born, s.born) <= SAME_TRACK;
            s.track_id == id && self.born.is_some_and(same)
        });
        // A read that says `Pending` would hold a rule for ever.
        self.read = state
            .and_then(|s| s.read.clone())
            .filter(|r| r.value != PlateListValue::Pending);
        // A threshold frame told after the wait ran out does not reopen it.
        if self.threshold.is_none() && now < self.hold_ends(last) {
            self.threshold = state.and_then(|s| s.threshold_at).map(|captured| Mark {
                captured,
                real: now,
            });
        }
    }

    fn hold_ends(&self, last: Mark) -> Instant {
        // A track that never gets stable, as when the stream stops, must not
        // wait for ever.
        let wait = if self.stable && self.threshold.is_none() {
            HOLD_WITHOUT_PLATE
        } else {
            HOLD_MAX
        };
        let end = self.start.ends(wait, last);
        self.threshold
            .map_or(end, |t| end.min(t.ends(HOLD_AFTER_THRESHOLD, last)))
    }

    /// When the rules must be told of this track outside a frame, if at all.
    fn report_at(&self, last: Mark) -> Option<Instant> {
        let hold = (!self.decided).then(|| self.hold_ends(last));
        let Some(left) = self.left else {
            return hold;
        };
        // Leaving never lengthens a hold.
        let grace = left.ends(END_GRACE, last);
        Some(hold.map_or(grace, |hold| hold.min(grace)))
    }
}

/// Decides when a vehicle stops waiting for its plate. One per camera, run by
/// the camera's frame loop. Every wait is measured on the capture stamps and in
/// real time, and ends when it has passed on either.
pub struct PlateListGate {
    live: bool,
    /// In id order, so that the finals of one call have an order.
    tracks: BTreeMap<u64, GateTrack>,
    /// The last frame.
    last: Option<Mark>,
}

impl PlateListGate {
    /// `live`: the camera reads plates. On any other, no plate is waited for.
    pub fn new(live: bool) -> Self {
        Self {
            live,
            tracks: BTreeMap::new(),
            last: None,
        }
    }

    /// Put the plate state of each vehicle on a frame's objects. `captured` is
    /// the frame's monotonic capture time and `now` the real one. Returns the
    /// tracks to pass to `RuleEvaluator::finish_tracks` after this frame.
    pub fn stamp(
        &mut self,
        states: &[TrackPlateState],
        tracked: &mut [TrackedObject],
        captured: Instant,
        now: Instant,
    ) -> Vec<TrackFinal> {
        let vehicle = |o: &TrackedObject| o.label.starts_with("vehicle");
        if !self.live {
            for o in tracked.iter_mut().filter(|o| vehicle(o)) {
                stamp_plate_list(o, PlateListValue::Unreadable, None, false);
            }
            return Vec::new();
        }
        let at = Mark {
            captured,
            real: now,
        };
        self.last = Some(at);
        // Each has left, unless it is found below.
        for t in self.tracks.values_mut() {
            t.left.get_or_insert(at);
        }
        for o in tracked.iter() {
            let born = birth(o, captured);
            let known = self.tracks.get(&o.track_id);
            if known.is_some_and(|t| t.is_another(o, born)) {
                // No final: it would settle the new vehicle, which has the same
                // id. The evaluator sees the new birth and settles the old one.
                self.tracks.remove(&o.track_id);
            }
            if vehicle(o) {
                self.tracks.entry(o.track_id).or_insert(GateTrack {
                    born,
                    age_frames: o.age_frames,
                    start: at,
                    stable: false,
                    threshold: None,
                    read: None,
                    decided: false,
                    left: None,
                });
            }
            let Some(t) = self.tracks.get_mut(&o.track_id) else {
                continue;
            };
            t.left = None;
            t.born = t.born.or(born);
            t.age_frames = o.age_frames;
            if !t.stable && o.age_frames >= STABLE_AGE_FRAMES {
                t.stable = true;
                t.start = at;
            }
        }
        self.update(states, now);
        for o in tracked.iter_mut().filter(|o| vehicle(o)) {
            let Some(t) = self.tracks.get_mut(&o.track_id) else {
                continue;
            };
            t.decided |= t.read.is_some() || now >= t.hold_ends(at);
            let (value, list_id, possible) = match &t.read {
                Some(r) => (r.value, r.list_id, r.possible),
                None if t.decided => (PlateListValue::Unreadable, None, false),
                None => (PlateListValue::Pending, None, false),
            };
            stamp_plate_list(o, value, list_id, possible);
        }
        self.report(now, true)
    }

    /// [`Self::stamp`] while no frame arrives: once the stream has stopped, it
    /// also ends the wait of a vehicle still in view, which no frame would.
    pub fn tick(&mut self, states: &[TrackPlateState], now: Instant) -> Vec<TrackFinal> {
        self.update(states, now);
        let stopped = self.last.is_some_and(|last| now >= last.stalled());
        self.report(now, stopped)
    }

    fn update(&mut self, states: &[TrackPlateState], now: Instant) {
        if let Some(last) = self.last {
            for (id, t) in &mut self.tracks {
                t.update(*id, states, now, last);
            }
        }
    }

    /// The tracks the rules must hear of now and no object tells them of: each
    /// that left and is due, and each in view that was last seen waiting and
    /// whose wait is over, if `in_view`.
    fn report(&mut self, now: Instant, in_view: bool) -> Vec<TrackFinal> {
        let Some(last) = self.last else {
            return Vec::new();
        };
        let mut finals = Vec::new();
        self.tracks.retain(|&track_id, t| {
            let left = t.left.is_some();
            if !left && !in_view {
                return true;
            }
            let over = t.report_at(last).is_some_and(|at| now >= at);
            if !over && !(left && t.read.as_ref().is_some_and(|r| r.is_final)) {
                return true;
            }
            t.decided = true;
            finals.push(TrackFinal {
                track_id,
                read: t.read.clone(),
                in_view: !left,
            });
            !left
        });
        finals
    }

    /// The real time at which [`Self::tick`] has something to report if no
    /// frame arrives before; it may have passed.
    pub fn next_deadline(&self) -> Option<Instant> {
        let last = self.last?;
        // The next frame ends the wait of a vehicle in view, if there is one.
        let stalled = last.stalled();
        let due = |t: &GateTrack| {
            let at = t.report_at(last)?;
            Some(if t.left.is_some() {
                at
            } else {
                at.max(stalled)
            })
        };
        self.tracks.values().filter_map(due).min()
    }

    /// The source ends: a word on every track. One that was in view does not
    /// wait again if the next source shows it, and has left if it does not.
    pub fn finish_all(&mut self, states: &[TrackPlateState]) -> Vec<TrackFinal> {
        let Some(last) = self.last else {
            return Vec::new();
        };
        self.update(states, last.real);
        let mut finals = Vec::new();
        self.tracks.retain(|&track_id, t| {
            let in_view = t.left.is_none();
            finals.push(TrackFinal {
                track_id,
                read: t.read.clone(),
                in_view,
            });
            t.decided = true;
            in_view
        });
        finals
    }

    /// The read a track still known has its value from, for the caller that
    /// writes a suppression row.
    pub fn read_for(&self, track_id: u64) -> Option<&PlateRead> {
        self.tracks.get(&track_id)?.read.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_types::BBox;

    fn read(value: PlateListValue) -> PlateRead {
        PlateRead {
            value,
            possible: true,
            list_id: Some(Uuid::from_u128(7)),
            sighting_id: Uuid::from_u128(8),
            is_final: true,
            token_hex: "c0ffee00".repeat(8),
            key_version: 3,
            enrolled_at_ms: 0,
        }
    }

    #[test]
    fn each_value_has_its_wire_text_and_parses_back() {
        for (value, text) in [
            (PlateListValue::Pending, "pending"),
            (PlateListValue::Allow, "allow"),
            (PlateListValue::Watch, "watch"),
            (PlateListValue::Unlisted, "unlisted"),
            (PlateListValue::Unreadable, "unreadable"),
        ] {
            assert_eq!(value.as_str(), text);
            assert_eq!(PlateListValue::parse(text), Some(value));
        }
        assert_eq!(PlateListValue::parse("Allow"), None);
    }

    #[test]
    fn a_read_prints_without_its_token() {
        let text = format!(
            "{:?}",
            TrackFinal {
                track_id: 1,
                read: Some(read(PlateListValue::Watch)),
                in_view: false,
            }
        );
        assert!(!text.contains("c0ffee"), "{text}");
        assert!(text.contains("Watch") && text.contains("key_version: 3"));
    }

    #[test]
    fn a_track_without_a_read_ends_unreadable() {
        let end = |read| TrackFinal {
            track_id: 1,
            read,
            in_view: false,
        };
        let none = end(None);
        assert_eq!(none.value(), PlateListValue::Unreadable);
        assert_eq!((none.possible(), none.list_id()), (false, None));
        let watch = end(Some(read(PlateListValue::Watch)));
        assert_eq!(watch.value(), PlateListValue::Watch);
        assert_eq!(
            (watch.possible(), watch.list_id()),
            (true, Some(Uuid::from_u128(7)))
        );
        // A track that is gone cannot wait for a read.
        let pending = end(Some(read(PlateListValue::Pending)));
        assert_eq!(pending.value(), PlateListValue::Unreadable);
    }

    #[test]
    fn a_stamp_replaces_every_attribute_of_the_one_before() {
        let bbox = BBox {
            x1: 0.0,
            y1: 0.0,
            x2: 1.0,
            y2: 1.0,
        };
        let mut o = TrackedObject {
            track_id: 1,
            label: "vehicle.car".into(),
            confidence: 0.9,
            bbox,
            detection_bbox: Some(bbox),
            age_frames: 1,
            age_ms: 1,
            attributes: Default::default(),
        };
        let id = Some(Uuid::from_u128(7));
        let mut stamped = |value, id, possible| {
            stamp_plate_list(&mut o, value, id, possible);
            serde_json::to_string(&o.attributes).unwrap()
        };
        let list = "00000000-0000-0000-0000-000000000007";
        assert_eq!(
            stamped(PlateListValue::Watch, id, true),
            format!(
                r#"{{"plate_list":"watch","plate_list_id":"{list}","plate_list_possible":true}}"#
            )
        );
        assert_eq!(
            stamped(PlateListValue::Allow, id, false),
            format!(r#"{{"plate_list":"allow","plate_list_id":"{list}"}}"#)
        );
        assert_eq!(
            stamped(PlateListValue::Unlisted, id, false),
            r#"{"plate_list":"unlisted"}"#
        );
    }
}
