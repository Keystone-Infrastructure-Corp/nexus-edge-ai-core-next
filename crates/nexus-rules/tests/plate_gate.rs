//! SPEC-255: how long a vehicle waits for its plate, and that no input on the
//! plate path keeps an alert back longer. Every plate and list is made up.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use nexus_config::{RuleConfig, RulesBackendKind, RulesConfig};
use nexus_rules::PlateListValue::{self, Allow, Pending, Unlisted, Unreadable, Watch};
use nexus_rules::{
    PlateListGate, PlateRead, RuleEvaluator, TrackFinal, TrackPlateState, PLATE_LIST_ID_KEY,
    PLATE_LIST_KEY, PLATE_LIST_LATE_KEY, PLATE_LIST_POSSIBLE_KEY, PLATE_LIST_SUPPRESSED_KEY,
};
use nexus_types::{AlertEvent, BBox, TrackedObject};
use uuid::Uuid;

const LIST: Uuid = Uuid::from_u128(0x11);
const TOKEN: &str = "c0ffee00c0ffee00c0ffee00c0ffee00";
const HOUR: i64 = 3_600_000;

/// Times are in ms from a base that an hour can be taken from.
struct Clock(Instant);

impl Clock {
    fn new() -> Self {
        Self(Instant::now() + Duration::from_secs(3_600))
    }

    fn at(&self, ms: i64) -> Instant {
        self.0 - Duration::from_secs(3_600) + Duration::from_millis((ms + HOUR) as u64)
    }

    fn ms(&self, at: Instant) -> i64 {
        at.saturating_duration_since(self.at(-HOUR)).as_millis() as i64 - HOUR
    }
}

/// A car born at `born` as the tracker gives it on a frame captured at `ms`,
/// at ten frames per second: it is stable 400 ms after its birth.
fn car(id: u64, born: i64, ms: i64) -> TrackedObject {
    let bbox = BBox {
        x1: 10.0,
        y1: 10.0,
        x2: 40.0,
        y2: 40.0,
    };
    TrackedObject {
        track_id: id,
        label: "vehicle.car".into(),
        confidence: 0.9,
        bbox,
        detection_bbox: Some(bbox),
        age_frames: ((ms - born) / 100 + 1) as u32,
        age_ms: (ms - born) as u64,
        attributes: Default::default(),
    }
}

fn read(value: PlateListValue, is_final: bool) -> PlateRead {
    PlateRead {
        value,
        possible: false,
        list_id: matches!(value, Allow | Watch).then_some(LIST),
        sighting_id: Uuid::from_u128(0x22),
        is_final,
        token_hex: TOKEN.into(),
        key_version: 1,
        enrolled_at_ms: 1,
    }
}

/// The `plate_list` of a stamped object.
fn value(o: &TrackedObject) -> Option<&str> {
    o.attributes.get(PLATE_LIST_KEY)?.as_str()
}

/// What the worker says of car 1, born at 0: its threshold time and its read.
type Worker = (Option<i64>, Option<PlateRead>);
const SILENT: Worker = (None, None);

/// Car 1 alone, on a clean clock.
struct Rig {
    clock: Clock,
    gate: PlateListGate,
}

impl Rig {
    fn new() -> Self {
        Self {
            clock: Clock::new(),
            gate: PlateListGate::new(true),
        }
    }

    fn states(&self, worker: Worker) -> [TrackPlateState; 1] {
        [TrackPlateState {
            track_id: 1,
            born: self.clock.at(0),
            threshold_at: worker.0.map(|ms| self.clock.at(ms)),
            read: worker.1,
        }]
    }

    /// The value car 1 gets on the frame at `ms`; no car may be reported.
    fn see(&mut self, ms: i64, worker: Worker) -> String {
        let mut tracked = [car(1, 0, ms)];
        let at = self.clock.at(ms);
        let states = self.states(worker);
        assert!(self.gate.stamp(&states, &mut tracked, at, at).is_empty());
        value(&tracked[0]).unwrap().to_string()
    }

    /// Frames every 100 ms in `from..to`; each change of the value.
    fn drive(&mut self, from: i64, to: i64, worker: impl Fn(i64) -> Worker) -> Vec<(i64, String)> {
        let mut changes: Vec<(i64, String)> = Vec::new();
        for ms in (from..to).step_by(100) {
            let value = self.see(ms, worker(ms));
            if changes.last().is_none_or(|(_, last)| *last != value) {
                changes.push((ms, value));
            }
        }
        changes
    }

    /// Frames without car 1 from `from` on; when it is reported, and as what.
    fn gone(&mut self, from: i64, worker: impl Fn(i64) -> Worker) -> Vec<(i64, PlateListValue)> {
        let mut out = Vec::new();
        for ms in (from..from + 20_000).step_by(100) {
            let at = self.clock.at(ms);
            let states = self.states(worker(ms));
            let finals = self.gate.stamp(&states, &mut [], at, at);
            out.extend(finals.iter().map(|f| (ms, f.value())));
        }
        assert_eq!(self.gate.next_deadline(), None);
        assert!(self.gate.read_for(1).is_none());
        out
    }

    fn tick(&mut self, ms: i64, worker: Worker) -> Vec<(u64, PlateListValue)> {
        let states = self.states(worker);
        let finals = self.gate.tick(&states, self.clock.at(ms));
        finals.iter().map(|f| (f.track_id, f.value())).collect()
    }

    fn next(&self) -> Option<i64> {
        Some(self.clock.ms(self.gate.next_deadline()?))
    }
}

fn changes(of: &[(i64, &str)]) -> Vec<(i64, String)> {
    of.iter().map(|(ms, v)| (*ms, v.to_string())).collect()
}

// --- the value on a frame ----------------------------------------------------

#[test]
fn a_camera_that_is_not_live_never_waits() {
    let clock = Clock::new();
    let mut gate = PlateListGate::new(false);
    let mut person = car(2, 0, 0);
    person.label = "person".into();
    let mut tracked = [car(1, 0, 0), person];
    let allow = [TrackPlateState {
        track_id: 1,
        born: clock.at(0),
        threshold_at: None,
        read: Some(read(Allow, true)),
    }];
    let at = clock.at(0);
    assert!(gate.stamp(&allow, &mut tracked, at, at).is_empty());
    assert_eq!(value(&tracked[0]), Some("unreadable"));
    assert!(tracked[1].attributes.is_empty());
    assert_eq!(gate.next_deadline(), None);
    assert!(gate.read_for(1).is_none());
    let at = clock.at(60_000);
    assert!(gate.stamp(&[], &mut [], at, at).is_empty());
    assert!(gate.tick(&[], at).is_empty());
    assert!(gate.finish_all(&[]).is_empty());
}

#[test]
fn without_a_word_from_the_worker_a_vehicle_waits_ten_seconds_once_stable() {
    let got = Rig::new().drive(0, 70_000, |_| SILENT);
    assert_eq!(got, changes(&[(0, "pending"), (10_400, "unreadable")]));
}

#[test]
fn a_plate_wide_enough_to_read_leaves_two_seconds() {
    for (threshold, told, ends) in [
        (1_000, 1_000, 3_000),
        // The worker is slow: the frame's own time counts.
        (1_000, 1_700, 3_000),
        (1_000, 5_000, 5_000),
        // 9.9 s after the track became stable, and then too late.
        (10_300, 10_300, 12_300),
        (10_900, 10_900, 10_400),
        (10_300, 10_400, 10_400),
        // Ahead of its time: counted from the report.
        (HOUR, 1_000, 3_000),
    ] {
        let got = Rig::new().drive(0, 20_000, |ms| ((ms >= told).then_some(threshold), None));
        let want = changes(&[(0, "pending"), (ends, "unreadable")]);
        assert_eq!(got, want, "{threshold} told at {told}");
    }
}

#[test]
fn a_vehicle_always_has_the_value_of_its_newest_read() {
    let mut rig = Rig::new();
    let got = rig.drive(0, 9_000, |ms| {
        let value = match ms {
            0..1_000 => return SILENT,
            1_000..2_000 => Allow,
            2_000..3_000 => Unlisted,
            3_000..4_000 => Watch,
            4_000..5_000 => Allow,
            // The read is gone: no second wait.
            _ => return SILENT,
        };
        (Some(900), Some(read(value, false)))
    });
    let want = changes(&[
        (0, "pending"),
        (1_000, "allow"),
        (2_000, "unlisted"),
        (3_000, "watch"),
        (4_000, "allow"),
        (5_000, "unreadable"),
    ]);
    assert_eq!(got, want);
    // And a read after the wait still counts.
    assert_eq!(rig.see(20_000, SILENT), "unreadable");
    assert_eq!(rig.see(20_100, (None, Some(read(Watch, false)))), "watch");
}

#[test]
fn a_listed_read_stamps_its_list_and_a_folded_one_that_it_is_possible() {
    let mut rig = Rig::new();
    let mut tracked = [car(1, 0, 0)];
    let folded = PlateRead {
        possible: true,
        ..read(Watch, false)
    };
    let at = rig.clock.at(0);
    let states = rig.states((None, Some(folded)));
    rig.gate.stamp(&states, &mut tracked, at, at);
    let o = &tracked[0].attributes;
    assert_eq!(o[PLATE_LIST_ID_KEY], LIST.to_string());
    assert_eq!(o[PLATE_LIST_POSSIBLE_KEY], true);
    assert!(!serde_json::to_string(o).unwrap().contains(TOKEN));
    assert_eq!(rig.gate.read_for(1).unwrap().token_hex, TOKEN);
    assert!(rig.gate.read_for(2).is_none());
}

/// Such a read would hold a rule for ever.
#[test]
fn a_read_that_says_pending_is_no_read() {
    let got = Rig::new().drive(0, 20_000, |_| (None, Some(read(Pending, true))));
    assert_eq!(got, changes(&[(0, "pending"), (10_400, "unreadable")]));
}

#[test]
fn only_a_vehicle_is_stamped_and_a_vehicle_that_looks_like_something_else_stays() {
    let mut rig = Rig::new();
    assert_eq!(rig.see(0, SILENT), "pending");
    let mut as_person = |ms| {
        let mut tracked = [car(1, 0, ms)];
        tracked[0].label = "person".into();
        let at = rig.clock.at(ms);
        let states = rig.states(SILENT);
        let finals = rig.gate.stamp(&states, &mut tracked, at, at);
        assert!(tracked[0].attributes.is_empty());
        finals.iter().map(TrackFinal::value).collect::<Vec<_>>()
    };
    for ms in (100..10_400).step_by(100) {
        assert_eq!(as_person(ms), []);
    }
    // The rules still hold it and no object tells them its wait is over.
    assert_eq!(as_person(10_400), [Unreadable]);
    assert_eq!(as_person(10_500), []);
    assert_eq!(rig.see(10_600, SILENT), "unreadable");
}

/// A track can stop getting older, as when the stream stops.
#[test]
fn a_track_that_never_gets_stable_waits_twelve_seconds_from_its_first_frame() {
    let mut rig = Rig::new();
    assert_eq!(rig.see(200, SILENT), "pending");
    assert_eq!(rig.next(), Some(12_200));
    assert_eq!(rig.tick(12_199, SILENT), []);
    assert_eq!(rig.tick(12_200, SILENT), [(1, Unreadable)]);
}

// --- whose state it is -------------------------------------------------------

#[test]
fn a_state_counts_only_for_the_track_that_began_when_it_says() {
    for (off, want) in [(0, "allow"), (100, "allow"), (101, "pending")] {
        for sign in [-1, 1] {
            let mut rig = Rig::new();
            let mut tracked = [car(1, 0, 1_000)];
            let mut states = rig.states((None, Some(read(Allow, true))));
            states[0].born = rig.clock.at(sign * off);
            let at = rig.clock.at(1_000);
            rig.gate.stamp(&states, &mut tracked, at, at);
            assert_eq!(value(&tracked[0]), Some(want), "{off}");
        }
    }
    // Nor does its threshold frame; the right one is found behind it.
    let mut rig = Rig::new();
    for (ms, want) in [(1_000, "pending"), (3_500, "pending"), (3_600, "allow")] {
        let other = TrackPlateState {
            born: rig.clock.at(-5_000),
            ..rig.states((Some(1_000), Some(read(Watch, true))))[0].clone()
        };
        let mut states = vec![other];
        if ms == 3_600 {
            states.extend(rig.states((None, Some(read(Allow, true)))));
        }
        let mut tracked = [car(1, 0, ms)];
        let at = rig.clock.at(ms);
        rig.gate.stamp(&states, &mut tracked, at, at);
        assert_eq!(value(&tracked[0]), Some(want), "{ms}");
    }
}

#[test]
fn a_reused_id_is_another_vehicle_that_waits_for_its_own_plate() {
    let allow = || (None, Some(read(Allow, true)));
    let mut rig = Rig::new();
    assert_eq!(rig.see(5_000, allow()), "allow");
    // A restarted tracker: the id is young again. The old car's state is not
    // this one's, and its final would settle this one in the evaluator.
    let mut again = |ms: i64, born: i64, age_frames| {
        let mut tracked = [TrackedObject {
            age_frames,
            ..car(1, born, ms)
        }];
        let at = rig.clock.at(ms);
        let states = rig.states(allow());
        assert!(rig.gate.stamp(&states, &mut tracked, at, at).is_empty());
        value(&tracked[0]).unwrap().to_string()
    };
    assert_eq!(again(5_100, 5_100, 1), "pending");
    assert_eq!(again(5_500, 5_100, 5), "pending");
    assert_eq!(again(15_499, 5_100, 104), "pending");
    assert_eq!(again(15_500, 5_100, 105), "unreadable");
    // The birth alone tells: 250 ms is the same car, 251 ms is not.
    assert_eq!(again(15_600, 5_350, 200), "unreadable");
    assert_eq!(again(15_700, 5_351, 201), "pending");
    // And so does the age alone.
    assert_eq!(again(26_000, 5_351, 300), "unreadable");
    assert_eq!(again(26_100, 5_351, 2), "pending");
}

// --- clocks ------------------------------------------------------------------

/// Car 1 on frames every 100 ms of real time, captured at `capture`; when its
/// wait ends, in real time.
fn wait_on(capture: impl Fn(i64) -> i64, threshold: Option<(i64, i64)>) -> i64 {
    let clock = Clock::new();
    let mut gate = PlateListGate::new(true);
    for now in (0..20_000).step_by(100) {
        let captured = capture(now);
        let mut tracked = [TrackedObject {
            age_frames: (now / 100 + 1) as u32,
            // The tracker saturates.
            ..car(1, 0, captured.max(0))
        }];
        let states = [TrackPlateState {
            track_id: 1,
            born: clock.at(0),
            threshold_at: threshold
                .filter(|(_, told)| now >= *told)
                .map(|(at, _)| clock.at(at)),
            read: None,
        }];
        gate.stamp(&states, &mut tracked, clock.at(captured), clock.at(now));
        if value(&tracked[0]) != Some("pending") {
            return now;
        }
    }
    panic!("still pending");
}

#[test]
fn a_capture_clock_that_stands_still_or_goes_back_does_not_lengthen_the_wait() {
    let frozen = |now: i64| now.min(3_000);
    assert_eq!(wait_on(frozen, None), 10_400);
    assert_eq!(wait_on(frozen, Some((2_500, 3_500))), 5_500);
    let back = |now: i64| if now < 3_000 { now } else { now - HOUR };
    assert_eq!(wait_on(back, None), 10_400);
    assert_eq!(wait_on(back, Some((2_500, 3_500))), 5_500);
    let and_forth = |now: i64| now - if now / 1_000 % 2 == 0 { 0 } else { HOUR };
    assert_eq!(wait_on(and_forth, None), 10_400);
}

#[test]
fn a_capture_clock_that_jumps_ahead_ends_the_wait() {
    let ahead = |now: i64| if now < 3_000 { now } else { now + HOUR };
    assert_eq!(wait_on(ahead, None), 3_000);
    // Frames that come through late were captured in time.
    assert_eq!(wait_on(|now| now * 2, None), 5_400);
}

// --- a track that left -------------------------------------------------------

#[test]
fn a_track_that_left_waits_for_its_final_read_and_never_past_its_hold() {
    for (threshold, leaves, want) in [
        (None, 5_000, 7_000),
        (Some(1_000), 2_000, 3_000),
        (None, 9_500, 10_400),
        (Some(10_300), 11_500, 12_300),
        // Its hold ran out between two frames.
        (Some(1_000), 3_000, 3_000),
    ] {
        let mut rig = Rig::new();
        let worker = |ms| (threshold.filter(|t| ms >= *t), None);
        rig.drive(0, leaves, worker);
        let got = rig.gone(leaves, worker);
        assert_eq!(got, [(want, Unreadable)], "{threshold:?} {leaves}");
    }
}

#[test]
fn a_final_read_ends_the_wait_of_a_track_that_left() {
    for (at, is_final, want) in [
        (5_500, true, 5_500),
        (5_500, false, 7_000),
        // It was final before the track left.
        (4_000, true, 5_000),
    ] {
        let mut rig = Rig::new();
        let worker = |ms| (None, (ms >= at).then(|| read(Allow, is_final)));
        rig.drive(0, 5_000, worker);
        assert_eq!(rig.gone(5_000, worker), [(want, Allow)], "{at} {is_final}");
    }
    // The last read wins, whatever the track left with.
    let mut rig = Rig::new();
    rig.drive(0, 5_000, |_| (None, Some(read(Allow, false))));
    let got = rig.gone(5_000, |ms| {
        let changed = ms >= 6_000;
        let value = if changed { Unlisted } else { Allow };
        (None, Some(read(value, changed)))
    });
    assert_eq!(got, [(6_000, Unlisted)]);
}

#[test]
fn a_track_that_left_decided_is_reported_as_well() {
    let mut rig = Rig::new();
    rig.drive(0, 11_000, |_| SILENT);
    assert_eq!(rig.gone(11_000, |_| SILENT), [(13_000, Unreadable)]);
}

#[test]
fn a_track_that_comes_back_within_the_wait_never_left() {
    let mut rig = Rig::new();
    rig.drive(0, 5_000, |_| SILENT);
    for ms in (5_000..6_900).step_by(100) {
        let at = rig.clock.at(ms);
        assert!(rig.gate.stamp(&[], &mut [], at, at).is_empty());
    }
    let got = rig.drive(6_900, 15_000, |_| SILENT);
    assert_eq!(got, changes(&[(6_900, "pending"), (10_400, "unreadable")]));
    // The grace of the second leave is its own.
    assert_eq!(rig.gone(15_000, |_| SILENT), [(17_000, Unreadable)]);
}

// --- without frames ----------------------------------------------------------

#[test]
fn a_stream_that_stops_ends_the_hold_of_a_waiting_vehicle_once() {
    let mut rig = Rig::new();
    assert_eq!(rig.next(), None);
    assert_eq!(rig.tick(0, SILENT), []);
    rig.drive(0, 3_100, |_| SILENT);
    assert_eq!(rig.next(), Some(10_400));
    assert_eq!(rig.tick(10_399, SILENT), []);
    assert_eq!(rig.tick(10_400, SILENT), [(1, Unreadable)]);
    assert_eq!(rig.next(), None);
    assert_eq!(rig.tick(60_000, SILENT), []);
    // It stays known: no second wait, a read counts, and it leaves once.
    assert_eq!(rig.see(60_100, SILENT), "unreadable");
    assert_eq!(rig.see(60_200, (None, Some(read(Watch, false)))), "watch");
    assert_eq!(rig.gone(60_300, |_| SILENT), [(62_300, Unreadable)]);
}

#[test]
fn a_threshold_frame_reported_while_no_frame_arrives_shortens_the_hold() {
    let mut rig = Rig::new();
    rig.drive(0, 3_100, |_| SILENT);
    // Captured at 2.9 s, and told a second after the last frame.
    assert_eq!(rig.tick(4_000, (Some(2_900), None)), []);
    assert_eq!(rig.next(), Some(4_900));
    assert_eq!(rig.tick(4_900, SILENT), [(1, Unreadable)]);
}

#[test]
fn a_read_that_arrives_while_no_frame_does_is_the_last_word() {
    let mut rig = Rig::new();
    rig.drive(0, 3_100, |_| SILENT);
    let allow = || (None, Some(read(Allow, false)));
    assert_eq!(rig.tick(5_000, allow()), []);
    assert_eq!(rig.tick(10_400, allow()), [(1, Allow)]);
    assert_eq!(rig.next(), None);
}

#[test]
fn a_short_gap_between_frames_is_not_a_stopped_stream() {
    let mut rig = Rig::new();
    rig.drive(0, 10_400, |_| SILENT);
    // Due 100 ms after the last frame: the next frame is waited for.
    assert_eq!(rig.next(), Some(11_300));
    let mut rig = Rig::new();
    rig.drive(0, 2_000, |_| (None, Some(read(Allow, false))));
    assert_eq!(rig.next(), None);
}

#[test]
fn a_tick_reports_a_track_that_left() {
    let mut rig = Rig::new();
    rig.drive(0, 5_000, |_| SILENT);
    let at = rig.clock.at(5_000);
    assert!(rig.gate.stamp(&[], &mut [], at, at).is_empty());
    assert_eq!(rig.next(), Some(7_000));
    assert_eq!(rig.tick(6_999, SILENT), []);
    assert_eq!(rig.tick(7_000, SILENT), [(1, Unreadable)]);
    assert_eq!(rig.next(), None);
    assert_eq!(rig.tick(7_000, SILENT), []);
}

/// The next frame tells the rules of the one in view; told twice, they would
/// alert twice.
#[test]
fn a_tick_for_a_track_that_left_says_nothing_of_one_in_view_while_frames_come() {
    let mut rig = Rig::new();
    let mut frame = |ms: i64, ids: &[u64]| {
        let mut tracked: Vec<_> = ids.iter().map(|id| car(*id, 0, ms)).collect();
        let at = rig.clock.at(ms);
        let finals = rig.gate.stamp(&[], &mut tracked, at, at);
        assert!(finals.is_empty(), "{ms}");
        value(&tracked[0]).unwrap().to_string()
    };
    for ms in (0..10_400).step_by(100) {
        let ids: &[u64] = if ms < 8_400 { &[1, 2] } else { &[1] };
        assert_eq!(frame(ms, ids), "pending");
    }
    // Both are due at 10.4 s, and the last frame came at 10.3 s.
    assert_eq!(rig.tick(10_450, SILENT), [(2, Unreadable)]);
    assert_eq!(rig.next(), Some(11_300));
    assert_eq!(rig.tick(11_299, SILENT), []);
    assert_eq!(rig.tick(11_300, SILENT), [(1, Unreadable)]);
}

#[test]
fn a_camera_that_stops_reports_every_track_with_its_newest_read() {
    let mut rig = Rig::new();
    let (at, later) = (rig.clock.at(0), rig.clock.at(100));
    let mut tracked = [car(1, 0, 0), car(2, 0, 0), car(3, 0, 0)];
    rig.gate.stamp(&[], &mut tracked, at, at);
    rig.gate.stamp(&[], &mut tracked[..2], later, later);
    let states = rig.states((None, Some(read(Allow, false))));
    let finals = rig.gate.finish_all(&states);
    let got: Vec<_> = finals.iter().map(|f| (f.track_id, f.value())).collect();
    assert_eq!(got, [(1, Allow), (2, Unreadable), (3, Unreadable)]);
    // Those in view may come back, however long that takes.
    assert_eq!(rig.next(), None);
    assert_eq!(rig.tick(60_000, SILENT), []);
    assert!(rig.gate.read_for(3).is_none());
    // If they do not, they have left.
    let at = rig.clock.at(61_000);
    assert!(rig.gate.stamp(&[], &mut [], at, at).is_empty());
    assert_eq!(rig.tick(63_000, SILENT), [(1, Unreadable), (2, Unreadable)]);
    assert!(rig.gate.read_for(1).is_none());
}

// --- any input ---------------------------------------------------------------

/// A small fixed generator, as in `unmarked_rules.rs`.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: i64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n as u64) as i64
    }

    fn one_in(&mut self, n: i64) -> bool {
        self.below(n) == 0
    }
}

/// One car of the random scene. Real times are in ms, capture stamps not.
struct Random {
    born: Instant,
    frames: u32,
    stays: i64,
    /// Real time at which it became stable, was last pending, and left.
    stable: Option<i64>,
    pending: bool,
    decided: bool,
    left: Option<i64>,
    left_waiting: bool,
    ticked: bool,
    threshold: Option<(i64, Instant)>,
    read: Option<(i64, PlateRead)>,
}

/// Checks what one call reported, and that no car that left is overdue.
fn check(cars: &mut HashMap<u64, Random>, finals: &[TrackFinal], now: i64, tick: bool) -> i64 {
    for f in finals {
        let c = cars.get_mut(&f.track_id).expect("reported twice");
        if c.left.is_some() {
            cars.remove(&f.track_id);
        } else {
            assert!(tick && c.pending && !c.ticked, "{} at {now}", f.track_id);
            c.ticked = true;
            c.pending = false;
            c.decided = true;
        }
    }
    for (id, c) in cars.iter() {
        let hold = c.stable.filter(|_| c.left_waiting).map(|s| s + 12_000);
        if let Some(left) = c.left {
            let due = hold.unwrap_or(i64::MAX).min(left + 2_000);
            assert!(now < due, "{id} left at {left}, due {due}, now {now}");
        }
    }
    finals.len() as i64
}

/// P-04: no order of frames, reports, leavings and capture times holds longer.
#[test]
fn no_input_holds_a_vehicle_longer_than_twelve_seconds() {
    let (mut held, mut longest, mut ends, mut ticks) = (0, 0, 0, 0);
    for seed in 0..300 {
        let mut rng = Lcg(seed);
        let clock = Clock::new();
        let mut gate = PlateListGate::new(true);
        let mut cars: HashMap<u64, Random> = HashMap::new();
        let (mut now, mut capture, mut next_id) = (0i64, 0i64, 1u64);
        let mut frozen = false;
        let slow = [150, 400, 3_000][rng.below(3) as usize];
        for _ in 0..400 {
            let gap = 1 + rng.below(slow) + if rng.one_in(40) { rng.below(20_000) } else { 0 };
            let next = now + gap;
            let states = |cars: &HashMap<u64, Random>, now: i64| -> Vec<TrackPlateState> {
                cars.iter()
                    .map(|(id, c)| TrackPlateState {
                        track_id: *id,
                        born: c.born,
                        threshold_at: c.threshold.filter(|t| now >= t.0).map(|t| t.1),
                        read: c.read.clone().filter(|r| now >= r.0).map(|r| r.1),
                    })
                    .collect()
            };
            // The caller sleeps until the deadline while no frame comes.
            let mut calls = 0;
            while let Some(at) = gate.next_deadline().map(|at| clock.ms(at).max(now)) {
                if at >= next {
                    break;
                }
                calls += 1;
                assert!(calls < 50, "the caller spins");
                now = at;
                let states = states(&cars, now);
                let finals = gate.tick(&states, clock.at(now));
                ticks += check(&mut cars, &finals, now, true);
                let later = gate.next_deadline();
                assert!(later.is_none_or(|d| d > clock.at(now)), "no progress");
            }
            now = next;
            match rng.below(60) {
                0 => capture += HOUR,
                1 => capture -= HOUR,
                2 => frozen = true,
                3..8 => frozen = false,
                _ => {}
            }
            // The test's own clock reaches back an hour only.
            capture = (capture + if frozen { 0 } else { gap }).clamp(-HOUR, 5 * HOUR);
            let captured = clock.at(capture);
            for c in cars.values_mut().filter(|c| c.left.is_none()) {
                c.frames += 1;
                if c.stays < now {
                    c.left = Some(now);
                    c.left_waiting = c.pending;
                }
            }
            if cars.len() < 6 && rng.one_in(8) {
                let stays = now + rng.below(25_000);
                let threshold = (now + rng.below(16_000), captured);
                let value = [Allow, Watch, Unlisted][rng.below(3) as usize];
                let told = now + rng.below(20_000);
                cars.insert(
                    next_id,
                    Random {
                        born: captured,
                        frames: 1,
                        stays,
                        stable: None,
                        pending: false,
                        decided: false,
                        left: None,
                        left_waiting: false,
                        ticked: false,
                        threshold: rng.one_in(2).then_some(threshold),
                        read: rng.one_in(3).then(|| (told, read(value, rng.one_in(2)))),
                    },
                );
                next_id += 1;
            }
            for c in cars.values_mut() {
                // The worker saw the plate on this very frame.
                if let Some((told, at)) = &mut c.threshold {
                    if now + 300 < *told {
                        *at = captured;
                    }
                }
            }
            let mut tracked: Vec<TrackedObject> = cars
                .iter()
                .filter(|(_, c)| c.left.is_none())
                .map(|(id, c)| TrackedObject {
                    age_frames: c.frames,
                    age_ms: captured.saturating_duration_since(c.born).as_millis() as u64,
                    ..car(*id, 0, 0)
                })
                .collect();
            let states = states(&cars, now);
            let finals = gate.stamp(&states, &mut tracked, captured, clock.at(now));
            for o in &tracked {
                let c = cars.get_mut(&o.track_id).unwrap();
                if c.frames >= 5 {
                    c.stable.get_or_insert(now);
                }
                c.pending = value(o) == Some("pending");
                if c.pending {
                    assert!(!c.decided, "{} waits again", o.track_id);
                    let waited = now - c.stable.unwrap_or(now);
                    assert!(waited < 12_000, "seed {seed}: waited {waited}");
                    held += 1;
                    longest = longest.max(waited);
                } else {
                    c.decided = true;
                }
            }
            ends += check(&mut cars, &finals, now, false);
        }
        let states: Vec<TrackPlateState> = Vec::new();
        let last = gate.finish_all(&states);
        assert_eq!(last.len(), cars.len(), "each car once");
    }
    // The scene reaches every part of it.
    assert!(held > 10_000 && longest > 9_500 && ends > 1_000 && ticks > 500);
}

// --- with the rules ----------------------------------------------------------

/// What one scene of a `!= 'allow'` rule over car 1 gave: when, what, and the
/// plate state the event names.
type Said = Vec<(i64, &'static str, String)>;

struct Scene {
    rig: Rig,
    ev: RuleEvaluator,
    said: Said,
}

impl Scene {
    fn new() -> Self {
        let cfg = RulesConfig {
            backend: RulesBackendKind::Cel,
            ..Default::default()
        };
        let rule = RuleConfig {
            id: "r".into(),
            name: "r".into(),
            predicate: nexus_config::RulePredicate {
                when: "object.label.startsWith('vehicle') \
                       && object.attributes['plate_list'] != 'allow'"
                    .into(),
                severity: "high".into(),
            },
            gates: nexus_config::RuleGates {
                camera_filter: None,
                zones: None,
            },
            debounce: nexus_config::RuleDebounce {
                min_track_age_ms: 0,
                consecutive_frames: 1,
                cooldown_ms: 60_000,
                ..Default::default()
            },
            enabled: true,
            sinks: Vec::new(),
            verify: false,
            talk_down: None,
        };
        Self {
            rig: Rig::new(),
            ev: RuleEvaluator::new(&cfg, &[rule]).unwrap(),
            said: Vec::new(),
        }
    }

    fn say(&mut self, ms: i64, events: Vec<AlertEvent>) {
        for e in events {
            assert!(!serde_json::to_string(&e).unwrap().contains(TOKEN));
            let kind = if e.context.contains_key(PLATE_LIST_SUPPRESSED_KEY) {
                "suppressed"
            } else if e.context.contains_key(PLATE_LIST_LATE_KEY) {
                "late"
            } else {
                "alert"
            };
            let value = e.context[PLATE_LIST_KEY].as_str().unwrap().to_string();
            self.said.push((ms, kind, value));
        }
    }

    fn finish(&mut self, ms: i64, finals: &[TrackFinal]) {
        let at = self.rig.clock.at(ms);
        let wall = chrono::Utc::now();
        let events = self
            .ev
            .finish_tracks(1, finals, ms as u64, wall, at, &"t".into(), 100, 100);
        self.say(ms, events);
    }

    /// Frames every 100 ms in `from..to`, with car 1 until `leaves`.
    fn drive(&mut self, from: i64, to: i64, leaves: i64, worker: impl Fn(i64) -> Worker) {
        for ms in (from..to).step_by(100) {
            let mut tracked = Vec::new();
            if ms < leaves {
                tracked.push(car(1, 0, ms));
            }
            let at = self.rig.clock.at(ms);
            let states = self.rig.states(worker(ms));
            let finals = self.rig.gate.stamp(&states, &mut tracked, at, at);
            let (wall, trace) = (chrono::Utc::now(), "t".to_string());
            let events = self
                .ev
                .evaluate(1, ms as u64, wall, at, &trace, 100, 100, &[], &tracked);
            self.say(ms, events);
            self.finish(ms, &finals);
        }
    }

    /// No frame comes any more; the caller sleeps from deadline to deadline.
    fn stopped(&mut self, worker: impl Fn(i64) -> Worker) {
        for _ in 0..5 {
            let Some(ms) = self.rig.next() else {
                return;
            };
            let states = self.rig.states(worker(ms));
            let finals = self.rig.gate.tick(&states, self.rig.clock.at(ms));
            self.finish(ms, &finals);
        }
        panic!("the caller spins");
    }
}

fn said(events: &[(i64, &'static str, &str)]) -> Said {
    let own = |&(ms, kind, value): &(i64, &'static str, &str)| (ms, kind, value.to_string());
    events.iter().map(own).collect()
}

const NEVER: i64 = i64::MAX;

/// The worker's answers by time: nothing before the first.
fn script(steps: Vec<(i64, Option<PlateRead>)>) -> impl Fn(i64) -> Worker {
    move |ms| {
        let step = steps.iter().rev().find(|(at, _)| ms >= *at);
        (None, step.and_then(|(_, r)| r.clone()))
    }
}

#[test]
fn a_drive_through_misses_its_alert_only_when_the_last_word_is_allow() {
    let is = |value, is_final| Some(read(value, is_final));
    // (name, when it leaves, the worker's answers, the events)
    type Case = (&'static str, i64, Vec<(i64, Option<PlateRead>)>, Said);
    let cases: Vec<Case> = vec![
        (
            "no worker, it stays",
            NEVER,
            vec![],
            said(&[(10_400, "alert", "unreadable")]),
        ),
        (
            "no worker, it leaves",
            5_000,
            vec![],
            said(&[(7_000, "alert", "unreadable")]),
        ),
        (
            "allowed in time",
            8_000,
            vec![(2_000, is(Allow, false)), (8_200, is(Allow, true))],
            said(&[(2_000, "suppressed", "allow")]),
        ),
        (
            "allowed after the hold",
            14_000,
            vec![(11_000, is(Allow, false)), (14_200, is(Allow, true))],
            said(&[
                (10_400, "alert", "unreadable"),
                (11_000, "suppressed", "allow"),
            ]),
        ),
        (
            "allowed after it left",
            5_000,
            vec![(6_000, is(Allow, true))],
            said(&[(6_000, "suppressed", "allow")]),
        ),
        (
            "unlisted after it left",
            5_000,
            vec![(6_000, is(Unlisted, true))],
            said(&[(6_000, "alert", "unlisted")]),
        ),
        (
            "allowed, then another final read",
            5_000,
            vec![(2_000, is(Allow, false)), (5_500, is(Unlisted, true))],
            said(&[(2_000, "suppressed", "allow"), (5_500, "late", "unlisted")]),
        ),
        (
            "the entry expires in view",
            NEVER,
            vec![(2_000, is(Allow, false)), (9_000, is(Unlisted, false))],
            said(&[(2_000, "suppressed", "allow"), (9_000, "late", "unlisted")]),
        ),
        (
            "the worker dies after an allow, its last state stays",
            8_000,
            vec![(2_000, is(Allow, false))],
            said(&[(2_000, "suppressed", "allow")]),
        ),
        (
            "the worker's state is gone after an allow",
            8_000,
            vec![(2_000, is(Allow, false)), (6_000, None)],
            said(&[
                (2_000, "suppressed", "allow"),
                (6_000, "late", "unreadable"),
            ]),
        ),
    ];
    for (name, leaves, steps, want) in cases {
        let last = steps.iter().rev().find(|(at, _)| *at < 20_000);
        let allowed = last.is_some_and(|(_, r)| r.as_ref().is_some_and(|r| r.value == Allow));
        let mut scene = Scene::new();
        scene.drive(0, 20_000, leaves, script(steps));
        assert_eq!(scene.said, want, "{name}");
        let alerted = scene.said.iter().any(|(_, kind, _)| *kind != "suppressed");
        assert!(alerted || allowed, "{name}");
    }
}

#[test]
fn a_worker_that_dies_after_the_threshold_frame_costs_two_seconds() {
    let mut scene = Scene::new();
    scene.drive(0, 15_000, NEVER, |ms| {
        ((ms >= 1_000).then_some(1_000), None)
    });
    assert_eq!(scene.said, said(&[(3_000, "alert", "unreadable")]));
}

#[test]
fn a_stream_that_stops_while_a_vehicle_waits_still_alerts() {
    let mut scene = Scene::new();
    scene.drive(0, 3_100, NEVER, |_| SILENT);
    assert_eq!(scene.said, []);
    scene.stopped(|_| SILENT);
    assert_eq!(scene.said, said(&[(10_400, "alert", "unreadable")]));

    let mut scene = Scene::new();
    scene.drive(0, 3_100, NEVER, |_| SILENT);
    scene.stopped(|_| (None, Some(read(Allow, false))));
    assert_eq!(scene.said, said(&[(10_400, "suppressed", "allow")]));
}

#[test]
fn a_camera_that_stops_while_a_vehicle_waits_still_alerts() {
    let mut scene = Scene::new();
    scene.drive(0, 3_100, NEVER, |_| SILENT);
    let finals = scene.rig.gate.finish_all(&[]);
    scene.finish(3_100, &finals);
    assert_eq!(scene.said, said(&[(3_100, "alert", "unreadable")]));
}

/// The source is rebuilt and shows the same vehicle again.
#[test]
fn a_source_that_is_rebuilt_neither_repeats_a_record_nor_waits_again() {
    for (before, after, events) in [
        (Some(read(Allow, false)), Some(read(Allow, false)), vec![]),
        (
            Some(read(Allow, false)),
            Some(read(Unlisted, false)),
            vec![(15_000, "late", "unlisted")],
        ),
        (None, None, vec![]),
    ] {
        let mut scene = Scene::new();
        scene.drive(0, 3_100, NEVER, |_| (None, before.clone()));
        let states = scene.rig.states((None, before.clone()));
        let finals = scene.rig.gate.finish_all(&states);
        scene.finish(3_100, &finals);
        let first = scene.said.len();
        assert_eq!(first, 1, "{:?}", scene.said);
        scene.stopped(|_| SILENT);
        scene.drive(15_000, 20_000, NEVER, |_| (None, after.clone()));
        assert_eq!(scene.said[first..], said(&events));
    }
}

/// The evaluator settles the first car itself when the second appears.
#[test]
fn a_reused_id_alerts_for_both_vehicles() {
    let mut scene = Scene::new();
    scene.drive(0, 3_100, NEVER, |_| SILENT);
    let mut tracked = [car(1, 3_100, 3_100)];
    let at = scene.rig.clock.at(3_100);
    let finals = scene.rig.gate.stamp(&[], &mut tracked, at, at);
    assert!(finals.is_empty());
    let (wall, trace) = (chrono::Utc::now(), "t".to_string());
    let events = scene
        .ev
        .evaluate(1, 3_100, wall, at, &trace, 100, 100, &[], &tracked);
    scene.say(3_100, events);
    assert_eq!(scene.said, said(&[(3_100, "alert", "unreadable")]));
    // The second still waits, until the camera stops.
    let at = scene.rig.clock.at(70_000);
    let finals = scene.rig.gate.finish_all(&[]);
    let events = scene
        .ev
        .finish_tracks(1, &finals, 9, wall, at, &trace, 100, 100);
    scene.say(70_000, events);
    assert_eq!(scene.said.len(), 2);
}
