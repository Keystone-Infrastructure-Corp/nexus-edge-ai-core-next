//! SPEC-255: a rule that reads `plate_list` holds a vehicle whose plate is not
//! read yet, records what an allow list stopped, and alerts late when the
//! match ends. Every plate, list and token here is made up.

use super::tests::{unit_rules_cfg, LogBuf};
use super::*;
use PlateListValue::{Allow, Pending, Unlisted, Unreadable, Watch};

const NOT_ALLOWED: &str =
    "object.label.startsWith('vehicle') && object.attributes['plate_list'] != 'allow'";
const CONFIDENT: &str = "object.confidence >= 0.6 && object.attributes['plate_list'] != 'allow'";
const WATCHED: &str = "object.attributes['plate_list'] == 'watch'";
const LIST: Uuid = Uuid::from_u128(0x11);
const LIST_TEXT: &str = "00000000-0000-0000-0000-000000000011";
const TOKEN: &str = "c0ffee00c0ffee00c0ffee00c0ffee00";
const HOUR: i64 = 3_600_000;

/// One vehicle on one frame. `born` is when its track began, in scene time.
#[derive(Clone, Copy)]
struct Car {
    id: u64,
    born: i64,
    value: Option<PlateListValue>,
    possible: bool,
    label: &'static str,
    conf: f32,
    /// Left and top edge of a 30 px box; the frame and its zone are 100 and 50
    /// wide.
    x: f32,
    y: f32,
    coasting: bool,
    hidden: bool,
    epoch: Option<u64>,
    /// The scene's frame count without it.
    age_frames: Option<u32>,
}

fn car(value: PlateListValue) -> Car {
    Car {
        id: 1,
        born: 0,
        value: Some(value),
        possible: false,
        label: "vehicle.car",
        conf: 0.9,
        x: 10.0,
        y: 10.0,
        coasting: false,
        hidden: false,
        epoch: None,
        age_frames: None,
    }
}

impl Car {
    fn object(&self, ms: i64, frame: u64) -> TrackedObject {
        let bbox = BBox {
            x1: self.x,
            y1: self.y,
            x2: self.x + 30.0,
            y2: self.y + 30.0,
        };
        let mut o = TrackedObject {
            track_id: self.id,
            label: self.label.into(),
            confidence: self.conf,
            bbox,
            detection_bbox: (!self.coasting).then_some(bbox),
            age_frames: self.age_frames.unwrap_or(frame as u32),
            // The tracker saturates, so a clock that jumps back gives 0.
            age_ms: (ms - self.born).max(0) as u64,
            attributes: Default::default(),
        };
        if self.hidden {
            o.attributes
                .insert(STATIC_ATTRIBUTE_KEY.into(), true.into());
        }
        if let Some(epoch) = self.epoch {
            o.attributes
                .insert(STATIC_ALERT_EPOCH_ATTRIBUTE_KEY.into(), epoch.into());
        }
        if let Some(value) = self.value {
            stamp_plate_list(&mut o, value, Some(LIST), self.possible);
        }
        o
    }
}

fn rule(id: &str, when: &str) -> RuleConfig {
    RuleConfig {
        id: id.into(),
        name: format!("rule {id}"),
        predicate: nexus_config::RulePredicate {
            when: when.into(),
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
    }
}

fn left_zone() -> ZoneConfig {
    ZoneConfig {
        id: "left".into(),
        name: "left".into(),
        polygon: vec![(0.0, 0.0), (0.5, 0.0), (0.5, 1.0), (0.0, 1.0)],
        kind: nexus_config::ZoneKind::Inclusion,
        min_bbox_area_px_override: None,
    }
}

struct Scene {
    ev: RuleEvaluator,
    base: Instant,
    frame: u64,
}

impl Scene {
    fn new(rules: &[RuleConfig]) -> Self {
        Self {
            ev: RuleEvaluator::new(&unit_rules_cfg(), rules).unwrap(),
            // Ahead of the real clock, so a test can jump back an hour.
            base: Instant::now() + Duration::from_secs(7_200),
            frame: 0,
        }
    }

    fn of(when: &str) -> Self {
        Self::new(&[rule("r", when)])
    }

    fn mono(&self, ms: i64) -> Instant {
        self.base - Duration::from_secs(3_600) + Duration::from_millis((ms + HOUR) as u64)
    }

    /// The events of the next frame, captured at `ms`.
    fn see(&mut self, ms: i64, cars: &[Car]) -> Vec<AlertEvent> {
        self.frame += 1;
        let objects: Vec<_> = cars.iter().map(|c| c.object(ms, self.frame)).collect();
        self.ev.evaluate(
            1,
            self.frame,
            Utc::now(),
            self.mono(ms),
            &"t".into(),
            100,
            10_000,
            &[left_zone()],
            &objects,
        )
    }

    /// The events of tracks that left, each with the value of its last read.
    fn finish(&self, ms: i64, finals: &[(u64, Option<PlateListValue>)]) -> Vec<AlertEvent> {
        let finals: Vec<_> = finals
            .iter()
            .map(|&(track_id, value)| TrackFinal {
                track_id,
                read: value.map(|value| PlateRead {
                    value,
                    possible: false,
                    list_id: matches!(value, Allow | Watch).then_some(LIST),
                    sighting_id: Uuid::from_u128(0x22),
                    is_final: true,
                    token_hex: TOKEN.into(),
                    key_version: 1,
                    enrolled_at_ms: 1,
                }),
                in_view: false,
            })
            .collect();
        let events = self.ev.finish_tracks(
            1,
            &finals,
            self.frame,
            Utc::now(),
            self.mono(ms),
            &"t".into(),
            100,
            100,
        );
        for e in &events {
            assert!(e.bbox.is_none(), "no box for a vehicle that is gone");
            assert!(!serde_json::to_string(e).unwrap().contains(TOKEN));
        }
        events
    }

    fn plates(&self) -> usize {
        self.ev
            .track_state
            .lock()
            .values()
            .map(|s| s.plates.len())
            .sum()
    }

    /// Every memory was last seen this much longer ago, in real time.
    fn age_memories(&self, by: Duration) {
        for s in self.ev.track_state.lock().values_mut() {
            for m in s.plates.values_mut() {
                m.last_seen = m.last_seen.checked_sub(by).unwrap();
            }
        }
    }
}

/// `suppressed`, `late` or `alert` per event.
fn kinds(events: &[AlertEvent]) -> Vec<&'static str> {
    events
        .iter()
        .map(|e| {
            if e.context.contains_key(PLATE_LIST_SUPPRESSED_KEY) {
                "suppressed"
            } else if e.context.contains_key(PLATE_LIST_LATE_KEY) {
                "late"
            } else {
                "alert"
            }
        })
        .collect()
}

const NONE: [&str; 0] = [];

/// What `f` logs. Every test that makes a rule fail runs under it: a warning
/// first met by a thread without a subscriber stays off for the others.
fn logged(f: impl FnOnce()) -> String {
    let log = LogBuf::default();
    let sub = tracing_subscriber::fmt()
        .with_writer({
            let log = log.clone();
            move || log.clone()
        })
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(sub, f);
    let text = log.0.lock().clone();
    String::from_utf8(text).unwrap()
}

// --- the hold ---------------------------------------------------------------

#[test]
fn only_a_rule_that_reads_plate_list_waits_for_the_plate() {
    let plain = "object.label.startsWith('vehicle')";
    let mut s = Scene::new(&[rule("plain", plain), rule("marked", NOT_ALLOWED)]);
    let ids = |events: Vec<AlertEvent>| events.into_iter().map(|e| e.rule_id).collect::<Vec<_>>();
    for i in 0..10 {
        assert_eq!(ids(s.see(i * 100, &[car(Pending)])), ["plain"]);
    }
    assert_eq!(ids(s.see(1_000, &[car(Unreadable)])), ["plain", "marked"]);
}

#[test]
fn a_rule_is_not_moved_by_a_marked_rule_beside_it() {
    let mut plain = rule("plain", "object.confidence >= 0.6");
    plain.debounce.consecutive_frames = 2;
    plain.debounce.cooldown_ms = 250;
    let mut alone = Scene::new(&[plain.clone()]);
    let mut beside = Scene::new(&[rule("a", NOT_ALLOWED), plain, rule("b", WATCHED)]);
    let values = [Pending, Pending, Allow, Unlisted, Watch, Unreadable];
    let mut fired = 0;
    for i in 0..60usize {
        let c = Car {
            conf: [0.9, 0.9, 0.9, 0.5][i % 4],
            ..car(values[i / 2 % 6])
        };
        let frames = |events: Vec<AlertEvent>| {
            let mine = events.into_iter().filter(|e| e.rule_id == "plain");
            mine.map(|e| (e.frame_id, e.bbox, e.context))
                .collect::<Vec<_>>()
        };
        let want = frames(alone.see(i as i64 * 100, &[c]));
        fired += want.len();
        assert_eq!(frames(beside.see(i as i64 * 100, &[c])), want, "frame {i}");
    }
    assert!(fired > 5, "{fired}");
}

#[test]
fn held_frames_neither_advance_nor_reset_a_streak() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.consecutive_frames = 3;
    let mut s = Scene::new(&[r.clone()]);
    for i in 0..10 {
        assert_eq!(kinds(&s.see(i * 100, &[car(Pending)])), NONE);
    }
    assert_eq!(kinds(&s.see(1_000, &[car(Unreadable)])), NONE);
    assert_eq!(kinds(&s.see(1_100, &[car(Unreadable)])), NONE);
    assert_eq!(kinds(&s.see(1_200, &[car(Unreadable)])), ["alert"]);

    // A streak of two from another vehicle outlives the hold, also when a
    // third vehicle is judged false meanwhile.
    let mut s = Scene::new(&[r.clone()]);
    let (a, b) = (
        car(Unlisted),
        Car {
            id: 2,
            ..car(Pending)
        },
    );
    let allowed = Car {
        id: 3,
        ..car(Allow)
    };
    assert_eq!(kinds(&s.see(0, &[a])), NONE);
    assert_eq!(kinds(&s.see(100, &[a])), NONE);
    assert_eq!(kinds(&s.see(200, &[b])), NONE);
    assert_eq!(kinds(&s.see(300, &[b, allowed])), ["suppressed"]);
    let b = Car {
        value: Some(Unlisted),
        ..b
    };
    assert_eq!(kinds(&s.see(400, &[b])), ["alert"]);
}

/// Vehicles that arrive one after another must not keep a rule waiting.
#[test]
fn a_held_vehicle_does_not_hold_up_another_ones_streak() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.consecutive_frames = 2;
    let mut s = Scene::new(&[r]);
    let both = [
        car(Unlisted),
        Car {
            id: 2,
            ..car(Pending)
        },
    ];
    assert_eq!(kinds(&s.see(0, &both)), NONE);
    assert_eq!(kinds(&s.see(100, &both)), ["alert"]);
}

#[test]
fn a_rule_that_errors_on_a_person_warns_as_before_and_never_holds() {
    let person = Car {
        label: "person",
        value: None,
        ..car(Pending)
    };
    let mut r = rule("r", "object.attributes['plate_list'].startsWith('un')");
    r.debounce.consecutive_frames = 2;
    let mut s = Scene::new(&[r]);
    let log = logged(|| {
        assert_eq!(kinds(&s.see(0, &[car(Unlisted)])), NONE);
        assert_eq!(kinds(&s.see(100, &[person])), NONE);
        assert_eq!(kinds(&s.see(200, &[car(Unlisted)])), NONE, "streak reset");
        assert_eq!(kinds(&s.see(300, &[car(Unlisted)])), ["alert"]);
    });
    assert_eq!(log.matches("rule eval failed").count(), 1, "{log}");
}

/// An absent attribute reads as null, so `!= 'allow'` is true for a person.
#[test]
fn a_rule_without_a_label_alerts_on_a_person_at_once() {
    let mut s = Scene::of("object.attributes['plate_list'] != 'allow'");
    let person = Car {
        label: "person",
        value: None,
        ..car(Pending)
    };
    let events = s.see(0, &[person]);
    assert_eq!(kinds(&events), ["alert"]);
    assert!(!events[0].context.contains_key(PLATE_LIST_KEY));
}

#[test]
fn only_an_enabled_rule_with_the_mark_asks_for_plate_states() {
    let plain = rule("plain", "object.confidence > 0.5");
    let mut off = rule("off", WATCHED);
    off.enabled = false;
    let ev = RuleEvaluator::new(&unit_rules_cfg(), &[plain.clone(), off]).unwrap();
    assert!(!ev.any_rule_uses_plate_list());
    ev.reload(&[plain.clone(), rule("on", WATCHED)]).unwrap();
    assert!(ev.any_rule_uses_plate_list());
    ev.reload(&[plain]).unwrap();
    assert!(!ev.any_rule_uses_plate_list());
}

// --- the suppression --------------------------------------------------------

#[test]
fn an_allow_list_that_stops_an_alert_is_recorded_once_per_track() {
    let mut s = Scene::of(NOT_ALLOWED);
    let first = s.see(0, &[car(Allow)]);
    assert_eq!(
        serde_json::to_value(&first[0].context).unwrap(),
        serde_json::json!({
            "plate_list_suppressed": true,
            "rule_name": "rule r",
            "plate_list": "allow",
            "plate_list_id": LIST_TEXT,
        })
    );
    assert_eq!((first.len(), first[0].track_id), (1, Some(1)));
    assert!(first[0].bbox.is_some());
    for i in 1..=100 {
        assert_eq!(kinds(&s.see(i * 100, &[car(Allow)])), NONE, "frame {i}");
    }
    let second = Car {
        id: 2,
        ..car(Allow)
    };
    assert_eq!(kinds(&s.see(10_100, &[car(Allow), second])), ["suppressed"]);
}

#[test]
fn a_rule_that_is_false_for_another_reason_records_no_suppression() {
    let mut s = Scene::of(CONFIDENT);
    let c = Car {
        conf: 0.3,
        ..car(Allow)
    };
    assert_eq!(kinds(&s.see(0, &[c])), NONE);
    assert_eq!(kinds(&s.finish(100, &[(1, Some(Allow))])), NONE);
}

#[test]
fn a_suppression_does_not_start_the_cooldown_or_the_object_memory() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.cooldown_ms = 60_000;
    r.debounce.alert_scope = AlertScope::Object;
    let mut s = Scene::new(&[r]);
    assert_eq!(kinds(&s.see(0, &[car(Allow)])), ["suppressed"]);
    let other = Car {
        id: 2,
        ..car(Unlisted)
    };
    assert_eq!(kinds(&s.see(100, &[other])), ["alert"]);
}

// --- the late alert ---------------------------------------------------------

#[test]
fn the_first_alert_after_a_suppression_is_late_and_names_it() {
    let mut s = Scene::of(NOT_ALLOWED);
    let quiet = s.see(0, &[car(Allow)]);
    let late = s.see(100, &[car(Unlisted)]);
    assert_eq!(kinds(&late), ["late"]);
    assert_eq!(late[0].context[PLATE_LIST_LATE_KEY], true);
    assert_eq!(
        late[0].context[PLATE_LIST_SUPERSEDES_KEY],
        quiet[0].event_id.to_string()
    );
    assert_eq!(late[0].context[PLATE_LIST_KEY], "unlisted");
    assert_eq!(kinds(&s.see(200, &[car(Unlisted)])), ["alert"]);
}

#[test]
fn a_suppressed_vehicle_whose_last_read_differs_alerts_late_once() {
    let mut s = Scene::of(NOT_ALLOWED);
    let quiet = s.see(0, &[car(Allow)]);
    let late = s.finish(100, &[(1, Some(Unlisted))]);
    assert_eq!(kinds(&late), ["late"]);
    assert_eq!(
        late[0].context[PLATE_LIST_SUPERSEDES_KEY],
        quiet[0].event_id.to_string()
    );
    assert_eq!(kinds(&s.finish(200, &[(1, Some(Unlisted))])), NONE);

    let mut s = Scene::of(NOT_ALLOWED);
    s.see(0, &[car(Allow)]);
    assert_eq!(kinds(&s.finish(100, &[(1, Some(Allow))])), NONE);
}

/// The allow entry ends and the vehicle leaves before the streak is complete.
#[test]
fn a_late_match_that_still_waits_for_frames_alerts_when_the_vehicle_leaves() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.consecutive_frames = 3;
    let mut s = Scene::new(&[r]);
    assert_eq!(kinds(&s.see(0, &[car(Allow)])), ["suppressed"]);
    assert_eq!(kinds(&s.see(100, &[car(Unlisted)])), NONE);
    assert_eq!(kinds(&s.finish(200, &[(1, Some(Unlisted))])), ["late"]);
}

/// The allow entry ends while the vehicle no longer matches for another
/// reason; it did match while the list kept it quiet.
#[test]
fn a_late_value_on_a_poor_frame_still_alerts() {
    let mut s = Scene::of(CONFIDENT);
    assert_eq!(kinds(&s.see(0, &[car(Allow)])), ["suppressed"]);
    let poor = Car {
        conf: 0.3,
        ..car(Unlisted)
    };
    assert_eq!(kinds(&s.see(100, &[poor])), ["late"]);
    assert_eq!(kinds(&s.see(200, &[poor])), NONE);
    assert_eq!(kinds(&s.finish(300, &[(1, Some(Unlisted))])), NONE);
}

// --- a vehicle that leaves, or that the rule can no longer judge -------------

#[test]
fn a_vehicle_that_leaves_while_held_is_decided_on_its_last_read() {
    for (when, read, want) in [
        (NOT_ALLOWED, None, vec!["alert"]),
        (NOT_ALLOWED, Some(Unlisted), vec!["alert"]),
        (NOT_ALLOWED, Some(Allow), vec!["suppressed"]),
        (WATCHED, Some(Watch), vec!["alert"]),
        (WATCHED, Some(Unlisted), vec![]),
        (
            "object.attributes['plate_list'] == 'none'",
            Some(Allow),
            vec![],
        ),
    ] {
        let mut s = Scene::of(when);
        s.see(0, &[car(Pending)]);
        let events = s.finish(100, &[(1, read)]);
        assert_eq!(kinds(&events), want, "{when} {read:?}");
        if let Some(e) = events.first() {
            let value = read.unwrap_or(Unreadable).as_str();
            assert_eq!(e.context[PLATE_LIST_KEY], value);
            assert_eq!((e.track_id, e.label.as_str()), (Some(1), "vehicle.car"));
            assert_eq!(s.plates(), 0);
        }
    }
}

#[test]
fn a_held_vehicle_alerts_at_the_end_whatever_the_streak() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.consecutive_frames = 5;
    let mut s = Scene::new(&[r]);
    s.see(0, &[car(Pending)]);
    s.see(100, &[car(Unreadable)]);
    assert_eq!(kinds(&s.finish(200, &[(1, None)])), ["alert"]);
}

#[test]
fn a_vehicle_that_was_never_held_does_not_alert_for_leaving() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.consecutive_frames = 5;
    let mut s = Scene::new(&[r]);
    s.see(0, &[car(Unreadable)]);
    assert_eq!(kinds(&s.finish(100, &[(1, None)])), NONE);
}

#[test]
fn the_cooldown_stops_an_alert_at_the_end_too_and_is_started_by_it() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.cooldown_ms = 1_000;
    let mut s = Scene::new(&[r]);
    let second = Car {
        id: 2,
        ..car(Pending)
    };
    s.see(0, &[car(Pending), second]);
    assert_eq!(kinds(&s.finish(100, &[(1, None), (2, None)])), ["alert"]);
    let third = Car {
        id: 3,
        ..car(Unlisted)
    };
    assert_eq!(kinds(&s.see(1_000, &[third])), NONE);
    assert_eq!(kinds(&s.see(1_100, &[third])), ["alert"]);
}

#[test]
fn a_held_vehicle_the_gates_hide_is_decided_when_its_value_is_known() {
    let hold = car(Pending);
    for (name, gone) in [
        ("out of the zone", Car { x: 60.0, ..hold }),
        (
            "coasting",
            Car {
                coasting: true,
                ..hold
            },
        ),
        (
            "static",
            Car {
                hidden: true,
                ..hold
            },
        ),
    ] {
        let mut r = rule("r", NOT_ALLOWED);
        r.gates.zones = Some(vec!["left".into()]);
        let mut s = Scene::new(&[r]);
        s.see(0, &[hold]);
        assert_eq!(kinds(&s.see(100, &[gone])), NONE, "{name}: still pending");
        let read = Car {
            value: Some(Unreadable),
            ..gone
        };
        let events = s.see(200, &[read]);
        assert_eq!(kinds(&events), ["alert"], "{name}");
        assert!(events[0].bbox.is_none());
        assert_eq!(events[0].context[PLATE_LIST_KEY], "unreadable");
        assert_eq!(kinds(&s.see(300, &[read])), NONE, "{name}: once");
        assert_eq!(kinds(&s.finish(400, &[(1, None)])), NONE, "{name}: once");

        s.see(
            1_000,
            &[Car {
                id: 2,
                born: 900,
                ..hold
            }],
        );
        let allowed = Car {
            id: 2,
            born: 900,
            value: Some(Allow),
            ..gone
        };
        assert_eq!(kinds(&s.see(1_100, &[allowed])), ["suppressed"], "{name}");
    }
}

#[test]
fn a_held_vehicle_alerts_on_its_best_frame_not_its_last() {
    let poor = |value| Car {
        conf: 0.3,
        ..car(value)
    };
    let mut s = Scene::of(CONFIDENT);
    s.see(0, &[car(Pending)]);
    s.see(100, &[poor(Pending)]);
    let events = s.finish(200, &[(1, None)]);
    assert_eq!(kinds(&events), ["alert"]);
    assert!(events[0].context["confidence"].as_f64().unwrap() > 0.8);

    // The same when the hold ends in view on the poor frame.
    let mut s = Scene::of(CONFIDENT);
    s.see(0, &[car(Pending)]);
    assert_eq!(kinds(&s.see(100, &[poor(Unreadable)])), ["alert"]);
    assert_eq!(kinds(&s.see(200, &[poor(Unreadable)])), NONE);
    assert_eq!(kinds(&s.finish(300, &[(1, None)])), NONE);
}

/// Its good frames are what it alerted on, in the cooldown too.
#[test]
fn a_sighting_that_alerted_does_not_alert_again_on_a_poor_frame_with_another_value() {
    for good_frames in [1, 3] {
        for leaves in [false, true] {
            let mut r = rule("r", CONFIDENT);
            r.debounce.cooldown_ms = 1_000;
            let mut s = Scene::new(&[r]);
            let poor = |value| Car {
                conf: 0.3,
                ..car(value)
            };
            assert_eq!(kinds(&s.see(0, &[car(Unreadable)])), ["alert"]);
            for i in 1..good_frames {
                assert_eq!(kinds(&s.see(i * 100, &[car(Unreadable)])), NONE);
            }
            assert_eq!(kinds(&s.see(500, &[poor(Unreadable)])), NONE);
            if good_frames == 3 {
                assert_eq!(kinds(&s.see(600, &[car(Unlisted)])), NONE);
            }
            let events = if leaves {
                s.finish(2_000, &[(1, Some(Unlisted))])
            } else {
                s.see(2_000, &[poor(Unlisted)])
            };
            assert_eq!(kinds(&events), NONE, "{good_frames} {leaves}");
        }
    }
}

/// The best frame counts for a rule on one chosen list too, and a frame that
/// is good enough for one list does not take the place of another list's.
#[test]
fn a_rule_that_names_a_list_remembers_the_best_frame_of_a_held_vehicle() {
    const OTHER: &str = "00000000-0000-0000-0000-00000000000a";
    let on = |list: &str, conf: &str| {
        format!("({WATCHED} && object.attributes['plate_list_id'] == '{list}' && object.confidence > {conf})")
    };
    let (chosen, other) = (on(LIST_TEXT, "0.8"), on(OTHER, "0.4"));
    for (when, want) in [
        (chosen.clone(), vec!["alert"]),
        (other.clone(), vec![]),
        (format!("{chosen} || {other}"), vec!["alert"]),
        (format!("{other} || {chosen}"), vec!["alert"]),
    ] {
        let faint = |value| Car {
            conf: 0.5,
            ..car(value)
        };
        for possible in [false, true] {
            let mut s = Scene::of(&when);
            assert_eq!(kinds(&s.see(0, &[car(Pending)])), NONE);
            assert_eq!(kinds(&s.see(100, &[faint(Pending)])), NONE);
            let read = Car {
                possible,
                ..faint(Watch)
            };
            assert_eq!(kinds(&s.see(200, &[read])), want, "in view: {when}");
            assert_eq!(kinds(&s.finish(300, &[(1, Some(Watch))])), NONE);
        }
        let mut s = Scene::of(&when);
        s.see(0, &[car(Pending)]);
        s.see(100, &[faint(Pending)]);
        assert_eq!(kinds(&s.finish(200, &[(1, Some(Watch))])), want, "{when}");
    }
}

#[test]
fn a_rule_that_reads_possible_remembers_the_best_frame_of_a_held_vehicle() {
    let when = |op| {
        format!(
            "object.confidence >= 0.6 && {WATCHED} \
             && object.attributes['plate_list_possible'] {op} true"
        )
    };
    for (op, possible, want) in [
        ("==", true, vec!["alert"]),
        ("==", false, vec![]),
        ("!=", false, vec!["alert"]),
        ("!=", true, vec![]),
    ] {
        let mut s = Scene::of(&when(op));
        let poor = |value| Car {
            conf: 0.3,
            possible,
            ..car(value)
        };
        s.see(0, &[car(Pending)]);
        s.see(100, &[poor(Pending)]);
        let events = s.see(200, &[poor(Watch)]);
        assert_eq!(kinds(&events), want, "{op} true, {possible}");
    }
}

/// The list now has the plate itself, and not only one that looks like it.
#[test]
fn a_watch_match_that_gets_exact_out_of_sight_alerts() {
    let possible = Car {
        possible: true,
        ..car(Watch)
    };
    for hidden in [true, false] {
        let mut s = Scene::of(&format!(
            "{WATCHED} && object.attributes['plate_list_possible'] != true"
        ));
        assert_eq!(kinds(&s.see(0, &[possible])), NONE);
        let events = if hidden {
            s.see(
                100,
                &[Car {
                    hidden,
                    ..car(Watch)
                }],
            )
        } else {
            s.see(100, &[]);
            s.finish(200, &[(1, Some(Watch))])
        };
        assert_eq!(kinds(&events), ["alert"], "{hidden}");
    }
}

/// A confidence that is no number reads as null, which the rule cannot compare.
#[test]
fn a_held_vehicle_is_decided_on_a_frame_the_rule_cannot_judge() {
    let broken = |value| Car {
        conf: f32::NAN,
        ..car(value)
    };
    let log = logged(|| {
        let mut s = Scene::of(CONFIDENT);
        s.see(0, &[car(Pending)]);
        assert_eq!(kinds(&s.see(100, &[broken(Unreadable)])), ["alert"]);
        assert_eq!(kinds(&s.see(200, &[broken(Unreadable)])), NONE);
        assert_eq!(kinds(&s.finish(300, &[(1, None)])), NONE);

        let mut s = Scene::of(CONFIDENT);
        assert_eq!(kinds(&s.see(0, &[car(Allow)])), ["suppressed"]);
        assert_eq!(kinds(&s.see(100, &[broken(Unlisted)])), ["late"]);
    });
    assert_eq!(log.matches("rule eval failed").count(), 3, "{log}");
}

/// The streak is what stops it, whatever its plate reads meanwhile.
#[test]
fn a_vehicle_that_was_never_held_does_not_alert_below_the_streak() {
    let mut r = rule("r", CONFIDENT);
    r.debounce.consecutive_frames = 3;
    let good = car;
    let poor = |value| Car {
        conf: 0.3,
        ..car(value)
    };
    let coasting = |value| Car {
        coasting: true,
        ..car(value)
    };
    for (name, frames) in [
        ("leaves", vec![good(Unlisted)]),
        ("gets better", vec![poor(Unlisted), good(Unlisted)]),
        ("changes", vec![good(Unlisted), poor(Unreadable)]),
        ("hides", vec![good(Unlisted), coasting(Unreadable)]),
        (
            "is allowed for a time",
            vec![good(Unlisted), poor(Allow), poor(Unlisted)],
        ),
    ] {
        let mut s = Scene::new(std::slice::from_ref(&r));
        for (i, c) in frames.iter().enumerate() {
            let events = s.see(i as i64 * 100, &[*c]);
            assert_eq!(kinds(&events), NONE, "{name}: frame {i}");
        }
        assert_eq!(kinds(&s.finish(900, &[(1, None)])), NONE, "{name}");
    }
}

/// A rule for the night that held a vehicle at the end of it: what counts is
/// when the vehicle was seen, not when its plate was known.
#[test]
fn a_held_vehicle_is_decided_at_the_time_it_was_seen() {
    for in_view in [false, true] {
        let until = Utc::now().timestamp_millis() + 500;
        let mut s = Scene::of(&format!("now.unix_ms < {until} && {NOT_ALLOWED}"));
        s.see(0, &[car(Pending)]);
        std::thread::sleep(Duration::from_millis(550));
        let events = if in_view {
            s.see(600, &[car(Unreadable)])
        } else {
            s.finish(600, &[(1, None)])
        };
        assert_eq!(kinds(&events), ["alert"], "in view: {in_view}");
        assert_eq!(
            kinds(&s.see(
                700,
                &[Car {
                    id: 2,
                    ..car(Unlisted)
                }]
            )),
            NONE
        );
    }
}

/// A vehicle must not stay quiet because it is parked when its entry expires.
#[test]
fn an_allow_match_that_ends_while_the_gates_hide_the_vehicle_alerts_at_once() {
    let gone = car(Allow);
    for (name, gone) in [
        ("out of the zone", Car { x: 60.0, ..gone }),
        (
            "coasting",
            Car {
                coasting: true,
                ..gone
            },
        ),
        (
            "static",
            Car {
                hidden: true,
                ..gone
            },
        ),
    ] {
        let mut r = rule("r", NOT_ALLOWED);
        r.gates.zones = Some(vec!["left".into()]);
        let mut s = Scene::new(&[r]);
        assert_eq!(kinds(&s.see(0, &[car(Allow)])), ["suppressed"], "{name}");
        assert_eq!(kinds(&s.see(100, &[gone])), NONE, "{name}");
        let expired = Car {
            value: Some(Unlisted),
            ..gone
        };
        let events = s.see(200, &[expired]);
        assert_eq!(kinds(&events), ["late"], "{name}");
        assert!(events[0].bbox.is_none());
        for (ms, value) in [(300, Unlisted), (400, Allow), (500, Unreadable)] {
            let again = Car {
                value: Some(value),
                ..gone
            };
            assert_eq!(kinds(&s.see(ms, &[again])), NONE, "{name}: once");
        }
        assert_eq!(kinds(&s.finish(600, &[(1, None)])), NONE, "{name}: once");
    }
}

#[test]
fn an_alerted_vehicle_whose_last_read_differs_but_matches_does_not_alert_again() {
    let mut s = Scene::of(NOT_ALLOWED);
    assert_eq!(kinds(&s.see(0, &[car(Unreadable)])), ["alert"]);
    assert_eq!(kinds(&s.finish(100, &[(1, Some(Unlisted))])), NONE);
}

#[test]
fn an_alerted_vehicle_an_allow_list_then_quiets_can_alert_late() {
    let mut s = Scene::of(NOT_ALLOWED);
    assert_eq!(kinds(&s.see(0, &[car(Unlisted)])), ["alert"]);
    assert_eq!(kinds(&s.see(100, &[car(Allow)])), ["suppressed"]);
    assert_eq!(kinds(&s.finish(200, &[(1, Some(Unlisted))])), ["late"]);
}

/// The episode alerted before the rule was edited to read `plate_list`.
#[test]
fn a_held_vehicle_whose_static_epoch_alerted_does_not_alert_at_the_end() {
    let mut s = Scene::of("object.label.startsWith('vehicle')");
    let at = |value| Car {
        epoch: Some(4),
        ..car(value)
    };
    assert_eq!(kinds(&s.see(0, &[at(Pending)])), ["alert"]);
    s.ev.reload(&[rule("r", NOT_ALLOWED)]).unwrap();
    assert_eq!(kinds(&s.see(100, &[at(Pending)])), NONE);
    assert_eq!(kinds(&s.finish(200, &[(1, Some(Unlisted))])), NONE);
}

#[test]
fn a_vehicle_that_leaves_does_not_touch_another_held_one() {
    let mut s = Scene::of(NOT_ALLOWED);
    let other = Car {
        id: 2,
        ..car(Pending)
    };
    s.see(0, &[car(Pending), other]);
    let gone = s.finish(100, &[(1, None), (9, None)]);
    assert_eq!((gone.len(), gone[0].track_id), (1, Some(1)));
    assert_eq!(kinds(&s.see(100, &[other])), NONE);
    let other = Car {
        value: Some(Unlisted),
        ..other
    };
    assert_eq!(kinds(&s.see(200, &[other])), ["alert"]);
}

#[test]
fn object_scope_and_a_static_epoch_each_stop_a_second_alert_at_the_end() {
    let mut object = rule("r", NOT_ALLOWED);
    object.debounce.alert_scope = AlertScope::Object;
    for (name, r, epoch) in [
        ("object scope", object, None),
        ("static epoch", rule("r", NOT_ALLOWED), Some(4)),
    ] {
        let mut s = Scene::new(&[r]);
        let at = |value| Car {
            epoch,
            ..car(value)
        };
        assert_eq!(kinds(&s.see(0, &[at(Unlisted)])), ["alert"], "{name}");
        assert_eq!(kinds(&s.see(100, &[at(Allow)])), ["suppressed"], "{name}");
        // The track is gone on this frame, as it is when its final arrives.
        assert_eq!(kinds(&s.see(200, &[])), NONE);
        assert_eq!(kinds(&s.finish(200, &[(1, None)])), NONE, "{name}");
    }
}

/// A remembered object that is still in view does not swallow a vehicle that
/// left from beside it.
#[test]
fn object_scope_does_not_take_a_vehicle_that_left_for_its_parked_neighbour() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.alert_scope = AlertScope::Object;
    let mut s = Scene::new(&[r]);
    let parked = car(Unlisted);
    let beside = Car {
        id: 2,
        x: 15.0,
        ..car(Pending)
    };
    assert_eq!(kinds(&s.see(0, &[parked, beside])), ["alert"]);
    assert_eq!(kinds(&s.see(100, &[parked])), NONE);
    assert_eq!(kinds(&s.finish(100, &[(2, None)])), ["alert"]);
}

/// The tracker gives a remembered object a new id while its plate is pending:
/// it is the object the alert was for, wherever it is when it is decided.
#[test]
fn object_scope_follows_an_id_switch_while_the_vehicle_is_held() {
    let mut r = rule("r", CONFIDENT);
    r.debounce.alert_scope = AlertScope::Object;
    // A poor frame is no sighting of it, held or not.
    for (conf, want) in [(0.9, vec![]), (0.3, vec!["alert"])] {
        for hold in [false, true] {
            for leaves in [false, true] {
                let mut s = Scene::new(std::slice::from_ref(&r));
                assert_eq!(kinds(&s.see(0, &[car(Unlisted)])), ["alert"]);
                let next = |step: i64| Car {
                    id: 2,
                    born: 100,
                    x: step as f32 * 10.0,
                    conf: if step < 5 { conf } else { 0.9 },
                    ..car(if hold { Pending } else { Unlisted })
                };
                let mut events = Vec::new();
                for step in 1..8 {
                    events.extend(s.see(step * 100, &[next(step)]));
                }
                if leaves {
                    events.extend(s.finish(800, &[(1, None), (2, None)]));
                } else {
                    let read = Car {
                        value: Some(Unlisted),
                        ..next(8)
                    };
                    events.extend(s.see(800, &[read]));
                }
                let name = format!("{conf} {hold} {leaves}");
                assert_eq!(kinds(&events), want, "{name}");
            }
        }
    }
}

/// An alert at the end is remembered like any other.
#[test]
fn an_alert_at_the_end_enters_the_object_memory() {
    let mut r = rule("r", NOT_ALLOWED);
    r.debounce.alert_scope = AlertScope::Object;
    let mut s = Scene::new(&[r]);
    s.see(0, &[car(Pending)]);
    assert_eq!(kinds(&s.finish(100, &[(1, None)])), ["alert"]);
    let again = Car {
        id: 2,
        born: 200,
        ..car(Unlisted)
    };
    assert_eq!(kinds(&s.see(200, &[again])), NONE, "the same vehicle");
}

// --- the memory -------------------------------------------------------------

#[test]
fn a_reused_track_id_inherits_neither_suppression_nor_alert() {
    let next = |value| Car {
        born: 5_000,
        ..car(value)
    };
    let mut s = Scene::of(NOT_ALLOWED);
    assert_eq!(kinds(&s.see(0, &[car(Allow)])), ["suppressed"]);
    assert_eq!(kinds(&s.see(5_100, &[next(Allow)])), ["suppressed"]);
    let mut s = Scene::of(NOT_ALLOWED);
    s.see(0, &[car(Allow)]);
    assert_eq!(
        kinds(&s.see(5_100, &[next(Unlisted)])),
        ["alert"],
        "not late"
    );

    let mut s = Scene::of(NOT_ALLOWED);
    assert_eq!(kinds(&s.see(0, &[car(Unlisted)])), ["alert"]);
    s.see(5_100, &[next(Pending)]);
    assert_eq!(kinds(&s.finish(5_200, &[(1, None)])), ["alert"]);
}

/// A tracker that restarts at once: only the younger age tells the two apart.
#[test]
fn a_younger_track_born_at_the_same_moment_is_another_vehicle() {
    let old = |value| Car {
        age_frames: Some(9),
        epoch: Some(0),
        ..car(value)
    };
    let young = |value| Car {
        born: 200,
        age_frames: Some(1),
        ..old(value)
    };
    for (before, was, after, is) in [
        (Allow, vec!["suppressed"], Allow, vec!["suppressed"]),
        (Allow, vec!["suppressed"], Unlisted, vec!["alert"]),
        (Unlisted, vec!["alert"], Unlisted, vec!["alert"]),
        (Pending, vec![], Allow, vec!["alert", "suppressed"]),
    ] {
        let mut s = Scene::of(NOT_ALLOWED);
        assert_eq!(kinds(&s.see(100, &[old(before)])), was);
        let events = s.see(200, &[young(after)]);
        assert_eq!(kinds(&events), is, "{before:?} {after:?}");
    }
}

/// The evaluator outlives a camera's tracker, and nobody reports the end of
/// the tracks that went with it.
#[test]
fn a_held_vehicle_whose_id_another_one_takes_still_alerts() {
    let mut s = Scene::of(NOT_ALLOWED);
    s.see(0, &[car(Pending)]);
    let next = Car {
        born: 5_000,
        ..car(Allow)
    };
    assert_eq!(kinds(&s.see(5_100, &[next])), ["alert", "suppressed"]);
}

#[test]
fn a_capture_clock_that_jumps_loses_no_held_vehicle() {
    let poor = Car {
        conf: 0.3,
        ..car(Pending)
    };
    for jump in [HOUR, -HOUR] {
        for leaves in [false, true] {
            let mut s = Scene::of(CONFIDENT);
            s.see(1_000, &[car(Pending)]);
            for i in 0..4 {
                let at = 2_000 + jump + i * 500;
                assert_eq!(kinds(&s.see(at, &[poor])), NONE, "{jump}");
            }
            let at = 4_000 + jump;
            let events = if leaves {
                s.finish(at, &[(1, None)])
            } else {
                s.see(
                    at,
                    &[Car {
                        value: Some(Unreadable),
                        ..poor
                    }],
                )
            };
            assert_eq!(kinds(&events), ["alert"], "{jump} {leaves}");
        }
        let mut s = Scene::of(NOT_ALLOWED);
        s.see(1_000, &[car(Allow)]);
        for i in 0..4 {
            let at = 2_000 + jump + i * 500;
            assert_eq!(kinds(&s.see(at, &[car(Allow)])), NONE, "one record");
        }
    }
}

#[test]
fn a_memory_ends_30_s_after_its_track_was_last_seen() {
    let mut s = Scene::of(NOT_ALLOWED);
    s.see(0, &[car(Unlisted)]);
    assert_eq!(s.plates(), 1);
    s.age_memories(Duration::from_secs(25));
    // Hidden from the rule is still seen.
    s.see(
        100,
        &[Car {
            coasting: true,
            ..car(Unlisted)
        }],
    );
    s.age_memories(Duration::from_secs(25));
    s.see(200, &[]);
    assert_eq!(s.plates(), 1);
    s.age_memories(Duration::from_secs(6));
    assert_eq!(kinds(&s.see(300, &[])), NONE);
    assert_eq!(s.plates(), 0);
}

#[test]
fn a_held_vehicle_is_decided_before_it_is_forgotten() {
    let mut s = Scene::of(NOT_ALLOWED);
    s.see(0, &[car(Pending)]);
    s.age_memories(Duration::from_secs(31));
    assert_eq!(kinds(&s.see(100, &[])), ["alert"]);
    assert_eq!(s.plates(), 0);

    let mut s = Scene::of(NOT_ALLOWED);
    for id in 0..300 {
        let events = s.see(id as i64, &[Car { id, ..car(Pending) }]);
        assert_eq!(events.len(), usize::from(id >= 256), "track {id}");
        if let Some(e) = events.first() {
            assert_eq!(e.track_id, Some(id - 256), "the one seen longest ago");
        }
    }
    assert_eq!(s.plates(), 256);
}

/// A rule switched off while it held a vehicle must not alert for that
/// vehicle when it is switched on again days later.
#[test]
fn a_reload_forgets_the_vehicles_of_a_rule_that_no_longer_waits() {
    let r = rule("r", NOT_ALLOWED);
    let mut s = Scene::new(std::slice::from_ref(&r));
    s.see(0, &[car(Pending)]);
    s.ev.reload(std::slice::from_ref(&r)).unwrap();
    assert_eq!(s.plates(), 1, "an edit elsewhere keeps the hold");
    let mut off = r.clone();
    off.enabled = false;
    let mut elsewhere = r.clone();
    elsewhere.gates.camera_filter = Some(vec![2]);
    for edited in [off, elsewhere] {
        s.ev.reload(std::slice::from_ref(&r)).unwrap();
        s.see(100, &[car(Pending)]);
        assert_eq!(s.plates(), 1);
        s.ev.reload(&[edited]).unwrap();
        assert_eq!(s.plates(), 0);
    }
}

// --- what an event says -----------------------------------------------------

#[test]
fn an_event_carries_the_three_attributes_but_never_pending() {
    let mut s = Scene::new(&[rule("plain", "object.confidence > 0.5"), rule("w", WATCHED)]);
    let extra = |e: &AlertEvent| {
        let mut c = e.context.clone();
        assert!(c.remove("confidence").is_some() && c.remove("rule_name").is_some());
        serde_json::to_value(c).unwrap()
    };
    let events = s.see(
        0,
        &[Car {
            possible: true,
            ..car(Watch)
        }],
    );
    let want = serde_json::json!({
        "plate_list": "watch", "plate_list_id": LIST_TEXT, "plate_list_possible": true,
    });
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|e| extra(e) == want), "{events:?}");
    let events = s.see(100, &[car(Allow)]);
    assert_eq!(kinds(&events), ["alert"]);
    assert_eq!(
        extra(&events[0]),
        serde_json::json!({"plate_list": "allow", "plate_list_id": LIST_TEXT})
    );
    for c in [
        car(Pending),
        Car {
            value: None,
            ..car(Pending)
        },
    ] {
        let events = s.see(200, &[c]);
        assert_eq!(extra(&events[0]), serde_json::json!({}));
    }
}

// --- against the rule without the clause -------------------------------------

/// A small fixed generator of numbers below its argument.
fn dice(mut seed: u64) -> impl FnMut(u64) -> u64 {
    move |n| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % n
    }
}

/// A vehicle of the random scene and what was seen of it, by step.
struct Trip {
    car: Car,
    from: i64,
    /// Steps in view, with a pending plate, and until its final.
    stays: i64,
    hold: i64,
    grace: i64,
    /// The first step that told the rules a decided value.
    decided: Option<i64>,
    /// How often a value told was not `allow` after one that was.
    expiries: usize,
    epochs: usize,
    plain: Vec<i64>,
    /// Alerts on a frame, and alerts for a vehicle the rule could not judge.
    boxed: Vec<i64>,
    settled: Vec<i64>,
    suppressed: usize,
}

impl Trip {
    fn tell(&mut self, step: i64, value: PlateListValue) {
        if value != Pending {
            self.decided.get_or_insert(step);
            self.expiries += usize::from(self.car.value == Some(Allow) && value != Allow);
        }
        self.car.value = Some(value);
    }
}

/// The clause costs no vehicle its alert unless a list allows it, and no
/// vehicle alerts for the same reason twice.
#[test]
fn a_marked_rule_alerts_on_every_vehicle_the_rule_without_the_clause_alerts_on() {
    let (mut both, mut late, mut settled) = (0, 0, 0);
    for seed in 0..48u64 {
        let (allows, object, cooldown) = (seed & 1 == 1, seed & 2 == 2, seed % 12 >= 8);
        let mut r = rule("r", "object.confidence >= 0.6");
        r.gates.zones = Some(vec!["left".into()]);
        if object {
            r.debounce.alert_scope = AlertScope::Object;
        }
        if cooldown {
            r.debounce.cooldown_ms = 700;
        }
        let mut plain = Scene::new(std::slice::from_ref(&r));
        r.predicate.when += " && object.attributes['plate_list'] != 'allow'";
        let mut marked = Scene::new(&[r]);
        let mut below = dice(seed);
        let mut trips: Vec<Trip> = Vec::new();
        let mut last_alert = None;
        for step in 0..150i64 {
            let ms = step * 100;
            if step < 100 && below(5) == 0 {
                let id = trips.len() as u64;
                trips.push(Trip {
                    car: Car {
                        id,
                        born: ms,
                        // A lane of its own: no vehicle is taken for another.
                        y: id as f32 * 50.0,
                        epoch: (below(3) == 0).then_some(0),
                        ..car(Pending)
                    },
                    from: step,
                    stays: 1 + below(25) as i64,
                    hold: (below(30) as i64 - 5).max(0),
                    grace: below(20) as i64,
                    decided: None,
                    expiries: 0,
                    epochs: 1,
                    plain: Vec::new(),
                    boxed: Vec::new(),
                    settled: Vec::new(),
                    suppressed: 0,
                });
            }
            let value = |n| match n {
                0 if allows => Allow,
                1 => Watch,
                2 => Unreadable,
                _ => Unlisted,
            };
            let mut cars = Vec::new();
            let mut finals = Vec::new();
            for t in &mut trips {
                let age = step - t.from;
                if age == t.stays + t.grace {
                    let last = if below(3) == 0 {
                        value(below(4))
                    } else {
                        t.car.value.filter(|v| *v != Pending).unwrap_or(Unreadable)
                    };
                    t.tell(step, last);
                    finals.push((t.car.id, Some(last)));
                }
                // A vehicle without a parking episode can miss a frame.
                if age >= t.stays || (t.car.epoch.is_none() && below(12) == 0) {
                    continue;
                }
                if age >= t.hold && (t.decided.is_none() || below(8) == 0) {
                    t.tell(step, value(below(4)));
                }
                if let Some(epoch) = t.car.epoch.as_mut().filter(|_| below(10) == 0) {
                    *epoch += 1;
                    t.epochs += 1;
                }
                t.car.conf = 0.4 + below(40) as f32 / 100.0;
                t.car.x = below(70) as f32;
                t.car.coasting = below(5) == 0;
                t.car.hidden = below(5) == 0;
                cars.push(t.car);
            }
            for e in plain.see(ms, &cars) {
                trips[e.track_id.unwrap() as usize].plain.push(step);
            }
            let mut events = marked.see(ms, &cars);
            events.extend(marked.finish(ms, &finals));
            for e in events {
                let t = &mut trips[e.track_id.unwrap() as usize];
                if kinds(std::slice::from_ref(&e)) == ["suppressed"] {
                    t.suppressed += 1;
                    continue;
                }
                late += usize::from(kinds(std::slice::from_ref(&e)) == ["late"]);
                if cooldown {
                    assert!(last_alert.is_none_or(|last| step - last >= 7), "{seed}");
                }
                last_alert = Some(step);
                match e.bbox {
                    Some(_) => t.boxed.push(step),
                    None => t.settled.push(step),
                }
            }
        }
        for t in &trips {
            let name = format!("seed {seed}, vehicle {}", t.car.id);
            let first = t.boxed.iter().chain(&t.settled).min();
            // `decided` is at the latest its final.
            let due = t.plain.first().max(t.decided.as_ref());
            if !cooldown && !t.plain.is_empty() {
                if !allows {
                    assert!(first <= due && first.is_some(), "{name}: {first:?} {due:?}");
                } else if t.car.value != Some(Allow) {
                    assert!(first.is_some(), "{name}: lost");
                }
                both += 1;
            }
            settled += t.settled.len();
            // One for the hold, and one for each match that ended.
            assert!(t.settled.len() <= 1 + t.expiries, "{name}: settled twice");
            assert!(t.suppressed <= usize::from(allows), "{name}");
            if t.car.epoch.is_some() {
                assert!(t.boxed.len() + t.settled.len() <= t.epochs, "{name}");
            } else if object {
                assert!(t.boxed.len() + t.settled.len() <= 1, "{name}");
            } else if !cooldown {
                // On a frame, only where the plain rule alerts as well.
                assert!(t.boxed.iter().all(|s| t.plain.contains(s)), "{name}");
            }
        }
    }
    assert!(
        both > 300 && late > 20 && settled > 100,
        "{both} {late} {settled}"
    );
}

/// A vehicle that is never pending and on no list: the clause changes
/// nothing, in view and when it leaves.
#[test]
fn a_marked_rule_decides_an_unlisted_vehicle_like_the_rule_without_the_clause() {
    let mut rules = [Vec::new(), Vec::new()];
    for v in 0..6u32 {
        let mut r = rule(&format!("r{v}"), "object.confidence >= 0.6");
        let d = &mut r.debounce;
        match v {
            0 => {}
            1 => d.cooldown_ms = 700,
            2 => d.consecutive_frames = 3,
            3 => d.alert_scope = AlertScope::Object,
            4 => {
                d.alert_scope = AlertScope::Object;
                d.realert_after_ms = 2_000;
                d.consecutive_frames = 2;
            }
            _ => r.gates.zones = Some(vec!["left".into()]),
        }
        rules[0].push(r.clone());
        r.predicate.when += " && object.attributes['plate_list'] != 'allow'";
        rules[1].push(r);
    }
    let mut below = dice(5);
    let [mut plain, mut marked] = rules.map(|r| Scene::new(&r));
    let mut fired = 0;
    for step in 0..2_000i64 {
        let ms = step * 110;
        let cars: Vec<Car> = (0..4u64)
            .filter_map(|slot| {
                let life = 20 + 13 * slot as i64;
                let (nth, age) = (step / life, step % life);
                let c = Car {
                    id: slot * 1_000 + nth as u64,
                    born: nth * life * 110,
                    conf: 0.4 + below(60) as f32 / 100.0,
                    x: below(70) as f32,
                    coasting: below(6) == 0,
                    hidden: below(12) == 0,
                    epoch: (slot == 3).then_some(age as u64 / 25),
                    ..car(Unlisted)
                };
                (below(10) != 0).then_some(c)
            })
            .collect();
        let gone: Vec<_> = (0..4u64)
            .filter(|&slot| step > 0 && step % (20 + 13 * slot as i64) == 0)
            .map(|slot| {
                let nth = step / (20 + 13 * slot as i64) - 1;
                (slot * 1_000 + nth as u64, Some(Unlisted))
            })
            .collect();
        let events = |s: &mut Scene| {
            s.see(ms, &cars)
                .into_iter()
                .map(|e| (e.rule_id, e.track_id, e.frame_id, e.bbox, e.context))
                .collect::<Vec<_>>()
        };
        let want = events(&mut plain);
        fired += want.len();
        assert_eq!(events(&mut marked), want, "step {step}");
        assert_eq!(kinds(&marked.finish(ms, &gone)), NONE, "step {step}");
    }
    assert!(fired > 1_000, "{fired}");
}

/// Run with `cargo test --release -p nexus-rules time_of_a_frame -- --ignored
/// --nocapture`.
#[test]
#[ignore = "prints timings"]
fn time_of_a_frame_with_50_vehicles() {
    for (name, when, value) in [
        ("unmarked", "object.confidence >= 0.95", Unlisted),
        (
            "marked, unlisted",
            "object.confidence >= 0.95 && object.attributes['plate_list'] != 'allow'",
            Unlisted,
        ),
        (
            "marked, pending",
            "object.confidence >= 0.95 && object.attributes['plate_list'] != 'allow'",
            Pending,
        ),
        ("marked and matching, unlisted", NOT_ALLOWED, Unlisted),
        ("marked and matching, pending", NOT_ALLOWED, Pending),
    ] {
        let mut r = rule("r", when);
        r.debounce.cooldown_ms = 60_000;
        let s = Scene::new(&[r]);
        let objects: Vec<_> = (0..50)
            .map(|id| {
                let mut o = Car { id, ..car(value) }.object(1_000, 30);
                // About what the annotator and the tracker stamp.
                for i in 0..12 {
                    o.attributes
                        .insert(format!("motion.attribute_{i}").into(), "walking".into());
                }
                o
            })
            .collect();
        let frames = 200u64;
        let run = |from: u64| {
            for i in from..from + frames {
                std::hint::black_box(s.ev.evaluate(
                    1,
                    i,
                    Utc::now(),
                    s.mono(1_000),
                    &"t".into(),
                    100,
                    100,
                    &[],
                    &objects,
                ));
            }
        };
        // The best of 20 rounds: the machine may be busy.
        let best = (0..20).map(|round| {
            let start = Instant::now();
            run(round * frames);
            start.elapsed()
        });
        let us = best.min().unwrap().as_secs_f64() * 1e6 / frames as f64;
        println!("{name}: {us:.1} us per frame");
    }
}
