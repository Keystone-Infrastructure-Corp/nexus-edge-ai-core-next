//! SPEC-255: a rule that does not read `plate_list` decides as it always did.
//!
//! `golden/unmarked_rules.txt` is this scenario's output from the evaluator
//! as it was before plate lists existed. Nothing in this change may move it.
//! To record it again after a deliberate change to rule evaluation, run with
//! `UPDATE_GOLDEN=1`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use nexus_config::{AlertScope, RuleConfig, RulesBackendKind, RulesConfig, ZoneConfig};
use nexus_rules::RuleEvaluator;
use nexus_types::{BBox, TrackedObject};
use serde_json::json;

const WHENS: [(&str, &str); 5] = [
    ("vehicle", "object.label.startsWith('vehicle')"),
    (
        "person",
        "object.label == 'person' && object.confidence >= 0.6",
    ),
    // Errors on an object that does not carry the attribute.
    (
        "speed",
        "object.attributes['motion.speed_class'] == 'running'",
    ),
    ("wide", "object.box.width > 90.0 && object.age_ms >= 300"),
    ("camera", "camera.id == 2"),
];

fn rules() -> Vec<RuleConfig> {
    let mut out = Vec::new();
    for (name, when) in WHENS {
        for variant in 0..6u32 {
            let mut debounce = nexus_config::RuleDebounce {
                min_track_age_ms: 0,
                consecutive_frames: 1,
                cooldown_ms: 0,
                ..Default::default()
            };
            let mut zones = None;
            match variant {
                0 => {}
                1 => debounce.cooldown_ms = 1_500,
                2 => debounce.consecutive_frames = 3,
                3 => {
                    debounce.alert_scope = AlertScope::Object;
                    debounce.realert_after_ms = 8_000;
                }
                4 => {
                    zones = Some(vec!["left".to_string(), "gone".to_string()]);
                    debounce.min_track_age_ms = 500;
                }
                _ => {
                    debounce.alert_scope = AlertScope::Object;
                    debounce.realert_after_ms = 0;
                    debounce.consecutive_frames = 2;
                    debounce.cooldown_ms = 400;
                }
            }
            out.push(RuleConfig {
                id: format!("{name}-{variant}"),
                name: format!("{name} {variant}"),
                predicate: nexus_config::RulePredicate {
                    when: when.into(),
                    severity: ["low", "medium", "high"][variant as usize % 3].into(),
                },
                gates: nexus_config::RuleGates {
                    camera_filter: None,
                    zones,
                },
                debounce,
                enabled: true,
                sinks: Vec::new(),
                verify: variant == 2,
                talk_down: None,
            });
        }
    }
    out
}

/// A small fixed generator, so the scenario is the same on every machine.
struct Lcg(u64);
impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

/// Runs the scenario and returns one line per event.
fn run(stamp: impl Fn(&mut Lcg, &mut TrackedObject)) -> String {
    let cfg = RulesConfig {
        backend: RulesBackendKind::Cel,
        ..Default::default()
    };
    let ev = RuleEvaluator::new(&cfg, &rules()).expect("rules compile");
    let left: ZoneConfig = serde_json::from_value(json!({
        "id": "left", "name": "left", "kind": "inclusion",
        "polygon": [[0.0, 0.0], [0.5, 0.0], [0.5, 1.0], [0.0, 1.0]],
    }))
    .expect("zone");
    let wall = chrono::DateTime::parse_from_rfc3339("2030-01-02T03:04:05Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let start = Instant::now();
    let mut rng = Lcg(7);
    // Its own draws, so a stamp cannot move the scenario.
    let mut stamps = Lcg(11);
    let mut out = String::new();
    for camera in [1i64, 2] {
        let mut ms = 0u64;
        let mut frame = 0u64;
        // (x, y, width, epoch) per slot; a slot changes track id every so often.
        let mut slots: Vec<(f32, f32, f32, u64)> = (0..7)
            .map(|i| (i as f32 * 80.0, 40.0 * i as f32, 60.0 + 10.0 * i as f32, 0))
            .collect();
        for step in 0..400u64 {
            ms += 40 + rng.below(160);
            // Now and then the same frame arrives again.
            if rng.below(12) != 0 {
                frame += 1;
            }
            let detector_ran = rng.below(9) != 0;
            let mut objects = Vec::new();
            for (i, slot) in slots.iter_mut().enumerate() {
                let i = i as u64;
                slot.0 = (slot.0 + rng.below(21) as f32 - 9.0).clamp(0.0, 560.0);
                if rng.below(6) == 0 {
                    continue;
                }
                let (x, y, w) = (slot.0, slot.1, slot.2);
                let bbox = BBox {
                    x1: x,
                    y1: y,
                    x2: x + w,
                    y2: y + 50.0,
                };
                let born = step / (40 + 15 * i);
                let mut o = TrackedObject {
                    track_id: i * 100 + born,
                    label: match i {
                        0 | 1 => "person".into(),
                        2 => "animal.dog".into(),
                        _ if rng.below(5) == 0 => "vehicle.truck".into(),
                        _ => "vehicle.car".into(),
                    },
                    confidence: 0.4 + rng.below(60) as f32 / 100.0,
                    bbox,
                    detection_bbox: (rng.below(5) != 0).then_some(bbox),
                    age_frames: (step % (40 + 15 * i)) as u32,
                    age_ms: (step % (40 + 15 * i)) * 110,
                    attributes: Default::default(),
                };
                if rng.below(3) != 0 {
                    let speed = ["running", "walking"][rng.below(2) as usize];
                    o.attributes
                        .insert("motion.speed_class".into(), json!(speed));
                }
                if i == 5 {
                    if rng.below(40) == 0 {
                        slot.3 += 1;
                    }
                    o.attributes
                        .insert("tracker.static_alert_epoch".into(), json!(slot.3));
                }
                if i == 6 && rng.below(4) == 0 {
                    o.attributes.insert("tracker.is_static".into(), json!(true));
                }
                stamp(&mut stamps, &mut o);
                objects.push(o);
            }
            for e in ev.evaluate_frame(
                detector_ran,
                camera,
                frame,
                wall + chrono::Duration::milliseconds(ms as i64),
                start + Duration::from_millis(ms),
                &String::new(),
                640,
                360,
                std::slice::from_ref(&left),
                &objects,
            ) {
                let b = e.bbox.expect("box");
                writeln!(
                    out,
                    "{camera} {} {} {} {} {} {:?} {:.0},{:.0},{:.0},{:.0} {}",
                    e.frame_id,
                    e.captured_at.format("%H:%M:%S%.3f"),
                    e.rule_id,
                    e.track_id.unwrap(),
                    e.label,
                    e.severity,
                    b.x1,
                    b.y1,
                    b.x2,
                    b.y2,
                    serde_json::to_string(&e.context).unwrap(),
                )
                .unwrap();
            }
        }
    }
    out
}

/// `camera rule events digest` per camera and rule, in order. The digest is
/// FNV-1a over that rule's event lines.
fn digest(events: &str) -> String {
    let mut rows: std::collections::BTreeMap<(String, String), (u32, u64)> = Default::default();
    for line in events.lines() {
        let mut f = line.split(' ');
        let camera = f.next().unwrap().to_string();
        let rule = f.nth(2).unwrap().to_string();
        let (n, h) = rows
            .entry((camera, rule))
            .or_insert((0, 0xcbf2_9ce4_8422_2325));
        *n += 1;
        for b in line.bytes() {
            *h = (*h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    rows.iter()
        .map(|((camera, rule), (n, h))| format!("{camera} {rule} {n} {h:016x}\n"))
        .collect()
}

#[test]
fn rules_that_do_not_read_plate_list_decide_as_before() {
    let got = digest(&run(|_, _| {}));
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/golden/unmarked_rules.txt"
    );
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(path, &got).unwrap();
    }
    assert_eq!(got, std::fs::read_to_string(path).unwrap());
}

/// The three keys sit between `confidence` and `rule_name`.
fn without_plate_keys(line: &str) -> String {
    match (line.find(",\"plate_list"), line.find(",\"rule_name\"")) {
        (Some(from), Some(to)) => format!("{}{}\n", &line[..from], &line[to..]),
        _ => format!("{line}\n"),
    }
}

/// A plate state on any vehicle changes what an event says, never whether or
/// when one is raised.
#[test]
fn a_plate_state_does_not_move_a_rule_that_does_not_read_it() {
    use nexus_rules::PlateListValue::{Allow, Pending, Unlisted, Unreadable, Watch};
    let events = run(|rng, o| {
        if o.label.starts_with("vehicle") {
            let value = [Pending, Allow, Watch, Unlisted, Unreadable][rng.below(5) as usize];
            let list = uuid::Uuid::from_u128(u128::from(rng.below(3)));
            nexus_rules::stamp_plate_list(o, value, Some(list), rng.below(2) == 0);
        }
    });
    assert!(events.contains("\"plate_list\":\"allow\",\"plate_list_id\":\""));
    assert!(!events.contains("pending"));
    let events: String = events.lines().map(without_plate_keys).collect();
    assert!(!events.contains("plate_list"));
    assert_eq!(digest(&events), include_str!("golden/unmarked_rules.txt"));
}
