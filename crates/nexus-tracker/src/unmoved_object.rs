//! SPEC-263, SPEC-273 never-moved filter.
//!
//! Marks a track static ([`STATIC_ATTRIBUTE_KEY`], with
//! [`STATIC_REASON_ATTRIBUTE_KEY`] = [`NEVER_MOVED_REASON`]) once it has
//! stayed on its first detection box for the whole allowance. A track that
//! ever leaves that box has moved, and is never marked again. A person has
//! left it when the overlap drops under `min_iou`; anything else when its box
//! shifts, not when it only changes size. Runs on every camera, after the
//! parking-lot [`crate::StaticObjectFilter`], and only ever writes `true`, so
//! it cannot undo that filter's verdict.
//!
//! A `person` whose detections average `person_keep_confidence` or more is
//! not marked while they do, and leaves nothing in the memory.
//!
//! A track that ends without having moved leaves its first box and its time
//! there in memory. A track of the same label born on nearly the same box
//! starts with that time, so a fixture whose track keeps breaking still uses
//! up one allowance, and is marked at birth from then on.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use nexus_config::UnmovedObjectConfig;
use nexus_types::{BBox, Frame, TrackId, TrackedObject};
use serde_json::Value;
use tracing::info;

use crate::static_object::{is_object_static, DEFAULT_STALE_TRACK_FRAMES, STATIC_ATTRIBUTE_KEY};

pub const STATIC_REASON_ATTRIBUTE_KEY: &str = "tracker.static_reason";
pub const NEVER_MOVED_REASON: &str = "never_moved";

/// Remembered boxes per camera; the least recently seen is dropped first.
const MEMORY_CAP: usize = 32;

/// Shift of both opposite edges, as a share of the box, that moves anything
/// but a person.
const MOVED_SHIFT: f32 = 0.2;

/// Overlap with the first box at or under which anything but a person has
/// moved. Catches one leaving with a side pinned to the frame edge.
const MOVED_IOU: f32 = 0.5;

/// Tracks marked on this frame, and those marked for the first time.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct UnmovedVerdicts {
    pub marked: u32,
    pub newly_marked: u32,
}

struct TrackState {
    label: String,
    first_box: BBox,
    first_age_ms: u64,
    last_age_ms: u64,
    /// Sum and count of the confidences of its detections so far.
    confidence_sum: f64,
    detections: u32,
    /// Time earlier tracks had spent on its first box when it was born.
    carried_ms: u64,
    /// Its own time on that box, up to its last detection.
    still_ms: u64,
    /// How much of `still_ms` the memory already holds.
    banked_ms: u64,
    moved: bool,
    /// Has been marked, even if a risen average has since released it.
    marked: bool,
    /// Classified-frame count and capture stamp of the last frame that
    /// emitted this track.
    last_frame: u64,
    last_mono: Instant,
}

impl TrackState {
    fn avg_confidence(&self) -> f64 {
        self.confidence_sum / f64::from(self.detections)
    }

    /// A person the detector is sure enough about is never ignored.
    fn kept(&self, cfg: &UnmovedObjectConfig) -> bool {
        self.label == "person" && self.avg_confidence() >= f64::from(cfg.person_keep_confidence)
    }
}

struct Remembered {
    label: String,
    bbox: BBox,
    /// Time tracks that never moved have spent on the box.
    still_ms: u64,
    last_seen: Instant,
}

impl Remembered {
    fn is_spot_of(&self, label: &str, bbox: &BBox, min_iou: f32) -> bool {
        self.label == label && self.bbox.iou(bbox) >= min_iou
    }
}

pub struct UnmovedObjectFilter {
    cfg: UnmovedObjectConfig,
    tracks: HashMap<TrackId, TrackState>,
    memory: Vec<Remembered>,
    frames: u64,
}

impl UnmovedObjectFilter {
    pub fn new(cfg: UnmovedObjectConfig) -> Self {
        Self {
            cfg,
            tracks: HashMap::new(),
            memory: Vec::new(),
            frames: 0,
        }
    }

    pub fn name(&self) -> &'static str {
        "unmoved_object"
    }

    pub fn classify(&mut self, frame: &Frame, objects: &mut [TrackedObject]) -> UnmovedVerdicts {
        let mut verdicts = UnmovedVerdicts::default();
        if !self.cfg.enabled {
            return verdicts;
        }
        self.frames += 1;
        let now = frame.captured_mono;
        let min_iou = self.cfg.min_iou;
        let ttl = Duration::from_secs(u64::from(self.cfg.memory_ttl_secs));
        let after_ms = f64::from(self.cfg.after_secs) * 1000.0;

        self.memory
            .retain(|m| now.saturating_duration_since(m.last_seen) <= ttl);

        // A track no longer emitted, or whose id is back on a younger track,
        // has ended: settle its time on its first box, once, on the first
        // frame it is missing. Done before any newborn is classified, so a
        // replacement born on this same frame inherits.
        let frames = self.frames;
        for (id, s) in &mut self.tracks {
            if s.last_frame + 1 == frames
                && !s.moved
                && !objects
                    .iter()
                    .any(|o| o.track_id == *id && o.age_ms >= s.last_age_ms)
            {
                if s.kept(&self.cfg) {
                    withdraw(&mut self.memory, &self.cfg, s);
                } else {
                    remember(&mut self.memory, &self.cfg, s);
                }
            }
        }

        for o in objects.iter_mut() {
            // A younger track under a known id is a new object.
            if self
                .tracks
                .get(&o.track_id)
                .is_some_and(|s| o.age_ms < s.last_age_ms)
            {
                self.tracks.remove(&o.track_id);
            }
            let state = match self.tracks.entry(o.track_id) {
                Entry::Occupied(e) => {
                    let s = e.into_mut();
                    s.last_frame = self.frames;
                    s.last_mono = now;
                    s.last_age_ms = o.age_ms;
                    // A skipped frame (predicted box only) changes nothing.
                    if let Some(b) = o.detection_bbox {
                        s.confidence_sum += f64::from(o.confidence);
                        s.detections += 1;
                        s.still_ms = o.age_ms.saturating_sub(s.first_age_ms);
                        if !s.moved && has_moved(&s.label, &s.first_box, &b, min_iou) {
                            s.moved = true;
                            if s.marked {
                                self.memory
                                    .retain(|m| !m.is_spot_of(&s.label, &s.first_box, min_iou));
                            } else {
                                withdraw(&mut self.memory, &self.cfg, s);
                            }
                        }
                    }
                    s
                }
                Entry::Vacant(e) => {
                    let Some(b) = o.detection_bbox else {
                        continue;
                    };
                    let label = o.label.to_lowercase();
                    let carried_ms = self
                        .memory
                        .iter()
                        .filter(|m| m.is_spot_of(&label, &b, min_iou))
                        .map(|m| m.still_ms)
                        .max()
                        .unwrap_or(0);
                    e.insert(TrackState {
                        label,
                        first_box: b,
                        first_age_ms: o.age_ms,
                        last_age_ms: o.age_ms,
                        confidence_sum: f64::from(o.confidence),
                        detections: 1,
                        carried_ms,
                        still_ms: 0,
                        banked_ms: 0,
                        moved: false,
                        marked: false,
                        last_frame: self.frames,
                        last_mono: now,
                    })
                }
            };
            if state.moved || state.kept(&self.cfg) {
                continue;
            }
            let newly = !state.marked
                && o.detection_bbox.is_some()
                && (state.carried_ms + state.still_ms) as f64 >= after_ms;
            state.marked |= newly;
            if !state.marked {
                continue;
            }
            verdicts.marked += 1;
            if newly {
                verdicts.newly_marked += 1;
                let b = state.first_box;
                info!(
                    camera_id = frame.camera_id,
                    label = %o.label,
                    x1 = b.x1.round(),
                    y1 = b.y1.round(),
                    x2 = b.x2.round(),
                    y2 = b.y2.round(),
                    inherited = state.carried_ms as f64 >= after_ms,
                    avg_confidence = (state.avg_confidence() * 1000.0).round() / 1000.0,
                    "track marked static: never moved"
                );
            }
            // Leave a parking-lot mark as it is, without our reason.
            if !is_object_static(o) {
                o.attributes
                    .insert(STATIC_ATTRIBUTE_KEY.into(), Value::Bool(true));
                o.attributes.insert(
                    STATIC_REASON_ATTRIBUTE_KEY.into(),
                    Value::String(NEVER_MOVED_REASON.into()),
                );
            }
        }

        // An ended track's state is kept for the stale margin so a recycled
        // id is still recognised by its age.
        self.tracks
            .retain(|_, s| frames - s.last_frame <= DEFAULT_STALE_TRACK_FRAMES);
        verdicts
    }
}

/// Whether the box `now` shows the track has left its first box. A person's
/// overlap is enough; anything else has to shift, because its box also
/// changes size while it stands still (a shadow, a reflection).
fn has_moved(label: &str, first: &BBox, now: &BBox, min_iou: f32) -> bool {
    let iou = first.iou(now);
    // A box or an overlap that is not a number cannot show the box stayed.
    // The overlap of a box with one such side can still be a number.
    let sides = [first, now].map(|b| b.x1 + b.y1 + b.x2 + b.y2);
    if iou.is_nan() || sides.iter().any(|s| s.is_nan()) {
        return true;
    }
    if label == "person" {
        return iou < min_iou;
    }
    // Both opposite edges shifted by at least MOVED_SHIFT of the larger box.
    let shifted =
        |low: f32, high: f32, size: f32| low.abs().min(high.abs()) >= MOVED_SHIFT * size.max(1.0);
    iou <= MOVED_IOU
        || shifted(
            now.x1 - first.x1,
            now.x2 - first.x2,
            first.width().max(now.width()),
        )
        || shifted(
            now.y1 - first.y1,
            now.y2 - first.y2,
            first.height().max(now.height()),
        )
}

/// Adds the track's time to its first box, less what an earlier gap in the
/// track already added.
fn remember(memory: &mut Vec<Remembered>, cfg: &UnmovedObjectConfig, s: &mut TrackState) {
    let total = s.carried_ms + s.still_ms;
    // A track seen once has no time to leave and takes no place.
    if cfg.memory_ttl_secs == 0 || total == 0 {
        return;
    }
    let added = s.still_ms - s.banked_ms;
    s.banked_ms = s.still_ms;
    if let Some(m) = memory
        .iter_mut()
        .find(|m| m.is_spot_of(&s.label, &s.first_box, cfg.min_iou))
    {
        m.still_ms = (m.still_ms + added).max(total);
        m.last_seen = m.last_seen.max(s.last_mono);
        return;
    }
    memory.push(Remembered {
        label: s.label.clone(),
        bbox: s.first_box,
        still_ms: total,
        last_seen: s.last_mono,
    });
    if memory.len() > MEMORY_CAP {
        if let Some(oldest) = memory
            .iter()
            .enumerate()
            .min_by_key(|(_, m)| m.last_seen)
            .map(|(i, _)| i)
        {
            memory.swap_remove(oldest);
        }
    }
}

/// Takes back the time the track added at an earlier gap: it has moved, or
/// turned out to be a person.
fn withdraw(memory: &mut Vec<Remembered>, cfg: &UnmovedObjectConfig, s: &mut TrackState) {
    let added = std::mem::take(&mut s.banked_ms);
    if added == 0 {
        return;
    }
    if let Some(i) = memory
        .iter()
        .position(|m| m.is_spot_of(&s.label, &s.first_box, cfg.min_iou))
    {
        memory[i].still_ms = memory[i].still_ms.saturating_sub(added);
        if memory[i].still_ms == 0 {
            memory.swap_remove(i);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::static_object::{is_object_static, STATIC_ATTRIBUTE_KEY};
    use chrono::Utc;
    use nexus_types::{BBox, PixelFormat, TrackId};
    use serde_json::Value;
    use std::sync::{Arc, LazyLock};
    use std::time::{Duration, Instant};

    const FULL: BBox = BBox {
        x1: 0.0,
        y1: 0.0,
        x2: 512.0,
        y2: 288.0,
    };

    fn bx(x1: f32, y1: f32, x2: f32, y2: f32) -> BBox {
        BBox { x1, y1, x2, y2 }
    }

    /// A 512 by 288 analysis frame captured `sec` seconds after a fixed start.
    fn frame(sec: u64) -> Frame {
        static T0: LazyLock<Instant> = LazyLock::new(Instant::now);
        Frame {
            camera_id: 7,
            frame_id: sec,
            captured_at: Utc::now(),
            captured_mono: *T0 + Duration::from_secs(sec),
            width: 512,
            height: 288,
            format: PixelFormat::Rgb24,
            data: Arc::new(vec![]),
            trace_id: String::new(),
        }
    }

    /// A track of `age_secs`, detected on this frame at `b`.
    fn seen(id: TrackId, label: &str, b: BBox, age_secs: u64) -> TrackedObject {
        TrackedObject {
            track_id: id,
            label: label.into(),
            confidence: 0.6,
            bbox: b,
            detection_bbox: Some(b),
            age_frames: age_secs as u32 + 1,
            age_ms: age_secs * 1000,
            attributes: Default::default(),
        }
    }

    /// The same track on a frame the detector skipped: a predicted box only.
    fn predicted(id: TrackId, label: &str, b: BBox, age_secs: u64) -> TrackedObject {
        TrackedObject {
            detection_bbox: None,
            ..seen(id, label, b, age_secs)
        }
    }

    /// The full frame, shrunk by up to 4 px a side as `sec` advances.
    fn jittered_full(sec: u64) -> BBox {
        let j = (sec % 5) as f32;
        bx(j, 4.0 - j, 512.0 - j, 288.0 - (4.0 - j))
    }

    fn filter() -> UnmovedObjectFilter {
        UnmovedObjectFilter::new(UnmovedObjectConfig::default())
    }

    fn run(f: &mut UnmovedObjectFilter, sec: u64, objs: Vec<TrackedObject>) -> Vec<TrackedObject> {
        let mut objs = objs;
        f.classify(&frame(sec), &mut objs);
        objs
    }

    fn one(f: &mut UnmovedObjectFilter, sec: u64, o: TrackedObject) -> TrackedObject {
        run(f, sec, vec![o]).remove(0)
    }

    fn is_never_moved(o: &TrackedObject) -> bool {
        is_object_static(o)
            && o.attributes.get(STATIC_REASON_ATTRIBUTE_KEY)
                == Some(&Value::String("never_moved".into()))
    }

    /// Runs track `id` on a jittering full-frame box, one frame a second,
    /// from `start` for `secs` seconds of its age. Returns the last output.
    fn fixture(
        f: &mut UnmovedObjectFilter,
        id: TrackId,
        start: u64,
        secs: u64,
    ) -> Option<TrackedObject> {
        let mut last = None;
        for age in 0..=secs {
            last = Some(one(
                f,
                start + age,
                seen(id, "vehicle.car", jittered_full(age), age),
            ));
        }
        last
    }

    #[test]
    fn a_box_that_never_moves_is_marked_after_the_allowance() {
        let mut f = filter();
        for age in 0..=119 {
            let mut objs = vec![seen(1, "vehicle.car", jittered_full(age), age)];
            let v = f.classify(&frame(age), &mut objs);
            assert!(!is_object_static(&objs[0]), "marked early at {age} s");
            assert_eq!(v, UnmovedVerdicts::default());
        }
        let mut objs = vec![seen(1, "vehicle.car", jittered_full(120), 120)];
        let v = f.classify(&frame(120), &mut objs);
        assert!(is_never_moved(&objs[0]), "not marked at 120 s");
        assert_eq!(
            v,
            UnmovedVerdicts {
                marked: 1,
                newly_marked: 1
            }
        );
        let mut objs = vec![seen(1, "vehicle.car", jittered_full(121), 121)];
        let v = f.classify(&frame(121), &mut objs);
        assert!(is_never_moved(&objs[0]), "a mark holds on the next frame");
        assert_eq!(
            v,
            UnmovedVerdicts {
                marked: 1,
                newly_marked: 0
            }
        );
    }

    #[test]
    fn a_track_that_arrives_and_stops_is_never_marked() {
        let mut f = filter();
        // Born at the left edge, crosses to the middle in 30 s, then stays.
        for age in 0..=1800u64 {
            let x = (age.min(30) as f32) * 7.5;
            let o = one(
                &mut f,
                age,
                seen(1, "vehicle.car", bx(x, 100.0, x + 60.0, 160.0), age),
            );
            assert!(!is_object_static(&o), "an arrival was marked at {age} s");
        }
    }

    #[test]
    fn a_marked_track_that_moves_is_unmarked_for_good() {
        let mut f = filter();
        let o = fixture(&mut f, 1, 0, 130).unwrap();
        assert!(is_never_moved(&o));
        // Leaves: the box now covers the left half only (IoU 0.5).
        let o = one(
            &mut f,
            131,
            seen(1, "vehicle.car", bx(0.0, 0.0, 256.0, 288.0), 131),
        );
        assert!(!is_object_static(&o), "a track that moved stays marked");
        // Back on its first box for ten minutes: never marked again.
        for age in 132..=732 {
            let o = one(&mut f, age, seen(1, "vehicle.car", FULL, age));
            assert!(!is_object_static(&o), "re-marked at {age} s");
        }
    }

    #[test]
    fn a_recycled_track_id_starts_from_nothing() {
        let mut f = filter();
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        // The id comes back younger, on a normal-sized box elsewhere.
        let elsewhere = bx(200.0, 100.0, 260.0, 160.0);
        let o = one(&mut f, 131, seen(1, "vehicle.car", elsewhere, 0));
        assert!(!is_object_static(&o), "a recycled id inherited the mark");
        for age in 1..=119 {
            let o = one(&mut f, 131 + age, seen(1, "vehicle.car", elsewhere, age));
            assert!(!is_object_static(&o), "marked early at {age} s");
        }
        // Its own first box and its own allowance: not "moved" off the old one.
        let o = one(&mut f, 251, seen(1, "vehicle.car", elsewhere, 120));
        assert!(
            is_never_moved(&o),
            "the new object was not given its own allowance"
        );
    }

    #[test]
    fn a_skipped_frame_neither_moves_the_track_nor_sets_its_first_box() {
        let mut f = filter();
        // First sighting is a skipped frame whose predicted box is elsewhere.
        let o = one(
            &mut f,
            0,
            predicted(1, "vehicle.car", bx(0.0, 0.0, 60.0, 60.0), 0),
        );
        assert!(!is_object_static(&o));
        for age in 1..=121 {
            // Every third frame is skipped with a wildly predicted box.
            let o = if age % 3 == 0 {
                predicted(1, "vehicle.car", bx(300.0, 0.0, 360.0, 60.0), age)
            } else {
                seen(1, "vehicle.car", jittered_full(age), age)
            };
            let o = one(&mut f, age, o);
            // First box and age are from age 1, so the mark lands at 121 s.
            assert_eq!(is_object_static(&o), age == 121, "at {age} s");
        }
        // A skipped frame on a marked track keeps the mark.
        let o = one(
            &mut f,
            122,
            predicted(1, "vehicle.car", bx(300.0, 0.0, 360.0, 60.0), 122),
        );
        assert!(is_never_moved(&o), "a skipped frame unmarked the track");
    }

    #[test]
    fn a_track_born_where_a_fixture_was_is_marked_at_birth() {
        let mut f = filter();
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        run(&mut f, 131, vec![]); // the fixture's track has ended
        let mut objs = vec![
            seen(2, "Vehicle.Car", jittered_full(3), 0),
            seen(3, "person", FULL, 0),
        ];
        let v = f.classify(&frame(140), &mut objs);
        assert!(
            is_never_moved(&objs[0]),
            "same label, same box: not marked at birth"
        );
        assert!(
            !is_object_static(&objs[1]),
            "another label was marked at birth"
        );
        assert_eq!(
            v,
            UnmovedVerdicts {
                marked: 1,
                newly_marked: 1
            }
        );
    }

    #[test]
    fn a_replacement_born_on_the_frame_its_fixture_ends_is_marked_at_birth() {
        let mut f = filter();
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        // No empty frame between: the old id is gone and a new one is on its box.
        let o = one(&mut f, 131, seen(2, "vehicle.car", jittered_full(1), 0));
        assert!(is_never_moved(&o), "the replacement got a fresh allowance");
    }

    #[test]
    fn a_remembered_frame_sized_box_does_not_hide_a_normal_sized_track() {
        let mut f = filter();
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        run(&mut f, 131, vec![]);
        let o = one(
            &mut f,
            140,
            seen(2, "vehicle.car", bx(200.0, 100.0, 300.0, 180.0), 0),
        );
        assert!(
            !is_object_static(&o),
            "a normal-sized car was hidden by memory"
        );
    }

    #[test]
    fn a_remembered_box_expires() {
        let mut f = filter();
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        run(&mut f, 131, vec![]);
        // Last seen at 130 s; the memory lasts 86400 s.
        let o = one(&mut f, 130 + 86_401, seen(2, "vehicle.car", FULL, 0));
        assert!(
            !is_object_static(&o),
            "an expired box still marked at birth"
        );

        let mut f = filter();
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        run(&mut f, 131, vec![]);
        let o = one(&mut f, 130 + 86_400, seen(2, "vehicle.car", FULL, 0));
        assert!(
            is_never_moved(&o),
            "a box still within its memory was not matched"
        );
    }

    #[test]
    fn a_zero_memory_ttl_remembers_nothing() {
        let mut f = UnmovedObjectFilter::new(UnmovedObjectConfig {
            memory_ttl_secs: 0,
            ..UnmovedObjectConfig::default()
        });
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        run(&mut f, 131, vec![]);
        let o = one(&mut f, 132, seen(2, "vehicle.car", FULL, 0));
        assert!(!is_object_static(&o));
    }

    #[test]
    fn a_fixture_that_moves_is_forgotten() {
        let mut f = filter();
        assert!(is_never_moved(&fixture(&mut f, 1, 0, 130).unwrap()));
        run(&mut f, 131, vec![]);
        let o = one(&mut f, 140, seen(2, "vehicle.car", FULL, 0));
        assert!(is_never_moved(&o));
        let o = one(
            &mut f,
            141,
            seen(2, "vehicle.car", bx(0.0, 0.0, 256.0, 288.0), 1),
        );
        assert!(
            !is_object_static(&o),
            "an inherited track that moved stays marked"
        );
        run(&mut f, 142, vec![]);
        let o = one(&mut f, 150, seen(3, "vehicle.car", FULL, 0));
        assert!(
            !is_object_static(&o),
            "a box whose track moved is still remembered"
        );
    }

    #[test]
    fn the_memory_keeps_the_32_most_recently_seen_boxes() {
        let mut f = UnmovedObjectFilter::new(UnmovedObjectConfig {
            person_keep_confidence: 1.0,
            ..UnmovedObjectConfig::default()
        });
        let cell = |k: u64| {
            let (col, row) = ((k % 17) as f32, (k / 17) as f32);
            bx(col * 30.0, row * 30.0, col * 30.0 + 20.0, row * 30.0 + 20.0)
        };
        run(
            &mut f,
            0,
            (0..33).map(|k| seen(k + 1, "person", cell(k), 0)).collect(),
        );
        // Track k is last seen at 120 + k s, so track 0 is the oldest.
        for k in 0..33u64 {
            let objs = run(
                &mut f,
                120 + k,
                (k..33)
                    .map(|j| seen(j + 1, "person", cell(j), 120 + k))
                    .collect(),
            );
            assert!(objs.iter().all(is_never_moved));
        }
        run(&mut f, 200, vec![]);
        let objs = run(
            &mut f,
            201,
            vec![
                seen(100, "person", cell(0), 0),
                seen(101, "person", cell(1), 0),
            ],
        );
        assert!(
            !is_object_static(&objs[0]),
            "the oldest box was kept past the cap"
        );
        assert!(is_never_moved(&objs[1]), "a box within the cap was dropped");
    }

    #[test]
    fn a_parking_lot_mark_is_left_without_a_reason() {
        let mut f = filter();
        for age in 0..=120 {
            let mut o = seen(1, "vehicle.car", FULL, age);
            o.attributes
                .insert(STATIC_ATTRIBUTE_KEY.into(), Value::Bool(true));
            let o = one(&mut f, age, o);
            assert!(is_object_static(&o));
            assert!(!o.attributes.contains_key(STATIC_REASON_ATTRIBUTE_KEY));
        }
    }

    /// A box that is not a number cannot be shown to overlap the first box,
    /// so it counts as movement rather than hiding the track.
    #[test]
    fn a_box_that_is_not_a_number_counts_as_moved() {
        let nan = bx(f32::NAN, 0.0, 512.0, 288.0);
        // A later detection box is NaN.
        let mut f = filter();
        for age in 0..=130 {
            let b = if age == 60 { nan } else { FULL };
            let o = one(&mut f, age, seen(1, "vehicle.car", b, age));
            assert!(!is_object_static(&o), "later NaN box: marked at {age} s");
        }
        // The first detection box is NaN.
        let mut f = filter();
        for age in 0..=130 {
            let b = if age == 0 { nan } else { FULL };
            let o = one(&mut f, age, seen(1, "vehicle.car", b, age));
            assert!(!is_object_static(&o), "first NaN box: marked at {age} s");
        }
        // Infinitely wide boxes: their IoU is NaN (inf + inf - inf).
        let wide = bx(f32::NEG_INFINITY, 0.0, f32::INFINITY, 288.0);
        assert!(wide.iou(&wide).is_nan());
        let mut f = filter();
        for age in 0..=130 {
            let o = one(&mut f, age, seen(1, "vehicle.car", wide, age));
            assert!(!is_object_static(&o), "NaN overlap: marked at {age} s");
        }
    }

    #[test]
    fn disabled_marks_nothing() {
        let mut f = UnmovedObjectFilter::new(UnmovedObjectConfig {
            enabled: false,
            ..UnmovedObjectConfig::default()
        });
        let o = fixture(&mut f, 1, 0, 600).unwrap();
        assert!(!is_object_static(&o));
        assert!(o.attributes.is_empty());
    }

    /// The same object at another confidence.
    fn at(confidence: f32, o: TrackedObject) -> TrackedObject {
        TrackedObject { confidence, ..o }
    }

    const STANDING: BBox = BBox {
        x1: 200.0,
        y1: 80.0,
        x2: 250.0,
        y2: 200.0,
    };

    /// Runs `person` track `id` on one box at `confidence`, one frame a
    /// second from `start`, for `secs` seconds of its age, then ends it.
    fn stood(f: &mut UnmovedObjectFilter, id: TrackId, confidence: f32, start: u64, secs: u64) {
        for age in 0..=secs {
            let o = seen(id, "person", STANDING, age);
            one(f, start + age, at(confidence, o));
        }
        run(f, start + secs + 1, vec![]);
    }

    #[test]
    fn a_confident_person_who_never_moves_is_never_marked() {
        for confidence in [0.5, 0.6] {
            let mut f = filter();
            for age in 0..=600 {
                let mut objs = vec![at(confidence, seen(1, "person", STANDING, age))];
                let v = f.classify(&frame(age), &mut objs);
                assert!(
                    !is_object_static(&objs[0]),
                    "{confidence}: marked at {age} s"
                );
                assert_eq!(v, UnmovedVerdicts::default());
            }
        }
    }

    #[test]
    fn a_zero_keep_confidence_protects_every_person() {
        let mut f = UnmovedObjectFilter::new(UnmovedObjectConfig {
            person_keep_confidence: 0.0,
            ..UnmovedObjectConfig::default()
        });
        for age in 0..=600 {
            let o = one(&mut f, age, at(0.1, seen(1, "person", STANDING, age)));
            assert!(!is_object_static(&o), "marked at {age} s");
        }
    }

    #[test]
    fn a_confident_person_on_a_remembered_box_is_not_marked_at_birth() {
        let mut f = filter();
        stood(&mut f, 1, 0.3, 0, 130);
        for age in 0..=600 {
            let o = one(&mut f, 140 + age, seen(2, "person", STANDING, age));
            assert!(!is_object_static(&o), "marked at {age} s");
        }
        run(&mut f, 741, vec![]);
        // The false object that left the box is still known there.
        let o = one(&mut f, 750, at(0.3, seen(3, "person", STANDING, 0)));
        assert!(is_never_moved(&o), "the remembered box was lost");
    }

    /// The average is over every detection: 121 at 0.25 need 121 at 0.75.
    #[test]
    fn a_faint_person_is_marked_and_released_when_the_average_rises() {
        let mut f = filter();
        let mut newly = 0;
        for age in 0..=242 {
            let c = if (121..=241).contains(&age) {
                0.75
            } else {
                0.25
            };
            let mut objs = vec![at(c, seen(1, "person", STANDING, age))];
            newly += f.classify(&frame(age), &mut objs).newly_marked;
            // Under 0.5 again at 242 s: marked again, but not counted twice.
            let marked = (120..=240).contains(&age) || age == 242;
            assert_eq!(is_never_moved(&objs[0]), marked, "at {age} s");
        }
        assert_eq!(newly, 1);
    }

    #[test]
    fn a_predicted_frame_does_not_change_the_average() {
        // Predicted frames repeat a confidence the detector did not report.
        for (detected, on_predicted, marked) in [(0.4, 1.0, true), (0.6, 0.1, false)] {
            let mut f = filter();
            for age in 0..=120 {
                let o = if age % 2 == 0 {
                    at(detected, seen(1, "person", STANDING, age))
                } else {
                    at(on_predicted, predicted(1, "person", STANDING, age))
                };
                let o = one(&mut f, age, o);
                assert_eq!(is_object_static(&o), marked && age == 120, "at {age} s");
            }
        }
    }

    #[test]
    fn a_confident_person_leaves_no_memory() {
        let mut f = filter();
        stood(&mut f, 1, 0.6, 0, 300);
        for age in 0..=120 {
            let o = one(&mut f, 310 + age, at(0.3, seen(2, "person", STANDING, age)));
            assert_eq!(is_object_static(&o), age == 120, "at {age} s");
        }
    }

    /// Runs a car on the full frame for `secs` seconds of its age from
    /// `start`, then ends it.
    fn parked(f: &mut UnmovedObjectFilter, id: TrackId, start: u64, secs: u64) {
        fixture(f, id, start, secs);
        run(f, start + secs + 1, vec![]);
    }

    /// Runs a new track on box `b` from `start` and returns the age at which
    /// it is marked.
    fn marked_at(
        f: &mut UnmovedObjectFilter,
        id: TrackId,
        label: &str,
        b: BBox,
        start: u64,
    ) -> Option<u64> {
        (0..=300).find(|&age| {
            let o = at(0.3, seen(id, label, b, age));
            is_never_moved(&one(f, start + age, o))
        })
    }

    #[test]
    fn time_on_a_spot_adds_up_across_tracks() {
        let mut f = filter();
        parked(&mut f, 1, 0, 50);
        parked(&mut f, 2, 100, 50);
        assert_eq!(marked_at(&mut f, 3, "vehicle.car", FULL, 200), Some(20));
    }

    #[test]
    fn a_recycled_track_id_adds_the_time_of_the_track_before_it() {
        let mut f = filter();
        fixture(&mut f, 1, 0, 50);
        assert_eq!(marked_at(&mut f, 1, "vehicle.car", FULL, 51), Some(70));
    }

    #[test]
    fn another_label_or_another_place_starts_from_zero() {
        let elsewhere = bx(200.0, 100.0, 300.0, 180.0);
        for (label, b) in [("vehicle.truck", FULL), ("vehicle.car", elsewhere)] {
            let mut f = filter();
            parked(&mut f, 1, 0, 50);
            parked(&mut f, 2, 100, 50);
            assert_eq!(marked_at(&mut f, 3, label, b, 200), Some(120), "{label}");
        }
    }

    #[test]
    fn time_on_a_spot_expires_with_the_memory() {
        // Last seen at 50 s; the memory lasts 86400 s.
        for (gap, expected) in [(86_400, 70), (86_401, 120)] {
            let mut f = filter();
            parked(&mut f, 1, 0, 50);
            let age = marked_at(&mut f, 2, "vehicle.car", FULL, 50 + gap);
            assert_eq!(age, Some(expected), "after {gap} s");
        }
    }

    #[test]
    fn a_spot_seen_again_is_remembered_from_then() {
        let mut f = filter();
        parked(&mut f, 1, 0, 50);
        parked(&mut f, 2, 80_000, 10);
        // Over a day after the first track, under a day after the second.
        let age = marked_at(&mut f, 3, "vehicle.car", FULL, 160_000);
        assert_eq!(age, Some(60));
    }

    #[test]
    fn a_track_that_blinks_is_counted_once() {
        let mut f = filter();
        for age in 0..=50 {
            let objs = vec![seen(1, "vehicle.car", FULL, age)];
            let blink = age == 20 || age == 40;
            run(&mut f, age, if blink { vec![] } else { objs });
        }
        run(&mut f, 51, vec![]);
        assert_eq!(marked_at(&mut f, 2, "vehicle.car", FULL, 60), Some(70));
    }

    #[test]
    fn a_track_that_moved_adds_no_time() {
        for blinks in [false, true] {
            let mut f = filter();
            parked(&mut f, 1, 0, 30);
            fixture(&mut f, 2, 40, 50);
            if blinks {
                run(&mut f, 91, vec![]);
            }
            let away = bx(0.0, 0.0, 200.0, 288.0);
            one(&mut f, 92, seen(2, "vehicle.car", away, 52));
            run(&mut f, 93, vec![]);
            // Only the first track's 30 s count.
            let age = marked_at(&mut f, 3, "vehicle.car", FULL, 100);
            assert_eq!(age, Some(90), "blinks: {blinks}");
        }
    }

    #[test]
    fn a_person_who_ends_confident_takes_back_the_time_left_at_a_blink() {
        let mut f = filter();
        stood(&mut f, 1, 0.3, 0, 30);
        // Faint for 50 s, missing for a frame, then clearly a person.
        stood(&mut f, 2, 0.3, 40, 50);
        for age in 52..=150 {
            one(&mut f, 40 + age, at(0.9, seen(2, "person", STANDING, age)));
        }
        run(&mut f, 191, vec![]);
        assert_eq!(marked_at(&mut f, 3, "person", STANDING, 200), Some(90));
    }

    /// A lost track is emitted for a while on a predicted box. Nothing was
    /// seen on the spot then, so a busy lane does not fill the memory.
    #[test]
    fn time_after_the_last_detection_is_not_counted() {
        let mut f = filter();
        fixture(&mut f, 1, 0, 30);
        for age in 31..=60 {
            one(&mut f, age, predicted(1, "vehicle.car", FULL, age));
        }
        run(&mut f, 61, vec![]);
        assert_eq!(marked_at(&mut f, 2, "vehicle.car", FULL, 70), Some(90));
    }

    /// Passing traffic the tracker never links must not push real spots out.
    #[test]
    fn a_track_seen_once_takes_no_place_in_the_memory() {
        let mut f = filter();
        parked(&mut f, 1, 0, 50);
        for k in 0..40u64 {
            let x = k as f32 * 12.0;
            one(
                &mut f,
                60 + k,
                seen(10 + k, "vehicle.car", bx(x, 0.0, x + 10.0, 10.0), 0),
            );
        }
        assert_eq!(marked_at(&mut f, 2, "vehicle.car", FULL, 100), Some(70));
    }

    /// A parked car and the same box with its right two fifths gone: the
    /// left side is fixed and the overlap is 0.6.
    const CAR: BBox = BBox {
        x1: 100.0,
        y1: 100.0,
        x2: 200.0,
        y2: 160.0,
    };
    const SHORT_CAR: BBox = BBox { x2: 160.0, ..CAR };

    /// Runs `label` on a box that flips between two sizes each second, and
    /// returns the age at which it is marked.
    fn flipping(label: &str) -> Option<u64> {
        let mut f = filter();
        (0..=300).find(|&age| {
            let b = if age % 2 == 0 { CAR } else { SHORT_CAR };
            is_never_moved(&one(&mut f, age, at(0.3, seen(1, label, b, age))))
        })
    }

    #[test]
    fn a_vehicle_box_that_only_changes_size_is_still_marked() {
        assert_eq!(flipping("vehicle.car"), Some(120));
    }

    #[test]
    fn the_same_change_on_a_person_counts_as_movement() {
        assert_eq!(flipping("person"), None);
    }

    /// Marks a car on `first`, shows it once on `b` and returns whether it is
    /// still marked.
    fn still_marked_on(first: BBox, b: BBox) -> bool {
        let mut f = filter();
        assert_eq!(marked_at(&mut f, 1, "vehicle.car", first, 0), Some(120));
        is_never_moved(&one(&mut f, 121, seen(1, "vehicle.car", b, 121)))
    }

    #[test]
    fn a_marked_vehicle_that_shifts_a_fifth_is_unmarked() {
        // `CAR` is 100 by 60: a fifth is 20 px across and 12 px down.
        for (dx, dy, marked) in [
            (19.0, 0.0, true),
            (20.0, 0.0, false),
            (-20.0, 0.0, false),
            (0.0, 11.0, true),
            (0.0, 12.0, false),
        ] {
            let b = bx(CAR.x1 + dx, CAR.y1 + dy, CAR.x2 + dx, CAR.y2 + dy);
            assert_eq!(still_marked_on(CAR, b), marked, "shifted by {dx}, {dy}");
        }
    }

    /// The shift is a share of the larger box: 22 px is over a fifth of
    /// `CAR`, but not of the box it has grown to.
    #[test]
    fn a_marked_vehicle_whose_box_grows_around_it_stays_marked() {
        let wide = bx(CAR.x1 - 22.0, CAR.y1, CAR.x2 + 22.0, CAR.y2);
        assert!(still_marked_on(CAR, wide));
    }

    #[test]
    fn a_vehicle_leaving_at_the_frame_edge_is_unmarked() {
        // In the bottom left corner: its left and bottom sides stay pinned.
        let corner = bx(0.0, 188.0, 100.0, 288.0);
        for (right, marked) in [(55.0, true), (50.0, false)] {
            let b = BBox {
                x2: right,
                ..corner
            };
            assert_eq!(still_marked_on(corner, b), marked, "right side at {right}");
        }
    }

    /// With one side not a number the overlap can still come out as a high
    /// number: here the top has moved by a tenth of the box.
    #[test]
    fn a_box_with_one_side_not_a_number_counts_as_moved() {
        for label in ["person", "vehicle.car"] {
            let mut f = filter();
            for age in 0..=300 {
                let b = if age == 60 {
                    bx(f32::NAN, CAR.y1 + 6.0, CAR.x2, CAR.y2)
                } else {
                    CAR
                };
                let o = one(&mut f, age, at(0.3, seen(1, label, b, age)));
                assert!(!is_object_static(&o), "{label}: marked at {age} s");
            }
        }
    }
}
