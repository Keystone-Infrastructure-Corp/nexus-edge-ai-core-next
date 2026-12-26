//! Per-camera plate pipeline state: which vehicle tracks are worked on, when,
//! how often, and what each finished track adds to the readiness ring.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use nexus_reid::{crop_and_resize, frame_to_rgb_borrowed_or_owned};
use nexus_types::{BBox, Frame, TrackId, TrackedObject};

use crate::consensus::{consensus, consensus_kept};
use crate::gates::{frame_is_wide_enough, rung_px, sharpness};
use crate::readiness::{ReadinessCounts, Ring, RingEntry};
use crate::{
    AlprError, PlateLocaliser, PlateRecogniser, PlateText, BACKOFF_MAX, MAX_ATTEMPTS, MERGE_WINDOW,
    MIN_CONSENSUS_CONFIDENCE, MIN_PLATE_PX, MIN_READS_TO_FINISH, MIN_SHARPNESS, STABLE_AGE_FRAMES,
};

/// IoU at which a new track's first box takes over an ended track.
const MERGE_IOU: f32 = 0.5;
/// IoU with the box at the last gate check at which a vehicle has not moved.
const PARKED_IOU: f32 = 0.9;

/// What one track gave when it ended. The engine drops it; the replay tool
/// reads it. Its `Debug` does not print the text.
#[derive(Debug, Clone)]
pub struct TrackOutcome {
    pub track_id: TrackId,
    /// The consensus text, when the track has any read.
    pub text: Option<PlateText>,
    /// The consensus's mean winning share; 0 without a read.
    pub confidence: f32,
    /// Recogniser calls spent since the vehicle's previous outcome, so a sum
    /// over the outcomes of a take-over chain counts each call once.
    pub attempts: u32,
    /// The consensus passed over enough reads, so the track stopped being read.
    pub finished: bool,
    /// The consensus passed, over however many reads.
    pub read: bool,
}

/// The state of one track, carried over to a track that takes it over.
struct TrackState {
    /// The ring key: tracks merged into one sighting share it.
    sighting: u64,
    /// Seen with a detection at [`STABLE_AGE_FRAMES`] or more; only a stable
    /// track is written to the ring.
    stable: bool,
    /// Cumulative recogniser calls; the attempt cap reads it.
    attempts: u32,
    /// `attempts` as of the last outcome.
    reported: u32,
    reads: Vec<crate::RawRead>,
    done: bool,
    /// Frames of the current wait; 0 before the first failed attempt.
    wait_frames: u64,
    /// First camera frame the wait allows an attempt on.
    next_frame: u64,
    last_attempt: Option<Instant>,
    /// Frames of the current wait after a failed width or sharpness gate.
    gate_wait: u64,
    /// First camera frame the gate wait allows a localiser run on.
    gate_next: u64,
    /// The box and time of the last gate check.
    gate_check: Option<(BBox, Instant)>,
    entry: RingEntry,
    /// The last detected box.
    last_box: BBox,
    /// The track's `age_frames` on its last detection.
    last_age: u32,
}

/// A track that ended less than [`MERGE_WINDOW`] ago.
struct Ended {
    state: TrackState,
    at: Instant,
    /// The passing consensus text, for the same-text merge.
    text: Option<PlateText>,
}

/// The plate pipeline of one camera.
pub struct AlprCamera {
    localiser: Arc<dyn PlateLocaliser>,
    recogniser: Arc<dyn PlateRecogniser>,
    live: HashMap<TrackId, TrackState>,
    ended: Vec<Ended>,
    ring: Ring,
    frame_no: u64,
    next_sighting: u64,
}

impl AlprCamera {
    pub fn new(localiser: Arc<dyn PlateLocaliser>, recogniser: Arc<dyn PlateRecogniser>) -> Self {
        Self {
            localiser,
            recogniser,
            live: HashMap::new(),
            ended: Vec::new(),
            ring: Ring::default(),
            frame_no: 0,
            next_sighting: 0,
        }
    }

    /// Works one frame: ends the vehicle tracks no longer in `tracked`, and
    /// tries a read on each stable vehicle track that has a detection on this
    /// frame, has budget left and is not waiting. `now` is the frame's monotonic time. Frames narrower than
    /// the rung are skipped whole.
    pub fn on_frame(
        &mut self,
        frame: &Frame,
        tracked: &[TrackedObject],
        now: Instant,
    ) -> Vec<TrackOutcome> {
        // The text of an ended track goes with its state, narrow frames or not.
        self.expire(now);
        if !frame_is_wide_enough(frame.width) {
            return Vec::new();
        }
        self.frame_no += 1;

        let vehicles: Vec<&TrackedObject> = tracked
            .iter()
            // A bicycle carries no plate.
            .filter(|t| t.label.starts_with("vehicle") && t.label != "vehicle.bicycle")
            .collect();
        let gone: Vec<TrackId> = self
            .live
            .keys()
            // Ages only grow, so a younger track under a live id is a restarted tracker's.
            .filter(|id| {
                !vehicles
                    .iter()
                    .any(|t| t.track_id == **id && t.age_frames >= self.live[*id].last_age)
            })
            .copied()
            .collect();
        let outcomes = gone
            .into_iter()
            .filter_map(|id| {
                let state = self.live.remove(&id)?;
                Some(self.end(id, state, now))
            })
            .collect();

        // Live tracks the tracker emits from its prediction alone this frame.
        let coasting: Vec<TrackId> = vehicles
            .iter()
            .filter(|t| t.detection_bbox.is_none() && self.live.contains_key(&t.track_id))
            .map(|t| t.track_id)
            .collect();
        let rgb = frame_to_rgb_borrowed_or_owned(frame).ok();
        for t in vehicles {
            // Work, a new track and a last box come only from a detection; an
            // id taken over while coasting stays ignored until detected again.
            let Some(bbox) = t.detection_bbox else {
                continue;
            };
            if !self.live.contains_key(&t.track_id) {
                let state = self
                    .take_over(bbox, &coasting)
                    .unwrap_or_else(|| self.fresh(bbox));
                self.live.insert(t.track_id, state);
            }
            let (frame_no, localiser, recogniser) =
                (self.frame_no, &*self.localiser, &*self.recogniser);
            let Some(state) = self.live.get_mut(&t.track_id) else {
                continue;
            };
            state.last_box = bbox;
            state.last_age = t.age_frames;
            state.stable |= t.age_frames >= STABLE_AGE_FRAMES;
            if let (Some(rgb), true) = (&rgb, t.age_frames >= STABLE_AGE_FRAMES) {
                let job = Job {
                    rgb: rgb.as_slice(),
                    frame,
                    bbox,
                    frame_no,
                    now,
                };
                // A failed crop or model run skips this frame for the track.
                let _ = job.run(state, localiser, recogniser);
            }
        }
        outcomes
    }

    /// Ends every live track at `now`, as if each had left the frame then.
    pub fn end_tracks(&mut self, now: Instant) -> Vec<TrackOutcome> {
        let live: Vec<(TrackId, TrackState)> = self.live.drain().collect();
        live.into_iter()
            .map(|(id, state)| self.end(id, state, now))
            .collect()
    }

    /// Drops the ended tracks, with their text, that ended [`MERGE_WINDOW`]
    /// or more before `now`.
    pub fn expire(&mut self, now: Instant) {
        self.ended
            .retain(|e| now.saturating_duration_since(e.at) < MERGE_WINDOW);
    }

    pub fn readiness(&self) -> ReadinessCounts {
        self.ring.counts()
    }

    fn fresh(&mut self, last_box: BBox) -> TrackState {
        self.next_sighting += 1;
        TrackState {
            sighting: self.next_sighting,
            stable: false,
            attempts: 0,
            reported: 0,
            reads: Vec::new(),
            done: false,
            wait_frames: 0,
            next_frame: 0,
            last_attempt: None,
            gate_wait: 0,
            gate_next: 0,
            gate_check: None,
            entry: RingEntry::default(),
            last_box,
            last_age: 0,
        }
    }

    /// The state of the track whose last box `first_box` overlaps most, at
    /// [`MERGE_IOU`] or more: a live track in `coasting` first, else an ended
    /// track. A coasting track taken over leaves the live set without ending.
    fn take_over(&mut self, first_box: BBox, coasting: &[TrackId]) -> Option<TrackState> {
        let live = coasting
            .iter()
            .filter_map(|id| Some((*id, first_box.iou(&self.live.get(id)?.last_box))))
            .filter(|(_, iou)| *iou >= MERGE_IOU)
            .max_by(|a, b| a.1.total_cmp(&b.1));
        if let Some((id, _)) = live {
            return self.live.remove(&id);
        }
        let (i, _) = self
            .ended
            .iter()
            .map(|e| first_box.iou(&e.state.last_box))
            .enumerate()
            .filter(|(_, iou)| *iou >= MERGE_IOU)
            .max_by(|a, b| a.1.total_cmp(&b.1))?;
        Some(self.ended.swap_remove(i).state)
    }

    fn end(&mut self, id: TrackId, mut state: TrackState, now: Instant) -> TrackOutcome {
        let (text, confidence) = consensus(&state.reads).unzip();
        let confidence = confidence.unwrap_or(0.0);
        let read = confidence >= MIN_CONSENSUS_CONFIDENCE;
        state.entry.read |= read;
        let passing = text.clone().filter(|_| read);
        if let Some(i) = self
            .ended
            .iter()
            .position(|e| e.text.is_some() && e.text == passing)
        {
            // The same exact text on this camera: the same sighting.
            let earlier = self.ended.swap_remove(i);
            // This chain's own entry is folded into the earlier one.
            self.ring.remove(state.sighting);
            state.sighting = earlier.state.sighting;
            if let Some(entry) = self.ring.get(state.sighting) {
                state.entry = entry.merged(state.entry);
            }
        }
        if state.stable {
            self.ring.write(state.sighting, state.entry);
        }
        let outcome = TrackOutcome {
            track_id: id,
            text,
            confidence,
            attempts: state.attempts - state.reported,
            finished: state.done,
            read,
        };
        state.reported = state.attempts;
        self.ended.push(Ended {
            state,
            at: now,
            text: passing,
        });
        outcome
    }
}

/// One frame's work on one track.
struct Job<'a> {
    rgb: &'a [u8],
    frame: &'a Frame,
    bbox: BBox,
    frame_no: u64,
    now: Instant,
}

impl Job<'_> {
    fn run(
        &self,
        state: &mut TrackState,
        localiser: &dyn PlateLocaliser,
        recogniser: &dyn PlateRecogniser,
    ) -> Result<(), AlprError> {
        if state.done || state.attempts >= MAX_ATTEMPTS {
            return Ok(());
        }
        let backoff_over = state
            .last_attempt
            .is_some_and(|t| self.now.saturating_duration_since(t) >= BACKOFF_MAX);
        if self.frame_no < state.next_frame && !backoff_over {
            return Ok(());
        }
        let gate_over = state
            .gate_check
            .is_some_and(|(_, t)| self.now.saturating_duration_since(t) >= BACKOFF_MAX);
        // A real move ends the gate wait; box jitter on a parked vehicle does not.
        let moved = state
            .gate_check
            .is_some_and(|(b, _)| b.iou(&self.bbox) < MERGE_IOU);
        if self.frame_no < state.gate_next && !gate_over && !moved {
            return Ok(());
        }
        let (fw, fh) = (self.frame.width, self.frame.height);
        let (vehicle, vw, vh) = crop(self.rgb, fw, fh, &self.bbox)?;
        let plates = localiser.locate(&vehicle, vw, vh)?;
        let Some(best) = plates
            .iter()
            .max_by(|a, b| a.confidence.total_cmp(&b.confidence))
        else {
            // No plate found backs off like a failed gate.
            self.gate_checked(state, false);
            return Ok(());
        };
        state.entry.crops += 1;
        let plate_px = rung_px(best.bbox.width(), fw);
        state.entry.widest_plate_px = state.entry.widest_plate_px.max(plate_px.round() as u32);
        if plate_px < MIN_PLATE_PX as f32 {
            self.gate_checked(state, false);
            return Ok(());
        }
        let (plate, pw, ph) = crop(&vehicle, vw, vh, &best.bbox)?;
        let sharp = sharpness(&plate, pw, ph) >= MIN_SHARPNESS;
        self.gate_checked(state, sharp);
        if !sharp {
            return Ok(());
        }
        state.entry.crops_sharp += 1;
        state.attempts += 1;
        state.last_attempt = Some(self.now);
        let read = recogniser.read(&plate, pw, ph);
        if let Ok(read) = &read {
            state.reads.push(read.clone());
        }
        match consensus_kept(&state.reads) {
            Some((_, share, kept))
                if share >= MIN_CONSENSUS_CONFIDENCE && kept >= MIN_READS_TO_FINISH =>
            {
                state.done = true;
            }
            _ => {
                state.wait_frames = (state.wait_frames * 2).max(1);
                state.next_frame = self.frame_no + state.wait_frames;
            }
        }
        read.map(|_| ())
    }

    /// Records a gate check (no plate found counts as a failure): a failure on
    /// a box that has not moved since the
    /// last check doubles the wait before the next localiser run; a moved box
    /// or a pass resets it to one frame. It spends no attempt.
    fn gate_checked(&self, state: &mut TrackState, passed: bool) {
        let parked = state
            .gate_check
            .is_some_and(|(b, _)| b.iou(&self.bbox) >= PARKED_IOU);
        state.gate_wait = if !passed && parked {
            state.gate_wait.saturating_mul(2)
        } else {
            1
        };
        state.gate_next = self.frame_no.saturating_add(state.gate_wait);
        state.gate_check = Some((self.bbox, self.now));
    }
}

/// `rgb[bbox]` at its own size, with that size.
fn crop(rgb: &[u8], w: u32, h: u32, bbox: &BBox) -> Result<(Vec<u8>, u32, u32), AlprError> {
    let cw = (bbox.x2.min(w as f32) - bbox.x1.max(0.0)).round().max(1.0) as u32;
    let ch = (bbox.y2.min(h as f32) - bbox.y1.max(0.0)).round().max(1.0) as u32;
    Ok((crop_and_resize(rgb, w, h, bbox, cw, ch)?, cw, ch))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use chrono::Utc;
    use nexus_types::{BBox, PixelFormat};

    use super::*;
    use crate::{AlprError, PlateBox, RawRead, MAX_ATTEMPTS};

    const FRAME_DT: Duration = Duration::from_millis(100);
    const VEHICLE: BBox = BBox {
        x1: 100.0,
        y1: 20.0,
        x2: 700.0,
        y2: 220.0,
    };
    const OTHER_VEHICLE: BBox = BBox {
        x1: 800.0,
        y1: 20.0,
        x2: 1400.0,
        y2: 220.0,
    };

    struct Localiser {
        plate_w: f32,
        calls: AtomicU32,
    }

    impl PlateLocaliser for Localiser {
        fn locate(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<Vec<PlateBox>, AlprError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // A plate width of 0 stands for a vehicle that shows no plate.
            if self.plate_w == 0.0 {
                return Ok(Vec::new());
            }
            let plate = |x1: f32, w: f32, confidence: f32| PlateBox {
                bbox: BBox {
                    x1,
                    y1: 50.0,
                    x2: x1 + w,
                    y2: 110.0,
                },
                confidence,
            };
            // The best box is the second: a weaker, narrower one comes first.
            Ok(vec![
                plate(10.0, 40.0, 0.3),
                plate(100.0, self.plate_w, 0.9),
            ])
        }
    }

    /// Returns its reads in order, then the last one for ever.
    struct Recogniser {
        reads: Vec<RawRead>,
        calls: AtomicU32,
    }

    impl PlateRecogniser for Recogniser {
        fn read(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<RawRead, AlprError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) as usize;
            Ok(self.reads[n.min(self.reads.len() - 1)].clone())
        }
    }

    fn read(text: &str, conf: f32) -> RawRead {
        RawRead {
            chars: text.chars().map(|c| (c, conf)).collect(),
        }
    }

    fn frame(width: u32, sharp: bool) -> Frame {
        let height = 240;
        let mut data = Vec::with_capacity((width * height * 3) as usize);
        for y in 0..height {
            for x in 0..width {
                let v = if sharp && (x + y) % 2 == 0 { 255 } else { 0 };
                data.extend_from_slice(&[v, v, v]);
            }
        }
        Frame {
            camera_id: 1,
            frame_id: 0,
            captured_at: Utc::now(),
            captured_mono: Instant::now(),
            width,
            height,
            format: PixelFormat::Rgb24,
            data: Arc::new(data),
            trace_id: String::new(),
        }
    }

    fn vehicle(track_id: TrackId, age_frames: u32, bbox: BBox) -> TrackedObject {
        TrackedObject {
            track_id,
            label: "vehicle.car".to_string(),
            confidence: 0.9,
            bbox,
            detection_bbox: Some(bbox),
            age_frames,
            age_ms: u64::from(age_frames) * 100,
            attributes: Default::default(),
        }
    }

    struct Sim {
        cam: AlprCamera,
        localiser: Arc<Localiser>,
        recogniser: Arc<Recogniser>,
        frame: Frame,
        t0: Instant,
        n: u32,
    }

    impl Sim {
        fn new(width: u32, sharp: bool, plate_w: f32, reads: Vec<RawRead>) -> Self {
            let localiser = Arc::new(Localiser {
                plate_w,
                calls: AtomicU32::new(0),
            });
            let recogniser = Arc::new(Recogniser {
                reads,
                calls: AtomicU32::new(0),
            });
            Self {
                cam: AlprCamera::new(localiser.clone(), recogniser.clone()),
                localiser,
                recogniser,
                frame: frame(width, sharp),
                t0: Instant::now(),
                n: 0,
            }
        }

        fn step(&mut self, tracked: &[TrackedObject]) -> Vec<TrackOutcome> {
            self.n += 1;
            let now = self.t0 + FRAME_DT * self.n;
            self.cam.on_frame(&self.frame, tracked, now)
        }

        /// Runs one track for `frames` frames, then ends it.
        fn track(&mut self, id: TrackId, bbox: BBox, frames: u32) -> TrackOutcome {
            for age in 0..frames {
                assert!(self.step(&[vehicle(id, age, bbox)]).is_empty());
            }
            let mut ended = self.step(&[]);
            assert_eq!(ended.len(), 1);
            ended.remove(0)
        }

        fn idle(&mut self, frames: u32) {
            for _ in 0..frames {
                self.step(&[]);
            }
        }

        fn calls(&self) -> u32 {
            self.recogniser.calls.load(Ordering::SeqCst)
        }
    }

    fn plate() -> Vec<RawRead> {
        vec![read("7ABC123", 0.99)]
    }

    #[test]
    fn a_parked_vehicle_gets_max_attempts_with_growing_waits() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read("7ABC123", 0.3)]);
        let mut call_frames = Vec::new();
        for age in 5..6005 {
            let before = sim.calls();
            sim.step(&[vehicle(1, age, VEHICLE)]);
            if sim.calls() > before {
                call_frames.push(sim.n);
            }
        }
        assert_eq!(sim.calls(), MAX_ATTEMPTS);
        let gaps: Vec<u32> = call_frames.windows(2).map(|w| w[1] - w[0]).collect();
        // Doubling from one frame; 30 s is 300 frames at 10 fps.
        assert_eq!(gaps, [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300]);
    }

    #[test]
    fn one_confident_read_is_read_again_and_two_finish_the_track() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        let outcome = sim.track(1, VEHICLE, 50);
        assert_eq!(sim.calls(), 2);
        assert_eq!(
            outcome.text.as_ref().map(PlateText::expose),
            Some("7ABC123")
        );
        assert!(outcome.finished && outcome.read);
        assert_eq!(outcome.attempts, 2);
        assert!((outcome.confidence - 0.99).abs() < 1e-5);
        let shown = format!("{outcome:?}");
        assert!(!shown.contains("7ABC123"), "{shown}");
    }

    #[test]
    fn later_reads_outvote_a_wrong_first_character() {
        let reads = vec![read("7ABC183", 0.95), read("7ABC123", 0.95)];
        let mut sim = Sim::new(1536, true, 300.0, reads);
        let outcome = sim.track(1, VEHICLE, 100);
        // Two reads tie at the wrong position (share 0.882); the third
        // outvotes it (0.905) and finishes the track.
        assert_eq!(sim.calls(), 3);
        assert_eq!(
            outcome.text.as_ref().map(PlateText::expose),
            Some("7ABC123")
        );
        assert!(outcome.finished);
    }

    #[test]
    fn a_track_ending_with_one_passing_read_is_read_but_not_finished() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        let outcome = sim.track(1, VEHICLE, 6);
        assert_eq!(sim.calls(), 1);
        assert!(outcome.read && !outcome.finished);
        assert_eq!(sim.cam.readiness().tracks_read, 1);
    }

    #[test]
    fn readiness_counts_one_finished_track() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        sim.track(1, VEHICLE, 50);
        let counts = sim.cam.readiness();
        assert_eq!(
            (
                counts.tracks,
                counts.tracks_read,
                counts.crops,
                counts.crops_sharp
            ),
            (1, 1, 2, 2)
        );
        assert_eq!(counts.median_plate_px, Some(300));
    }

    #[test]
    fn a_stopped_vehicle_whose_track_id_changes_is_one_sighting() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read("7ABC123", 0.3)]);
        for id in 1..=6 {
            let outcome = sim.track(id, VEHICLE, 300);
            assert!(!outcome.read);
        }
        assert_eq!(sim.calls(), MAX_ATTEMPTS);
        assert_eq!(sim.cam.readiness().tracks, 1);
    }

    #[test]
    fn the_same_text_inside_the_merge_window_is_one_sighting() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        sim.track(1, VEHICLE, 20);
        sim.idle(100);
        sim.track(2, OTHER_VEHICLE, 20);
        assert_eq!(sim.cam.readiness().tracks, 1);
        assert_eq!(sim.cam.readiness().crops, 4);
    }

    #[test]
    fn a_taken_over_track_that_matches_an_earlier_text_leaves_one_sighting() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        sim.track(1, OTHER_VEHICLE, 20);
        // Too young to be read: it ends as its own sighting, then is taken over.
        sim.track(2, VEHICLE, 3);
        sim.track(3, VEHICLE, 20);
        assert_eq!(sim.cam.readiness().tracks, 1);
    }

    #[test]
    fn the_same_text_outside_the_merge_window_is_two_sightings() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        sim.track(1, VEHICLE, 20);
        sim.idle(700);
        sim.track(2, OTHER_VEHICLE, 20);
        assert_eq!(sim.cam.readiness().tracks, 2);
    }

    #[test]
    fn a_frame_narrower_than_the_rung_costs_no_calls() {
        let mut sim = Sim::new(1024, true, 300.0, plate());
        for age in 5..105 {
            assert!(sim.step(&[vehicle(1, age, VEHICLE)]).is_empty());
        }
        assert!(sim.step(&[]).is_empty());
        assert_eq!(sim.localiser.calls.load(Ordering::SeqCst), 0);
        assert_eq!(sim.calls(), 0);
        assert_eq!(sim.cam.readiness().tracks, 0);
    }

    #[test]
    fn a_plate_narrower_than_the_gate_at_the_rung_is_not_read() {
        // 200 px on a frame twice the rung is 100 px at the rung.
        let mut wide = Sim::new(3072, true, 200.0, plate());
        let outcome = wide.track(1, VEHICLE, 20);
        assert_eq!(wide.calls(), 0);
        assert!(outcome.text.is_none());
        let counts = wide.cam.readiness();
        // Parked: checked 0, 1, 3 and 7 frames into its 15 stable frames.
        assert_eq!((counts.tracks, counts.crops, counts.crops_sharp), (1, 4, 0));
        assert_eq!(counts.median_plate_px, Some(100));

        let mut rung = Sim::new(1536, true, 200.0, plate());
        rung.track(1, VEHICLE, 20);
        assert_eq!(rung.calls(), 2);
    }

    #[test]
    fn a_blurred_plate_is_counted_but_not_read() {
        let mut sim = Sim::new(1536, false, 300.0, plate());
        sim.track(1, VEHICLE, 20);
        assert_eq!(sim.calls(), 0);
        let counts = sim.cam.readiness();
        assert_eq!(
            (counts.crops, counts.crops_sharp, counts.tracks_read),
            (4, 0, 0)
        );
    }

    #[test]
    fn end_tracks_ends_every_live_track_once() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        for age in 0..20 {
            sim.step(&[vehicle(1, age, VEHICLE), vehicle(2, age, OTHER_VEHICLE)]);
        }
        let now = sim.t0 + FRAME_DT * (sim.n + 100);
        let mut ended: Vec<TrackId> = sim.cam.end_tracks(now).iter().map(|o| o.track_id).collect();
        ended.sort_unstable();
        assert_eq!(ended, [1, 2]);
        // Both read the same text, so they count as one sighting.
        assert_eq!(sim.cam.readiness().tracks, 1);
        assert!(sim.cam.end_tracks(now).is_empty());
        assert!(sim.step(&[]).is_empty());
    }

    #[test]
    fn young_tracks_and_other_labels_are_not_worked() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        let mut person = vehicle(2, 50, VEHICLE);
        person.label = "person".to_string();
        for age in 0..5 {
            sim.step(&[vehicle(1, age, VEHICLE), person.clone()]);
        }
        assert_eq!(sim.localiser.calls.load(Ordering::SeqCst), 0);
        sim.step(&[vehicle(1, 5, VEHICLE), person]);
        assert_eq!(sim.calls(), 1);
    }

    /// A track the tracker still emits from its prediction alone.
    fn coasting(track_id: TrackId, age_frames: u32, bbox: BBox) -> TrackedObject {
        TrackedObject {
            detection_bbox: None,
            ..vehicle(track_id, age_frames, bbox)
        }
    }

    impl Sim {
        fn localiser_calls(&self) -> u32 {
            self.localiser.calls.load(Ordering::SeqCst)
        }

        /// The frames on which `tracked(age)` cost a localiser call, over
        /// `frames` frames from age 5.
        fn localised_on(
            &mut self,
            frames: u32,
            tracked: impl Fn(u32) -> TrackedObject,
        ) -> Vec<u32> {
            let mut at = Vec::new();
            for age in 5..5 + frames {
                let before = self.localiser_calls();
                self.step(&[tracked(age)]);
                if self.localiser_calls() > before {
                    at.push(self.n);
                }
            }
            at
        }
    }

    fn gaps(at: &[u32]) -> Vec<u32> {
        at.windows(2).map(|w| w[1] - w[0]).collect()
    }

    #[test]
    fn a_coasting_track_costs_no_model_call() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        for age in 0..5 {
            sim.step(&[vehicle(1, age, VEHICLE)]);
        }
        for age in 5..100 {
            sim.step(&[coasting(1, age, VEHICLE)]);
        }
        assert_eq!((sim.localiser_calls(), sim.calls()), (0, 0));
    }

    #[test]
    fn a_new_id_born_while_the_old_one_coasts_takes_over_its_state() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read("7ABC123", 0.3)]);
        // Five id changes; each old id coasts on the same box for ten frames
        // after its successor is born.
        let mut outcomes = 0;
        for id in 1..=6 {
            for age in 0..1000 {
                let mut tracked = vec![vehicle(id, age, VEHICLE)];
                if id > 1 && age < 10 {
                    tracked.push(coasting(id - 1, 1000 + age, VEHICLE));
                }
                outcomes += sim.step(&tracked).len();
            }
        }
        outcomes += sim.step(&[]).len();
        assert_eq!(
            (outcomes, sim.calls(), sim.cam.readiness().tracks),
            (1, MAX_ATTEMPTS, 1)
        );
    }

    /// 1, 2, 4 ... 256 frames, then 30 s (300 frames at 10 fps).
    fn parked_gaps(n: usize) -> Vec<u32> {
        let mut want = vec![1, 2, 4, 8, 16, 32, 64, 128, 256];
        want.resize(n, 300);
        want
    }

    #[test]
    fn a_parked_vehicle_with_a_narrow_plate_is_localised_less_and_less_often() {
        let mut sim = Sim::new(1536, true, 100.0, plate());
        let at = sim.localised_on(6000, |age| vehicle(1, age, VEHICLE));
        // Checks at 0, 1, 3 ... 511 frames, then every 300 to 5911.
        assert_eq!(at.len(), 28);
        assert_eq!(gaps(&at), parked_gaps(27));
        assert_eq!(sim.calls(), 0);
    }

    #[test]
    fn a_parked_vehicle_with_a_blurred_plate_is_localised_less_and_less_often() {
        let mut sim = Sim::new(1536, false, 300.0, plate());
        let at = sim.localised_on(6000, |age| vehicle(1, age, VEHICLE));
        assert_eq!(at.len(), 28);
        assert_eq!(gaps(&at), parked_gaps(27));
    }

    #[test]
    fn a_moving_vehicle_with_a_narrow_plate_is_localised_every_frame() {
        let moved = BBox {
            x1: 200.0,
            x2: 800.0,
            ..VEHICLE
        };
        let mut sim = Sim::new(1536, true, 100.0, plate());
        let at = sim.localised_on(200, |age| {
            vehicle(1, age, if age % 2 == 0 { VEHICLE } else { moved })
        });
        assert_eq!(at.len(), 200);
    }

    #[test]
    fn a_parked_vehicle_that_shows_no_plate_is_localised_less_and_less_often() {
        let mut sim = Sim::new(1536, true, 0.0, plate());
        let at = sim.localised_on(6000, |age| vehicle(1, age, VEHICLE));
        assert_eq!(at.len(), 28);
        assert_eq!(gaps(&at), parked_gaps(27));
        assert_eq!(sim.cam.readiness().crops, 0);
    }

    #[test]
    fn a_moving_vehicle_that_shows_no_plate_is_localised_every_frame() {
        let moved = BBox {
            x1: 200.0,
            x2: 800.0,
            ..VEHICLE
        };
        let mut sim = Sim::new(1536, true, 0.0, plate());
        let at = sim.localised_on(200, |age| {
            vehicle(1, age, if age % 2 == 0 { VEHICLE } else { moved })
        });
        assert_eq!(at.len(), 200);
    }

    #[test]
    fn a_parked_vehicle_whose_plate_turns_sharp_is_read() {
        let mut sim = Sim::new(1536, false, 300.0, plate());
        sim.localised_on(1000, |age| vehicle(1, age, VEHICLE));
        sim.frame = frame(1536, true);
        sim.localised_on(400, |age| vehicle(1, 1000 + age, VEHICLE));
        let outcome = sim.step(&[]).remove(0);
        assert!(outcome.read);
    }

    #[test]
    fn ended_text_expires_while_frames_are_narrow() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        sim.track(1, VEHICLE, 20);
        assert_eq!(sim.cam.ended.len(), 1);
        sim.frame = frame(1024, true);
        sim.idle(700);
        assert!(sim.cam.ended.is_empty());
    }

    #[test]
    fn a_track_that_ends_before_it_is_stable_is_not_counted() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        sim.track(1, VEHICLE, STABLE_AGE_FRAMES - 1);
        assert_eq!(sim.cam.readiness().tracks, 0);
    }

    #[test]
    fn a_stable_chain_whose_take_over_part_ends_young_counts_once() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read("7ABC123", 0.3)]);
        sim.track(1, VEHICLE, 20);
        sim.track(2, VEHICLE, 3);
        assert_eq!(sim.cam.readiness().tracks, 1);
    }

    #[test]
    fn expire_drops_ended_text_past_the_merge_window() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        sim.track(1, VEHICLE, 20);
        let ended_at = sim.t0 + FRAME_DT * sim.n;
        sim.cam.expire(ended_at + MERGE_WINDOW - FRAME_DT);
        assert_eq!(sim.cam.ended.len(), 1);
        sim.cam.expire(ended_at + MERGE_WINDOW);
        assert!(sim.cam.ended.is_empty());
    }

    #[test]
    fn attempts_over_a_taken_over_chain_add_up_to_the_recogniser_calls() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read("7ABC123", 0.3)]);
        let first = sim.track(1, VEHICLE, 20);
        let second = sim.track(2, VEHICLE, 100);
        assert!(first.attempts > 0 && second.attempts > 0);
        assert_eq!(first.attempts + second.attempts, sim.calls());
    }

    #[test]
    fn a_bicycle_is_not_a_plate_vehicle() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        for age in 0..20 {
            let mut bike = vehicle(1, age, VEHICLE);
            bike.label = "vehicle.bicycle".to_string();
            sim.step(&[bike]);
        }
        sim.step(&[]);
        assert_eq!(sim.localiser_calls(), 0);
        assert_eq!(sim.cam.readiness().tracks, 0);
    }

    /// Id 1 reads to consensus, then a restarted tracker hands out id 1 again
    /// at age 1 on `second`; the new track runs until stable and ends. The
    /// recogniser calls and the outcomes of the restarted part.
    fn restarted_id(second: BBox) -> (Sim, usize) {
        let reads = vec![
            read("7ABC123", 0.99),
            read("7ABC123", 0.99),
            read("8XYZ999", 0.99),
        ];
        let mut sim = Sim::new(1536, true, 300.0, reads);
        for age in 0..50 {
            sim.step(&[vehicle(1, age, VEHICLE)]);
        }
        assert_eq!(sim.calls(), 2);
        let mut outcomes = 0;
        for age in 1..50 {
            outcomes += sim.step(&[vehicle(1, age, second)]).len();
        }
        outcomes += sim.step(&[]).len();
        (sim, outcomes)
    }

    #[test]
    fn a_reused_track_id_on_another_box_is_worked_from_scratch() {
        let (sim, outcomes) = restarted_id(OTHER_VEHICLE);
        assert_eq!(outcomes, 2);
        assert_eq!(sim.calls(), 4);
        assert_eq!(sim.cam.readiness().tracks, 2);
    }

    #[test]
    fn a_reused_track_id_on_the_same_box_stays_one_sighting() {
        let (sim, _) = restarted_id(VEHICLE);
        assert_eq!(sim.calls(), 2);
        assert_eq!(sim.cam.readiness().tracks, 1);
    }

    #[test]
    fn a_parked_vehicle_that_moves_is_localised_on_that_frame() {
        let mut sim = Sim::new(1536, true, 100.0, plate());
        // Checks at 0, 1, 3 ... 255 frames: the gate wait is now 256 frames.
        sim.localised_on(300, |age| vehicle(1, age, VEHICLE));
        let moved = BBox {
            x1: 500.0,
            x2: 1100.0,
            ..VEHICLE
        };
        let before = sim.localiser_calls();
        sim.step(&[vehicle(1, 305, moved)]);
        assert_eq!(sim.localiser_calls(), before + 1);
    }

    #[test]
    fn a_parked_vehicle_whose_box_jitters_keeps_its_gate_wait() {
        let mut sim = Sim::new(1536, true, 100.0, plate());
        sim.localised_on(300, |age| vehicle(1, age, VEHICLE));
        // Overlap about 0.85: under the parked overlap, far above a real move.
        let jitter = BBox {
            x1: 150.0,
            x2: 750.0,
            ..VEHICLE
        };
        let before = sim.localiser_calls();
        sim.step(&[vehicle(1, 305, jitter)]);
        assert_eq!(sim.localiser_calls(), before);
    }

    #[test]
    fn a_motorcycle_is_a_plate_vehicle() {
        let mut sim = Sim::new(1536, true, 300.0, plate());
        for age in 0..20 {
            let mut moto = vehicle(1, age, VEHICLE);
            moto.label = "vehicle.motorcycle".to_string();
            sim.step(&[moto]);
        }
        assert!(sim.localiser_calls() > 0);
    }
}
