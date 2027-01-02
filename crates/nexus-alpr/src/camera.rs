//! Per-camera plate pipeline state: which vehicle tracks are worked on, when,
//! how often, and what each finished track adds to the readiness ring.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nexus_reid::{crop_and_resize, frame_to_rgb_borrowed_or_owned};
use nexus_types::{BBox, Frame, TrackId, TrackedObject};

use crate::consensus::{consensus, consensus_kept};
use crate::gates::{frame_is_wide_enough, rung_px, sharpness};
use crate::readiness::{ReadinessCounts, Ring, RingEntry};
use crate::{
    AlprError, PlateLocaliser, PlateRecogniser, PlateText, BACKOFF_MAX, FINAL_TIMEOUT,
    MAX_ATTEMPTS, MERGE_WINDOW, MIN_CONSENSUS_CONFIDENCE, MIN_PLATE_PX, MIN_READS_TO_FINISH,
    MIN_SHARPNESS, STABLE_AGE_FRAMES,
};

/// IoU at which a new track's first box takes over an ended track.
const MERGE_IOU: f32 = 0.5;
/// IoU with the box at the last gate check at which a vehicle has not moved.
const PARKED_IOU: f32 = 0.9;
/// Births of one track id further apart than this are two tracks: a birth comes
/// from an age that is cut to a whole ms.
const SAME_TRACK: Duration = Duration::from_millis(100);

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

/// One report of a sighting: when a track's consensus first passes, when its
/// passing text changes, and once more as its final. Its `Debug` does not
/// print the text.
#[derive(Debug, Clone)]
pub struct SightingEvent {
    /// UUIDv7, the same for every revision of one sighting.
    pub sighting_id: uuid::Uuid,
    pub track_id: TrackId,
    pub text: PlateText,
    pub confidence: f32,
    /// The plate's width in frame pixels.
    pub plate_px: u32,
    /// x, y, w, h in the analysis frame.
    pub plate_box: [u32; 4],
    /// The vehicle the plate was found in, on that same frame; also x, y, w, h.
    pub vehicle_box: [u32; 4],
    pub frame_w: u32,
    pub frame_h: u32,
    /// The wall time of the sighting's first report.
    pub started_at: DateTime<Utc>,
    /// The wall time this report stands for.
    pub at: DateTime<Utc>,
    /// From 1, rising with each report of the sighting.
    pub revision: u64,
    pub is_final: bool,
}

/// The sighting of one live track, which has its id before any read and
/// keeps it without one.
#[derive(Debug, Clone, Copy)]
pub struct TrackSighting {
    pub track_id: TrackId,
    /// The id the track's events carry, once it has any. A first text that
    /// reopens an ended sighting changes it to that sighting's.
    pub sighting_id: uuid::Uuid,
    /// The wall time of the frame this track id was first seen on, worked or
    /// not; a few milliseconds off, as the track's age is.
    pub since: DateTime<Utc>,
    /// The wall time of the track's last detection.
    pub seen_at: DateTime<Utc>,
}

/// What one live track itself showed of its plate, without what it took over
/// from an earlier track: that may have been another vehicle. Its `Debug`
/// does not print the text.
#[derive(Debug, Clone, Copy)]
pub struct PlateTrack<'a> {
    pub track_id: TrackId,
    /// The monotonic time this track id began.
    pub born: Instant,
    /// The monotonic time of its first frame with a plate at least
    /// [`MIN_PLATE_PX`] wide.
    pub threshold_at: Option<Instant>,
    pub sighting_id: uuid::Uuid,
    /// The passing consensus of its own reads.
    pub text: Option<&'a PlateText>,
}

/// The state of one track, carried over to a track that takes it over.
struct TrackState {
    /// The track this is the state of, or was until that ended.
    track_id: TrackId,
    /// The ring key: tracks merged into one sighting share it.
    sighting: u64,
    /// UUIDv7, made when the vehicle is first taken on. It says nothing of a
    /// read: `report` does.
    sighting_id: uuid::Uuid,
    /// See [`TrackSighting::since`].
    since: DateTime<Utc>,
    /// Seen with a detection at [`STABLE_AGE_FRAMES`] or more; only a stable
    /// track is written to the ring.
    stable: bool,
    /// Cumulative recogniser calls; the attempt cap reads it.
    attempts: u32,
    /// The `attempts` that a confirmed take-over does not count towards the cap.
    spent_before: u32,
    /// `attempts` as of the last outcome.
    reported: u32,
    reads: Vec<crate::RawRead>,
    /// See [`PlateTrack`]. These four start anew with each track id.
    born: Instant,
    threshold_at: Option<Instant>,
    /// Where this track id's own reads start in `reads`.
    own_from: usize,
    own_text: Option<PlateText>,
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
    /// The wall time of the last detection.
    seen_at: DateTime<Utc>,
    /// The last plate sent to the recogniser.
    plate: Option<PlateSeen>,
    /// The sighting this track reports, from its first passing consensus.
    report: Option<Report>,
}

impl TrackState {
    /// The passing consensus of this track id's own reads.
    fn own_consensus(&self) -> Option<PlateText> {
        let (text, confidence) = consensus(self.reads.get(self.own_from..)?)?;
        (confidence >= MIN_CONSENSUS_CONFIDENCE).then_some(text)
    }
}

/// Where a plate was read, in the analysis frame.
#[derive(Clone, Copy)]
struct PlateSeen {
    px: u32,
    bbox: [u32; 4],
    vehicle: [u32; 4],
    frame_w: u32,
    frame_h: u32,
}

/// What the wire knows of a track's sighting. The revision lives here, so a
/// take-over or a same-text adoption carries it on, with the track's
/// `sighting_id`.
struct Report {
    revision: u64,
    /// The last reported text and its confidence.
    text: PlateText,
    confidence: f32,
    started_at: DateTime<Utc>,
    /// The monotonic time of the first report, for [`FINAL_TIMEOUT`].
    first: Instant,
    /// The final went out; nothing more until the sighting is reopened.
    closed: bool,
    /// Closed by [`FINAL_TIMEOUT`]: never reopened.
    timed_out: bool,
}

impl Report {
    fn event(
        &self,
        sighting_id: uuid::Uuid,
        track_id: TrackId,
        plate: PlateSeen,
        at: DateTime<Utc>,
    ) -> SightingEvent {
        SightingEvent {
            sighting_id,
            track_id,
            text: self.text.clone(),
            confidence: self.confidence,
            plate_px: plate.px,
            plate_box: plate.bbox,
            vehicle_box: plate.vehicle,
            frame_w: plate.frame_w,
            frame_h: plate.frame_h,
            started_at: self.started_at,
            at,
            revision: self.revision,
            is_final: self.closed,
        }
    }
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
    events: Vec<SightingEvent>,
    confirm_take_overs: bool,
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
            events: Vec::new(),
            confirm_take_overs: false,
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
        self.time_out(frame.captured_at, now);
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
                let mut state = self
                    .take_over(bbox, &coasting)
                    .unwrap_or_else(|| self.fresh(t.track_id, bbox, frame.captured_at, now));
                // This track id's birth: frames before this one may have been
                // dropped, and a state taken over had another id's.
                state.since = frame.captured_at - chrono::TimeDelta::milliseconds(t.age_ms as i64);
                let born = now
                    .checked_sub(Duration::from_millis(t.age_ms))
                    .unwrap_or(now);
                // A track that the camera's frames stopped for and that goes on
                // keeps what it has shown.
                if state.track_id != t.track_id
                    || state.born.max(born) - state.born.min(born) > SAME_TRACK
                {
                    state.track_id = t.track_id;
                    state.born = born;
                    // What was taken over may be another vehicle's.
                    state.threshold_at = None;
                    state.own_from = state.reads.len();
                    state.own_text = None;
                    if self.confirm_take_overs {
                        // A rule waits for this read: none of the old waits.
                        state.spent_before = state.attempts;
                        state.done = false;
                        state.wait_frames = 0;
                        state.next_frame = 0;
                        state.gate_next = 0;
                        state.gate_check = None;
                    }
                }
                self.live.insert(t.track_id, state);
            }
            let (frame_no, localiser, recogniser) =
                (self.frame_no, &*self.localiser, &*self.recogniser);
            let Some(state) = self.live.get_mut(&t.track_id) else {
                continue;
            };
            state.last_box = bbox;
            state.last_age = t.age_frames;
            state.seen_at = frame.captured_at;
            state.stable |= t.age_frames >= STABLE_AGE_FRAMES;
            if let (Some(rgb), true) = (&rgb, t.age_frames >= STABLE_AGE_FRAMES) {
                let job = Job {
                    rgb: rgb.as_slice(),
                    frame,
                    bbox,
                    frame_no,
                    now,
                    confirm: self.confirm_take_overs,
                };
                let reads = state.reads.len();
                // A failed crop or model run skips this frame for the track.
                let _ = job.run(state, localiser, recogniser);
                if state.reads.len() > reads {
                    state.own_text = state.own_consensus();
                    report_read(state, t.track_id, &mut self.ended, &mut self.events, now);
                }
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

    /// The sighting events since the last call, oldest first.
    pub fn take_events(&mut self) -> Vec<SightingEvent> {
        std::mem::take(&mut self.events)
    }

    /// The sighting of each live track, read or not.
    pub fn sightings(&self) -> impl Iterator<Item = TrackSighting> + '_ {
        self.live.iter().map(|(id, state)| TrackSighting {
            track_id: *id,
            sighting_id: state.sighting_id,
            since: state.since,
            seen_at: state.seen_at,
        })
    }

    /// Each live track's birth, threshold frame and text.
    pub fn plate_tracks(&self) -> impl Iterator<Item = PlateTrack<'_>> {
        self.live.iter().map(|(id, state)| PlateTrack {
            track_id: *id,
            born: state.born,
            threshold_at: state.threshold_at,
            sighting_id: state.sighting_id,
            text: state.own_text.as_ref(),
        })
    }

    /// Whether a track that takes over a state is read again at once, so that it
    /// gets a text of its own. Off, it keeps that state's waits, and is never
    /// read when that state is finished.
    pub fn confirm_take_overs(&mut self, on: bool) {
        self.confirm_take_overs = on;
    }

    /// Sends the final of each live track's sighting that first reported
    /// [`FINAL_TIMEOUT`] or more before `now`.
    fn time_out(&mut self, at: DateTime<Utc>, now: Instant) {
        for (id, state) in &mut self.live {
            let (Some(report), Some(plate)) = (&mut state.report, state.plate) else {
                continue;
            };
            if !report.closed && now.saturating_duration_since(report.first) >= FINAL_TIMEOUT {
                report.revision += 1;
                report.closed = true;
                report.timed_out = true;
                self.events
                    .push(report.event(state.sighting_id, *id, plate, at));
            }
        }
    }

    pub fn readiness(&self) -> ReadinessCounts {
        self.ring.counts()
    }

    fn fresh(
        &mut self,
        track_id: TrackId,
        last_box: BBox,
        seen_at: DateTime<Utc>,
        born: Instant,
    ) -> TrackState {
        self.next_sighting += 1;
        TrackState {
            track_id,
            sighting: self.next_sighting,
            sighting_id: uuid::Uuid::now_v7(),
            since: seen_at,
            stable: false,
            attempts: 0,
            spent_before: 0,
            reported: 0,
            reads: Vec::new(),
            born,
            threshold_at: None,
            own_from: 0,
            own_text: None,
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
            seen_at,
            plate: None,
            report: None,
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
        let mut state = self.ended.swap_remove(i).state;
        // The same vehicle split by the tracker: its sighting goes on.
        if let Some(report) = state.report.as_mut().filter(|r| !r.timed_out) {
            report.closed = false;
        }
        Some(state)
    }

    fn end(&mut self, id: TrackId, mut state: TrackState, now: Instant) -> TrackOutcome {
        let (text, confidence) = consensus(&state.reads).unzip();
        let confidence = confidence.unwrap_or(0.0);
        let read = confidence >= MIN_CONSENSUS_CONFIDENCE;
        state.entry.read |= read;
        let passing = text.clone().filter(|_| read);
        if let (Some(report), Some(plate)) = (&mut state.report, state.plate) {
            if !report.closed {
                report.revision += 1;
                report.closed = true;
                if let Some(text) = &passing {
                    report.text = text.clone();
                    report.confidence = confidence;
                }
                self.events
                    .push(report.event(state.sighting_id, id, plate, state.seen_at));
            }
        }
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

/// Reports a track's new read when its consensus passes for the first time
/// or with a changed text. A first text that an ended sighting on this camera
/// passed with reopens that sighting.
fn report_read(
    state: &mut TrackState,
    track_id: TrackId,
    ended: &mut [Ended],
    events: &mut Vec<SightingEvent>,
    now: Instant,
) {
    let (Some((text, confidence)), Some(plate)) = (consensus(&state.reads), state.plate) else {
        return;
    };
    if confidence < MIN_CONSENSUS_CONFIDENCE {
        return;
    }
    let report = match &mut state.report {
        Some(r) if r.closed || r.text == text => return,
        Some(r) => r,
        None => {
            let earlier = ended
                .iter_mut()
                .filter(|e| e.text.as_ref() == Some(&text))
                .filter(|e| e.state.report.as_ref().is_some_and(|r| !r.timed_out))
                .find_map(|e| {
                    let report = e.state.report.take()?;
                    // A later track may still take the ended state over: a
                    // fresh id keeps it from reporting under this one again.
                    state.sighting_id =
                        std::mem::replace(&mut e.state.sighting_id, uuid::Uuid::now_v7());
                    Some(report)
                });
            state.report.insert(earlier.unwrap_or_else(|| Report {
                revision: 0,
                text: text.clone(),
                confidence,
                started_at: state.seen_at,
                first: now,
                closed: false,
                timed_out: false,
            }))
        }
    };
    report.revision += 1;
    report.closed = false;
    report.text = text;
    report.confidence = confidence;
    events.push(report.event(state.sighting_id, track_id, plate, state.seen_at));
}

/// One frame's work on one track.
struct Job<'a> {
    rgb: &'a [u8],
    frame: &'a Frame,
    bbox: BBox,
    frame_no: u64,
    now: Instant,
    /// See [`AlprCamera::confirm_take_overs`].
    confirm: bool,
}

impl Job<'_> {
    fn run(
        &self,
        state: &mut TrackState,
        localiser: &dyn PlateLocaliser,
        recogniser: &dyn PlateRecogniser,
    ) -> Result<(), AlprError> {
        if state.done || state.attempts - state.spent_before >= MAX_ATTEMPTS {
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
        state.threshold_at.get_or_insert(self.now);
        let (plate, pw, ph) = crop(&vehicle, vw, vh, &best.bbox)?;
        // The vehicle crop starts at the box's corner, clamped into the frame.
        let (ox, oy) = (self.bbox.x1.max(0.0), self.bbox.y1.max(0.0));
        let b = &best.bbox;
        let px = |v: f32| v.round().max(0.0) as u32;
        let (vx, vy) = (px(ox), px(oy));
        let plate_seen = PlateSeen {
            px: px(b.width()),
            bbox: [px(ox + b.x1), px(oy + b.y1), px(b.width()), px(b.y2 - b.y1)],
            vehicle: [
                vx,
                vy,
                px(self.bbox.x2).saturating_sub(vx),
                px(self.bbox.y2).saturating_sub(vy),
            ],
            frame_w: fw,
            frame_h: fh,
        };
        let sharp = sharpness(&plate, pw, ph) >= MIN_SHARPNESS;
        self.gate_checked(state, sharp);
        if !sharp {
            return Ok(());
        }
        state.entry.crops_sharp += 1;
        state.plate = Some(plate_seen);
        state.attempts += 1;
        state.last_attempt = Some(self.now);
        let read = recogniser.read(&plate, pw, ph);
        if let Ok(read) = &read {
            state.reads.push(read.clone());
        }
        match consensus_kept(&state.reads) {
            // Reads that were taken over can outvote this track's own.
            Some((text, share, kept))
                if share >= MIN_CONSENSUS_CONFIDENCE
                    && kept >= MIN_READS_TO_FINISH
                    && (!self.confirm || state.own_consensus().as_ref() == Some(&text)) =>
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

    // ── SPEC-253: sighting events ──

    const A: &str = "QZ7MARKER9";
    const B: &str = "QZ7MARKER8";

    impl Sim {
        /// The events so far, as (id, revision, final, text).
        fn events(&mut self) -> Vec<(uuid::Uuid, u64, bool, String)> {
            self.cam
                .take_events()
                .into_iter()
                .map(|e| {
                    (
                        e.sighting_id,
                        e.revision,
                        e.is_final,
                        e.text.expose().to_string(),
                    )
                })
                .collect()
        }
    }

    /// (revision, final, text) of each event; panics unless all share one id.
    fn one_sighting(events: &[(uuid::Uuid, u64, bool, String)]) -> Vec<(u64, bool, &str)> {
        assert!(events.iter().all(|e| e.0 == events[0].0), "{events:?}");
        events.iter().map(|e| (e.1, e.2, e.3.as_str())).collect()
    }

    #[test]
    fn a_track_that_never_reads_reports_nothing() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.3)]);
        sim.track(1, VEHICLE, 100);
        assert_eq!(sim.events(), Vec::new());
    }

    #[test]
    fn a_read_track_reports_once_on_its_first_pass_and_once_at_its_end() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
        for age in 0..20 {
            sim.step(&[vehicle(1, age, VEHICLE)]);
        }
        let first = sim.cam.take_events();
        assert_eq!(first.len(), 1, "{first:?}");
        let e = &first[0];
        assert_eq!(e.sighting_id.get_version_num(), 7);
        assert_eq!((e.track_id, e.revision, e.is_final), (1, 1, false));
        assert_eq!(e.text.expose(), A);
        assert!((e.confidence - 0.99).abs() < 1e-5);
        // The plate at x 100..400, y 50..110 of the crop at (100, 20).
        assert_eq!(e.plate_box, [200, 70, 300, 60]);
        assert_eq!(e.vehicle_box, [100, 20, 600, 200]);
        assert_eq!((e.plate_px, e.frame_w, e.frame_h), (300, 1536, 240));
        assert_eq!(e.started_at, sim.frame.captured_at);
        let shown = format!("{e:?}");
        assert!(!shown.contains(A), "{shown}");

        sim.step(&[]);
        let last = sim.cam.take_events();
        assert_eq!(last.len(), 1);
        assert_eq!(
            (last[0].sighting_id, last[0].revision, last[0].is_final),
            (e.sighting_id, 2, true)
        );
        assert_eq!(sim.cam.take_events().len(), 0);
    }

    #[test]
    fn a_changed_passing_text_gives_a_new_revision() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.95), read(B, 0.99)]);
        sim.track(1, VEHICLE, 20);
        let events = sim.events();
        assert_eq!(
            one_sighting(&events),
            [(1, false, A), (2, false, B), (3, true, B)]
        );
    }

    /// The vehicle came closer between the two reads, past the frame's corner.
    #[test]
    fn a_report_has_the_vehicles_box_on_the_frame_of_its_own_read() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.95), read(B, 0.99)]);
        let closer = BBox {
            x1: -30.4,
            y1: -10.0,
            x2: 800.6,
            y2: 230.0,
        };
        sim.step(&[vehicle(1, 5, VEHICLE)]);
        assert_eq!(sim.calls(), 1);
        for age in 6..20 {
            sim.step(&[vehicle(1, age, closer)]);
        }
        let boxes: Vec<_> = sim
            .cam
            .take_events()
            .iter()
            .map(|e| e.vehicle_box)
            .collect();
        assert_eq!(boxes, [[100, 20, 600, 200], [0, 0, 801, 230]]);
    }

    #[test]
    fn a_final_after_the_consensus_stopped_passing_carries_the_last_reported_text() {
        let reads = vec![read(A, 0.95), read(B, 0.5)];
        let mut sim = Sim::new(1536, true, 300.0, reads);
        let outcome = sim.track(1, VEHICLE, 100);
        assert!(!outcome.read);
        let events = sim.cam.take_events();
        assert_eq!(events.len(), 2);
        assert_eq!(
            (
                events[1].revision,
                events[1].is_final,
                events[1].text.expose()
            ),
            (2, true, A)
        );
        assert!((events[1].confidence - 0.95).abs() < 1e-5);
    }

    #[test]
    fn a_take_over_keeps_the_sighting_id_and_its_revisions() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
        for age in 0..20 {
            sim.step(&[vehicle(1, age, VEHICLE)]);
        }
        // Id 2 is born while id 1 coasts on the same box.
        for age in 0..20 {
            let mut tracked = vec![vehicle(2, age, VEHICLE)];
            if age < 10 {
                tracked.push(coasting(1, 20 + age, VEHICLE));
            }
            sim.step(&tracked);
        }
        sim.step(&[]);
        let events = sim.events();
        assert_eq!(one_sighting(&events), [(1, false, A), (2, true, A)]);
    }

    #[test]
    fn the_same_first_text_inside_the_merge_window_reopens_the_earlier_sighting() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
        sim.track(1, VEHICLE, 20);
        sim.idle(100);
        sim.track(2, OTHER_VEHICLE, 20);
        let events = sim.events();
        assert_eq!(
            one_sighting(&events),
            [(1, false, A), (2, true, A), (3, false, A), (4, true, A)]
        );
    }

    #[test]
    fn a_merge_found_only_at_the_end_leaves_two_finished_sightings() {
        let reads = vec![read(A, 0.99), read(A, 0.99), read(B, 0.95), read(A, 0.99)];
        let mut sim = Sim::new(1536, true, 300.0, reads);
        sim.track(1, VEHICLE, 20);
        sim.idle(100);
        sim.track(2, OTHER_VEHICLE, 20);
        // The ring counts one sighting; the wire keeps both ids.
        assert_eq!(sim.cam.readiness().tracks, 1);
        let events = sim.events();
        assert_eq!(one_sighting(&events[..2]), [(1, false, A), (2, true, A)]);
        assert_ne!(events[2].0, events[0].0);
        assert_eq!(
            one_sighting(&events[2..]),
            [(1, false, B), (2, false, A), (3, true, A)]
        );
    }

    #[test]
    fn a_track_that_never_ends_is_finalised_after_the_final_timeout_once() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
        for age in 0..20 {
            sim.step(&[vehicle(1, age, VEHICLE)]);
        }
        let first_report = sim.t0 + FRAME_DT * 6;
        assert_eq!(sim.events().len(), 1);
        // The camera's clock just short of the timeout, then at it.
        sim.n = 4 + (FINAL_TIMEOUT.as_millis() / FRAME_DT.as_millis()) as u32;
        sim.step(&[vehicle(1, 20, VEHICLE)]);
        assert_eq!(sim.events(), Vec::new());
        sim.step(&[vehicle(1, 21, VEHICLE)]);
        assert_eq!(sim.t0 + FRAME_DT * sim.n, first_report + FINAL_TIMEOUT);
        let events = sim.events();
        assert_eq!(
            events.iter().map(|e| (e.1, e.2)).collect::<Vec<_>>(),
            [(2, true)]
        );
        for age in 22..40 {
            sim.step(&[vehicle(1, age, VEHICLE)]);
        }
        sim.step(&[]);
        assert_eq!(sim.events(), Vec::new());
    }

    // ── SPEC-254: a track's sighting before its read ──

    impl Sim {
        /// A step one second of wall time after the last.
        fn step_1s(&mut self, tracked: &[TrackedObject]) -> DateTime<Utc> {
            self.frame.captured_at += chrono::TimeDelta::seconds(1);
            self.step(tracked);
            self.frame.captured_at
        }

        /// The sighting of the only live track.
        fn sighting(&self) -> TrackSighting {
            let all: Vec<_> = self.cam.sightings().collect();
            assert_eq!(all.len(), 1, "{all:?}");
            all[0]
        }
    }

    #[test]
    fn a_track_has_the_id_it_reports_under_from_its_first_frame() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
        sim.step(&[vehicle(1, 0, VEHICLE)]);
        let taken_on = sim.sighting();
        assert_eq!(taken_on.track_id, 1);
        assert_eq!(taken_on.sighting_id.get_version_num(), 7);
        assert_eq!(sim.events(), Vec::new());
        for age in 1..20 {
            sim.step(&[vehicle(1, age, VEHICLE)]);
        }
        assert_eq!(sim.sighting().sighting_id, taken_on.sighting_id);
        sim.step(&[]);
        assert_eq!(sim.cam.sightings().count(), 0);
        let events = sim.events();
        assert_eq!(one_sighting(&events), [(1, false, A), (2, true, A)]);
        assert_eq!(events[0].0, taken_on.sighting_id);
    }

    #[test]
    fn a_sighting_spans_its_track_id_from_take_on_to_its_last_detection() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.3)]);
        let first = sim.step_1s(&[vehicle(1, 0, VEHICLE)]);
        let last = sim.step_1s(&[vehicle(1, 1, VEHICLE)]);
        sim.step_1s(&[coasting(1, 2, VEHICLE)]);
        let one = sim.sighting();
        assert_eq!((one.since, one.seen_at), (first, last));

        // Id 2 takes the state over while id 1 coasts, id 3 once it ended.
        let born = sim.step_1s(&[coasting(1, 3, VEHICLE), vehicle(2, 0, VEHICLE)]);
        let two = sim.sighting();
        assert_eq!((two.track_id, two.sighting_id), (2, one.sighting_id));
        assert_eq!((two.since, two.seen_at), (born, born));
        sim.step_1s(&[]);
        let born = sim.step_1s(&[vehicle(3, 0, VEHICLE)]);
        let three = sim.sighting();
        assert_eq!((three.track_id, three.sighting_id), (3, one.sighting_id));
        assert_eq!((three.since, three.seen_at), (born, born));
    }

    /// The worker drops frames, so the first it works is not the track's first.
    #[test]
    fn a_sighting_spans_back_to_its_tracks_birth_before_take_on() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.3)]);
        let taken_on = sim.step_1s(&[vehicle(1, 7, VEHICLE)]);
        let born = taken_on - chrono::TimeDelta::milliseconds(700);
        sim.step_1s(&[vehicle(1, 17, VEHICLE)]);
        assert_eq!(sim.sighting().since, born);
    }

    #[test]
    fn a_track_that_reopens_an_ended_sighting_goes_on_under_its_id() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
        sim.track(1, VEHICLE, 20);
        let ended = sim.events()[0].0;
        sim.step(&[vehicle(2, 0, OTHER_VEHICLE)]);
        assert_ne!(sim.sighting().sighting_id, ended);
        for age in 1..20 {
            sim.step(&[vehicle(2, age, OTHER_VEHICLE)]);
        }
        assert_eq!(sim.events()[0].0, ended);
        assert_eq!(sim.sighting().sighting_id, ended);
    }

    #[test]
    fn a_track_that_takes_over_a_reopened_state_reports_under_another_id() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
        // One read, so that the state it leaves is still worked on.
        sim.track(1, VEHICLE, 6);
        for age in 0..20 {
            sim.step(&[vehicle(2, age, OTHER_VEHICLE)]);
        }
        let reopened = sim.events();
        assert_eq!(
            one_sighting(&reopened),
            [(1, false, A), (2, true, A), (3, false, A)]
        );
        for age in 0..20 {
            sim.step(&[
                vehicle(2, 20 + age, OTHER_VEHICLE),
                vehicle(3, age, VEHICLE),
            ]);
        }
        let taken_over = sim.events();
        assert_eq!(one_sighting(&taken_over), [(1, false, A)]);
        assert_ne!(taken_over[0].0, reopened[0].0);
    }

    // ── SPEC-255: what a track itself showed ──

    impl Sim {
        fn now(&self) -> Instant {
            self.t0 + FRAME_DT * self.n
        }

        /// (track, text) of each live track, by id.
        fn texts(&self) -> Vec<(TrackId, Option<String>)> {
            let mut all: Vec<_> = self
                .cam
                .plate_tracks()
                .map(|t| (t.track_id, t.text.map(|t| t.expose().to_string())))
                .collect();
            all.sort_unstable();
            all
        }

        /// Steps track `id` through `ages` and returns its text after each.
        fn run(&mut self, id: TrackId, ages: std::ops::Range<u32>) -> Vec<Option<String>> {
            ages.map(|age| {
                self.step(&[vehicle(id, age, VEHICLE)]);
                self.texts().remove(0).1
            })
            .collect()
        }

        fn plate_track(&self) -> (Instant, Option<Instant>) {
            let t = self.cam.plate_tracks().next().unwrap();
            (t.born, t.threshold_at)
        }
    }

    fn some(text: &str) -> Option<String> {
        Some(text.to_string())
    }

    #[test]
    fn a_track_is_born_its_age_before_the_frame_it_was_taken_on() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.3)]);
        sim.step(&[vehicle(1, 7, VEHICLE)]);
        let born = sim.now() - Duration::from_millis(700);
        assert_eq!(sim.plate_track().0, born);
        // The worker drops frames; the birth stays.
        sim.n += 10;
        sim.step(&[vehicle(1, 9, VEHICLE)]);
        assert_eq!(sim.plate_track().0, born);
    }

    #[test]
    fn the_threshold_time_is_that_of_the_first_frame_with_a_wide_plate() {
        // No plate, then one too narrow (100 px), then one that is wide
        // enough but blurred: the threshold asks for the width only.
        let mut sim = Sim::new(1536, false, 0.0, plate());
        sim.step(&[vehicle(1, 5, VEHICLE)]);
        assert_eq!(sim.plate_track().1, None);
        let mut closer = |plate_w, age| {
            sim.cam.localiser = Arc::new(Localiser {
                plate_w,
                calls: AtomicU32::new(0),
            });
            sim.step(&[vehicle(1, age, VEHICLE)]);
            (sim.now(), sim.plate_track().1)
        };
        // The gate wait of a parked vehicle skips age 7.
        assert_eq!(closer(100.0, 6).1, None);
        assert_eq!(closer(100.0, 7).1, None);
        let (wide, at) = closer(128.0, 8);
        assert_eq!(at, Some(wide));
        for age in 9..40 {
            assert_eq!(closer(300.0, age).1, Some(wide));
        }
        assert_eq!(sim.calls(), 0);
    }

    #[test]
    fn a_tracks_text_is_the_passing_consensus_of_its_reads() {
        let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.3), read(A, 0.99)]);
        assert_eq!(sim.run(1, 0..6).pop(), Some(None));
        assert_eq!(sim.calls(), 1);
        // Seven sure reads lift the mean share with the unsure one to 0.9; with
        // doubling waits the seventh comes at age 132.
        let texts = sim.run(1, 6..400);
        assert_eq!(texts.last(), Some(&some(A)));
        assert_eq!(texts.iter().filter(|t| t.is_none()).count(), 126);
        let shown = format!("{:?}", sim.cam.plate_tracks().next().unwrap());
        assert!(!shown.contains(A), "{shown}");
    }

    #[test]
    fn a_read_that_contradicts_the_first_takes_the_text_away() {
        let reads = vec![read(A, 0.95), read("XK2OTHER44", 0.95)];
        let mut sim = Sim::new(1536, true, 300.0, reads);
        assert_eq!(sim.run(1, 5..6), [some(A)]);
        assert_eq!(sim.run(1, 6..7), [None]);
        assert_eq!(sim.calls(), 2);
    }

    /// Track 1 reads `A` twice and is finished; track 2 takes its place, while
    /// track 1 coasts or after it ended, and the recogniser then reads `then`.
    fn taken_over(coasts: bool, confirm: bool, then: &str) -> Sim {
        let mut sim = Sim::new(
            1536,
            true,
            300.0,
            vec![read(A, 0.99), read(A, 0.99), read(then, 0.99)],
        );
        sim.cam.confirm_take_overs(confirm);
        assert_eq!(sim.run(1, 0..20).pop(), Some(some(A)));
        assert_eq!(sim.calls(), 2);
        if coasts {
            sim.step(&[coasting(1, 20, VEHICLE), vehicle(2, 0, VEHICLE)]);
        } else {
            sim.step(&[]);
            assert_eq!(sim.texts(), []);
            sim.step(&[vehicle(2, 0, VEHICLE)]);
        }
        assert_eq!(sim.texts(), [(2, None)], "no inherited text");
        assert_eq!(sim.plate_track(), (sim.now(), None));
        sim
    }

    #[test]
    fn a_taken_over_track_has_no_text_and_costs_no_call_by_default() {
        for coasts in [false, true] {
            let mut sim = taken_over(coasts, false, A);
            assert_eq!(sim.run(2, 1..400), vec![None; 399]);
            assert_eq!(sim.calls(), 2);
            assert_eq!(sim.plate_track().1, None);
        }
    }

    #[test]
    fn a_confirmed_take_over_has_the_text_of_its_own_read() {
        for coasts in [false, true] {
            let mut sim = taken_over(coasts, true, A);
            assert_eq!(sim.run(2, 1..5), vec![None; 4]);
            assert_eq!(sim.run(2, 5..6), [some(A)]);
            assert_eq!(sim.plate_track().1, Some(sim.now()));
            // The same plate: one read finishes the track again.
            assert_eq!(sim.run(2, 6..400), vec![some(A); 394]);
            assert_eq!(sim.calls(), 3);

            // Another vehicle on the same spot.
            let mut sim = taken_over(coasts, true, "XK2OTHER44");
            assert_eq!(sim.run(2, 1..6).pop(), Some(some("XK2OTHER44")));
        }
    }

    /// The waits of a parked vehicle grow to 30 s; its successor has none.
    #[test]
    fn a_confirmed_take_over_is_tried_at_once() {
        // A wide plate no read of which passes, then one that is too narrow.
        for plate_w in [300.0, 100.0] {
            for (confirm, tries) in [(true, vec![5, 6, 8]), (false, vec![])] {
                let mut sim = Sim::new(1536, true, plate_w, vec![read(A, 0.3)]);
                sim.cam.confirm_take_overs(confirm);
                // The last try was at age 132, the next is due at age 260.
                sim.run(1, 0..140);
                let mut at = Vec::new();
                for age in 0..10 {
                    let before = sim.localiser_calls();
                    sim.step(&[vehicle(2, age, VEHICLE)]);
                    if sim.localiser_calls() > before {
                        at.push(age);
                    }
                }
                assert_eq!(at, tries, "{plate_w} {confirm}");
            }
        }
    }

    /// The reads of the vehicle before are not its own, however many they are.
    #[test]
    fn a_first_read_of_another_length_does_not_finish_a_confirmed_take_over() {
        const B: &str = "XK2OTHER44";
        for first in ["", "XK2OTH", B] {
            let mut sim = Sim::new(
                1536,
                true,
                300.0,
                vec![
                    read(A, 0.99),
                    read(A, 0.99),
                    read(first, 0.99),
                    read(B, 0.99),
                ],
            );
            sim.cam.confirm_take_overs(true);
            sim.track(1, VEHICLE, 20);
            assert_eq!(sim.calls(), 2);
            assert_eq!(sim.run(2, 0..400).pop(), Some(some(B)), "{first}");
            assert!(
                sim.calls() > 3 && sim.calls() <= 2 + MAX_ATTEMPTS,
                "{first}"
            );
        }
    }

    /// Cars that stop in one place one after another are each read.
    #[test]
    fn the_attempts_of_the_vehicles_before_do_not_use_up_a_confirmed_take_overs() {
        for confirm in [true, false] {
            let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.3)]);
            sim.cam.confirm_take_overs(confirm);
            sim.track(1, VEHICLE, 5_000);
            assert_eq!(sim.calls(), MAX_ATTEMPTS);
            sim.track(2, VEHICLE, 5_000);
            let all = if confirm { 2 } else { 1 } * MAX_ATTEMPTS;
            assert_eq!(sim.calls(), all);
        }
    }

    /// The camera sent nothing for a while and the worker ended its tracks; the
    /// tracker did not.
    #[test]
    fn a_track_that_goes_on_after_it_was_ended_keeps_its_text() {
        for confirm in [true, false] {
            let mut sim = Sim::new(1536, true, 300.0, vec![read(A, 0.99)]);
            sim.cam.confirm_take_overs(confirm);
            sim.run(1, 0..20);
            let shown = sim.plate_track();
            sim.cam.end_tracks(sim.now());
            assert_eq!(sim.texts(), []);
            sim.n += 300;
            sim.step(&[vehicle(1, 320, VEHICLE)]);
            assert_eq!(sim.texts(), [(1, some(A))]);
            assert_eq!(sim.plate_track(), shown);
            assert_eq!(sim.calls(), 2);
        }
    }
}
