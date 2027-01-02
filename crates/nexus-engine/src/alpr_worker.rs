//! SPEC-252 shadow mode and SPEC-253 live mode: the plate pipeline worker.
//!
//! The supervisors hand it the frames of cameras whose ALPR mode is not off
//! (through [`AlprFeed`]); it runs one [`AlprCamera`] per camera and keeps
//! readiness counts where others can read them ([`AlprHandle`]). Plate text
//! never leaves this worker: a live camera's sightings leave it tokened and
//! sealed, into the plate spool only, and its frame loop is told what the
//! plate lists say of each vehicle, with the token (SPEC-255). The plate's
//! pixels have two ways out. [`FieldCrops`] gets them bare, once per read
//! track, while the cloud may take them. [`PlateCrops`] gets those of a live
//! camera as a JPEG with the sighting id, at the sighting's final, and sends
//! them only once the cloud stored that final (SPEC-254). The vehicle's
//! pixels, in which the plate can be read, have the second way only. For a
//! live camera the worker also writes which sighting each vehicle track
//! belongs to into [`PlateLinks`], ids and times only, for the cloud alert
//! sink. It holds no outbox, bus or tunnel, and logs counts and camera ids
//! only.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_alpr::lists::ListMatch;
use nexus_alpr::sighting::{self, SightingMeta};
use nexus_alpr::token;
use nexus_alpr::{
    AlprCamera, PlateLocaliser, PlateRecogniser, PlateText, ReadinessCounts, SightingEvent,
};
use nexus_cloud_protocol::v1::PlateSighting;
use nexus_pipeline::{AlprFeed, NoopAlprFeed};
use nexus_rules::{PlateListValue, PlateRead, TrackPlateState};
use nexus_store::Store;
use nexus_types::{BBox, CameraId, Frame, TrackedObject};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::field_crops::{self, Crop, FieldCrops};
use crate::plate_crops::{Jpeg, PlateCrops};
use crate::plate_key::PlateKeyStore;
use crate::plate_links::PlateLinks;
use crate::plate_list_store::PlateListStore;

/// The plate localiser and recogniser.
pub type PlateModels = (Arc<dyn PlateLocaliser>, Arc<dyn PlateRecogniser>);

/// Frames waiting for the worker. Each pins a supervisor frame, so the queue
/// is short: a frame that finds it full is dropped.
const QUEUE_FRAMES: usize = 4;
/// The longest side of a vehicle image, in pixels.
const MAX_VEHICLE_SIDE: u32 = 640;
/// The largest JPEG of a vehicle image.
const MAX_VEHICLE_BYTES: usize = 100_000;
/// A camera that sends nothing for this long has its tracks ended.
const TRACK_IDLE: Duration = Duration::from_secs(10);
/// How far back a track's re-id entity row is looked for: the longest window
/// in which re-id itself takes a stored row for the same track. Track ids
/// start again with each tracker, so an older row can be another vehicle's.
const ENTITY_LOOKBACK: chrono::TimeDelta = chrono::TimeDelta::minutes(5);

pub struct AlprWorker;

/// What the worker needs to spool the sightings of live cameras (SPEC-253).
/// No tunnel and no outbox: the spool is written whether or not the cloud is
/// reachable.
pub struct Spool {
    pub store: Arc<Store>,
    pub keys: Arc<PlateKeyStore>,
    /// A short public name of the recogniser, 1 to 64 characters.
    pub recogniser_model: String,
    /// Where the cloud alert sink finds a track's sighting (SPEC-254).
    pub links: Arc<PlateLinks>,
    /// Where the plate of a live camera's sighting waits for the cloud's
    /// answer (SPEC-254).
    pub crops: Arc<PlateCrops>,
}

impl AlprWorker {
    /// Starts the worker, which spools the sightings of the cameras set live
    /// through [`AlprHandle::set_live`] and offers the field crops of every
    /// camera. Without models, on a Hailo profile, or with no profile (the
    /// probe did not answer in time), it starts nothing: the feed drops every
    /// frame and [`AlprHandle::available`] says why. Rows an earlier run left
    /// open in the spool are made final either way. `lists` is what the plates
    /// of live cameras are looked up in (SPEC-255).
    pub fn spawn_live(
        models: Option<PlateModels>,
        profile: Option<&str>,
        spool: Spool,
        lists: Arc<PlateListStore>,
        crops: Option<Arc<FieldCrops>>,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        Self::start(
            models,
            profile,
            Some(spool),
            Some(lists),
            crops,
            TRACK_IDLE,
            QUEUE_FRAMES,
        )
    }

    /// The shadow-only worker the tests of other modules start: no spool.
    #[cfg(test)]
    pub fn spawn(
        models: Option<PlateModels>,
        profile: Option<&str>,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        Self::spawn_with(models, profile, TRACK_IDLE, QUEUE_FRAMES)
    }

    #[cfg(test)]
    fn spawn_with(
        models: Option<PlateModels>,
        profile: Option<&str>,
        idle: Duration,
        queue: usize,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        Self::start(models, profile, None, None, None, idle, queue)
    }

    fn start(
        models: Option<PlateModels>,
        profile: Option<&str>,
        spool: Option<Spool>,
        lists: Option<Arc<PlateListStore>>,
        crops: Option<Arc<FieldCrops>>,
        idle: Duration,
        queue: usize,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        let unavailable = match (profile, &models) {
            // An unknown profile may be a Hailo one.
            (None, _) => Some("profile_unknown"),
            // The plate models run on ONNX Runtime, which a Hailo box keeps
            // for its detector.
            (Some("hailo"), _) => Some("hailo"),
            (_, None) => Some("models_missing"),
            _ => None,
        };
        let shared = Arc::<Mutex<Shared>>::default();
        let handle = AlprHandle {
            unavailable,
            shared: shared.clone(),
        };
        let Some(models) = models.filter(|_| unavailable.is_none()) else {
            // Rows an earlier run left open still become final.
            if let Some(spool) = spool {
                tokio::spawn(async move { finalise_left_open(&spool).await });
            }
            return (Arc::new(NoopAlprFeed), handle);
        };
        let (tx, rx) = mpsc::channel(queue.max(1));
        let plates = spool.as_ref().map(|spool| {
            Arc::new(TrackPlates {
                keys: spool.keys.clone(),
                lists,
                cameras: parking_lot::Mutex::default(),
            })
        });
        let feed = Feed {
            tx,
            shared: shared.clone(),
            plates: plates.clone(),
        };
        tokio::spawn(run(models, rx, shared, idle, spool, plates, crops));
        (Arc::new(feed), handle)
    }
}

#[derive(Default)]
struct Shared {
    counts: HashMap<CameraId, ReadinessCounts>,
    /// Bumped by [`AlprHandle::forget`]: a frame or a state of an earlier
    /// generation is stale.
    generation: HashMap<CameraId, u64>,
    /// Cameras whose stored mode is live.
    live: HashSet<CameraId>,
    /// Cameras set to off or deleted since the start. Their supervisor feeds
    /// on until the reconciler stops it.
    off: HashSet<CameraId>,
    no_key_drops: u64,
}

impl Shared {
    fn generation(&self, camera_id: CameraId) -> u64 {
        self.generation.get(&camera_id).copied().unwrap_or(0)
    }

    /// Whether the camera's stored mode is live and nothing set it off since
    /// the work of `generation` was queued.
    fn is_live(&self, camera_id: CameraId, generation: u64) -> bool {
        self.live.contains(&camera_id)
            && !self.off.contains(&camera_id)
            && self.generation(camera_id) == generation
    }
}

fn lock(shared: &Mutex<Shared>) -> std::sync::MutexGuard<'_, Shared> {
    // Counts only: a panic elsewhere leaves nothing half-written worth refusing.
    shared
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the rest of the engine may know of the worker. Cheap to clone.
#[derive(Clone)]
pub struct AlprHandle {
    unavailable: Option<&'static str>,
    shared: Arc<Mutex<Shared>>,
}

impl AlprHandle {
    /// `Err("hailo")`, `Err("models_missing")` or `Err("profile_unknown")`
    /// when the worker does not run.
    pub fn available(&self) -> Result<(), &'static str> {
        self.unavailable.map_or(Ok(()), Err)
    }

    /// The camera's counts, kept from its first frame until it is forgotten.
    pub fn readiness(&self, camera_id: CameraId) -> Option<ReadinessCounts> {
        lock(&self.shared).counts.get(&camera_id).cloned()
    }

    /// Whether the camera's stored mode is live: only a live camera's
    /// sightings are spooled. A camera whose mode is off is forgotten after
    /// this call.
    pub fn set_live(&self, camera_id: CameraId, live: bool) {
        let mut shared = lock(&self.shared);
        shared.off.remove(&camera_id);
        if live {
            shared.live.insert(camera_id);
        } else {
            shared.live.remove(&camera_id);
        }
    }

    /// Live reads dropped for want of a plate key.
    #[cfg_attr(not(test), allow(dead_code))] // read by tests; the count is logged
    pub fn plate_no_key_drops(&self) -> u64 {
        lock(&self.shared).no_key_drops
    }

    /// Drops the camera's counts and track state, for a camera whose mode
    /// went back to off. Frames it queued before are dropped too, and it
    /// hands over no crop until the next [`Self::set_live`].
    pub fn forget(&self, camera_id: CameraId) {
        let mut shared = lock(&self.shared);
        shared.counts.remove(&camera_id);
        *shared.generation.entry(camera_id).or_default() += 1;
        shared.off.insert(camera_id);
    }
}

struct Queued {
    camera_id: CameraId,
    generation: u64,
    frame: Arc<Frame>,
    tracked: Arc<Vec<TrackedObject>>,
}

struct Feed {
    tx: mpsc::Sender<Queued>,
    shared: Arc<Mutex<Shared>>,
    /// `None` without a spool: no camera can be live.
    plates: Option<Arc<TrackPlates>>,
}

impl AlprFeed for Feed {
    fn submit(&self, camera_id: CameraId, frame: Arc<Frame>, tracked: Arc<Vec<TrackedObject>>) {
        let generation = lock(&self.shared).generation(camera_id);
        let queued = Queued {
            camera_id,
            generation,
            frame,
            tracked,
        };
        // try_send: a full queue drops the frame rather than stall the
        // supervisor.
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(queued) {
            debug!(camera_id, "alpr: queue full, frame dropped");
        }
    }

    fn plate_states(&self, camera_id: CameraId) -> Vec<TrackPlateState> {
        let now = chrono::Utc::now().timestamp();
        let plates = self.plates.as_ref();
        plates.map_or_else(Vec::new, |p| p.states(camera_id, now))
    }
}

/// How long the last state of a track that ended is kept: longer than the frame
/// loop waits for it, a frame loop that is behind included.
const FINAL_KEPT: Duration = Duration::from_secs(15);
/// Ended tracks kept per camera, should a tracker start ids without end.
const MAX_FINALS: usize = 256;

/// SPEC-255: the plates of live cameras' vehicle tracks, written by the worker
/// and read by the frame loops. It holds what was read and not what a list
/// says of it: that is looked up at each call, so a list, a key or an expiry
/// that changes counts from the next frame on, whatever the worker does.
struct TrackPlates {
    keys: Arc<PlateKeyStore>,
    lists: Option<Arc<PlateListStore>>,
    cameras: parking_lot::Mutex<HashMap<CameraId, CameraPlates>>,
}

#[derive(Default)]
struct CameraPlates {
    live: HashMap<u64, TrackPlate>,
    /// Oldest first, each with the time it ended.
    ended: VecDeque<(std::time::Instant, TrackPlate)>,
}

struct TrackPlate {
    track_id: u64,
    born: std::time::Instant,
    threshold_at: Option<std::time::Instant>,
    sighting_id: uuid::Uuid,
    read: Option<TokenRead>,
}

/// A track's text and its tokens under one plate key. Never printed.
struct TokenRead {
    text: PlateText,
    key_version: u32,
    /// The [`PlateKeyStore::removals`] the key was read at.
    removals: u64,
    /// See [`PlateRead::enrolled_at_ms`].
    enrolled_at_ms: i64,
    token_hex: String,
    exact: [u8; 16],
    folded: [u8; 16],
}

impl TrackPlates {
    /// Takes over what the worker knows of a live camera's tracks after a frame.
    /// A track it no longer has gets its last state.
    fn publish(&self, camera_id: CameraId, alpr: &AlprCamera, now: std::time::Instant) {
        // Read in this order, see [`PlateKeyStore::removals`].
        let removals = self.keys.removals();
        let key = self.keys.current_of();
        let mut cameras = self.cameras.lock();
        let camera = cameras.entry(camera_id).or_default();
        let mut before = std::mem::take(&mut camera.live);
        for track in alpr.plate_tracks() {
            // An id that was used again is another vehicle's.
            let known = before
                .get(&track.track_id)
                .is_some_and(|t| t.born == track.born);
            let old = known
                .then(|| before.remove(&track.track_id))
                .flatten()
                .and_then(|t| t.read);
            let read = track
                .text
                .zip(key.as_ref())
                .and_then(|(text, (key, enrolment))| {
                    let made = |r: &TokenRead| {
                        r.text == *text && r.key_version == key.version && r.removals == removals
                    };
                    old.filter(made).or_else(|| {
                        let (token_hex, exact, folded) = token::list_tokens(key, text)?;
                        Some(TokenRead {
                            text: text.clone(),
                            key_version: key.version,
                            removals,
                            enrolled_at_ms: enrolment.unwrap_or_default(),
                            token_hex,
                            exact,
                            folded,
                        })
                    })
                });
            let plate = TrackPlate {
                track_id: track.track_id,
                born: track.born,
                threshold_at: track.threshold_at,
                sighting_id: track.sighting_id,
                read,
            };
            camera.live.insert(track.track_id, plate);
        }
        camera.ended.extend(before.into_values().map(|t| (now, t)));
        let over = camera.ended.len().saturating_sub(MAX_FINALS);
        camera.ended.drain(..over);
    }

    /// Each track's state at this moment. A track in view comes before one that
    /// ended, should both be the same track.
    fn states(&self, camera_id: CameraId, now_unix: i64) -> Vec<TrackPlateState> {
        let lists = self.lists.as_ref().and_then(|l| l.current());
        let (key_version, removals) = (self.keys.version(), self.keys.removals());
        let value = |r: &TokenRead| {
            if r.removals != removals || r.key_version != key_version {
                return (PlateListValue::Unreadable, None, false);
            }
            let Some(lists) = &lists else {
                return (PlateListValue::Unlisted, None, false);
            };
            if lists.key_version() != u64::from(r.key_version) {
                return (PlateListValue::Unreadable, None, false);
            }
            match lists.lookup(&r.exact, &r.folded, now_unix) {
                ListMatch::Allow { list_id } => (PlateListValue::Allow, Some(list_id), false),
                ListMatch::Watch { list_id, possible } => {
                    (PlateListValue::Watch, Some(list_id), possible)
                }
                ListMatch::Unlisted => (PlateListValue::Unlisted, None, false),
            }
        };
        let state = |t: &TrackPlate, is_final| TrackPlateState {
            track_id: t.track_id,
            born: t.born,
            threshold_at: t.threshold_at,
            read: t.read.as_ref().map(|r| {
                let (value, list_id, possible) = value(r);
                PlateRead {
                    value,
                    possible,
                    list_id,
                    sighting_id: t.sighting_id,
                    is_final,
                    token_hex: r.token_hex.clone(),
                    key_version: r.key_version,
                    enrolled_at_ms: r.enrolled_at_ms,
                }
            }),
        };
        let cameras = self.cameras.lock();
        let Some(camera) = cameras.get(&camera_id) else {
            return Vec::new();
        };
        let live = camera.live.values().map(|t| state(t, false));
        // The newest first: a track can end, come back and end again.
        let ended = camera.ended.iter().rev().map(|(_, t)| state(t, true));
        live.chain(ended).collect()
    }

    /// Drops the cameras `keep` refuses and the last states that are old.
    fn tidy(&self, now: std::time::Instant, keep: impl Fn(CameraId) -> bool) {
        let mut cameras = self.cameras.lock();
        cameras.retain(|id, _| keep(*id));
        for camera in cameras.values_mut() {
            let old = |at: std::time::Instant| now.saturating_duration_since(at) >= FINAL_KEPT;
            camera.ended.retain(|(at, _)| !old(*at));
        }
    }
}

/// One camera's pipeline in the worker.
struct Camera {
    alpr: AlprCamera,
    generation: u64,
    last_frame: tokio::time::Instant,
    /// The monotonic time of the last frame, at which idle tracks end.
    last_mono: std::time::Instant,
    /// Live sightings without their final yet, as last built, each with
    /// the [`PlateKeyStore::removals`] its key was read at.
    open: HashMap<uuid::Uuid, (u64, PlateSighting)>,
    /// Sightings the worker made final when the camera left live; their
    /// later events are dropped, up to their own final.
    closed: HashSet<uuid::Uuid>,
    /// The re-id entity id a sighting used, kept for its later revisions.
    entities: HashMap<uuid::Uuid, String>,
    /// The images of each sighting without its final yet, as last reported.
    crops: HashMap<uuid::Uuid, Images>,
}

/// What the camera saw at one read, both cut from the read's own frame.
struct Images {
    plate: Crop,
    /// Cut for a live camera only; the plate goes on without it.
    vehicle: Option<Crop>,
}

async fn run(
    (localiser, recogniser): PlateModels,
    mut rx: mpsc::Receiver<Queued>,
    shared: Arc<Mutex<Shared>>,
    idle: Duration,
    spool: Option<Spool>,
    plates: Option<Arc<TrackPlates>>,
    crops: Option<Arc<FieldCrops>>,
) {
    if let Some(spool) = &spool {
        finalise_left_open(spool).await;
    }
    let mut cameras: HashMap<CameraId, Camera> = HashMap::new();
    loop {
        match tokio::time::timeout(idle, rx.recv()).await {
            Ok(None) => return,
            Ok(Some(q)) => {
                if q.generation != lock(&shared).generation(q.camera_id) {
                    continue;
                }
                // State of an earlier generation goes, its open sightings final.
                if let Some(mut stale) = cameras.remove(&q.camera_id) {
                    if stale.generation == q.generation {
                        cameras.insert(q.camera_id, stale);
                    } else if let Some(spool) = &spool {
                        if let Some(plates) = &plates {
                            plates.cameras.lock().remove(&q.camera_id);
                        }
                        close_open(spool, q.camera_id, &mut stale).await;
                    }
                }
                let camera = cameras.entry(q.camera_id).or_insert_with(|| Camera {
                    alpr: AlprCamera::new(localiser.clone(), recogniser.clone()),
                    generation: q.generation,
                    last_frame: tokio::time::Instant::now(),
                    last_mono: q.frame.captured_mono,
                    open: HashMap::new(),
                    closed: HashSet::new(),
                    entities: HashMap::new(),
                    crops: HashMap::new(),
                });
                camera.last_frame = tokio::time::Instant::now();
                camera.last_mono = q.frame.captured_mono;
                let (ended, events) = tokio::task::block_in_place(|| {
                    // Only a list asks for a second read of a taken-over track.
                    let live = lock(&shared).is_live(q.camera_id, camera.generation);
                    camera.alpr.confirm_take_overs(live);
                    let ended = camera
                        .alpr
                        .on_frame(&q.frame, &q.tracked, q.frame.captured_mono)
                        .len();
                    // First of all: a rule may wait for it.
                    tell_plates(plates.as_deref(), &shared, q.camera_id, camera);
                    if let Some(spool) = &spool {
                        link_tracks(spool, &shared, q.camera_id, camera);
                    }
                    let events = camera.alpr.take_events();
                    if let Some(crops) = &crops {
                        crop_events(
                            crops,
                            spool.as_ref(),
                            &shared,
                            q.camera_id,
                            camera,
                            &events,
                            Some(&q.frame),
                        );
                    }
                    (ended, events)
                });
                // Spooled before the counts show the track, so a reader of the
                // counts sees the spool already written.
                spool_events(spool.as_ref(), &shared, q.camera_id, camera, events).await;
                publish(&shared, q.camera_id, camera, ended);
            }
            Err(_) => {}
        }
        // A track that got no update for `idle` ends here: the trailing
        // frame that would have ended it may have been dropped.
        for (id, camera) in &mut cameras {
            // Ended text leaves memory at its window, frames or not.
            camera.alpr.expire(std::time::Instant::now());
            if camera.last_frame.elapsed() >= idle {
                let ended = camera.alpr.end_tracks(camera.last_mono).len();
                tell_plates(plates.as_deref(), &shared, *id, camera);
                let events = camera.alpr.take_events();
                if let Some(crops) = &crops {
                    tokio::task::block_in_place(|| {
                        crop_events(crops, spool.as_ref(), &shared, *id, camera, &events, None);
                    });
                }
                spool_events(spool.as_ref(), &shared, *id, camera, events).await;
                if ended > 0 {
                    publish(&shared, *id, camera, ended);
                }
            }
        }
        if let Some(spool) = &spool {
            // A camera that left live (off included, even if it is live again
            // by now) has its open sightings made final before its state may
            // be dropped below.
            for (id, camera) in &mut cameras {
                let left = {
                    let shared = lock(&shared);
                    !shared.live.contains(id) || camera.generation != shared.generation(*id)
                };
                if left {
                    close_open(spool, *id, camera).await;
                }
            }
        }
        let shared = lock(&shared);
        cameras.retain(|id, c| c.generation == shared.generation(*id));
        if let Some(plates) = &plates {
            let keep = |id| cameras.contains_key(&id) && shared.live.contains(&id);
            plates.tidy(std::time::Instant::now(), keep);
        }
    }
}

/// Rows left open by a stop become final; once, at start.
async fn finalise_left_open(spool: &Spool) {
    match spool.store.plate_spool_finalise_open().await {
        Ok(0) => {}
        Ok(rows) => info!(rows, "alpr: plate spool rows left open made final"),
        Err(e) => warn!(error = %e, "alpr: plate spool rows left open not made final"),
    }
}

/// Tells the frame loop of a live camera what was read on each of its tracks.
fn tell_plates(
    plates: Option<&TrackPlates>,
    shared: &Mutex<Shared>,
    camera_id: CameraId,
    camera: &Camera,
) {
    if let Some(plates) = plates.filter(|_| lock(shared).is_live(camera_id, camera.generation)) {
        plates.publish(camera_id, &camera.alpr, std::time::Instant::now());
    }
}

/// Writes the sighting of each live track where the cloud alert sink looks it
/// up, for a live camera.
fn link_tracks(spool: &Spool, shared: &Mutex<Shared>, camera_id: CameraId, camera: &Camera) {
    if !lock(shared).is_live(camera_id, camera.generation) {
        return;
    }
    for sighting in camera.alpr.sightings() {
        spool.links.put(camera_id, sighting);
    }
}

/// Keeps the plate of each sighting reported on `frame`, and offers the kept
/// one at the sighting's final. A sighting that a tracker split reopened has
/// none left, so it is offered once per tracked read. A camera that is off
/// keeps and offers nothing. A live camera's also goes to the plate crops, as
/// a JPEG and with one of its vehicle, unless the worker closed the sighting
/// itself.
fn crop_events(
    crops: &FieldCrops,
    spool: Option<&Spool>,
    shared: &Mutex<Shared>,
    camera_id: CameraId,
    camera: &mut Camera,
    events: &[SightingEvent],
    frame: Option<&Frame>,
) {
    let generation = camera.generation;
    let is_live = || lock(shared).is_live(camera_id, generation);
    for event in events {
        // A report before the final comes of a read on `frame` itself.
        let seen = frame.filter(|_| !event.is_final).and_then(|frame| {
            let enrolment = crops.enrolment()?;
            Some(Images {
                plate: cut(frame, event.plate_box, enrolment)?,
                vehicle: spool
                    .filter(|_| is_live())
                    .and_then(|_| cut_vehicle(frame, event.vehicle_box, enrolment)),
            })
        });
        // Encoded before the lock, which the supervisors take per frame.
        let jpegs = spool
            .filter(|_| event.is_final && !camera.closed.contains(&event.sighting_id))
            .filter(|_| is_live())
            .and_then(|spool| {
                let Images { plate, vehicle } = camera.crops.get(&event.sighting_id)?;
                let encode = |crop, max_bytes| {
                    let jpeg = field_crops::encode(crop, max_bytes);
                    if jpeg.is_none() {
                        debug!("alpr: a plate or vehicle that makes no small JPEG was dropped");
                    }
                    jpeg
                };
                let vehicle = vehicle.as_ref();
                let jpegs: Vec<Jpeg> = [
                    encode(plate, field_crops::MAX_JPEG_BYTES).map(Jpeg::Plate),
                    vehicle
                        .and_then(|vehicle| encode(vehicle, MAX_VEHICLE_BYTES))
                        .map(Jpeg::Vehicle),
                ]
                .into_iter()
                .flatten()
                .collect();
                (!jpegs.is_empty()).then_some((&spool.crops, jpegs, plate.enrolment))
            });
        // Held to the end, so that nothing is offered once `forget` returned.
        let shared = lock(shared);
        if shared.off.contains(&camera_id) || shared.generation(camera_id) != camera.generation {
            return;
        }
        let kept = camera.crops.remove(&event.sighting_id);
        if event.is_final {
            let dropped = kept.and_then(|images| crops.offer(images.plate));
            let images_dropped = jpegs
                .filter(|_| shared.is_live(camera_id, camera.generation))
                .and_then(|(plates, jpegs, enrolment)| {
                    plates.hold(
                        event.sighting_id.to_string(),
                        event.revision,
                        jpegs,
                        enrolment,
                    )
                });
            // Logged without the lock, which the supervisors take per frame.
            drop(shared);
            if let Some(total) = dropped {
                warn!(total, "alpr: field crops dropped, the queue is full");
            }
            if let Some(total) = images_dropped {
                warn!(
                    total,
                    "alpr: plate and vehicle images dropped, too many are held"
                );
            }
        } else if let Some(images) = seen {
            camera.crops.insert(event.sighting_id, images);
        }
    }
}

/// The pixels of `frame` under a box (x, y, w, h), at their own size.
fn cut(frame: &Frame, [x, y, w, h]: [u32; 4], enrolment: u64) -> Option<Crop> {
    let (x2, y2) = (
        x.saturating_add(w).min(frame.width),
        y.saturating_add(h).min(frame.height),
    );
    let (width, height) = (x2.checked_sub(x)?, y2.checked_sub(y)?);
    let bbox = BBox {
        x1: x as f32,
        y1: y as f32,
        x2: x2 as f32,
        y2: y2 as f32,
    };
    let rgb = nexus_reid::frame_to_rgb_borrowed_or_owned(frame).ok()?;
    let rgb = nexus_reid::crop_and_resize(
        rgb.as_slice(),
        frame.width,
        frame.height,
        &bbox,
        width,
        height,
    )
    .ok()?;
    Some(Crop {
        rgb,
        width,
        height,
        enrolment,
    })
}

/// The vehicle's pixels, scaled down to [`MAX_VEHICLE_SIDE`] where they are
/// larger, so that an open sighting holds no full-size frame.
fn cut_vehicle(frame: &Frame, vehicle_box: [u32; 4], enrolment: u64) -> Option<Crop> {
    let own = cut(frame, vehicle_box, enrolment)?;
    let longest = own.width.max(own.height);
    if longest <= MAX_VEHICLE_SIDE {
        return Some(own);
    }
    let scaled = |side: u32| (side * MAX_VEHICLE_SIDE / longest).max(1);
    let (width, height) = (scaled(own.width), scaled(own.height));
    let own = image::RgbImage::from_raw(own.width, own.height, own.rgb)?;
    let triangle = image::imageops::FilterType::Triangle;
    Some(Crop {
        rgb: image::imageops::resize(&own, width, height, triangle).into_raw(),
        width,
        height,
        enrolment,
    })
}

/// Spools the camera's new sighting events when its stored mode is live;
/// otherwise drops them.
async fn spool_events(
    spool: Option<&Spool>,
    shared: &Mutex<Shared>,
    camera_id: CameraId,
    camera: &mut Camera,
    events: Vec<SightingEvent>,
) {
    let Some(spool) = spool.filter(|_| lock(shared).live.contains(&camera_id)) else {
        return;
    };
    for event in events {
        // The open sightings of a removed key end here, unwritten.
        let removals = spool.keys.removals();
        if camera.open.values().any(|(at, _)| *at != removals) {
            close_open(spool, camera_id, camera).await;
        }
        let id = event.sighting_id;
        if camera.closed.contains(&id) {
            if event.is_final {
                camera.closed.remove(&id);
            }
            continue;
        }
        let Some(key) = spool.keys.current() else {
            let drops = {
                let mut shared = lock(shared);
                shared.no_key_drops += 1;
                shared.no_key_drops
            };
            warn!(camera_id, drops, "alpr: a live read dropped: no plate key");
            continue;
        };
        let meta = SightingMeta {
            sighting_id: id.to_string(),
            camera_id: u64::try_from(camera_id).unwrap_or_default(),
            entity_local_id: entity_id(spool, camera_id, camera, &event).await,
            revision: event.revision,
            is_final: event.is_final,
            confidence: event.confidence.into(),
            plate_px_width: event.plate_px,
            bbox: event.plate_box,
            frame_w: event.frame_w,
            frame_h: event.frame_h,
            started_ts: rfc3339(event.started_at),
            ts: rfc3339(event.at),
            recogniser_model: spool.recogniser_model.clone(),
        };
        let Some(sealed) = sighting::build(&key, &event.text, meta) else {
            debug!(camera_id, "alpr: a read the plate rules refuse was dropped");
            continue;
        };
        let item = PlateSighting::from(sealed);
        let written = write(spool, camera_id, removals, &item).await;
        if !event.is_final {
            // Open even when refused, so that it ends above and does not go
            // on under the next key.
            camera.open.insert(id, (removals, item));
        } else if written {
            camera.open.remove(&id);
            camera.entities.remove(&id);
        }
    }
}

/// The re-id entity id of the event's track, else the sighting id. A
/// sighting that used a re-id id keeps it.
async fn entity_id(
    spool: &Spool,
    camera_id: CameraId,
    camera: &mut Camera,
    event: &SightingEvent,
) -> String {
    if let Some(entity) = camera.entities.get(&event.sighting_id) {
        return entity.clone();
    }
    let since = chrono::Utc::now() - ENTITY_LOOKBACK;
    match spool
        .store
        .load_recent_entity_locals_for_camera(camera_id, since)
        .await
    {
        Ok(rows) => {
            // The wire takes 1 to 64 characters.
            if let Some(row) = rows.into_iter().find(|r| {
                r.track_id == event.track_id && (1..=64).contains(&r.entity_local_id.len())
            }) {
                camera
                    .entities
                    .insert(event.sighting_id, row.entity_local_id.clone());
                return row.entity_local_id;
            }
        }
        Err(e) => debug!(camera_id, error = %e, "alpr: re-id entity lookup failed"),
    }
    event.sighting_id.to_string()
}

/// Writes an item built with the key read at `removals`, unless that key was
/// removed since: the item must not reach the next org. `false` when nothing
/// was kept.
async fn write(spool: &Spool, camera_id: CameraId, removals: u64, item: &PlateSighting) -> bool {
    if removals != spool.keys.removals() {
        return false;
    }
    if let Err(e) = spool.store.plate_spool_upsert(item).await {
        warn!(camera_id, error = %e, "alpr: plate spool write failed");
        return false;
    }
    if removals == spool.keys.removals() {
        return true;
    }
    // The key went while the write waited for the database, so the write may
    // have landed after the spool was cleared.
    let landed = [(item.sighting_id.clone(), item.revision)];
    if let Err(e) = spool.store.plate_spool_delete_sent(&landed).await {
        warn!(camera_id, error = %e, "alpr: a removed key's plate spool row not deleted");
        spool.keys.taint_spool();
    }
    false
}

/// Makes the camera's open sightings final in the spool, one revision up;
/// those of a removed key are dropped.
async fn close_open(spool: &Spool, camera_id: CameraId, camera: &mut Camera) {
    for (id, (removals, mut item)) in camera.open.drain() {
        item.revision += 1;
        item.is_final = true;
        write(spool, camera_id, removals, &item).await;
        camera.entities.remove(&id);
        // Nobody gets it any more, and the track can go on for minutes.
        if let Some(images) = camera.crops.get_mut(&id) {
            images.vehicle = None;
        }
        camera.closed.insert(id);
    }
}

fn rfc3339(at: chrono::DateTime<chrono::Utc>) -> String {
    at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Stores the camera's counts, unless it was forgotten meanwhile.
fn publish(shared: &Mutex<Shared>, camera_id: CameraId, camera: &Camera, ended: usize) {
    if ended > 0 {
        debug!(camera_id, ended, "alpr: tracks ended");
    }
    let counts = camera.alpr.readiness();
    let mut shared = lock(shared);
    if shared.generation(camera_id) == camera.generation {
        shared.counts.insert(camera_id, counts);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Instant;

    use chrono::{DateTime, Utc};
    use nexus_alpr::{AlprError, PlateBox, RawRead};
    use nexus_types::{BBox, PixelFormat};

    use super::*;
    use crate::cloud_alert_sink::tests::{plate_sighting_id, vehicle_event, Delivery};
    use crate::field_crops::tests::{crop_id, grant, size, Cloud, SIGNATURE};
    use crate::plate_crops::tests::{dropped, held, images, unused};
    use crate::plate_uplink::tests::{stored, Batch, FakeCloud};
    use crate::plate_uplink::PlateUplink;
    use nexus_cloud_client::outbox::caps;

    /// What the recogniser reads; it must never leave the worker.
    pub(crate) const MARKER: &str = "QZ7MARKER9";
    const VEHICLE: BBox = BBox {
        x1: 100.0,
        y1: 20.0,
        x2: 700.0,
        y2: 220.0,
    };
    const WAIT: Duration = Duration::from_secs(10);

    /// Finds one 300 px plate, or none with `plates` false; counts calls.
    struct Localiser {
        plates: bool,
        calls: AtomicU32,
    }

    impl PlateLocaliser for Localiser {
        fn locate(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<Vec<PlateBox>, AlprError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let plate = PlateBox {
                bbox: BBox {
                    x1: 100.0,
                    y1: 50.0,
                    x2: 400.0,
                    y2: 110.0,
                },
                confidence: 0.9,
            };
            Ok(if self.plates { vec![plate] } else { Vec::new() })
        }
    }

    /// Reads its text, [`MARKER`] by default, with full confidence; counts
    /// calls.
    struct Recogniser(AtomicU32, &'static str);

    impl Default for Recogniser {
        fn default() -> Self {
            Self(AtomicU32::new(0), MARKER)
        }
    }

    impl PlateRecogniser for Recogniser {
        fn read(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<RawRead, AlprError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(RawRead {
                chars: self.1.chars().map(|c| (c, 0.99)).collect(),
            })
        }
    }

    struct Mocks {
        localiser: Arc<Localiser>,
        recogniser: Arc<Recogniser>,
    }

    impl Mocks {
        fn new(plates: bool) -> Self {
            Self {
                localiser: Arc::new(Localiser {
                    plates,
                    calls: AtomicU32::new(0),
                }),
                recogniser: Arc::default(),
            }
        }

        fn models(&self) -> Option<PlateModels> {
            Some((self.localiser.clone(), self.recogniser.clone()))
        }

        fn calls(&self) -> u32 {
            self.localiser.calls.load(Ordering::SeqCst) + self.recogniser.0.load(Ordering::SeqCst)
        }
    }

    /// A sharp 1536-wide frame, the narrowest the pipeline works on. Green and
    /// blue tell a pixel's column and row.
    fn frame() -> Arc<Frame> {
        let (width, height) = (1536u32, 240u32);
        let data = (0..height)
            .flat_map(|y| (0..width).flat_map(move |x| pixel(x, y)))
            .collect();
        Arc::new(Frame {
            camera_id: 1,
            frame_id: 0,
            captured_at: Utc::now(),
            captured_mono: Instant::now(),
            width,
            height,
            format: PixelFormat::Rgb24,
            data: Arc::new(data),
            trace_id: String::new(),
        })
    }

    fn pixel(x: u32, y: u32) -> [u8; 3] {
        let sharp = if (x + y).is_multiple_of(2) { 255 } else { 0 };
        [sharp, (x % 251) as u8, y as u8]
    }

    fn vehicle(age_frames: u32) -> Arc<Vec<TrackedObject>> {
        vehicle_at(age_frames, VEHICLE)
    }

    /// The vehicle 300 px further right on each of three frames in turn, so
    /// two consecutive boxes overlap at an IoU of at most a third: a moving
    /// vehicle, which no localiser back-off for a parked one may skip.
    fn moving_vehicle(age_frames: u32) -> Arc<Vec<TrackedObject>> {
        let dx = 300.0 * (age_frames % 3) as f32;
        vehicle_at(
            age_frames,
            BBox {
                x1: VEHICLE.x1 + dx,
                x2: VEHICLE.x2 + dx,
                ..VEHICLE
            },
        )
    }

    fn vehicle_at(age_frames: u32, bbox: BBox) -> Arc<Vec<TrackedObject>> {
        Arc::new(vec![TrackedObject {
            track_id: 1,
            label: "vehicle.car".to_string(),
            confidence: 0.9,
            bbox,
            detection_bbox: Some(bbox),
            age_frames,
            age_ms: u64::from(age_frames) * 100,
            attributes: Default::default(),
        }])
    }

    /// One vehicle seen for 20 frames, then, with `trailing`, the empty
    /// frame that tells the worker it left.
    pub(crate) fn pass(feed: &dyn AlprFeed, trailing: bool) {
        pass_on(1, feed, trailing);
    }

    /// The same on `camera_id`; the wall time of its frames.
    fn pass_on(camera_id: CameraId, feed: &dyn AlprFeed, trailing: bool) -> DateTime<Utc> {
        let frame = frame();
        let captured_at = frame.captured_at;
        for age in 0..20 {
            feed.submit(camera_id, frame.clone(), vehicle(age));
        }
        if trailing {
            feed.submit(camera_id, frame, Arc::new(Vec::new()));
        }
        captured_at
    }

    pub(crate) async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn counted_pass(handle: &AlprHandle) -> ReadinessCounts {
        until("a finished track", || {
            handle.readiness(1).is_some_and(|c| c.tracks == 1)
        })
        .await;
        handle.readiness(1).unwrap()
    }

    /// A running worker whose recogniser read [`MARKER`] on one finished
    /// track of camera 1, for the tests of what reads its handle. Needs a
    /// multi-threaded runtime.
    pub(crate) async fn handle_after_a_marker_pass() -> AlprHandle {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), WAIT, 64);
        pass(&*feed, true);
        assert_eq!(counted_pass(&handle).await.tracks_read, 1);
        handle
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn readiness_has_the_counts_after_a_run_reaches_consensus() {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), WAIT, 64);
        assert_eq!(handle.available(), Ok(()));
        pass(&*feed, true);
        let counts = counted_pass(&handle).await;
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
        assert_eq!(handle.readiness(2), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_stays_counted_however_long_the_scene_stays_empty() {
        let mocks = Mocks::new(true);
        let idle = Duration::from_millis(50);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), idle, 64);
        // No trailing frame: the worker ends the track on its own.
        pass(&*feed, false);
        assert_eq!(counted_pass(&handle).await.tracks_read, 1);
        tokio::time::sleep(idle * 10).await;
        assert_eq!(handle.readiness(1).map(|c| c.tracks_read), Some(1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn forget_drops_the_counts_and_the_track_state() {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), WAIT, 64);
        pass(&*feed, true);
        counted_pass(&handle).await;
        handle.forget(1);
        assert_eq!(handle.readiness(1), None);
        // Fed again, the camera starts from no finished track.
        let frame = frame();
        feed.submit(1, frame.clone(), vehicle(0));
        until("the camera fed again", || handle.readiness(1).is_some()).await;
        assert_eq!(handle.readiness(1).map(|c| c.tracks), Some(0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn without_models_or_on_hailo_frames_cost_no_model_call() {
        for (with_models, profile, reason) in
            [(true, "hailo", "hailo"), (false, "cpu", "models_missing")]
        {
            let mocks = Mocks::new(true);
            let models = mocks.models().filter(|_| with_models);
            let (feed, handle) = AlprWorker::spawn_with(models, Some(profile), WAIT, 64);
            assert_eq!(handle.available(), Err(reason));
            pass(&*feed, true);
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(mocks.calls(), 0, "{profile}");
            assert_eq!(handle.readiness(1), None, "{profile}");
        }
    }

    /// A probe that never answered leaves the profile unknown: the box may be
    /// a Hailo one, so the worker does not run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unknown_profile_starts_nothing() {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), None, WAIT, 64);
        assert_eq!(handle.available(), Err("profile_unknown"));
        pass(&*feed, true);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(mocks.calls(), 0);
        assert_eq!(handle.readiness(1), None);
    }

    /// Parks its first call until the test lets it go, and counts calls.
    struct ParkingLocaliser {
        entered: Mutex<std::sync::mpsc::Sender<()>>,
        gate: Mutex<std::sync::mpsc::Receiver<()>>,
        calls: AtomicU32,
    }

    impl PlateLocaliser for ParkingLocaliser {
        fn locate(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<Vec<PlateBox>, AlprError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = self.entered.lock().unwrap().send(());
                let _ = self.gate.lock().unwrap().recv();
            }
            Ok(Vec::new())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_queue_drops_frames_and_never_blocks_submit() {
        let (entered_tx, entered) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let localiser = Arc::new(ParkingLocaliser {
            entered: Mutex::new(entered_tx),
            gate: Mutex::new(gate),
            calls: AtomicU32::new(0),
        });
        let models: PlateModels = (localiser.clone(), Arc::new(Recogniser::default()));
        let (feed, _handle) = AlprWorker::spawn_with(Some(models), Some("cpu"), WAIT, 2);
        let frame = frame();
        feed.submit(1, frame.clone(), moving_vehicle(10));
        entered
            .recv_timeout(WAIT)
            .expect("the worker took the first frame");
        let start = Instant::now();
        for age in 11..61 {
            feed.submit(1, frame.clone(), moving_vehicle(age));
        }
        assert!(start.elapsed() < Duration::from_secs(1), "submit blocked");
        drop(release);
        // The parked frame, then the two the queue held: one call each.
        until("the queued frames", || {
            localiser.calls.load(Ordering::SeqCst) >= 3
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(localiser.calls.load(Ordering::SeqCst), 3);
    }

    /// A buffer the leak test's log lines are written into.
    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Set in the child process the leak test runs its pass in.
    const LEAK_CHILD: &str = "NEXUS_ALPR_LEAK_TEST_CHILD";

    /// The plate text reaches no `Debug` output of what the handle returns,
    /// no JSON of the counts, no spooled item, no alert that names the
    /// sighting (nor does a token), no log line at any level, and no file, the
    /// store's database files included; nor does a text the plate rules
    /// refuse. The pass runs in a child process whose working, home and temporary
    /// folders are one fresh folder, so the process-wide subscriber and
    /// working folder touch no other test; this process then walks it.
    #[test]
    fn plate_text_reaches_no_debug_json_log_or_file() {
        if std::env::var_os(LEAK_CHILD).is_some() {
            leak_test_child();
            return;
        }
        run_leak_child("plate_text_reaches_no_debug_json_log_or_file");
    }

    /// Runs `test` of this module in a child process and looks for the marker
    /// in what it printed and wrote.
    fn run_leak_child(test: &str) {
        let dir = tempfile::tempdir().unwrap();
        let name = format!("{}::{test}", module_path!());
        let name = name.split_once("::").unwrap().1;
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([name, "--exact", "--nocapture", "--test-threads=1"])
            .current_dir(dir.path())
            .env(LEAK_CHILD, "1")
            .env("HOME", dir.path())
            .env("TMPDIR", dir.path())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{stdout}{stderr}");
        assert!(
            stdout.contains("1 passed"),
            "the child ran no test: {stdout}"
        );
        let lower = MARKER.to_lowercase();
        for out in [&stdout, &stderr] {
            assert!(!out.contains(MARKER) && !out.contains(&lower), "{out}");
        }
        for (path, bytes) in files_under(dir.path()) {
            // The database and its -wal and -shm files too.
            let text = String::from_utf8_lossy(&bytes);
            assert!(
                !text.contains(MARKER) && !text.contains(&lower),
                "{}",
                path.display()
            );
        }
    }

    fn files_under(dir: &std::path::Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        let mut files = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(path) = stack.pop() {
            if path.is_dir() {
                for entry in std::fs::read_dir(&path).unwrap() {
                    stack.push(entry.unwrap().path());
                }
            } else {
                match std::fs::read(&path) {
                    Ok(bytes) => files.push((path, bytes)),
                    // The store is open and can drop a file of its own.
                    Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::NotFound),
                }
            }
        }
        files
    }

    /// Captures every log line of this child process, one JSON object each.
    fn capture_logs() -> LogBuffer {
        let logs = LogBuffer::default();
        let writer = logs.clone();
        tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .init();
        logs
    }

    fn child_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    fn leak_test_child() {
        let logs = capture_logs();
        let runtime = child_runtime();
        runtime.block_on(async {
            let dir = std::env::current_dir().unwrap();
            let store = test_store(&dir).await;
            let links = Arc::<PlateLinks>::default();
            let (feed, handle) =
                linked_worker(store.clone(), keys(&dir, true), MARKER, links.clone());
            handle.set_live(1, true);
            let captured_at = pass_on(1, &*feed, true);
            let counts = counted_pass(&handle).await;
            let rows = until_rows(&store, "the final row", |r| {
                r.first().is_some_and(|r| r.is_final)
            })
            .await;
            for row in &rows {
                let json = serde_json::to_string(&row.item).unwrap();
                assert!(
                    !json.to_lowercase().contains(&MARKER.to_lowercase()),
                    "{json}"
                );
            }
            let item = &rows[0].item;
            let alert = Delivery::new(links, &[caps::ALERT_PLATE_SIGHTING_ID])
                .send(&vehicle_event(1, 1, captured_at))
                .await;
            let alert = serde_json::to_string(&alert).unwrap().to_lowercase();
            assert!(alert.contains(&item.sighting_id), "{alert}");
            for secret in [MARKER, &item.plate_token, &item.plate_token_folded] {
                assert!(!alert.contains(&secret.to_lowercase()), "{alert}");
            }
            // A read the plate rules refuse is dropped without naming it.
            let (refused, refusing) = live_worker(store.clone(), keys(&dir, true), REFUSED);
            refusing.set_live(1, true);
            pass(&*refused, true);
            counted_pass(&refusing).await;
            assert_eq!(rows_of(&store).await.len(), 1);
            // The marker was read, so there was something to leak.
            assert_eq!(counts.tracks_read, 1);
            let shown = [
                format!("{:?}", handle.available()),
                format!("{:?}", handle.readiness(1)),
                format!("{counts:?}"),
                serde_json::to_string(&counts).unwrap(),
            ];
            for shown in shown {
                assert!(!shown.contains(MARKER), "{shown}");
            }
        });
        drop(runtime);
        let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(!logs.is_empty(), "the subscriber captured nothing");
        assert!(!logs.contains(MARKER), "{logs}");
    }

    /// The same for the way out the field crops have: neither the cloud, a log
    /// line nor a file gets what ties a crop to its plate,
    /// camera or sighting, and only the cloud gets the crop. A live camera,
    /// so the worker holds the token and spools the sighting; the database is
    /// where those two belong.
    #[test]
    fn a_field_crop_leaves_with_nothing_that_names_it() {
        if std::env::var_os(LEAK_CHILD).is_some() {
            crop_leak_child();
            return;
        }
        run_leak_child("a_field_crop_leaves_with_nothing_that_names_it");
    }

    fn crop_leak_child() {
        /// Long enough to be found by its digits.
        const CAMERA: CameraId = 7_654_321;
        let logs = capture_logs();
        let runtime = child_runtime();
        let dir = std::env::current_dir().unwrap();
        let (rows, posts, puts) = runtime.block_on(async {
            let store = test_store(&dir).await;
            let keys = keys(&dir, true);
            let cloud = Cloud::start(|base, before, req| {
                if req.method == "POST" && before == 1 {
                    let id = crop_id(req);
                    return wiremock::ResponseTemplate::new(403)
                        .set_body_string(format!("{id} sig={SIGNATURE}"));
                }
                grant(base, before, req)
            })
            .await;
            let (crops, queue) = FieldCrops::new(keys.clone());
            crops.install(cloud.issuer());
            tokio::spawn(crops.clone().run(queue));
            let spool = Spool {
                store: store.clone(),
                crops: unused(&keys),
                keys,
                recogniser_model: "rec-test".into(),
                links: Arc::default(),
            };
            let models = Mocks::new(true).models();
            let (feed, handle) = crop_worker(models, Some(spool), crops);
            handle.set_live(CAMERA, true);
            pass_on(CAMERA, &*feed, true);
            cloud.until_sent("PUT", 1).await;
            // Forgotten between the two, or the second goes on from the first.
            handle.forget(CAMERA);
            handle.set_live(CAMERA, true);
            pass_on(CAMERA, &*feed, true);
            let rows = until_rows(&store, "two final rows", |r| {
                r.len() == 2 && r.iter().all(|r| r.is_final)
            })
            .await;
            cloud.until_sent("POST", 2).await;
            until("the refusal's log line", || {
                String::from_utf8_lossy(&logs.0.lock().unwrap()).contains("in an hour")
            })
            .await;
            (rows, cloud.sent("POST"), cloud.sent("PUT"))
        });
        assert_eq!((posts.len(), puts.len()), (2, 1));

        let mut names = vec![MARKER.to_lowercase()];
        for row in &rows {
            let item = &row.item;
            names.extend([
                item.sighting_id.clone(),
                item.sighting_id.replace('-', ""),
                item.plate_token.to_lowercase(),
                item.plate_token_folded.to_lowercase(),
            ]);
        }
        let camera = CAMERA.to_string();
        let holds =
            |bytes: &[u8], name: &str| String::from_utf8_lossy(bytes).to_lowercase().contains(name);
        for req in posts.iter().chain(&puts) {
            let head = format!("{} {} {:?}", req.method, req.url, req.headers);
            for name in names.iter().chain([&camera]) {
                assert!(!holds(head.as_bytes(), name) && !holds(&req.body, name));
            }
        }

        // What the crop's own requests carry goes nowhere else.
        let mut own: Vec<String> = posts.iter().map(crop_id).collect();
        own.push(SIGNATURE.to_lowercase());
        let logs = logs.0.lock().unwrap().clone();
        let lines: Vec<serde_json::Value> = logs
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect();
        let mut from_the_sender = 0;
        for line in lines {
            let target = line["target"].as_str().unwrap();
            let text = line.to_string();
            for name in names.iter().chain(&own) {
                assert!(!holds(text.as_bytes(), name), "{text}");
            }
            if target.ends_with("::field_crops") {
                from_the_sender += 1;
                assert!(!text.contains(&camera), "{text}");
            }
        }
        assert!(from_the_sender > 0, "the sender logged nothing");

        for (path, bytes) in files_under(&dir) {
            let shown = path.display();
            for name in &own {
                assert!(!holds(&bytes, name), "{shown}");
            }
            let jpeg = &puts[0].body;
            assert!(!bytes.windows(jpeg.len()).any(|w| w == jpeg), "{shown}");
            if !path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("nexus.db")
            {
                for name in names.iter().chain([&camera]) {
                    assert!(!holds(&bytes, name), "{shown}");
                }
            }
        }
    }

    // ── SPEC-253: the spool of live cameras ──

    /// Too long to be a plate: the plate rules refuse it.
    const REFUSED: &str = "QZ7MARKER9QZ7MARKER9";

    pub(crate) async fn test_store(dir: &std::path::Path) -> Arc<Store> {
        Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite:{}?mode=rwc", dir.join("nexus.db").display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: dir.join("unused.duckdb"),
            })
            .await
            .unwrap(),
        )
    }

    /// A plate key store in `dir`, holding a key when `with_key`.
    pub(crate) fn keys(dir: &std::path::Path, with_key: bool) -> Arc<PlateKeyStore> {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let keys = PlateKeyStore::load(dir);
        if with_key {
            keys.begin_enrolment(crate::plate_list_store::tests::enrolled(1));
            keys.install(&update(1, &hmac(1), &seal_public(1))).unwrap();
        }
        Arc::new(keys)
    }

    /// A running worker whose recogniser reads `text`, spooling to `store`.
    /// It has no tunnel: none can be given.
    pub(crate) fn live_worker(
        store: Arc<Store>,
        keys: Arc<PlateKeyStore>,
        text: &'static str,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        linked_worker(store, keys, text, Arc::default())
    }

    /// The same, writing its links to `links`.
    fn linked_worker(
        store: Arc<Store>,
        keys: Arc<PlateKeyStore>,
        text: &'static str,
        links: Arc<PlateLinks>,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        let mocks = Mocks::new(true);
        let models: PlateModels = (
            mocks.localiser.clone(),
            Arc::new(Recogniser(AtomicU32::new(0), text)),
        );
        let spool = Spool {
            store,
            crops: unused(&keys),
            keys,
            recogniser_model: "rec-test".into(),
            links,
        };
        AlprWorker::start(Some(models), Some("cpu"), Some(spool), None, None, WAIT, 64)
    }

    async fn rows_of(store: &Store) -> Vec<nexus_store::plate_spool::SpoolRow> {
        store.plate_spool_oldest(100).await.unwrap()
    }

    pub(crate) async fn until_rows(
        store: &Store,
        what: &str,
        done: impl Fn(&[nexus_store::plate_spool::SpoolRow]) -> bool,
    ) -> Vec<nexus_store::plate_spool::SpoolRow> {
        let start = Instant::now();
        loop {
            let rows = rows_of(store).await;
            if done(&rows) {
                return rows;
            }
            assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_camera_spools_an_interim_then_a_final_row() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        // No tunnel exists in this test: the worker writes the spool alone.
        let (feed, handle) = live_worker(store.clone(), keys(dir.path(), true), MARKER);
        handle.set_live(1, true);
        pass(&*feed, false);
        let open = until_rows(&store, "an interim row", |r| r.len() == 1).await;
        let id = open[0].sighting_id.clone();
        assert_eq!((open[0].revision, open[0].is_final), (1, false));
        assert_eq!(open[0].item.entity_local_id, id);
        assert_eq!(open[0].item.camera_id, 1);
        assert_eq!(open[0].item.recogniser_model, "rec-test");
        assert_eq!(open[0].item.bbox, vec![200, 70, 300, 60]);
        feed.submit(1, frame(), Arc::new(Vec::new()));
        let done = until_rows(&store, "the final row", |r| {
            r.first().is_some_and(|r| r.is_final)
        })
        .await;
        assert_eq!(done.len(), 1);
        assert_eq!(
            (done[0].sighting_id.as_str(), done[0].revision),
            (id.as_str(), 2)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_row_carries_the_re_id_entity_of_its_track() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        store
            .upsert_entity_local(&nexus_store::entity::EntityLocalUpsert {
                camera_id: 1,
                track_id: 1,
                entity_local_id: "ent-7".into(),
                started_ts: Utc::now(),
                last_seen_at: Utc::now(),
            })
            .await
            .unwrap();
        let (feed, handle) = live_worker(store.clone(), keys(dir.path(), true), MARKER);
        handle.set_live(1, true);
        pass(&*feed, true);
        let done = until_rows(&store, "the final row", |r| {
            r.first().is_some_and(|r| r.is_final)
        })
        .await;
        assert_eq!(done[0].item.entity_local_id, "ent-7");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shadow_camera_spools_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let (feed, handle) = live_worker(store.clone(), keys(dir.path(), true), MARKER);
        pass(&*feed, true);
        assert_eq!(counted_pass(&handle).await.tracks_read, 1);
        assert_eq!(rows_of(&store).await, Vec::new());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_camera_without_a_key_spools_nothing_and_counts_the_drops() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let (feed, handle) = live_worker(store.clone(), keys(dir.path(), false), MARKER);
        handle.set_live(1, true);
        pass(&*feed, true);
        assert_eq!(counted_pass(&handle).await.tracks_read, 1);
        assert_eq!(rows_of(&store).await, Vec::new());
        // The interim and the final.
        assert_eq!(handle.plate_no_key_drops(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_track_that_never_ends_is_final_after_the_final_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let (feed, handle) = live_worker(store.clone(), keys(dir.path(), true), MARKER);
        handle.set_live(1, true);
        let frame = frame();
        for age in 0..20 {
            feed.submit(1, frame.clone(), vehicle(age));
        }
        until_rows(&store, "an interim row", |r| r.len() == 1).await;
        // The camera's clock, not the test's, reaches the timeout.
        let later = Arc::new(Frame {
            captured_mono: frame.captured_mono + nexus_alpr::FINAL_TIMEOUT,
            ..(*frame).clone()
        });
        feed.submit(1, later, vehicle(20));
        let done = until_rows(&store, "the final row", |r| {
            r.first().is_some_and(|r| r.is_final)
        })
        .await;
        assert_eq!(done[0].revision, 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rows_left_open_by_a_stop_are_final_after_the_next_start() {
        for profile in ["cpu", "hailo"] {
            let dir = tempfile::tempdir().unwrap();
            let store = test_store(dir.path()).await;
            let (feed, handle) = live_worker(store.clone(), keys(dir.path(), true), MARKER);
            handle.set_live(1, true);
            pass(&*feed, false);
            until_rows(&store, "an interim row", |r| r.len() == 1).await;
            // The worker stops with its feed.
            drop(feed);
            let spool = Spool {
                store: store.clone(),
                keys: keys(dir.path(), true),
                recogniser_model: "rec-test".into(),
                links: Arc::default(),
                crops: unused(&keys(dir.path(), true)),
            };
            let mocks = Mocks::new(true);
            let _next = AlprWorker::start(
                mocks.models(),
                Some(profile),
                Some(spool),
                None,
                None,
                WAIT,
                64,
            );
            let done = until_rows(&store, "the row made final", |r| {
                r.first().is_some_and(|r| r.is_final)
            })
            .await;
            assert_eq!(done[0].revision, 2, "{profile}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_camera_that_leaves_live_stops_spooling_and_finalises_its_open_sighting() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let (feed, handle) = live_worker(store.clone(), keys(dir.path(), true), MARKER);
        handle.set_live(1, true);
        pass(&*feed, false);
        until_rows(&store, "an interim row", |r| r.len() == 1).await;
        handle.set_live(1, false);
        // A frame wakes the worker; the track goes on.
        feed.submit(1, frame(), vehicle(20));
        let done = until_rows(&store, "the row made final", |r| {
            r.first().is_some_and(|r| r.is_final)
        })
        .await;
        assert_eq!(done[0].revision, 2);
        // The track's own end reaches the spool no more.
        feed.submit(1, frame(), Arc::new(Vec::new()));
        counted_pass(&handle).await;
        assert_eq!(rows_of(&store).await, done);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_camera_set_off_and_live_again_at_once_finalises_its_open_sighting() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let (feed, handle) = live_worker(store.clone(), keys(dir.path(), true), MARKER);
        handle.set_live(1, true);
        pass(&*feed, false);
        until_rows(&store, "an interim row", |r| r.len() == 1).await;
        // What the mode calls do, before the worker sees a frame.
        handle.set_live(1, false);
        handle.forget(1);
        handle.set_live(1, true);
        feed.submit(1, frame(), vehicle(0));
        let done = until_rows(&store, "the row made final", |r| {
            r.first().is_some_and(|r| r.is_final)
        })
        .await;
        assert_eq!((done.len(), done[0].revision), (1, 2));
    }

    /// A worker with an open interim row, whose org's key was removed and its
    /// spool cleared, and that then got the next org's key: the same version,
    /// other bytes.
    async fn after_a_change_of_org(
        dir: &std::path::Path,
    ) -> (Arc<Store>, Arc<dyn AlprFeed>, AlprHandle) {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let store = test_store(dir).await;
        let keys = keys(dir, true);
        let (feed, handle) = live_worker(store.clone(), keys.clone(), MARKER);
        handle.set_live(1, true);
        pass(&*feed, false);
        until_rows(&store, "an interim row", |r| r.len() == 1).await;
        keys.remove().unwrap();
        store.plate_spool_clear().await.unwrap();
        keys.spool_cleared(keys.removals());
        keys.begin_enrolment(Utc::now());
        keys.install(&update(1, &hmac(2), &seal_public(2))).unwrap();
        (store, feed, handle)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sighting_of_the_removed_key_is_not_made_final_when_the_camera_leaves_live() {
        let dir = tempfile::tempdir().unwrap();
        let (store, feed, handle) = after_a_change_of_org(dir.path()).await;
        handle.set_live(1, false);
        feed.submit(1, frame(), vehicle(20));
        // The track's end is counted only after that frame was dealt with.
        feed.submit(1, frame(), Arc::new(Vec::new()));
        counted_pass(&handle).await;
        assert_eq!(rows_of(&store).await, Vec::new());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sighting_of_the_removed_key_does_not_go_on_under_the_next_one() {
        let dir = tempfile::tempdir().unwrap();
        let (store, feed, handle) = after_a_change_of_org(dir.path()).await;
        feed.submit(1, frame(), Arc::new(Vec::new()));
        counted_pass(&handle).await;
        assert_eq!(rows_of(&store).await, Vec::new());
        // The next vehicle is the next org's.
        pass(&*feed, true);
        until_rows(&store, "the next sighting", |r| r.len() == 1).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_rotation_still_finalises_the_open_sighting() {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let keys = keys(dir.path(), true);
        let (feed, handle) = live_worker(store.clone(), keys.clone(), MARKER);
        handle.set_live(1, true);
        pass(&*feed, false);
        until_rows(&store, "an interim row", |r| r.len() == 1).await;
        keys.install(&update(2, &hmac(2), &seal_public(2))).unwrap();
        handle.set_live(1, false);
        feed.submit(1, frame(), vehicle(20));
        let done = until_rows(&store, "the row made final", |r| {
            r.first().is_some_and(|r| r.is_final)
        })
        .await;
        assert_eq!(done[0].revision, 2);
    }

    /// A write that waits for the database while the key is removed and the
    /// spool is cleared lands after the clear.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_that_lands_after_the_removal_is_taken_back() {
        for deletes_work in [true, false] {
            a_write_lands_after_the_removal(deletes_work).await;
        }
    }

    /// Where the row cannot be taken back, the spool needs its clear again.
    async fn a_write_lands_after_the_removal(deletes_work: bool) {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let spool = Spool {
            store: store.clone(),
            keys: keys(dir.path(), true),
            recogniser_model: "rec-test".into(),
            links: Arc::default(),
            crops: unused(&keys(dir.path(), true)),
        };
        let item = crate::plate_uplink::tests::item("s-1", 1);
        if !deletes_work {
            sqlx::query(crate::plate_uplink::tests::BREAK_DELETES)
                .execute(store.pool())
                .await
                .unwrap();
        }
        let mut lock = store.pool().acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *lock)
            .await
            .unwrap();
        let removals = spool.keys.removals();
        let (_, written) = tokio::join!(
            async {
                // Long enough for the write to be waiting; too short would
                // only make it refuse at once.
                tokio::time::sleep(Duration::from_millis(200)).await;
                spool.keys.remove().unwrap();
                spool.keys.spool_cleared(spool.keys.removals());
                sqlx::query("COMMIT").execute(&mut *lock).await.unwrap();
            },
            write(&spool, 1, removals, &item),
        );
        assert!(!written);
        assert_eq!(rows_of(&store).await.is_empty(), deletes_work);
        assert_eq!(spool.keys.spool_is_clean(), deletes_work);
    }

    /// The same in the running worker: the sighting whose first row was taken
    /// back does not go on under the next org's key.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sighting_whose_write_was_taken_back_does_not_go_on() {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let keys = keys(dir.path(), true);
        let (feed, handle) = live_worker(store.clone(), keys.clone(), MARKER);
        handle.set_live(1, true);
        let frame = frame();
        // The worker's own write at its start is done once it counts.
        feed.submit(1, frame.clone(), vehicle(0));
        until("the first frame", || handle.readiness(1).is_some()).await;
        let mut lock = store.pool().acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *lock)
            .await
            .unwrap();
        for age in 1..20 {
            feed.submit(1, frame.clone(), vehicle(age));
        }
        let mut waiting = 0;
        until("the interim row to wait for the database", || {
            let in_use = store.pool().size() as usize - store.pool().num_idle();
            waiting = if in_use == 2 { waiting + 1 } else { 0 };
            waiting == 10
        })
        .await;
        keys.remove().unwrap();
        sqlx::query("COMMIT").execute(&mut *lock).await.unwrap();
        store.plate_spool_clear().await.unwrap();
        keys.spool_cleared(keys.removals());
        keys.begin_enrolment(Utc::now());
        keys.install(&update(1, &hmac(2), &seal_public(2))).unwrap();
        feed.submit(1, frame, Arc::new(Vec::new()));
        counted_pass(&handle).await;
        assert_eq!(rows_of(&store).await, Vec::new());
    }

    // ── SPEC-253: field crops ──

    /// A running worker that offers field crops.
    fn crop_worker(
        models: Option<PlateModels>,
        spool: Option<Spool>,
        crops: Arc<FieldCrops>,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        AlprWorker::start(models, Some("cpu"), spool, None, Some(crops), WAIT, 64)
    }

    /// The field crops of a box that may ask for upload URLs, and its queue.
    fn field_crops(dir: &std::path::Path) -> (Arc<FieldCrops>, mpsc::Receiver<Crop>) {
        let (crops, queue) = FieldCrops::new(keys(dir, true));
        crops.install(nexus_storage_cloud::GatewaySasIssuer::new(
            reqwest::Client::new(),
            "http://127.0.0.1:9",
        ));
        (crops, queue)
    }

    /// The same, reading [`MARKER`] and spooling nothing.
    pub(crate) fn marker_crop_worker(
        dir: &std::path::Path,
    ) -> (Arc<dyn AlprFeed>, AlprHandle, mpsc::Receiver<Crop>) {
        let (crops, queue) = field_crops(dir);
        let (feed, handle) = crop_worker(Mocks::new(true).models(), None, crops);
        (feed, handle, queue)
    }

    /// Waits until the worker is done with every frame it was sent, by one
    /// more of `camera_id`, a camera it has not seen.
    pub(crate) async fn all_worked(feed: &dyn AlprFeed, handle: &AlprHandle, camera_id: CameraId) {
        feed.submit(camera_id, frame(), Arc::new(Vec::new()));
        until("the worker", || handle.readiness(camera_id).is_some()).await;
    }

    /// The next crop offered; a `Crop` has no `Debug` to unwrap with.
    fn offered(queue: &mut mpsc::Receiver<Crop>) -> Crop {
        let Ok(crop) = queue.try_recv() else {
            panic!("no crop was offered");
        };
        crop
    }

    /// The plate's own pixels, as the mock localiser places it in the vehicle.
    fn assert_plate(crop: &Crop) {
        assert_eq!((crop.width, crop.height), (300, 60));
        let want: Vec<u8> = (70..130)
            .flat_map(|y| (200..500).flat_map(move |x| pixel(x, y)))
            .collect();
        assert!(crop.rgb == want, "other pixels than the plate's");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_and_a_shadow_camera_offer_one_crop_per_track_at_its_final() {
        for live in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (crops, mut queue) = field_crops(dir.path());
            let spool = Spool {
                store: test_store(dir.path()).await,
                keys: keys(dir.path(), true),
                recogniser_model: "rec-test".into(),
                links: Arc::default(),
                crops: unused(&keys(dir.path(), true)),
            };
            let mocks = Mocks::new(true);
            let (feed, handle) = crop_worker(mocks.models(), Some(spool), crops);
            handle.set_live(1, live);
            pass(&*feed, false);
            all_worked(&*feed, &handle, 91).await;
            assert_eq!(mocks.recogniser.0.load(Ordering::SeqCst), 2);
            assert!(queue.try_recv().is_err(), "offered before the final");
            feed.submit(1, frame(), Arc::new(Vec::new()));
            all_worked(&*feed, &handle, 92).await;
            let crop = offered(&mut queue);
            assert_plate(&crop);
            assert_eq!(crop.enrolment, 0);
            // The same track, split by the tracker: its sighting goes on.
            pass(&*feed, true);
            all_worked(&*feed, &handle, 93).await;
            assert!(queue.try_recv().is_err(), "offered twice, live {live}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_idle_tracks_final_offers_its_crop() {
        let dir = tempfile::tempdir().unwrap();
        let (crops, mut queue) = field_crops(dir.path());
        let idle = Duration::from_millis(50);
        let models = Mocks::new(true).models();
        let (feed, handle) =
            AlprWorker::start(models, Some("cpu"), None, None, Some(crops), idle, 64);
        pass(&*feed, false);
        counted_pass(&handle).await;
        assert_plate(&offered(&mut queue));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_tracks_offer_two_crops_and_one_without_a_read_none() {
        let two = |age| {
            let mut tracked = (*vehicle(age)).clone();
            let mut other = tracked[0].clone();
            other.track_id = 2;
            let bbox = BBox {
                x1: VEHICLE.x1 + 700.0,
                x2: VEHICLE.x2 + 700.0,
                ..VEHICLE
            };
            (other.bbox, other.detection_bbox) = (bbox, Some(bbox));
            tracked.push(other);
            Arc::new(tracked)
        };
        for (plates, want) in [(true, 2), (false, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let (crops, mut queue) = field_crops(dir.path());
            let (feed, handle) = crop_worker(Mocks::new(plates).models(), None, crops);
            let frame = frame();
            for age in 0..20 {
                feed.submit(1, frame.clone(), two(age));
            }
            feed.submit(1, frame, Arc::new(Vec::new()));
            all_worked(&*feed, &handle, 91).await;
            let mut offered = 0;
            while queue.try_recv().is_ok() {
                offered += 1;
            }
            assert_eq!(offered, want);
        }
    }

    /// A camera no frame was worked on.
    fn a_camera(generation: u64) -> Camera {
        Camera {
            alpr: AlprCamera::new(
                Arc::new(ParkOnDemand::default()),
                Arc::new(Recogniser::default()),
            ),
            generation,
            last_frame: tokio::time::Instant::now(),
            last_mono: Instant::now(),
            open: HashMap::new(),
            closed: HashSet::new(),
            entities: HashMap::new(),
            crops: HashMap::new(),
        }
    }

    /// One report of the sighting `id`.
    fn report(
        id: u128,
        plate_box: [u32; 4],
        vehicle_box: [u32; 4],
        is_final: bool,
    ) -> SightingEvent {
        SightingEvent {
            sighting_id: uuid::Uuid::from_u128(id),
            track_id: 1,
            text: nexus_alpr::PlateText::new(MARKER.into()),
            confidence: 1.0,
            plate_px: 0,
            plate_box,
            vehicle_box,
            frame_w: 1536,
            frame_h: 240,
            started_at: Utc::now(),
            at: Utc::now(),
            revision: if is_final { 2 } else { 1 },
            is_final,
        }
    }

    /// The last report before the final is the one whose plate is sent.
    #[test]
    fn a_later_report_replaces_the_kept_crop() {
        let dir = tempfile::tempdir().unwrap();
        let (crops, mut queue) = field_crops(dir.path());
        let shared = Mutex::default();
        let mut camera = a_camera(0);
        let report = |plate_box, is_final| report(0, plate_box, [0; 4], is_final);
        // The second reaches over the frame's corner by 6 and 10.
        let events = [
            report([10, 10, 40, 20], false),
            report([1502, 230, 40, 20], false),
            report([10, 10, 40, 20], true),
        ];
        crop_events(
            &crops,
            None,
            &shared,
            1,
            &mut camera,
            &events,
            Some(&frame()),
        );
        let crop = offered(&mut queue);
        assert_eq!((crop.width, crop.height), (34, 10));
        assert_eq!(crop.rgb[..3], pixel(1502, 230));
        assert!(queue.try_recv().is_err());
    }

    /// Finds the mock plate; once armed, its next call parks until released.
    #[derive(Default)]
    struct ParkOnDemand {
        armed: std::sync::atomic::AtomicBool,
        parked: std::sync::atomic::AtomicBool,
    }

    impl PlateLocaliser for ParkOnDemand {
        fn locate(&self, rgb: &[u8], w: u32, h: u32) -> Result<Vec<PlateBox>, AlprError> {
            while self.armed.load(Ordering::SeqCst) {
                self.parked.store(true, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(1));
            }
            let localiser = Localiser {
                plates: true,
                calls: AtomicU32::new(0),
            };
            localiser.locate(rgb, w, h)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_camera_set_off_offers_nothing_not_even_from_the_frame_being_worked() {
        for during_a_frame in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (crops, mut queue) = field_crops(dir.path());
            let localiser = Arc::new(ParkOnDemand::default());
            let recogniser = Arc::new(Recogniser::default());
            let models: PlateModels = (localiser.clone(), recogniser.clone());
            let (feed, handle) = crop_worker(Some(models), None, crops);
            pass(&*feed, false);
            all_worked(&*feed, &handle, 91).await;
            assert_eq!(recogniser.0.load(Ordering::SeqCst), 2);
            if during_a_frame {
                localiser.armed.store(true, Ordering::SeqCst);
                // The first vehicle left, another came: its final is made, then
                // the localiser is called.
                let mut next = (*vehicle(10)).clone();
                next[0].track_id = 2;
                next[0].detection_bbox = Some(BBox {
                    x1: 900.0,
                    x2: 1500.0,
                    ..VEHICLE
                });
                feed.submit(1, frame(), Arc::new(next));
                until("the localiser", || localiser.parked.load(Ordering::SeqCst)).await;
            }
            handle.forget(1);
            localiser.armed.store(false, Ordering::SeqCst);
            feed.submit(1, frame(), Arc::new(Vec::new()));
            all_worked(&*feed, &handle, 92).await;
            assert!(queue.try_recv().is_err(), "during a frame {during_a_frame}");
            // Its supervisor feeds on until the reconciler stops it.
            let reads = recogniser.0.load(Ordering::SeqCst);
            pass(&*feed, true);
            all_worked(&*feed, &handle, 93).await;
            assert_eq!(recogniser.0.load(Ordering::SeqCst), reads + 2);
            assert!(queue.try_recv().is_err(), "a camera set off was fed on");
            // Off once more, then back to shadow: it offers again.
            handle.forget(1);
            handle.set_live(1, false);
            pass(&*feed, true);
            all_worked(&*feed, &handle, 94).await;
            assert_plate(&offered(&mut queue));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kept_crop_does_not_leave_without_an_issuer_or_after_the_enrolment_ended() {
        let dir = tempfile::tempdir().unwrap();
        let cloud = Cloud::start(grant).await;
        let keys = keys(dir.path(), true);
        let (crops, queue) = FieldCrops::new(keys.clone());
        tokio::spawn(crops.clone().run(queue));
        let (feed, handle) = crop_worker(Mocks::new(true).models(), None, crops.clone());
        // Read without an issuer, ended with one.
        pass(&*feed, false);
        all_worked(&*feed, &handle, 91).await;
        crops.install(cloud.issuer());
        feed.submit(1, frame(), Arc::new(Vec::new()));
        all_worked(&*feed, &handle, 92).await;
        // Read under one enrolment, ended under the next.
        handle.forget(1);
        handle.set_live(1, false);
        pass(&*feed, false);
        all_worked(&*feed, &handle, 93).await;
        keys.remove().unwrap();
        keys.begin_enrolment(Utc::now());
        feed.submit(1, frame(), Arc::new(Vec::new()));
        all_worked(&*feed, &handle, 94).await;
        // One the sender comes to after those two: the only one sent.
        crops.offer(Crop {
            rgb: vec![0; 3],
            width: 1,
            height: 1,
            enrolment: crops.enrolment().unwrap(),
        });
        cloud.until_sent("PUT", 1).await;
        assert_eq!(size(&cloud.sent("PUT")[0]), (1, 1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_crop_queue_does_not_hold_the_worker() {
        let dir = tempfile::tempdir().unwrap();
        let (crops, _queue) = field_crops(dir.path());
        // One more than it holds.
        for _ in 0..17 {
            crops.offer(Crop {
                rgb: Vec::new(),
                width: 0,
                height: 0,
                enrolment: 0,
            });
        }
        let (feed, handle) = crop_worker(Mocks::new(true).models(), None, crops.clone());
        pass(&*feed, true);
        assert_eq!(counted_pass(&handle).await.tracks_read, 1);
        assert_eq!(crops.crops_dropped(), 2);
    }

    // ── SPEC-254: the alert names its track's sighting ──

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_alert_before_any_read_names_the_sighting_spooled_later() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let links = Arc::<PlateLinks>::default();
        let keys = keys(dir.path(), true);
        let (feed, handle) = linked_worker(store.clone(), keys, MARKER, links.clone());
        handle.set_live(1, true);
        let frame = frame();
        // Too young to be read.
        for age in 0..3 {
            feed.submit(1, frame.clone(), vehicle(age));
        }
        all_worked(&*feed, &handle, 91).await;
        let alert = Delivery::new(links, &[caps::ALERT_PLATE_SIGHTING_ID])
            .send(&vehicle_event(1, 1, frame.captured_at))
            .await;
        assert_eq!(rows_of(&store).await, Vec::new());
        for age in 3..20 {
            feed.submit(1, frame.clone(), vehicle(age));
        }
        let rows = until_rows(&store, "an interim row", |r| r.len() == 1).await;
        assert_eq!(plate_sighting_id(&alert), Some(rows[0].sighting_id.clone()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_live_camera_writes_links() {
        // The modes the camera is set to, and whether it is then forgotten,
        // as a mode call to off and a deletion do.
        for (name, modes, forgotten, want) in [
            ("live", vec![true], false, true),
            ("shadow", vec![false], false, false),
            ("off", vec![true, false], true, false),
            ("deleted", vec![true], true, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let store = test_store(dir.path()).await;
            let links = Arc::<PlateLinks>::default();
            let keys = keys(dir.path(), true);
            let (feed, handle) = linked_worker(store, keys, MARKER, links.clone());
            for live in modes {
                handle.set_live(1, live);
            }
            if forgotten {
                handle.forget(1);
            }
            let captured_at = pass_on(1, &*feed, true);
            all_worked(&*feed, &handle, 91).await;
            let link = links.sighting_id(1, 1, captured_at);
            assert_eq!(link.is_some(), want, "{name}");
        }
    }

    /// An alert on the track's first frame, which the worker dropped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_alert_on_a_frame_the_worker_dropped_finds_its_tracks_link() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path()).await;
        let links = Arc::<PlateLinks>::default();
        let keys = keys(dir.path(), true);
        let (feed, handle) = linked_worker(store, keys, MARKER, links.clone());
        handle.set_live(1, true);
        let worked = frame();
        let mut track = (*vehicle(3)).clone();
        track[0].age_ms = 300;
        feed.submit(1, worked.clone(), Arc::new(track));
        let alert_at = worked.captured_at - chrono::TimeDelta::milliseconds(300);
        until("the link", || {
            links.sighting_id(1, 1, worked.captured_at).is_some()
        })
        .await;
        assert_eq!(
            links.sighting_id(1, 1, alert_at),
            links.sighting_id(1, 1, worked.captured_at)
        );
    }

    /// Off and live again while the worker is on a frame: its tracks are the
    /// earlier generation's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_frame_worked_while_its_camera_was_set_off_writes_no_link() {
        let dir = tempfile::tempdir().unwrap();
        let links = Arc::<PlateLinks>::default();
        let localiser = Arc::new(ParkOnDemand::default());
        localiser.armed.store(true, Ordering::SeqCst);
        let models: PlateModels = (localiser.clone(), Arc::new(Recogniser::default()));
        let spool = Spool {
            store: test_store(dir.path()).await,
            keys: keys(dir.path(), true),
            recogniser_model: "rec-test".into(),
            links: links.clone(),
            crops: unused(&keys(dir.path(), true)),
        };
        let (feed, handle) =
            AlprWorker::start(Some(models), Some("cpu"), Some(spool), None, None, WAIT, 64);
        handle.set_live(1, true);
        let frame = frame();
        feed.submit(1, frame.clone(), vehicle(5));
        until("the localiser", || localiser.parked.load(Ordering::SeqCst)).await;
        handle.set_live(1, false);
        handle.forget(1);
        handle.set_live(1, true);
        localiser.armed.store(false, Ordering::SeqCst);
        all_worked(&*feed, &handle, 91).await;
        assert_eq!(links.sighting_id(1, 1, frame.captured_at), None);
    }

    // ── SPEC-254: the plate crop of a live sighting ──

    /// A box whose worker, plate uplink and crop sender all run, with a tunnel
    /// whose batches the test acks and a local cloud for the URLs and uploads.
    struct Live {
        store: Arc<Store>,
        cloud: Cloud,
        tunnel: Arc<FakeCloud>,
        uplink: Arc<PlateUplink>,
        acked: AtomicU32,
        links: Arc<PlateLinks>,
        plates: Arc<PlateCrops>,
        /// What the field crops were offered; no sender takes it.
        field: mpsc::Receiver<Crop>,
        feed: Arc<dyn AlprFeed>,
        handle: AlprHandle,
    }

    impl Live {
        async fn start(dir: &std::path::Path, cloud: Cloud) -> Self {
            let store = test_store(dir).await;
            let keys = keys(dir, true);
            let (crops, field) = FieldCrops::new(keys.clone());
            crops.install(cloud.issuer());
            let plates = PlateCrops::new(crops.clone());
            let tunnel = Arc::<FakeCloud>::default();
            let outbox = Arc::new(nexus_cloud_client::TunnelOutbox::new());
            outbox.set_handle(Some(tunnel.clone()));
            let tags = [caps::PLATE_SIGHTING_BATCH, caps::ALERT_PLATE_SIGHTING_ID];
            outbox.update_caps(Some(&tags.map(String::from)));
            tokio::spawn(plates.clone().run(outbox.clone()));
            let uplink = Arc::new(PlateUplink::default());
            let sending = uplink.clone();
            tokio::spawn(sending.run(store.clone(), outbox, keys.clone(), plates.clone()));
            let links = Arc::<PlateLinks>::default();
            let spool = Spool {
                store: store.clone(),
                keys,
                recogniser_model: "rec-test".into(),
                links: links.clone(),
                crops: plates.clone(),
            };
            let (feed, handle) = crop_worker(Mocks::new(true).models(), Some(spool), crops);
            Self {
                store,
                cloud,
                tunnel,
                uplink,
                acked: AtomicU32::new(0),
                links,
                plates,
                field,
                feed,
                handle,
            }
        }

        /// The next batch, answered with all of it stored.
        async fn ack_next(&self) -> Batch {
            let n = self.acked.fetch_add(1, Ordering::SeqCst) as usize;
            until("a batch", || self.tunnel.sent().len() > n).await;
            let batch = self.tunnel.sent()[n].clone();
            assert!(self.uplink.ack(&batch.id, stored(batch.ids())));
            batch
        }

        /// Waits for the final row of the one sighting on its way, and acks
        /// batches until it left the spool.
        async fn store_final(&self) -> nexus_store::plate_spool::SpoolRow {
            let mut rows =
                until_rows(&self.store, "a final row", |r| r.iter().any(|r| r.is_final)).await;
            rows.retain(|r| r.is_final);
            let row = rows.remove(0);
            let sent = (row.sighting_id.clone(), row.revision);
            while !self.ack_next().await.rows.contains(&sent) {}
            until_rows(&self.store, "the row to go", |r| r.is_empty()).await;
            row
        }

        /// A new vehicle on `camera_id`, which comes and goes.
        fn next_vehicle(&self, camera_id: CameraId) {
            // Forgotten first, or it goes on from the last one's sighting.
            self.handle.forget(camera_id);
            self.handle.set_live(camera_id, true);
            pass_on(camera_id, &*self.feed, true);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_plate_is_uploaded_once_under_its_rows_id_when_its_final_was_stored() {
        let dir = tempfile::tempdir().unwrap();
        let mut live = Live::start(dir.path(), Cloud::start(grant).await).await;
        live.handle.set_live(1, true);
        let captured_at = pass_on(1, &*live.feed, false);
        let interim = live.ack_next().await;
        until_rows(&live.store, "the interim row to go", |r| r.is_empty()).await;
        assert_eq!(held(&live.plates), [], "held before the final");

        live.feed.submit(1, frame(), Arc::new(Vec::new()));
        let row = until_rows(&live.store, "the final row", |r| r.len() == 1)
            .await
            .remove(0);
        let id = &row.sighting_id;
        assert_eq!(held(&live.plates), [(id.clone(), false)]);
        assert_eq!(live.cloud.sent("POST").len(), 0, "before the final's ack");
        assert_eq!(live.ack_next().await.rows, [(id.clone(), 2)]);
        live.cloud.until_sent("PUT", 2).await;

        let (posts, mut puts) = (live.cloud.sent("POST"), live.cloud.sent("PUT"));
        assert_eq!((posts.len(), puts.len()), (2, 2));
        assert_eq!(interim.rows, [(id.clone(), 1)]);
        assert_eq!([&crop_id(&posts[0]), &crop_id(&posts[1])], [id, id]);
        // The plate's first, whichever came first.
        puts.sort_by_key(|put| put.url.path().ends_with("-vehicle.jpg"));
        assert_eq!(&uuid::Uuid::parse_str(id).unwrap().to_string(), id);
        let alert = Delivery::new(live.links.clone(), &[caps::ALERT_PLATE_SIGHTING_ID])
            .send(&vehicle_event(1, 1, captured_at))
            .await;
        assert_eq!(plate_sighting_id(&alert).as_ref(), Some(id));
        // The field crops get the same plate, as they do without this, and
        // never the vehicle.
        let crop = offered(&mut live.field);
        assert_plate(&crop);
        assert!(live.field.try_recv().is_err(), "a second image was offered");
        let want = nexus_pipeline::jpeg::encode_rgb24(&crop.rgb, 300, 60, 90).unwrap();
        assert!(puts[0].body == want && want.len() <= 30_000);
        assert_eq!([size(&puts[0]), size(&puts[1])], [(300, 60), (600, 200)]);
        assert_eq!((held(&live.plates), dropped(&live.plates)), (vec![], 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hanging_upload_holds_up_neither_the_worker_nor_the_next_batch() {
        for hanging in ["POST", "PUT"] {
            let dir = tempfile::tempdir().unwrap();
            let cloud = Cloud::start(move |base, before, req| {
                let answer = grant(base, before, req);
                if req.method == hanging {
                    return answer.set_delay(Duration::from_secs(3600));
                }
                answer
            })
            .await;
            let live = Live::start(dir.path(), cloud).await;
            live.next_vehicle(1);
            live.store_final().await;
            live.cloud.until_sent(hanging, 1).await;
            live.next_vehicle(1);
            let second = live.store_final().await;
            let waiting = [(second.sighting_id, true)];
            until("the ack to be settled", || held(&live.plates) == waiting).await;
            // Those of the first sighting's two images.
            assert_eq!(live.cloud.sent("POST").len(), 2, "{hanging}");
        }
    }

    /// A running worker with a spool and both kinds of crop, whose senders do
    /// not run.
    async fn plate_worker(
        dir: &std::path::Path,
        models: PlateModels,
    ) -> (
        Arc<dyn AlprFeed>,
        AlprHandle,
        Arc<Store>,
        Arc<PlateCrops>,
        mpsc::Receiver<Crop>,
    ) {
        let (crops, field) = field_crops(dir);
        let plates = PlateCrops::new(crops.clone());
        let store = test_store(dir).await;
        let spool = Spool {
            store: store.clone(),
            keys: keys(dir, true),
            recogniser_model: "rec-test".into(),
            links: Arc::default(),
            crops: plates.clone(),
        };
        let (feed, handle) = crop_worker(Some(models), Some(spool), crops);
        (feed, handle, store, plates, field)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_live_cameras_images_are_held() {
        // As in `only_a_live_camera_writes_links`, and what the field crops
        // are offered.
        for (name, modes, forgotten, want, offers) in [
            ("live", vec![true], false, 1, true),
            ("shadow", vec![false], false, 0, true),
            ("off", vec![true, false], true, 0, false),
            ("deleted", vec![true], true, 0, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let models = Mocks::new(true).models().unwrap();
            let (feed, handle, _, plates, mut field) = plate_worker(dir.path(), models).await;
            for live in modes {
                handle.set_live(1, live);
            }
            if forgotten {
                handle.forget(1);
            }
            pass(&*feed, true);
            all_worked(&*feed, &handle, 91).await;
            let held = held(&plates);
            assert_eq!(held.len(), want, "{name}");
            if let [(id, _)] = &held[..] {
                let classes: Vec<_> = images(&plates, id).into_iter().map(|i| i.0).collect();
                assert_eq!(classes, ["plate", "vehicle"]);
            }
            // The plate alone, of the one track.
            assert_eq!(field.try_recv().is_ok(), offers, "{name}");
            assert!(field.try_recv().is_err(), "{name}");
        }
    }

    /// The worker made the row final when the camera left live; the track's own
    /// end comes when it is live again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sighting_closed_when_its_camera_left_live_hands_over_no_plate() {
        let dir = tempfile::tempdir().unwrap();
        let models = Mocks::new(true).models().unwrap();
        let (feed, handle, store, plates, mut field) = plate_worker(dir.path(), models).await;
        handle.set_live(1, true);
        pass(&*feed, false);
        until_rows(&store, "an interim row", |r| r.len() == 1).await;
        handle.set_live(1, false);
        feed.submit(1, frame(), vehicle(20));
        until_rows(&store, "the row made final", |r| r[0].is_final).await;
        assert_eq!(held(&plates), [], "by the close");
        handle.set_live(1, true);
        feed.submit(1, frame(), Arc::new(Vec::new()));
        all_worked(&*feed, &handle, 91).await;
        assert_eq!(held(&plates), [], "by the track's end");
        assert_plate(&offered(&mut field));
    }

    /// Off, or off and live again, while the worker is on the frame that ends
    /// the track.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_camera_set_off_during_a_frame_hands_over_no_plate() {
        for live_again in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let localiser = Arc::new(ParkOnDemand::default());
            let models: PlateModels = (localiser.clone(), Arc::new(Recogniser::default()));
            let (feed, handle, _, plates, mut field) = plate_worker(dir.path(), models).await;
            handle.set_live(1, true);
            pass(&*feed, false);
            all_worked(&*feed, &handle, 91).await;
            localiser.armed.store(true, Ordering::SeqCst);
            // Its final is made, then the localiser is called for the next one.
            let mut next = (*vehicle(10)).clone();
            next[0].track_id = 2;
            next[0].detection_bbox = Some(BBox {
                x1: 900.0,
                x2: 1500.0,
                ..VEHICLE
            });
            feed.submit(1, frame(), Arc::new(next));
            until("the localiser", || localiser.parked.load(Ordering::SeqCst)).await;
            handle.forget(1);
            if live_again {
                handle.set_live(1, true);
            }
            localiser.armed.store(false, Ordering::SeqCst);
            all_worked(&*feed, &handle, 92).await;
            assert_eq!(held(&plates), [], "live again {live_again}");
            assert!(field.try_recv().is_err(), "live again {live_again}");
        }
    }

    /// Images larger than any the pipeline gives take the longest to cut, to
    /// scale and to encode: meanwhile a supervisor gets the lock it takes per
    /// frame, and nothing is handed over once the camera was forgotten or left
    /// live.
    #[test]
    fn images_are_cut_and_encoded_without_the_lock_and_held_under_it() {
        let dir = tempfile::tempdir().unwrap();
        let (crops, _queue) = field_crops(dir.path());
        let spool = crop_spool(dir.path(), &crops);
        let shared = Arc::<Mutex<Shared>>::default();
        let handle = AlprHandle {
            unavailable: None,
            shared: shared.clone(),
        };
        let frame = flat_frame(1000, 1000, [120; 3]);
        // The longest wait for the lock as a share of the work, in the
        // attempt the rest of this machine disturbed least.
        let mut waited = f64::INFINITY;
        for n in 0..40u32 {
            handle.set_live(1, true);
            let id = uuid::Uuid::from_u128(n.into());
            let whole = [0, 0, 1000, 1000];
            let events = [false, true].map(|is_final| report(n.into(), whole, whole, is_final));
            let mut camera = a_camera(lock(&shared).generation(1));
            let start = std::sync::Barrier::new(2);
            std::thread::scope(|threads| {
                let work = threads.spawn(|| {
                    start.wait();
                    let from = Instant::now();
                    crop_events(
                        &crops,
                        Some(&spool),
                        &shared,
                        1,
                        &mut camera,
                        &events,
                        Some(&frame),
                    );
                    from.elapsed()
                });
                start.wait();
                if n % 2 == 0 {
                    let mut longest = Duration::ZERO;
                    while !work.is_finished() {
                        let from = Instant::now();
                        drop(lock(&shared));
                        longest = longest.max(from.elapsed());
                    }
                    let took = work.join().unwrap();
                    waited = waited.min(longest.as_secs_f64() / took.as_secs_f64());
                    assert_eq!(images(&spool.crops, &id.to_string()).len(), 2);
                } else {
                    // At another point of the work each time.
                    std::thread::sleep(Duration::from_micros(250 * u64::from(n)));
                    if n % 4 == 1 {
                        handle.forget(1);
                    } else {
                        handle.set_live(1, false);
                    }
                    let by_then = held(&spool.crops);
                    work.join().unwrap();
                    assert_eq!(held(&spool.crops), by_then, "attempt {n}");
                }
            });
        }
        assert!(waited < 0.15, "the lock was held for {waited} of the work");
    }

    fn flat_frame(width: u32, height: u32, colour: [u8; 3]) -> Frame {
        Frame {
            width,
            height,
            data: Arc::new(colour.repeat((width * height) as usize)),
            ..(*frame()).clone()
        }
    }

    /// A spool whose plate crops wait beside `crops`, for a test that has no
    /// runtime.
    fn crop_spool(dir: &std::path::Path, crops: &Arc<FieldCrops>) -> Spool {
        Spool {
            store: child_runtime().block_on(test_store(dir)),
            keys: keys(dir, true),
            recogniser_model: "rec-test".into(),
            links: Arc::default(),
            crops: PlateCrops::new(crops.clone()),
        }
    }

    /// Hands the reports of one sighting of a live (or else a shadow) camera
    /// to the worker, each with its own frame, then the final. What is then
    /// held, and what the field crops were offered.
    fn images_of(
        reports: &[(Frame, [u32; 4], [u32; 4])],
        live: bool,
    ) -> (Vec<(&'static str, Vec<u8>)>, Vec<Crop>) {
        let dir = tempfile::tempdir().unwrap();
        let (crops, mut field) = field_crops(dir.path());
        let spool = crop_spool(dir.path(), &crops);
        let shared = Mutex::default();
        if live {
            lock(&shared).live.insert(1);
        }
        let mut camera = a_camera(0);
        let mut hand = |event, frame| {
            crop_events(
                &crops,
                Some(&spool),
                &shared,
                1,
                &mut camera,
                &[event],
                frame,
            );
        };
        for (frame, plate, vehicle) in reports {
            hand(report(1, *plate, *vehicle, false), Some(frame));
        }
        hand(report(1, [0; 4], [0; 4], true), None);
        let id = uuid::Uuid::from_u128(1).to_string();
        let offered = std::iter::from_fn(|| field.try_recv().ok()).collect();
        (images(&spool.crops, &id), offered)
    }

    /// The size and the colour in the middle of a JPEG.
    fn look(jpeg: &[u8]) -> (u32, u32, [u8; 3]) {
        let image = image::load_from_memory(jpeg).unwrap().into_rgb8();
        let (w, h) = image.dimensions();
        (w, h, image.get_pixel(w / 2, h / 2).0)
    }

    const PLATE_AT: [u32; 4] = [200, 70, 300, 60];
    const VEHICLE_AT: [u32; 4] = [100, 20, 600, 200];

    #[test]
    fn both_images_come_from_the_frame_of_the_last_reported_read() {
        let dark = || flat_frame(1536, 240, [40; 3]);
        let light = || flat_frame(1536, 240, [200; 3]);
        let first = (dark(), PLATE_AT, VEHICLE_AT);
        let (held, offered) = images_of(
            &[
                (dark(), PLATE_AT, VEHICLE_AT),
                (light(), PLATE_AT, VEHICLE_AT),
            ],
            true,
        );
        let seen: Vec<_> = held.iter().map(|(class, j)| (*class, look(j))).collect();
        assert_eq!(
            seen,
            [
                ("plate", (300, 60, [200; 3])),
                ("vehicle", (600, 200, [200; 3]))
            ]
        );
        assert_eq!(offered.len(), 1);
        // A later read whose vehicle has no pixels: the first read's vehicle
        // does not stay beside its plate.
        for nowhere in [[1536, 0, 10, 10], [100, 20, 0, 200]] {
            let (held, _) = images_of(&[first.clone(), (light(), PLATE_AT, nowhere)], true);
            let seen: Vec<_> = held.iter().map(|(class, j)| (*class, look(j))).collect();
            assert_eq!(seen, [("plate", (300, 60, [200; 3]))]);
        }
    }

    #[test]
    fn a_vehicle_image_is_scaled_to_640_px_and_never_enlarged() {
        for (size, vehicle, want) in [
            ((1536, 864), [0, 0, 1536, 864], (640, 360)),
            ((1536, 864), [100, 0, 300, 864], (222, 640)),
            ((1536, 864), [0, 0, 641, 200], (640, 199)),
            ((1536, 864), [0, 0, 640, 640], (640, 640)),
            ((1536, 864), [0, 0, 90, 30], (90, 30)),
            // Past the frame's corner; far too narrow for its height.
            ((1536, 864), [1400, 800, 300, 300], (136, 64)),
            ((1536, 864), [0, 0, 1, 864], (1, 640)),
        ] {
            let frame = flat_frame(size.0, size.1, [90; 3]);
            let (held, _) = images_of(&[(frame, PLATE_AT, vehicle)], true);
            let (class, jpeg) = held.last().unwrap();
            let (w, h, _) = look(jpeg);
            assert_eq!((*class, (w, h)), ("vehicle", want));
            assert!(jpeg.len() <= 100_000);
        }
    }

    /// The pixels a JPEG holds worst.
    fn noise_frame(width: u32, height: u32) -> Frame {
        let mut x = 1u32;
        let mut frame = flat_frame(width, height, [0; 3]);
        for value in Arc::make_mut(&mut frame.data) {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            *value = x as u8;
        }
        frame
    }

    #[test]
    fn a_vehicle_image_over_100_000_bytes_is_dropped_and_its_plate_kept() {
        let plate = [0, 0, 60, 30];
        for (vehicle, want) in [
            // Over the limit at the better quality alone, then at both.
            ([0, 0, 300, 200], vec!["plate", "vehicle"]),
            ([0, 0, 640, 400], vec!["plate"]),
        ] {
            let frame = noise_frame(640, 400);
            let crop = cut(&frame, vehicle, 0).unwrap();
            let at = |quality| {
                nexus_pipeline::jpeg::encode_rgb24(&crop.rgb, crop.width, crop.height, quality)
                    .unwrap()
                    .len()
            };
            assert!(at(90) > 100_000);
            assert_eq!(at(60) <= 100_000, want.len() == 2);
            let (held, offered) = images_of(&[(frame, plate, vehicle)], true);
            let classes: Vec<_> = held.iter().map(|(class, _)| *class).collect();
            assert_eq!(classes, want);
            assert!(held.iter().all(|(_, jpeg)| jpeg.len() <= 100_000));
            assert_eq!(offered.len(), 1);
        }
    }

    /// The plate has its own, smaller limit, and the vehicle goes without it.
    #[test]
    fn a_plate_too_large_to_send_does_not_cost_the_vehicle_image() {
        let frame = noise_frame(640, 400);
        let (held, _) = images_of(&[(frame, [0, 0, 640, 400], [0, 0, 200, 100])], true);
        let classes: Vec<_> = held.iter().map(|(class, _)| *class).collect();
        assert_eq!(classes, ["vehicle"]);
    }

    /// The vehicle read while the camera was shadow was never cut, so the
    /// final has none to hand over although the camera is live by then.
    #[test]
    fn a_vehicle_read_in_shadow_is_not_sent_when_the_camera_is_set_live() {
        let dir = tempfile::tempdir().unwrap();
        let (crops, _field) = field_crops(dir.path());
        let spool = crop_spool(dir.path(), &crops);
        let shared = Mutex::default();
        let mut camera = a_camera(0);
        let frame = frame();
        for (live, is_final) in [(false, false), (true, true)] {
            if live {
                lock(&shared).live.insert(1);
            }
            let event = report(1, PLATE_AT, VEHICLE_AT, is_final);
            crop_events(
                &crops,
                Some(&spool),
                &shared,
                1,
                &mut camera,
                &[event],
                Some(&frame),
            );
        }
        let held = images(&spool.crops, &uuid::Uuid::from_u128(1).to_string());
        let classes: Vec<_> = held.iter().map(|(class, _)| *class).collect();
        assert_eq!(classes, ["plate"]);
    }

    /// Its track can go on for minutes; the plate is still the field crops'.
    #[test]
    fn a_sighting_closed_when_its_camera_left_live_keeps_no_vehicle() {
        let dir = tempfile::tempdir().unwrap();
        let (crops, _field) = field_crops(dir.path());
        let spool = crop_spool(dir.path(), &crops);
        let mut camera = a_camera(0);
        let id = uuid::Uuid::from_u128(1);
        let whole = |enrolment| cut(&frame(), VEHICLE_AT, enrolment);
        let images = Images {
            plate: whole(0).unwrap(),
            vehicle: whole(0),
        };
        camera.crops.insert(id, images);
        let item = crate::plate_uplink::tests::item(&id.to_string(), 1);
        camera.open.insert(id, (0, item));
        child_runtime().block_on(close_open(&spool, 1, &mut camera));
        assert!(camera.crops[&id].vehicle.is_none());
    }

    /// A shadow camera's vehicle goes nowhere, and the field crops get the
    /// plate and nothing else from either mode.
    #[test]
    fn the_field_crops_are_offered_the_plate_and_never_the_vehicle() {
        for live in [true, false] {
            let report = ((*frame()).clone(), PLATE_AT, VEHICLE_AT);
            let (held, offered) = images_of(&[report.clone(), report], live);
            assert_eq!(held.len(), if live { 2 } else { 0 });
            assert_eq!(offered.len(), 1);
            assert_plate(&offered[0]);
        }
    }

    /// The same as [`a_field_crop_leaves_with_nothing_that_names_it`] for the
    /// plate crops, whose sighting id goes to the cloud and nowhere else but
    /// the database.
    #[test]
    fn a_plate_crop_leaves_with_its_sighting_id_and_no_text_or_token() {
        if std::env::var_os(LEAK_CHILD).is_some() {
            plate_leak_child();
            return;
        }
        run_leak_child("a_plate_crop_leaves_with_its_sighting_id_and_no_text_or_token");
    }

    fn plate_leak_child() {
        const CAMERA: CameraId = 7_654_321;
        let logs = capture_logs();
        let runtime = child_runtime();
        let dir = std::env::current_dir().unwrap();
        let (rows, posts, puts) = runtime.block_on(async {
            let cloud = Cloud::start(|base, before, req| {
                // Both images of the second sighting.
                if req.method == "POST" && before >= 2 {
                    let id = crop_id(req);
                    return wiremock::ResponseTemplate::new(403)
                        .set_body_string(format!("{id} sig={SIGNATURE}"));
                }
                grant(base, before, req)
            })
            .await;
            let live = Live::start(&dir, cloud).await;
            live.next_vehicle(CAMERA);
            let granted = live.store_final().await;
            live.cloud.until_sent("PUT", 2).await;
            live.next_vehicle(CAMERA);
            let refused = live.store_final().await;
            until("the refused images' log lines", || {
                let logs = logs.0.lock().unwrap();
                String::from_utf8_lossy(&logs)
                    .matches("was not uploaded")
                    .count()
                    == 2
            })
            .await;
            let sent = (live.cloud.sent("POST"), live.cloud.sent("PUT"));
            ([granted, refused], sent.0, sent.1)
        });
        assert_eq!((posts.len(), puts.len()), (4, 2));
        let holds =
            |bytes: &[u8], name: &str| String::from_utf8_lossy(bytes).to_lowercase().contains(name);

        let mut secrets = vec![MARKER.to_lowercase()];
        let mut ids = Vec::new();
        for (row, posts) in rows.iter().zip(posts.chunks(2)) {
            assert!(posts.iter().all(|post| crop_id(post) == row.sighting_id));
            ids.extend([row.sighting_id.clone(), row.sighting_id.replace('-', "")]);
            secrets.extend([
                row.item.plate_token.to_lowercase(),
                row.item.plate_token_folded.to_lowercase(),
            ]);
        }
        let camera = CAMERA.to_string();
        for req in posts.iter().chain(&puts) {
            let head = format!("{} {} {:?}", req.method, req.url, req.headers);
            for name in secrets.iter().chain([&camera]) {
                assert!(!holds(head.as_bytes(), name) && !holds(&req.body, name));
            }
        }

        let signature = SIGNATURE.to_lowercase();
        let has_jpeg = |bytes: &[u8]| {
            puts.iter()
                .any(|put| bytes.windows(put.body.len()).any(|w| w == put.body))
        };
        let logs = logs.0.lock().unwrap().clone();
        assert!(!has_jpeg(&logs));
        let logs = String::from_utf8(logs).unwrap();
        for line in logs.lines() {
            for name in secrets.iter().chain(&ids).chain([&signature]) {
                assert!(!holds(line.as_bytes(), name), "{line}");
            }
            if line.contains("::plate_crops") {
                assert!(!line.contains(&camera), "{line}");
            }
        }
        for (path, bytes) in files_under(&dir) {
            let shown = path.display();
            assert!(!holds(&bytes, &signature) && !has_jpeg(&bytes), "{shown}");
            let name = path.file_name().unwrap().to_string_lossy();
            if !name.starts_with("nexus.db") {
                for name in secrets.iter().chain(&ids).chain([&camera]) {
                    assert!(!holds(&bytes, name), "{shown}");
                }
            }
        }
    }

    // ── SPEC-255: what the frame loops are told of each track's plate ──

    const ALLOW_LIST: &str = "00000000-0000-0000-0000-0000000000a0";
    const WATCH_LIST: &str = "00000000-0000-0000-0000-0000000000b0";
    /// The wall clock of the tests that set one.
    const NOW: i64 = 1_800_000_000;

    fn install_key(keys: &PlateKeyStore, version: u64) {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let seed = version as u8;
        keys.install(&update(version, &hmac(seed), &seal_public(seed)))
            .unwrap();
    }

    /// A list file made under the key held now: plates to allow, each with its
    /// expiry, and plates to watch.
    fn list_file(keys: &PlateKeyStore, allow: &[(&str, Option<i64>)], watch: &[&str]) -> Vec<u8> {
        let key = keys.current().unwrap();
        let tokens = |text: &str| {
            let text = PlateText::new(text.into());
            let (_, exact, folded) = nexus_alpr::token::list_tokens(&key, &text).unwrap();
            (hex::encode(exact), hex::encode(folded))
        };
        let allow = allow.iter().map(|(text, x)| match x {
            Some(x) => serde_json::json!({"l": 0, "t": tokens(text).0, "x": x}),
            None => serde_json::json!({"l": 0, "t": tokens(text).0}),
        });
        let watch = watch.iter().map(|text| {
            let (t, f) = tokens(text);
            serde_json::json!({"l": 1, "t": t, "f": f})
        });
        serde_json::to_vec(&serde_json::json!({
            "format": 1, "list_version": 1, "key_version": key.version,
            "lists": [{"id": ALLOW_LIST, "kind": "allow"}, {"id": WATCH_LIST, "kind": "watch"}],
            "entries": allow.chain(watch).collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    /// Plates whose worker is the test: it works the frames and publishes.
    struct Worked {
        dir: tempfile::TempDir,
        keys: Arc<PlateKeyStore>,
        lists: Arc<PlateListStore>,
        plates: TrackPlates,
        alpr: AlprCamera,
        frame: Arc<Frame>,
        /// Lists put in force so far.
        swaps: i64,
        frames: u32,
    }

    impl Worked {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let keys = keys(dir.path(), true);
            let lists = Arc::new(PlateListStore::new(dir.path()));
            let (localiser, recogniser) = Mocks::new(true).models().unwrap();
            let mut alpr = AlprCamera::new(localiser, recogniser);
            alpr.confirm_take_overs(true);
            Self {
                plates: TrackPlates {
                    keys: keys.clone(),
                    lists: Some(lists.clone()),
                    cameras: Default::default(),
                },
                dir,
                keys,
                lists,
                alpr,
                frame: frame(),
                swaps: 0,
                frames: 0,
            }
        }

        /// Puts another list in force.
        fn swap(&mut self, file: &[u8]) {
            use crate::plate_list_store::tests::{enrolled, put_file};
            self.swaps += 1;
            put_file(self.dir.path(), enrolled(self.swaps), file);
            self.lists.begin_enrolment(enrolled(self.swaps));
            assert!(self.lists.current().is_some());
        }

        /// The capture time of frame `n`.
        fn at(&self, n: u32) -> Instant {
            self.frame.captured_mono + Duration::from_millis(100) * n
        }

        /// Works one more frame, 100 ms after the last.
        fn work(&mut self, tracked: &[TrackedObject]) {
            self.frames += 1;
            let at = self.at(self.frames);
            self.alpr.on_frame(&self.frame, tracked, at);
            self.plates.publish(1, &self.alpr, Instant::now());
        }

        /// The vehicle stays until its plate was read.
        fn read(&mut self) {
            for age in 0..20 {
                self.work(&vehicle(age));
            }
        }

        fn states(&self) -> Vec<TrackPlateState> {
            self.plates.states(1, NOW)
        }

        /// Value, list and "possible" of the one track.
        fn says(&self) -> (PlateListValue, Option<String>, bool) {
            self.says_at(NOW)
        }

        fn says_at(&self, now: i64) -> (PlateListValue, Option<String>, bool) {
            let states = self.plates.states(1, now);
            assert_eq!(states.len(), 1);
            let read = states[0].read.as_ref().expect("a read");
            (
                read.value,
                read.list_id.map(|id| id.to_string()),
                read.possible,
            )
        }
    }

    fn allowed() -> (PlateListValue, Option<String>, bool) {
        (PlateListValue::Allow, Some(ALLOW_LIST.into()), false)
    }

    const UNLISTED: (PlateListValue, Option<String>, bool) =
        (PlateListValue::Unlisted, None, false);
    const UNREADABLE: (PlateListValue, Option<String>, bool) =
        (PlateListValue::Unreadable, None, false);

    #[test]
    fn a_read_has_the_value_its_list_gives_it() {
        let mut w = Worked::new();
        w.read();
        assert_eq!(w.says(), UNLISTED, "no list");
        // Folds onto MARKER's text and is another plate.
        let (alike, other) = ("0Z7MARKER9", "AB12CDE");
        for (allow, watch, want) in [
            (vec![(MARKER, None)], vec![], allowed()),
            (vec![(other, None)], vec![other], UNLISTED),
            (vec![(alike, None)], vec![], UNLISTED),
            (
                vec![(MARKER, None)],
                vec![MARKER],
                (PlateListValue::Watch, Some(WATCH_LIST.into()), false),
            ),
            (
                vec![],
                vec![alike],
                (PlateListValue::Watch, Some(WATCH_LIST.into()), true),
            ),
        ] {
            w.swap(&list_file(&w.keys, &allow, &watch));
            assert_eq!(w.says(), want);
        }
    }

    /// The read carries what the suppression record needs: the whole token the
    /// sighting has, its id and its key version.
    #[test]
    fn a_state_carries_its_tracks_birth_threshold_and_sighting() {
        let mut w = Worked::new();
        w.work(&vehicle(0));
        let first = w.states().remove(0);
        assert_eq!((first.track_id, first.born), (1, w.at(1)));
        assert!(first.threshold_at.is_none() && first.read.is_none());
        for age in 1..20 {
            w.work(&vehicle(age));
        }
        let state = w.states().remove(0);
        assert_eq!(state.born, first.born);
        // Stable, and so first worked, at age 5: the sixth frame.
        assert_eq!(state.threshold_at, Some(w.at(6)));
        let read = state.read.unwrap();
        let event = w.alpr.take_events().remove(0);
        assert_eq!(read.sighting_id, event.sighting_id);
        assert_eq!((read.key_version, read.is_final), (1, false));
        let key = w.keys.current().unwrap();
        let text = PlateText::new(MARKER.into());
        let (token, ..) = nexus_alpr::token::list_tokens(&key, &text).unwrap();
        assert_eq!(read.token_hex, token);
    }

    /// One read and no frame after it: each answer is of the moment it is asked.
    #[test]
    fn a_list_an_expiry_or_a_key_that_changes_counts_at_the_next_call() {
        let mut w = Worked::new();
        w.read();
        w.swap(&list_file(&w.keys, &[(MARKER, Some(NOW + 60))], &[]));
        assert_eq!(w.says_at(NOW + 59), allowed());
        assert_eq!(w.says_at(NOW + 60), UNLISTED);

        w.swap(&list_file(&w.keys, &[], &[]));
        assert_eq!(w.says(), UNLISTED);

        let under_one = list_file(&w.keys, &[(MARKER, None)], &[]);
        w.swap(&under_one);
        assert_eq!(w.says(), allowed());
        // The list is of another key version than the read.
        let text = String::from_utf8(under_one.clone()).unwrap();
        let under_two = text.replace("\"key_version\":1", "\"key_version\":2");
        assert_ne!(under_two, text);
        w.swap(under_two.as_bytes());
        assert_eq!(w.says(), UNREADABLE);

        w.swap(&under_one);
        install_key(&w.keys, 2);
        assert_eq!(w.says(), UNREADABLE, "the read is of an old key");
    }

    #[test]
    fn a_new_key_remakes_the_read_on_the_next_worked_frame() {
        let mut w = Worked::new();
        w.read();
        w.swap(&list_file(&w.keys, &[(MARKER, None)], &[]));
        install_key(&w.keys, 2);
        w.work(&vehicle(20));
        // The list is still the one of version 1.
        assert_eq!(w.says(), UNREADABLE);
        assert_eq!(w.states()[0].read.as_ref().unwrap().key_version, 2);
        w.swap(&list_file(&w.keys, &[(MARKER, None)], &[]));
        assert_eq!(w.says(), allowed());
    }

    /// The next org's key can have the version of the one before.
    #[test]
    fn a_removed_key_makes_its_reads_unreadable_also_under_the_same_version() {
        let mut w = Worked::new();
        w.read();
        w.swap(&list_file(&w.keys, &[(MARKER, None)], &[]));
        assert_eq!(w.says(), allowed());
        w.keys.remove().unwrap();
        assert_eq!(w.says(), UNREADABLE);
        w.work(&vehicle(20));
        assert!(w.states()[0].read.is_none(), "no key, no read");

        w.keys.begin_enrolment(Utc::now());
        w.keys.spool_cleared(w.keys.removals());
        install_key(&w.keys, 1);
        w.work(&vehicle(21));
        assert_eq!(w.says(), allowed());

        // Removed and given again between two worked frames.
        w.keys.remove().unwrap();
        w.keys.begin_enrolment(Utc::now());
        w.keys.spool_cleared(w.keys.removals());
        install_key(&w.keys, 1);
        assert_eq!(w.says(), UNREADABLE);
        w.work(&vehicle(22));
        assert_eq!(w.says(), allowed());
    }

    #[test]
    fn a_track_that_ended_is_final_for_15_s() {
        let mut w = Worked::new();
        w.read();
        w.swap(&list_file(&w.keys, &[(MARKER, None)], &[]));
        w.work(&[]);
        let ended = Instant::now();
        assert_eq!(w.says(), allowed());
        assert!(w.states()[0].read.as_ref().unwrap().is_final);
        w.plates
            .tidy(ended + FINAL_KEPT - Duration::from_millis(100), |_| true);
        assert_eq!(w.says(), allowed());
        // It is still asked of the list and the key in force.
        w.swap(&list_file(&w.keys, &[], &[]));
        assert_eq!(w.says(), UNLISTED);
        w.plates.tidy(ended + FINAL_KEPT, |_| true);
        assert!(w.states().is_empty());
    }

    /// Track 1 coasts while track 2 starts on its box: the worker goes on with
    /// track 2, and track 1's own read is its last word.
    #[test]
    fn a_coasting_track_that_was_taken_over_is_final() {
        let mut w = Worked::new();
        w.read();
        w.swap(&list_file(&w.keys, &[(MARKER, None)], &[]));
        let both = |age: u32| {
            let mut tracked = (*vehicle(20 + age)).clone();
            tracked[0].detection_bbox = None;
            let mut next = vehicle(age)[0].clone();
            next.track_id = 2;
            tracked.push(next);
            tracked
        };
        w.work(&both(0));
        let of = |w: &Worked, id| {
            let states = w.states();
            let state = states.into_iter().find(|s| s.track_id == id).unwrap();
            state.read.map(|r| (r.value, r.is_final))
        };
        assert_eq!(of(&w, 1), Some((PlateListValue::Allow, true)));
        assert_eq!(of(&w, 2), None, "what it took over is another track's");
        // It gets a read of its own.
        for age in 1..20 {
            w.work(&both(age));
        }
        assert_eq!(of(&w, 2), Some((PlateListValue::Allow, false)));

        // Seen again, track 1 is read again: that comes before its old final.
        let mut back = both(20);
        back[0].detection_bbox = Some(BBox {
            x1: 800.0,
            x2: 1400.0,
            ..VEHICLE
        });
        w.work(&back);
        assert_eq!(of(&w, 1), Some((PlateListValue::Allow, false)));
    }

    /// A tracker that restarted counts from 1 again.
    #[test]
    fn a_reused_track_id_has_a_state_of_its_own() {
        let mut w = Worked::new();
        w.read();
        w.work(&vehicle(0));
        let states = w.states();
        assert_eq!(states.len(), 2);
        assert!(states[0].read.is_none() && states[0].born > states[1].born);
        assert!(states[1].read.as_ref().unwrap().is_final);
    }

    #[test]
    fn a_camera_keeps_a_bounded_number_of_finals_the_newest() {
        let mut w = Worked::new();
        for id in 0..300 {
            let mut tracked = (*vehicle(0)).clone();
            tracked[0].track_id = id;
            w.work(&tracked);
        }
        let ids: HashSet<u64> = w.states().iter().map(|s| s.track_id).collect();
        assert_eq!(ids, (299 - 256..300).collect());
    }

    #[test]
    fn the_rules_and_the_plate_pipeline_call_the_same_track_stable() {
        assert_eq!(
            nexus_rules::STABLE_AGE_FRAMES,
            nexus_alpr::STABLE_AGE_FRAMES
        );
    }

    /// A running worker with a list that allows [`MARKER`]. It has no tunnel.
    async fn listing_worker(
        dir: &std::path::Path,
        idle: Duration,
    ) -> (Arc<dyn AlprFeed>, AlprHandle, Arc<Store>) {
        use crate::plate_list_store::tests::{enrolled, put_file};
        let (store, keys) = (test_store(dir).await, keys(dir, true));
        put_file(dir, enrolled(1), &list_file(&keys, &[(MARKER, None)], &[]));
        let lists = Arc::new(PlateListStore::new(dir));
        lists.begin_enrolment(enrolled(1));
        let spool = Spool {
            store: store.clone(),
            crops: unused(&keys),
            keys,
            recogniser_model: "rec-test".into(),
            links: Arc::default(),
        };
        let models = Mocks::new(true).models();
        let (feed, handle) = AlprWorker::start(
            models,
            Some("cpu"),
            Some(spool),
            Some(lists),
            None,
            idle,
            64,
        );
        (feed, handle, store)
    }

    /// The value of the one track of camera 1, and whether it is its last.
    fn told(feed: &dyn AlprFeed) -> Option<(PlateListValue, bool)> {
        let states = feed.plate_states(1);
        assert!(states.len() <= 1, "{states:?}");
        let read = states.into_iter().next()?.read?;
        Some((read.value, read.is_final))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_cameras_vehicle_is_allowed_while_in_view_and_at_its_end() {
        let dir = tempfile::tempdir().unwrap();
        let (feed, handle, store) = listing_worker(dir.path(), WAIT).await;
        handle.set_live(1, true);
        pass(&*feed, false);
        until("the read", || {
            told(&*feed) == Some((PlateListValue::Allow, false))
        })
        .await;
        assert!(feed.plate_states(2).is_empty());
        feed.submit(1, frame(), Arc::new(Vec::new()));
        until("the final", || {
            told(&*feed) == Some((PlateListValue::Allow, true))
        })
        .await;
        // The suppression record gets the whole token of the sighting.
        let rows = until_rows(&store, "the final row", |r| {
            r.len() == 1 && r[0].item.is_final
        })
        .await;
        let read = feed.plate_states(1).remove(0).read.unwrap();
        assert_eq!(read.token_hex.len(), 64);
        assert_eq!(read.token_hex, rows[0].item.plate_token);
        assert_eq!(read.sighting_id.to_string(), rows[0].item.sighting_id);
        // And the enrolment its key is of.
        let enrolled = crate::plate_list_store::tests::enrolled(1);
        assert_eq!(read.enrolled_at_ms, enrolled.timestamp_millis());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_track_the_idle_timer_ends_is_final() {
        let dir = tempfile::tempdir().unwrap();
        let (feed, handle, _store) = listing_worker(dir.path(), Duration::from_millis(50)).await;
        handle.set_live(1, true);
        pass(&*feed, false);
        until("the final", || {
            told(&*feed) == Some((PlateListValue::Allow, true))
        })
        .await;
    }

    /// The frame loop must not wait for the worker's database.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_is_told_while_its_spool_write_still_waits() {
        let dir = tempfile::tempdir().unwrap();
        let (feed, handle, store) = listing_worker(dir.path(), WAIT).await;
        handle.set_live(1, true);
        let frame = frame();
        // The worker's own write at its start is done once it counts.
        feed.submit(1, frame.clone(), vehicle(0));
        until("the first frame", || handle.readiness(1).is_some()).await;
        let mut lock = store.pool().acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *lock)
            .await
            .unwrap();
        for age in 1..20 {
            feed.submit(1, frame.clone(), vehicle(age));
        }
        until("the read", || {
            told(&*feed) == Some((PlateListValue::Allow, false))
        })
        .await;
        sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
        drop(lock);
        until_rows(&store, "the row that waited", |r| r.len() == 1).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_live_camera_has_states_and_they_go_when_it_leaves() {
        let dir = tempfile::tempdir().unwrap();
        let (feed, handle, _store) = listing_worker(dir.path(), WAIT).await;
        pass(&*feed, false);
        all_worked(&*feed, &handle, 91).await;
        assert!(feed.plate_states(1).is_empty(), "a shadow camera");

        for off in [false, true] {
            handle.set_live(1, true);
            pass(&*feed, false);
            until("a state", || !feed.plate_states(1).is_empty()).await;
            handle.set_live(1, false);
            if off {
                handle.forget(1);
            }
            // Any camera's frame wakes the worker.
            feed.submit(92, frame(), Arc::new(Vec::new()));
            until("the states to go", || feed.plate_states(1).is_empty()).await;
        }
    }

    /// Neither the text nor a token of a listed plate is in a log line at any
    /// level, in the states' `Debug` or in a file but the two that hold tokens.
    #[test]
    fn a_listed_plate_reaches_no_log() {
        if std::env::var_os(LEAK_CHILD).is_some() {
            listed_leak_child();
            return;
        }
        run_leak_child("a_listed_plate_reaches_no_log");
    }

    fn listed_leak_child() {
        let logs = capture_logs();
        let runtime = child_runtime();
        let dir = std::env::current_dir().unwrap();
        let (shown, token) = runtime.block_on(async {
            let (feed, handle, store) = listing_worker(&dir, WAIT).await;
            handle.set_live(1, true);
            pass(&*feed, true);
            until_rows(&store, "the final row", |r| {
                r.first().is_some_and(|r| r.is_final)
            })
            .await;
            assert_eq!(told(&*feed), Some((PlateListValue::Allow, true)));
            let states = feed.plate_states(1);
            let token = states[0].read.as_ref().unwrap().token_hex.clone();
            (format!("{states:?}"), token)
        });
        drop(runtime);
        let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(!logs.is_empty(), "the subscriber captured nothing");
        for secret in [MARKER, &token, &token[..32]] {
            assert!(!logs.contains(secret), "{logs}");
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    /// Run with `--release --ignored --nocapture`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn cost_of_50_vehicles_and_a_full_list_per_frame() {
        let mut w = Worked::new();
        let text = |n: usize| format!("AB{n:05}");
        let texts: Vec<String> = (0..nexus_alpr::lists::MAX_ENTRIES).map(text).collect();
        let allow: Vec<(&str, Option<i64>)> = texts.iter().map(|t| (t.as_str(), None)).collect();
        w.swap(&list_file(&w.keys, &allow, &[]));
        let key = w.keys.current().unwrap();
        let born = Instant::now();
        let mut tracked = Vec::new();
        let mut camera = CameraPlates::default();
        for id in 0..50u64 {
            let text = PlateText::new(text(id as usize * 100));
            let (token_hex, exact, folded) = nexus_alpr::token::list_tokens(&key, &text).unwrap();
            let plate = TrackPlate {
                track_id: id,
                born,
                threshold_at: Some(born),
                sighting_id: uuid::Uuid::now_v7(),
                read: Some(TokenRead {
                    text,
                    key_version: 1,
                    removals: 0,
                    enrolled_at_ms: 0,
                    token_hex,
                    exact,
                    folded,
                }),
            };
            camera.live.insert(id, plate);
            let mut o = vehicle(0)[0].clone();
            o.track_id = id;
            tracked.push(o);
        }
        w.plates.cameras.lock().insert(1, camera);
        let mut gate = nexus_rules::PlateListGate::new(true);
        let frames = 2_000u32;
        let mut spent = Duration::ZERO;
        for n in 0..frames {
            let at = born + Duration::from_millis(125) * n;
            for o in &mut tracked {
                (o.age_frames, o.age_ms) = (n + 1, u64::from(n) * 125);
            }
            let start = Instant::now();
            let states = w.plates.states(1, NOW);
            let finals = gate.stamp(&states, &mut tracked, at, Instant::now());
            spent += start.elapsed();
            assert!(finals.is_empty());
        }
        assert!(tracked
            .iter()
            .all(|o| o.attributes["plate_list"] == "allow"));
        println!(
            "{:.1} us per frame",
            spent.as_secs_f64() * 1e6 / f64::from(frames)
        );
    }
}
