//! SPEC-252: the supervisor's hand-off of vehicle tracks to the plate
//! pipeline, which the engine runs in its own worker.

use std::sync::Arc;

use nexus_config::AlprMode;
use nexus_rules::TrackPlateState;
use nexus_types::{CameraId, Frame, TrackedObject};

/// Receives the frames of cameras whose ALPR mode is not off. `submit` runs
/// on the supervisor's frame loop, so it must not block.
pub trait AlprFeed: Send + Sync {
    fn submit(&self, camera_id: CameraId, frame: Arc<Frame>, tracked: Arc<Vec<TrackedObject>>);

    /// SPEC-255: what is known of the plates of a live camera's vehicle tracks,
    /// valued as of this call. Called per frame as well, so it must not block.
    fn plate_states(&self, camera_id: CameraId) -> Vec<TrackPlateState>;
}

/// The feed when nothing runs the plate pipeline.
pub struct NoopAlprFeed;

impl AlprFeed for NoopAlprFeed {
    fn submit(&self, _camera_id: CameraId, _frame: Arc<Frame>, _tracked: Arc<Vec<TrackedObject>>) {}

    fn plate_states(&self, _camera_id: CameraId) -> Vec<TrackPlateState> {
        Vec::new()
    }
}

/// Decides which of one camera's frames reach the feed.
pub struct AlprFeedGate {
    on: bool,
    had_vehicle: bool,
}

impl AlprFeedGate {
    pub fn new(mode: AlprMode) -> Self {
        Self {
            on: !mode.is_off(),
            had_vehicle: false,
        }
    }

    /// Submits the frame when it has a vehicle track, or when the frame
    /// before it had one: that trailing update tells the worker the last
    /// track ended. Every track goes, static ones included, so a parked
    /// vehicle is bounded by the plate pipeline rather than hidden from it.
    pub fn feed(
        &mut self,
        feed: &dyn AlprFeed,
        camera_id: CameraId,
        frame: &Arc<Frame>,
        tracked: &Arc<Vec<TrackedObject>>,
    ) {
        if !self.on {
            return;
        }
        let has_vehicle = tracked.iter().any(|t| t.label.starts_with("vehicle"));
        if has_vehicle || self.had_vehicle {
            feed.submit(camera_id, Arc::clone(frame), Arc::clone(tracked));
        }
        self.had_vehicle = has_vehicle;
    }
}
