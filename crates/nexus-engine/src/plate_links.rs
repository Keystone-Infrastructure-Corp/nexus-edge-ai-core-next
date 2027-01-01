//! SPEC-254: which plate sighting a vehicle track belongs to.
//!
//! The plate worker writes a live camera's tracks here as it works each frame,
//! and the cloud alert sink looks an alert's track up when it delivers the
//! alert. Ids and times only: no plate text and no token.

use std::collections::HashMap;

use chrono::{DateTime, TimeDelta, Utc};
use nexus_alpr::TrackSighting;
use nexus_types::{CameraId, TrackId};
use parking_lot::Mutex;
use uuid::Uuid;

/// Links kept; past it, the one seen longest ago goes.
const MAX_LINKS: usize = 4096;
/// How far past a track's last worked detection an alert still is that
/// track's: for the frames the worker has not worked yet, or dropped.
const SLACK: TimeDelta = TimeDelta::seconds(10);
/// How far off a track's birth may be: its age is in whole milliseconds, of
/// another clock than the alert's time.
const BIRTH_SLACK: TimeDelta = TimeDelta::milliseconds(100);

/// The sighting of each vehicle track, by camera and track.
// shortcut: links are memory only, lost on restart; persist beside the outbox row if field runs show missing panels
#[derive(Default)]
pub struct PlateLinks {
    links: Mutex<HashMap<(CameraId, TrackId), TrackSighting>>,
}

impl PlateLinks {
    /// Writes a track's link, over the one its camera and track id had.
    pub fn put(&self, camera_id: CameraId, sighting: TrackSighting) {
        let key = (camera_id, sighting.track_id);
        let mut links = self.links.lock();
        if links.len() >= MAX_LINKS && !links.contains_key(&key) {
            let oldest = links.iter().min_by_key(|(_, s)| s.seen_at).map(|(k, _)| *k);
            if let Some(oldest) = oldest {
                links.remove(&oldest);
            }
        }
        links.insert(key, sighting);
    }

    /// The sighting of the track an alert at `captured_at` names. Track ids
    /// start again with each tracker, so a link answers only for its own span.
    pub fn sighting_id(
        &self,
        camera_id: CameraId,
        track_id: TrackId,
        captured_at: DateTime<Utc>,
    ) -> Option<Uuid> {
        let links = self.links.lock();
        let s = links.get(&(camera_id, track_id))?;
        let span = s.since - BIRTH_SLACK..=s.seen_at + SLACK;
        span.contains(&captured_at).then_some(s.sighting_id)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn at(ms: i64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + TimeDelta::milliseconds(ms)
    }

    /// A track's sighting over `since..=seen_at`, in milliseconds.
    pub(crate) fn link(track_id: TrackId, since: i64, seen_at: i64) -> TrackSighting {
        TrackSighting {
            track_id,
            sighting_id: Uuid::now_v7(),
            since: at(since),
            seen_at: at(seen_at),
        }
    }

    #[test]
    fn a_link_answers_for_its_camera_and_track_within_its_span() {
        let links = PlateLinks::default();
        let one = link(1, 5_000, 8_000);
        links.put(7, one);
        for (ms, want) in [
            (4_899, None),
            (4_900, Some(one.sighting_id)),
            (5_000, Some(one.sighting_id)),
            (18_000, Some(one.sighting_id)),
            (18_001, None),
        ] {
            assert_eq!(links.sighting_id(7, 1, at(ms)), want, "{ms}");
        }
        assert_eq!(links.sighting_id(7, 2, at(5_000)), None);
        assert_eq!(links.sighting_id(8, 1, at(5_000)), None);
    }

    /// What a restarted tracker does: the same camera and track id, another
    /// vehicle.
    #[test]
    fn a_reused_track_id_answers_for_the_new_track_only() {
        let links = PlateLinks::default();
        links.put(7, link(1, 5_000, 8_000));
        let next = link(1, 9_000, 9_000);
        links.put(7, next);
        assert_eq!(links.sighting_id(7, 1, at(8_000)), None);
        assert_eq!(links.sighting_id(7, 1, at(9_000)), Some(next.sighting_id));
    }

    #[test]
    fn the_4097th_link_drops_the_one_seen_longest_ago() {
        let links = PlateLinks::default();
        // Track 100 was seen last before all others.
        let seen = |track: u64| if track == 100 { 1_000 } else { 2_000 };
        for track in 1..=4096 {
            links.put(7, link(track, 0, seen(track)));
        }
        let held = |track| links.sighting_id(7, track, at(500)).is_some();
        // A link written again takes no other's place.
        links.put(7, link(1, 0, 2_000));
        assert!((1..=4096).all(held));
        links.put(7, link(4097, 0, 2_000));
        assert!((1..=4097).all(|track| held(track) == (track != 100)));
    }
}
