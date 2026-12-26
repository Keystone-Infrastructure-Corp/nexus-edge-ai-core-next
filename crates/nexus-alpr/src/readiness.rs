//! Readiness counts over a ring of the last finished tracks. Numbers only:
//! nothing here holds plate text.

use std::collections::VecDeque;

use serde::Serialize;

use crate::MIN_PLATE_PX;

/// Finished tracks the ring remembers.
pub const RING_LEN: usize = 200;

/// What the cloud is shown about one camera's plate readiness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadinessCounts {
    /// The plate width gate, in pixels at the rung, the counts were taken at.
    pub min_plate_px: u32,
    /// Finished tracks in the ring.
    pub tracks: u32,
    /// Of those, the tracks whose consensus passed.
    pub tracks_read: u32,
    /// Vehicle crops in which a plate was located.
    pub crops: u32,
    /// Of those, the plate crops wide enough and sharp enough to read.
    pub crops_sharp: u32,
    /// Median of the widest plate of each track that showed one (the lower
    /// middle for an even count); `None` when no track showed a plate.
    pub median_plate_px: Option<u32>,
}

/// One finished track (or merged chain of tracks).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RingEntry {
    /// Widest plate seen, in pixels at the rung; 0 when none was located.
    pub widest_plate_px: u32,
    pub crops: u32,
    pub crops_sharp: u32,
    pub read: bool,
}

impl RingEntry {
    /// The entry of two tracks counted as one sighting.
    pub fn merged(self, other: RingEntry) -> RingEntry {
        RingEntry {
            widest_plate_px: self.widest_plate_px.max(other.widest_plate_px),
            crops: self.crops + other.crops,
            crops_sharp: self.crops_sharp + other.crops_sharp,
            read: self.read || other.read,
        }
    }
}

/// The last [`RING_LEN`] finished sightings, each under its sighting id.
#[derive(Debug, Default)]
pub struct Ring {
    entries: VecDeque<(u64, RingEntry)>,
}

impl Ring {
    /// Writes the entry of `sighting`, replacing the one it already has.
    pub fn write(&mut self, sighting: u64, entry: RingEntry) {
        match self.entries.iter_mut().find(|e| e.0 == sighting) {
            Some(e) => e.1 = entry,
            None => {
                if self.entries.len() == RING_LEN {
                    self.entries.pop_front();
                }
                self.entries.push_back((sighting, entry));
            }
        }
    }

    pub fn remove(&mut self, sighting: u64) {
        self.entries.retain(|e| e.0 != sighting);
    }

    /// The entry of `sighting`, while the ring still holds it.
    pub fn get(&self, sighting: u64) -> Option<RingEntry> {
        self.entries.iter().find(|e| e.0 == sighting).map(|e| e.1)
    }

    pub fn counts(&self) -> ReadinessCounts {
        let entries = self.entries.iter().map(|e| e.1);
        let mut widths: Vec<u32> = entries
            .clone()
            .map(|e| e.widest_plate_px)
            .filter(|&w| w > 0)
            .collect();
        widths.sort_unstable();
        ReadinessCounts {
            min_plate_px: MIN_PLATE_PX,
            tracks: entries.clone().count() as u32,
            tracks_read: entries.clone().filter(|e| e.read).count() as u32,
            crops: entries.clone().map(|e| e.crops).sum(),
            crops_sharp: entries.map(|e| e.crops_sharp).sum(),
            median_plate_px: widths.get(widths.len().saturating_sub(1) / 2).copied(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(widest_plate_px: u32, crops: u32, crops_sharp: u32, read: bool) -> RingEntry {
        RingEntry {
            widest_plate_px,
            crops,
            crops_sharp,
            read,
        }
    }

    #[test]
    fn counts_sum_the_ring_and_take_the_median_of_tracks_with_a_plate() {
        let mut ring = Ring::default();
        ring.write(1, entry(0, 0, 0, false));
        ring.write(2, entry(300, 4, 3, true));
        ring.write(3, entry(150, 2, 0, false));
        ring.write(4, entry(200, 5, 2, true));
        assert_eq!(
            ring.counts(),
            ReadinessCounts {
                min_plate_px: 128,
                tracks: 4,
                tracks_read: 2,
                crops: 11,
                crops_sharp: 5,
                median_plate_px: Some(200),
            }
        );
    }

    #[test]
    fn an_even_count_takes_the_lower_middle_and_no_plate_gives_none() {
        let mut ring = Ring::default();
        assert_eq!(ring.counts().median_plate_px, None);
        ring.write(1, entry(0, 0, 0, false));
        assert_eq!(ring.counts().median_plate_px, None);
        ring.write(2, entry(200, 1, 1, false));
        ring.write(3, entry(150, 1, 1, false));
        assert_eq!(ring.counts().median_plate_px, Some(150));
    }

    #[test]
    fn writing_a_sighting_again_replaces_its_entry() {
        let mut ring = Ring::default();
        ring.write(7, entry(150, 1, 0, false));
        ring.write(7, entry(220, 3, 1, true));
        let counts = ring.counts();
        assert_eq!((counts.tracks, counts.crops, counts.tracks_read), (1, 3, 1));
        assert_eq!(ring.get(7), Some(entry(220, 3, 1, true)));
    }

    #[test]
    fn the_ring_keeps_the_last_two_hundred() {
        let mut ring = Ring::default();
        for id in 0..250 {
            ring.write(id, entry(130, 1, 0, false));
        }
        assert_eq!(ring.counts().tracks, 200);
        assert_eq!(ring.get(49), None);
        assert!(ring.get(50).is_some());
    }

    #[test]
    fn merged_entries_add_crops_and_keep_the_widest_plate() {
        let merged = entry(150, 2, 1, false).merged(entry(210, 3, 2, true));
        assert_eq!(merged, entry(210, 5, 3, true));
    }

    #[test]
    fn counts_serialise_to_plain_numbers() {
        let mut ring = Ring::default();
        ring.write(1, entry(200, 2, 1, true));
        let json = serde_json::to_string(&ring.counts()).expect("json");
        assert_eq!(
            json,
            r#"{"min_plate_px":128,"tracks":1,"tracks_read":1,"crops":2,"crops_sharp":1,"median_plate_px":200}"#
        );
    }
}
