//! # nexus-alpr: the plate pipeline logic, without models
//!
//! SPEC-252 runs a plate localiser and a plate recogniser on stable vehicle
//! tracks in shadow mode. This crate holds everything around the two models:
//! the gates (frame width, plate width, sharpness), the per-character
//! consensus over a track's reads, the bounded attempts per track, the merging
//! of a track that the tracker split, and the readiness counts the cloud is
//! shown. The models come in through [`PlateLocaliser`] and [`PlateRecogniser`].
//!
//! Plate text never leaves worker memory: [`PlateText`] has no `Display` and no
//! `Serialize`, its `Debug` prints `PlateText(..)`, and the text is reached
//! only through [`PlateText::expose`].

use std::time::Duration;

use nexus_types::BBox;

pub mod camera;
pub mod consensus;
pub mod gates;
pub mod manifest;
pub mod ort_models;
pub mod readiness;

pub use camera::{AlprCamera, TrackOutcome};
pub use consensus::consensus;
pub use readiness::ReadinessCounts;

/// Narrowest plate, in pixels at the [`RUNG_WIDTH`] rung, worth a sharpness
/// check and a read.
pub const MIN_PLATE_PX: u32 = 128;
/// Lowest variance of the 3x3 Laplacian of the grey plate crop that is read.
pub const MIN_SHARPNESS: f32 = 100.0;
/// Lowest mean winning share at which a track's consensus counts as a read.
pub const MIN_CONSENSUS_CONFIDENCE: f32 = 0.9;
/// Kept reads a consensus needs before it finishes a track.
pub const MIN_READS_TO_FINISH: usize = 2;
/// Frames a track must have been seen before it is worked on.
pub const STABLE_AGE_FRAMES: u32 = 5;
/// Recogniser calls one track (with the tracks merged into it) may spend.
pub const MAX_ATTEMPTS: u32 = 12;
/// Longest wait between two attempts on one track.
pub const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// How long an ended track's state is kept to merge a new track into it.
pub const MERGE_WINDOW: Duration = Duration::from_secs(60);
/// The frame width the pipeline works at: narrower frames are skipped, and
/// widths from wider frames are scaled to it.
pub const RUNG_WIDTH: u32 = 1536;

/// Errors from a localiser or a recogniser. They carry no plate text.
#[derive(Debug, thiserror::Error)]
pub enum AlprError {
    /// The crop could not be cut from the frame.
    #[error("crop failed: {0}")]
    Crop(#[from] nexus_reid::ExtractorError),
    /// The model failed to run.
    #[error("inference failed: {0}")]
    Inference(String),
    /// The model pack's manifest lists a plate model it does not hold, or
    /// lists it wrongly. Names files relative to the models folder only.
    #[error("model manifest: {0}")]
    Manifest(String),
}

/// One plate found by the localiser, in the coordinates of the crop it was
/// given.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlateBox {
    pub bbox: BBox,
    pub confidence: f32,
}

/// One recogniser read: the characters, each with its own confidence.
/// Its `Debug` prints the length only.
#[derive(Clone, Default, PartialEq)]
pub struct RawRead {
    pub chars: Vec<(char, f32)>,
}

impl std::fmt::Debug for RawRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RawRead(len {})", self.chars.len())
    }
}

/// Plate text. No `Display`, no `Serialize`; read it with [`Self::expose`].
#[derive(Clone, PartialEq, Eq)]
pub struct PlateText(String);

impl std::fmt::Debug for PlateText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PlateText(..)")
    }
}

impl PlateText {
    pub fn new(text: String) -> Self {
        Self(text)
    }

    /// The text itself. Call it only where the text is used, never to log it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

/// Finds plates in a packed RGB24 vehicle crop of `w` by `h` pixels.
pub trait PlateLocaliser: Send + Sync {
    fn locate(&self, rgb: &[u8], w: u32, h: u32) -> Result<Vec<PlateBox>, AlprError>;
}

/// Reads the characters of a packed RGB24 plate crop of `w` by `h` pixels.
pub trait PlateRecogniser: Send + Sync {
    fn read(&self, rgb: &[u8], w: u32, h: u32) -> Result<RawRead, AlprError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plate_text_debug_hides_the_text() {
        let text = PlateText::new("7ABC123".to_string());
        assert_eq!(format!("{text:?}"), "PlateText(..)");
        assert_eq!(text.expose(), "7ABC123");
    }

    #[test]
    fn raw_read_debug_hides_the_characters() {
        let read = RawRead {
            chars: vec![('7', 0.9), ('Q', 0.8)],
        };
        let shown = format!("{read:?}");
        assert!(!shown.contains('7') && !shown.contains('Q'), "{shown}");
    }
}
