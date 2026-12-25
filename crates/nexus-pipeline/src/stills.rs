//! SPEC-211 — preview stills saved beside a motion clip while it records.
//!
//! A clip's stills file is `<clip path>.stills`: repeated records of a
//! 4-byte big-endian length followed by that many JPEG bytes, the first
//! frame of the clip and then one every [`STILL_INTERVAL_MS`].

use std::io;
use std::path::{Path, PathBuf};
use std::time::Instant;

use nexus_store::{ClipId, Store, UploadSelection};
use nexus_types::{CameraId, Frame};
use tracing::{debug, warn};

/// Capture-time spacing between two stills of one clip.
pub const STILL_INTERVAL_MS: u32 = 10_000;
/// A still is scaled down to at most this width, never up.
pub const STILL_MAX_WIDTH: u32 = 512;
pub const STILL_JPEG_QUALITY: u8 = 70;
/// Most stills one file holds; the reader refuses a file with more.
pub const STILL_MAX_COUNT: usize = 120;

/// The stills file beside `clip_path`: `a.mp4` -> `a.mp4.stills`.
pub fn stills_path(clip_path: &Path) -> PathBuf {
    let mut path = clip_path.as_os_str().to_owned();
    path.push(".stills");
    PathBuf::from(path)
}

/// Appends one clip's stills to its file.
pub struct StillsWriter {
    file: std::fs::File,
    last_ms: Option<u64>,
    count: usize,
}

impl StillsWriter {
    /// Create (or truncate) the stills file beside `clip_path`.
    pub fn open(clip_path: &Path) -> io::Result<Self> {
        Ok(Self {
            file: std::fs::File::create(stills_path(clip_path))?,
            last_ms: None,
            count: 0,
        })
    }

    /// Whether a still offered at `at_ms` would be written.
    pub fn due(&self, at_ms: u64) -> bool {
        self.count < STILL_MAX_COUNT
            && self
                .last_ms
                .is_none_or(|last| at_ms.saturating_sub(last) >= u64::from(STILL_INTERVAL_MS))
    }

    /// Append `jpeg` when [`STILL_INTERVAL_MS`] has passed since the last
    /// still (the first is always due) and the file is not full. Returns
    /// whether it wrote.
    pub fn offer(&mut self, jpeg: &[u8], at_ms: u64) -> io::Result<bool> {
        if !self.due(at_ms) {
            return Ok(false);
        }
        let len = u32::try_from(jpeg.len())
            .ok()
            .filter(|&len| len > 0)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "still size"))?;
        let mut record = Vec::with_capacity(4 + jpeg.len());
        record.extend_from_slice(&len.to_be_bytes());
        record.extend_from_slice(jpeg);
        // `write_all` may write part of the record before it fails.
        append_whole(&mut self.file, |f| io::Write::write_all(f, &record))?;
        self.last_ms = Some(at_ms);
        self.count += 1;
        Ok(true)
    }
}

/// Run `write` at the end of `file`; if it fails, cut the file back to
/// where it was, so a partial record never follows the good ones.
fn append_whole(
    file: &mut std::fs::File,
    write: impl FnOnce(&mut std::fs::File) -> io::Result<()>,
) -> io::Result<()> {
    use std::io::Seek as _;
    let at = file.stream_position()?;
    write(file).inspect_err(|_| {
        // Best effort: the error returned is the write's.
        let _ = file
            .set_len(at)
            .and_then(|()| file.seek(io::SeekFrom::Start(at)));
    })
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StillsError {
    #[error("stills record at byte {0} is truncated")]
    Truncated(usize),
    #[error("stills record at byte {0} is empty")]
    Empty(usize),
    #[error("stills file holds more than {STILL_MAX_COUNT} stills")]
    TooMany,
}

/// The JPEGs of a stills file, in order.
pub fn read_stills(bytes: &[u8]) -> Result<Vec<&[u8]>, StillsError> {
    let mut stills = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let rest = &bytes[at..];
        let (len, body) = rest
            .split_first_chunk::<4>()
            .ok_or(StillsError::Truncated(at))?;
        let len = u32::from_be_bytes(*len) as usize;
        if len == 0 {
            return Err(StillsError::Empty(at));
        }
        let jpeg = body.get(..len).ok_or(StillsError::Truncated(at))?;
        if stills.len() == STILL_MAX_COUNT {
            return Err(StillsError::TooMany);
        }
        stills.push(jpeg);
        at += 4 + len;
    }
    Ok(stills)
}

/// A JPEG of `frame` scaled down to at most [`STILL_MAX_WIDTH`] wide, on
/// the encode path the alert snapshot and the live view share. Blocking.
pub fn still_jpeg(frame: &Frame) -> Result<Vec<u8>, String> {
    let rgb = frame
        .rgb24()
        .map_err(|format| format!("unsupported pixel format {format:?}"))?;
    let (w, h) = (frame.width, frame.height);
    if w <= STILL_MAX_WIDTH {
        return crate::jpeg::encode_rgb24(&rgb, w, h, STILL_JPEG_QUALITY);
    }
    let th = u32::try_from((u64::from(h) * u64::from(STILL_MAX_WIDTH) / u64::from(w)).max(1))
        .unwrap_or(h);
    let img = image::ImageBuffer::<image::Rgb<u8>, &[u8]>::from_raw(w, h, &rgb)
        // `from_raw` accepts a longer buffer and would resize it sheared.
        .filter(|_| rgb.len() == w as usize * h as usize * 3)
        .ok_or_else(|| "frame buffer size mismatch".to_string())?;
    let resized = image::imageops::resize(
        &img,
        STILL_MAX_WIDTH,
        th,
        image::imageops::FilterType::Triangle,
    );
    crate::jpeg::encode_rgb24(resized.as_raw(), STILL_MAX_WIDTH, th, STILL_JPEG_QUALITY)
}

/// The supervisor's stills for the clip its recording controller has open.
pub(crate) struct ClipStills {
    clip_id: ClipId,
    /// The clip's file when it opened; `None` when no stills are wanted
    /// (the upload selection was `all`).
    clip_path: Option<PathBuf>,
    opened: Instant,
    writer: Option<StillsWriter>,
    failed: bool,
}

/// Follow the controller's open clip after an analysed frame: finish the
/// stills of a clip that closed, start a newly opened clip's, and offer
/// `frame` to the open one. Never fails: recording does not wait on stills.
pub(crate) async fn follow(
    current: Option<ClipStills>,
    open: Option<ClipId>,
    frame: &Frame,
    store: &Store,
    clips_dir: &Path,
    camera_id: CameraId,
) -> Option<ClipStills> {
    let current = match current {
        Some(c) if Some(c.clip_id) != open => {
            c.finish(store, clips_dir).await;
            None
        }
        other => other,
    };
    let clip_id = open?;
    let mut stills = match current {
        Some(c) => c,
        None => ClipStills::start(clip_id, frame.captured_mono, store, clips_dir, camera_id).await,
    };
    stills.offer(frame, camera_id).await;
    Some(stills)
}

impl ClipStills {
    async fn start(
        clip_id: ClipId,
        opened: Instant,
        store: &Store,
        clips_dir: &Path,
        camera_id: CameraId,
    ) -> Self {
        let rule_matches = match store.read_cold_replica().await {
            Ok(row) => row.upload_selection == UploadSelection::RuleMatches,
            Err(e) => {
                warn!(camera_id, clip_id, error = %e, "stills: upload selection unreadable; no stills for this clip");
                false
            }
        };
        let clip_path = if rule_matches {
            match store.get_clip(clip_id).await {
                Ok(row) => row.and_then(|r| r.hot_path).map(|p| clips_dir.join(p)),
                Err(e) => {
                    warn!(camera_id, clip_id, error = %e, "stills: clip row unreadable; no stills for this clip");
                    None
                }
            }
        } else {
            None
        };
        Self {
            clip_id,
            clip_path,
            opened,
            writer: None,
            failed: false,
        }
    }

    /// Encode and append `frame` when a still is due. The encode and the
    /// append run on the blocking pool, once per interval at most.
    async fn offer(&mut self, frame: &Frame, camera_id: CameraId) {
        let Some(clip_path) = self.clip_path.as_ref() else {
            return;
        };
        if self.failed {
            return;
        }
        let at_ms = u64::try_from(
            frame
                .captured_mono
                .saturating_duration_since(self.opened)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        if self.writer.as_ref().is_some_and(|w| !w.due(at_ms)) {
            return;
        }
        let clip_path = clip_path.clone();
        let writer = self.writer.take();
        let frame = frame.clone();
        let done = tokio::task::spawn_blocking(move || -> Result<StillsWriter, String> {
            // Encoded first, so an encode error leaves no empty file.
            let jpeg = still_jpeg(&frame)?;
            let mut writer = match writer {
                Some(w) => w,
                None => StillsWriter::open(&clip_path).map_err(|e| format!("open: {e}"))?,
            };
            writer
                .offer(&jpeg, at_ms)
                .map_err(|e| format!("write: {e}"))?;
            Ok(writer)
        })
        .await
        .map_err(|e| format!("task: {e}"))
        .and_then(|r| r);
        match done {
            Ok(writer) => self.writer = Some(writer),
            Err(e) => {
                // Once per clip: nothing more is tried for it.
                self.failed = true;
                warn!(
                    camera_id,
                    clip_id = self.clip_id,
                    "stills: {e}; this clip carries on without stills"
                );
            }
        }
    }

    /// The clip closed: move its stills beside the file the row now names
    /// (the recorder renames a clip when it closes), or remove them when
    /// the clip was discarded. A failure leaves them to the orphan scan.
    pub(crate) async fn finish(self, store: &Store, clips_dir: &Path) {
        let Some(clip_path) = self.clip_path else {
            return;
        };
        drop(self.writer);
        let from = stills_path(&clip_path);
        let to = match store.get_clip(self.clip_id).await {
            Ok(row) => row
                .and_then(|r| r.hot_path)
                .map(|p| stills_path(&clips_dir.join(p))),
            Err(e) => {
                warn!(clip_id = self.clip_id, error = %e, "stills: clip row unreadable; stills left to the orphan scan");
                return;
            }
        };
        let done = match &to {
            Some(to) if *to == from => return,
            Some(to) => tokio::fs::rename(&from, to).await,
            None => tokio::fs::remove_file(&from).await,
        };
        match done {
            Ok(()) => debug!(clip_id = self.clip_id, "stills: finished with the clip"),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                warn!(clip_id = self.clip_id, error = %e, "stills: finishing failed; left to the orphan scan")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(jpeg: &[u8]) -> Vec<u8> {
        let mut out = (jpeg.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(jpeg);
        out
    }

    #[test]
    fn offer_writes_the_first_frame_and_then_one_per_interval() {
        let dir = tempfile::tempdir().unwrap();
        let clip = dir.path().join("a.mp4");
        let mut w = StillsWriter::open(&clip).unwrap();
        let wrote: Vec<u64> = [0, 4_000, 9_999, 10_000, 25_000]
            .into_iter()
            .filter(|&ms| w.offer(format!("j{ms}").as_bytes(), ms).unwrap())
            .collect();
        assert_eq!(wrote, vec![0, 10_000, 25_000]);
        drop(w);
        let bytes = std::fs::read(dir.path().join("a.mp4.stills")).unwrap();
        let want: Vec<u8> = [record(b"j0"), record(b"j10000"), record(b"j25000")].concat();
        assert_eq!(bytes, want);
    }

    #[test]
    fn offer_stops_once_the_file_holds_the_most_stills() {
        let dir = tempfile::tempdir().unwrap();
        let clip = dir.path().join("a.mp4");
        let mut w = StillsWriter::open(&clip).unwrap();
        for k in 0..120u64 {
            assert!(w.offer(b"j", k * 10_000).unwrap(), "still {k} written");
        }
        assert!(!w.offer(b"j", 120 * 10_000).unwrap(), "the 121st is not");
        drop(w);
        let bytes = std::fs::read(dir.path().join("a.mp4.stills")).unwrap();
        assert_eq!(bytes.len(), 120 * 5);
    }

    #[test]
    fn the_file_round_trips_through_read_stills() {
        let dir = tempfile::tempdir().unwrap();
        let clip = dir.path().join("a.mp4");
        let mut w = StillsWriter::open(&clip).unwrap();
        assert!(w.offer(b"first", 0).unwrap());
        assert!(w.offer(b"second still", 10_000).unwrap());
        drop(w);
        let bytes = std::fs::read(dir.path().join("a.mp4.stills")).unwrap();
        assert_eq!(
            read_stills(&bytes).unwrap(),
            vec![&b"first"[..], &b"second still"[..]]
        );
    }

    #[test]
    fn read_stills_rejects_a_truncated_record() {
        let whole = [record(b"abc"), record(b"defg")].concat();
        // Cut inside the second record's body, then inside its length.
        assert_eq!(
            read_stills(&whole[..whole.len() - 1]),
            Err(StillsError::Truncated(7))
        );
        assert_eq!(read_stills(&whole[..9]), Err(StillsError::Truncated(7)));
    }

    #[test]
    fn read_stills_rejects_an_empty_record_and_too_many_records() {
        assert_eq!(
            read_stills(&[record(b"a"), record(b"")].concat()),
            Err(StillsError::Empty(5))
        );
        let full = record(b"j").repeat(120);
        assert_eq!(read_stills(&full).unwrap().len(), 120);
        assert_eq!(
            read_stills(&[full, record(b"j")].concat()),
            Err(StillsError::TooMany)
        );
    }

    #[test]
    fn read_stills_of_an_empty_file_is_empty() {
        assert_eq!(read_stills(&[]), Ok(Vec::new()));
    }

    fn frame(width: u32, height: u32) -> Frame {
        Frame {
            camera_id: 1,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            captured_mono: Instant::now(),
            width,
            height,
            format: nexus_types::PixelFormat::Rgb24,
            data: std::sync::Arc::new(vec![90u8; (width * height * 3) as usize]),
            trace_id: Default::default(),
        }
    }

    /// An error is reported once and the clip carries on without stills:
    /// nothing more is tried for it, and nothing panics.
    #[tokio::test]
    async fn a_stills_error_turns_stills_off_for_the_clip() {
        let dir = tempfile::tempdir().unwrap();
        let mut stills = ClipStills {
            clip_id: 7,
            clip_path: Some(dir.path().join("missing-dir").join("a.mp4")),
            opened: Instant::now(),
            writer: None,
            failed: false,
        };
        stills.offer(&frame(64, 36), 1).await;
        assert!(stills.failed && stills.writer.is_none());
        std::fs::create_dir(dir.path().join("missing-dir")).unwrap();
        stills.offer(&frame(64, 36), 1).await;
        assert!(
            !dir.path().join("missing-dir/a.mp4.stills").exists(),
            "a failed clip is not retried"
        );
    }

    /// A frame that cannot be encoded opens no file: no empty stills file
    /// is left beside the clip.
    #[tokio::test]
    async fn a_still_that_cannot_be_encoded_leaves_no_stills_file() {
        let dir = tempfile::tempdir().unwrap();
        let clip = dir.path().join("a.mp4");
        let mut stills = ClipStills {
            clip_id: 7,
            clip_path: Some(clip.clone()),
            opened: Instant::now(),
            writer: None,
            failed: false,
        };
        let mut nv12 = frame(64, 36);
        nv12.format = nexus_types::PixelFormat::Nv12;
        stills.offer(&nv12, 1).await;
        assert!(stills.failed);
        assert!(
            !stills_path(&clip).exists(),
            "an empty stills file was left"
        );
    }

    /// A write that fails part-way through a record is cut back, so the
    /// stills before it stay readable and the next record follows them.
    #[test]
    fn a_failed_append_leaves_no_partial_record() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.mp4.stills");
        let mut file = std::fs::File::create(&path).unwrap();
        append_whole(&mut file, |f| f.write_all(&record(b"good"))).unwrap();
        let err = append_whole(&mut file, |f| {
            f.write_all(&[0, 0, 0, 9, b'h'])?;
            Err(io::Error::other("disk full"))
        })
        .unwrap_err();
        assert_eq!(err.to_string(), "disk full");
        append_whole(&mut file, |f| f.write_all(&record(b"next"))).unwrap();
        drop(file);
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(
            read_stills(&bytes).unwrap(),
            vec![&b"good"[..], &b"next"[..]]
        );
    }

    #[test]
    fn a_still_is_scaled_down_to_at_most_512_wide() {
        for ((w, h), want) in [((1024, 576), (512, 288)), ((320, 180), (320, 180))] {
            let jpeg = still_jpeg(&frame(w, h)).unwrap();
            let img = image::load_from_memory(&jpeg).unwrap();
            assert_eq!((img.width(), img.height()), want);
        }
    }

    #[test]
    fn stills_path_appends_the_suffix() {
        assert_eq!(
            stills_path(Path::new("/c/1/2026-12-24/17_4000.mp4")),
            PathBuf::from("/c/1/2026-12-24/17_4000.mp4.stills")
        );
        assert_eq!(
            stills_path(Path::new("1/17.partial.mp4")),
            PathBuf::from("1/17.partial.mp4.stills")
        );
    }
}
