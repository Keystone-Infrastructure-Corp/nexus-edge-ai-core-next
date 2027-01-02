//! `alpr-replay` (SPEC-252): runs the engine's detector, a tracker and the
//! plate pipeline over folders of recorded frames and writes one CSV row per
//! pass. Test-only: it exists with the `ort` feature alone and is not
//! packaged with the engine.
//!
//! `--frames <dir>` holds one folder per pass, `<dir>/<pass_id>/<n>.png`,
//! frames already at the detector shape. Each pass gets a fresh tracker and a
//! fresh [`AlprCamera`]; time advances by `1 / fps` per frame from one start.
//!
//! The output holds plate text, so `--frames` and `--out` are refused inside
//! any git work tree. The terminal gets counts and paths only.
//!
//! Beside each camera runs a live [`PlateListGate`] with no list, so every
//! read is `Unlisted`: the row also says how the gate would have ended the
//! vehicle's wait for its plate, and on what text.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use nexus_alpr::{AlprCamera, PlateLocaliser, PlateRecogniser, PlateText};
use nexus_rules::{
    PlateListGate, PlateListValue, PlateRead, TrackFinal, TrackPlateState, PLATE_LIST_KEY,
};
use nexus_types::{Detection, Frame, TrackedObject};

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    /// Directory of passes: `<frames>/<pass_id>/<frame number>.png`.
    #[arg(long)]
    frames: PathBuf,
    /// Model pack folder holding the detector and the plate models.
    #[arg(long)]
    models_dir: PathBuf,
    /// Detector input shape, `<W>x<H>` (e.g. 1536x864).
    #[arg(long, value_parser = parse_shape)]
    detector_shape: (u32, u32),
    /// Frame rate the passes were recorded at.
    #[arg(long)]
    fps: f64,
    /// CSV written here: `pass_id,text,confidence,attempts,frames` and the
    /// four list-decision columns.
    #[arg(long)]
    out: PathBuf,
}

fn parse_shape(s: &str) -> Result<(u32, u32), String> {
    let (w, h) = s.split_once('x').ok_or("expected <W>x<H>")?;
    Ok((
        w.parse().map_err(|_| "bad width")?,
        h.parse().map_err(|_| "bad height")?,
    ))
}

/// One pass: its folder name and its frames in frame-number order.
#[derive(Debug, PartialEq)]
struct Pass {
    id: String,
    frames: Vec<PathBuf>,
}

/// One pass's result. `text` is the best read of the pass, if any.
#[derive(Debug)]
struct Row {
    pass_id: String,
    text: Option<PlateText>,
    confidence: f32,
    attempts: u32,
    frames: usize,
    decision: Decision,
}

/// How the plate-list gate ended a vehicle's wait.
#[derive(Debug)]
struct Decision {
    /// `read`, `hold_expired` or `track_end`, best first.
    kind: &'static str,
    /// The consensus text at that moment; only with `read`.
    text: Option<PlateText>,
    /// Whole ms from the track's threshold frame to the end of its hold.
    ms: Option<u128>,
}

const KINDS: [&str; 3] = ["read", "hold_expired", "track_end"];

impl Decision {
    fn track_end(ms: Option<u128>) -> Self {
        Self {
            kind: "track_end",
            text: None,
            ms,
        }
    }
}

/// One pass's gate and what it decided for each vehicle track.
struct ListPass {
    gate: PlateListGate,
    /// Each track's threshold frame and consensus text, as of its last frame.
    seen: HashMap<u64, (Option<Instant>, Option<PlateText>)>,
    /// In time order, at most one per track id.
    decided: Vec<(u64, Decision)>,
}

impl ListPass {
    fn new() -> Self {
        Self {
            gate: PlateListGate::new(true),
            seen: HashMap::new(),
            decided: Vec::new(),
        }
    }

    fn record(&mut self, id: u64, kind: &'static str, at: Instant) {
        if self.decided.iter().any(|(i, _)| *i == id) {
            return;
        }
        let (threshold, text) = self.seen.get(&id).cloned().unwrap_or_default();
        self.decided.push((
            id,
            Decision {
                kind,
                text: text.filter(|_| kind == "read"),
                ms: threshold.map(|t| at.saturating_duration_since(t).as_millis()),
            },
        ));
    }

    fn finals(&mut self, finals: Vec<TrackFinal>, at: Instant) {
        for f in finals {
            self.record(
                f.track_id,
                if f.read.is_some() {
                    "read"
                } else {
                    "track_end"
                },
                at,
            );
        }
    }

    /// One frame, after the camera saw it. In the engine the frame's own read
    /// is seen on the next frame; here it is seen on the same one.
    fn frame(&mut self, camera: &AlprCamera, tracked: &[TrackedObject], at: Instant) {
        let states: Vec<_> = camera
            .plate_tracks()
            .map(|p| {
                self.seen
                    .insert(p.track_id, (p.threshold_at, p.text.cloned()));
                TrackPlateState {
                    track_id: p.track_id,
                    born: p.born,
                    threshold_at: p.threshold_at,
                    // No list: any text is read and on no list.
                    read: p.text.map(|_| PlateRead {
                        value: PlateListValue::Unlisted,
                        possible: false,
                        list_id: None,
                        sighting_id: p.sighting_id,
                        is_final: true,
                        token_hex: String::new(),
                        key_version: 0,
                        enrolled_at_ms: 0,
                    }),
                }
            })
            .collect();
        let mut stamped = tracked.to_vec();
        let finals = self.gate.stamp(&states, &mut stamped, at, at);
        for o in &stamped {
            let value = o.attributes.get(PLATE_LIST_KEY).and_then(|v| v.as_str());
            match value.and_then(PlateListValue::parse) {
                Some(PlateListValue::Unlisted) => self.record(o.track_id, "read", at),
                Some(PlateListValue::Unreadable) => self.record(o.track_id, "hold_expired", at),
                _ => {}
            }
        }
        self.finals(finals, at);
    }

    /// The pass is over: the best decision of its tracks.
    fn finish(mut self, at: Instant) -> Decision {
        let finals = self.gate.finish_all(&[]);
        self.finals(finals, at);
        let rank = |d: &Decision| KINDS.iter().position(|k| *k == d.kind);
        self.decided
            .into_iter()
            .map(|(_, d)| d)
            .min_by_key(rank)
            .unwrap_or_else(|| Decision::track_end(None))
    }
}

pub(crate) fn run(args: Args) -> Result<()> {
    refuse_checkout(&args.frames, "--frames")?;
    refuse_checkout(&args.out, "--out")?;
    ensure!(
        args.fps.is_finite() && args.fps > 0.0,
        "--fps must be a positive number"
    );
    let passes = find_passes(&args.frames)?;
    let files = nexus_alpr::manifest::plate_models(&args.models_dir)?
        .with_context(|| format!("no plate models in {}", args.models_dir.display()))?;
    let (localiser, recogniser) = nexus_alpr::ort_models::load(&files)?;

    use nexus_inference::detectors::Detector;
    let mut cfg = nexus_config::InferenceConfig::default();
    cfg.model.pack_path = Some(args.models_dir.clone());
    (cfg.model.input_width, cfg.model.input_height) = args.detector_shape;
    let detector = nexus_inference::yolo::YoloOrtDetector::from_config(&cfg)
        .map_err(|e| anyhow::anyhow!("open detector: {e}"))?;
    // The ORT detector uses block_in_place, which needs a multi-thread runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()?;
    let mut detect = |frame: &Frame| {
        rt.block_on(detector.detect(frame, &[]))
            .map_err(|e| anyhow::anyhow!("detect frame {}: {e}", frame.frame_id))
    };

    let rows = replay(&passes, &localiser, &recogniser, &mut detect, args.fps)?;
    write_csv(&args.out, &rows)?;
    let reads = rows.iter().filter(|r| r.text.is_some()).count();
    println!(
        "alpr-replay: {} passes, {reads} with a read, written to {}",
        rows.len(),
        args.out.display()
    );
    Ok(())
}

/// Refuses `path` when it, or for a file not yet written its folder, lies
/// inside a git work tree.
fn refuse_checkout(path: &Path, flag: &str) -> Result<()> {
    let existing = if path.exists() {
        path
    } else {
        // A bare file name has the empty parent: the current folder.
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
    };
    let real = existing
        .canonicalize()
        .with_context(|| format!("{flag} {}", path.display()))?;
    // `.git` is a folder in a clone and a file in a linked worktree.
    if let Some(root) = real.ancestors().find(|a| a.join(".git").exists()) {
        bail!(
            "{flag} {} is inside the git checkout {}; keep frames and reads outside any checkout",
            path.display(),
            root.display()
        );
    }
    Ok(())
}

/// The pass folders under `root` in name order, each with its `<n>.png`
/// frames in number order. Other files are ignored.
fn find_passes(root: &Path) -> Result<Vec<Pass>> {
    let mut passes = Vec::new();
    for entry in std::fs::read_dir(root).with_context(|| format!("read {}", root.display()))? {
        let dir = entry?.path();
        if !dir.is_dir() {
            continue;
        }
        let mut frames = Vec::new();
        for f in std::fs::read_dir(&dir)? {
            let f = f?.path();
            if f.extension().is_none_or(|e| e != "png") {
                continue;
            }
            let n: u64 = f
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse().ok())
                .with_context(|| format!("{} is not named <frame number>.png", f.display()))?;
            frames.push((n, f));
        }
        ensure!(!frames.is_empty(), "{} holds no frames", dir.display());
        frames.sort();
        passes.push(Pass {
            id: dir
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default(),
            frames: frames.into_iter().map(|(_, f)| f).collect(),
        });
    }
    passes.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(passes)
}

/// Runs every pass through `detect`, a fresh default tracker and a fresh
/// [`AlprCamera`] over the given plate models.
fn replay(
    passes: &[Pass],
    localiser: &Arc<dyn PlateLocaliser>,
    recogniser: &Arc<dyn PlateRecogniser>,
    detect: &mut dyn FnMut(&Frame) -> Result<Vec<Detection>>,
    fps: f64,
) -> Result<Vec<Row>> {
    let dt = Duration::from_secs_f64(1.0 / fps);
    let mut rows = Vec::with_capacity(passes.len());
    for pass in passes {
        let tracker = nexus_tracker::build_tracker(&nexus_config::TrackerConfig::default());
        let mut camera = AlprCamera::new(localiser.clone(), recogniser.clone());
        let start = Instant::now();
        let at = |i: usize| start + dt.mul_f64(i as f64);
        let mut list = ListPass::new();
        let mut outcomes = Vec::new();
        let mut last = None;
        for (i, path) in pass.frames.iter().enumerate() {
            let frame = load_frame(path, i as u64, at(i))?;
            let tracked = tracker.update(detect(&frame)?, frame.captured_mono);
            outcomes.extend(camera.on_frame(&frame, &tracked, frame.captured_mono));
            list.frame(&camera, &tracked, frame.captured_mono);
            last = Some(frame);
        }
        // A track ends on the first frame it is missing from.
        if let Some(frame) = &last {
            outcomes.extend(camera.on_frame(frame, &[], at(pass.frames.len())));
            list.frame(&camera, &[], at(pass.frames.len()));
        }
        let best = outcomes
            .iter()
            .filter(|o| o.read)
            .max_by(|a, b| a.confidence.total_cmp(&b.confidence));
        rows.push(Row {
            pass_id: pass.id.clone(),
            text: best.and_then(|o| o.text.clone()),
            confidence: best.map_or(0.0, |o| o.confidence),
            attempts: outcomes.iter().map(|o| o.attempts).sum(),
            frames: pass.frames.len(),
            decision: list.finish(at(pass.frames.len())),
        });
    }
    Ok(rows)
}

fn load_frame(path: &Path, frame_id: u64, captured_mono: Instant) -> Result<Frame> {
    let rgb = image::open(path)
        .with_context(|| format!("decode {}", path.display()))?
        .into_rgb8();
    ensure!(
        nexus_alpr::gates::frame_is_wide_enough(rgb.width()),
        "{} is {} wide, narrower than the plate pipeline works at",
        path.display(),
        rgb.width()
    );
    Ok(Frame {
        camera_id: 0,
        frame_id,
        captured_at: chrono::Utc::now(),
        captured_mono,
        width: rgb.width(),
        height: rgb.height(),
        format: nexus_types::PixelFormat::Rgb24,
        data: Arc::new(rgb.into_raw()),
        trace_id: String::new(),
    })
}

/// `pass_id,text,confidence,attempts,frames,decision_kind,decision_text,decision_ms,final_text`,
/// with a header line.
fn write_csv(path: &Path, rows: &[Row]) -> Result<()> {
    let field = |s: &str| {
        if s.contains([',', '"', '\n', '\r']) {
            format!("\"{}\"", s.replace('"', "\"\""))
        } else {
            s.to_string()
        }
    };
    let mut out = String::from(
        "pass_id,text,confidence,attempts,frames,decision_kind,decision_text,decision_ms,final_text\n",
    );
    for r in rows {
        // The one place a read leaves memory: this file, never the terminal.
        let text = r.text.as_ref().map_or("", PlateText::expose);
        let decided = r.decision.text.as_ref().map_or("", PlateText::expose);
        out += &format!(
            "{},{},{:.4},{},{},{},{},{},{}\n",
            field(&r.pass_id),
            field(text),
            r.confidence,
            r.attempts,
            r.frames,
            r.decision.kind,
            field(decided),
            r.decision.ms.map_or(String::new(), |m| m.to_string()),
            field(text)
        );
    }
    std::fs::write(path, out).with_context(|| format!("write {}", path.display()))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use nexus_alpr::{AlprError, PlateBox, RawRead};
    use nexus_types::BBox;

    use super::*;

    const VEHICLE: BBox = BBox {
        x1: 100.0,
        y1: 20.0,
        x2: 700.0,
        y2: 220.0,
    };

    fn args(frames: PathBuf, out: PathBuf) -> Args {
        Args {
            frames,
            models_dir: PathBuf::from("no-such-models"),
            detector_shape: (1536, 864),
            fps: 10.0,
            out,
        }
    }

    fn git_init(dir: &Path) {
        let status = std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(dir)
            .status()
            .expect("git must be runnable");
        assert!(status.success());
    }

    /// A 1536-wide frame: a checkerboard when `sharp`, black otherwise.
    fn write_frame(path: &Path, sharp: bool) {
        let img = image::RgbImage::from_fn(1536, 256, |x, y| {
            let v = if sharp && (x + y) % 2 == 0 { 255 } else { 0 };
            image::Rgb([v, v, v])
        });
        img.save(path).expect("write frame");
    }

    #[test]
    fn alpr_replay_refuses_frames_inside_a_git_checkout() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("deep/passes")).unwrap();
        git_init(&repo);
        let out = tmp.path().join("reads.csv");
        let err = run(args(repo.join("deep/passes"), out.clone())).unwrap_err();
        assert!(
            err.to_string().contains("--frames") && err.to_string().contains("git"),
            "{err:#}"
        );
        assert!(!out.exists());
        // This repository's own tree is a checkout too.
        let here = Path::new(env!("CARGO_MANIFEST_DIR")).to_path_buf();
        let err = run(args(here, out)).unwrap_err();
        assert!(err.to_string().contains("--frames"), "{err:#}");
    }

    #[test]
    fn alpr_replay_refuses_out_inside_a_git_checkout() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("sub")).unwrap();
        std::fs::create_dir_all(tmp.path().join("passes")).unwrap();
        git_init(&repo);
        let out = repo.join("sub/reads.csv");
        let err = run(args(tmp.path().join("passes"), out.clone())).unwrap_err();
        assert!(
            err.to_string().contains("--out") && err.to_string().contains("git"),
            "{err:#}"
        );
        assert!(!out.exists());
    }

    #[test]
    fn alpr_replay_accepts_paths_outside_any_checkout() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(refuse_checkout(tmp.path(), "--frames").is_ok());
        assert!(refuse_checkout(&tmp.path().join("reads.csv"), "--out").is_ok());
    }

    #[test]
    fn alpr_replay_finds_passes_and_frames_in_sorted_order() {
        let tmp = tempfile::tempdir().unwrap();
        for pass in ["b", "a", "c"] {
            let dir = tmp.path().join(pass);
            std::fs::create_dir(&dir).unwrap();
            for name in ["10.png", "2.png", "1.png", "notes.txt"] {
                std::fs::write(dir.join(name), b"").unwrap();
            }
        }
        std::fs::write(tmp.path().join("readme.txt"), b"").unwrap();
        let passes = find_passes(tmp.path()).unwrap();
        let ids: Vec<&str> = passes.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, ["a", "b", "c"]);
        let names: Vec<String> = passes[0]
            .frames
            .iter()
            .map(|f| f.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["1.png", "2.png", "10.png"]);
    }

    #[test]
    fn alpr_replay_refuses_a_frame_name_that_is_not_a_number() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("a")).unwrap();
        std::fs::write(tmp.path().join("a/first.png"), b"").unwrap();
        assert!(find_passes(tmp.path()).is_err());
    }

    /// One plate, this many px wide, in every vehicle crop.
    struct Localiser(f32);

    impl PlateLocaliser for Localiser {
        fn locate(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<Vec<PlateBox>, AlprError> {
            Ok(vec![PlateBox {
                bbox: BBox {
                    x1: 100.0,
                    y1: 50.0,
                    x2: 100.0 + self.0,
                    y2: 110.0,
                },
                confidence: 0.9,
            }])
        }
    }

    /// Reads `AB12` at 0.95 a character, and counts its calls.
    struct Recogniser(AtomicU32);

    impl PlateRecogniser for Recogniser {
        fn read(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<RawRead, AlprError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(RawRead {
                chars: "AB12".chars().map(|c| (c, 0.95)).collect(),
            })
        }
    }

    #[test]
    fn alpr_replay_writes_one_row_per_pass() {
        let tmp = tempfile::tempdir().unwrap();
        let frames = tmp.path().join("passes");
        // Pass `a` is sharp and read; pass `b` is black, so its plate never
        // passes the sharpness gate.
        for (pass, sharp) in [("a", true), ("b", false)] {
            std::fs::create_dir_all(frames.join(pass)).unwrap();
            for n in 1..=12 {
                write_frame(&frames.join(format!("{pass}/{n}.png")), sharp);
            }
        }
        let recogniser = Arc::new(Recogniser(AtomicU32::new(0)));
        let localiser: Arc<dyn PlateLocaliser> = Arc::new(Localiser(200.0));
        let recogniser_dyn: Arc<dyn PlateRecogniser> = recogniser.clone();
        let mut calls = 0;
        let mut detect = |frame: &Frame| {
            calls += 1;
            assert_eq!(frame.width, 1536);
            Ok(vec![Detection {
                label: "vehicle.car".into(),
                confidence: 0.9,
                bbox: VEHICLE,
                attributes: Default::default(),
            }])
        };
        let passes = find_passes(&frames).unwrap();
        let rows = replay(&passes, &localiser, &recogniser_dyn, &mut detect, 10.0).unwrap();
        let out = tmp.path().join("reads.csv");
        write_csv(&out, &rows).unwrap();
        assert_eq!(calls, 24);
        // Two agreeing reads finish the track.
        assert_eq!(recogniser.0.load(Ordering::SeqCst), 2);
        assert_eq!(
            std::fs::read_to_string(&out).unwrap(),
            "pass_id,text,confidence,attempts,frames,decision_kind,decision_text,decision_ms,final_text\n\
             a,AB12,0.9500,2,12,read,AB12,0,AB12\n\
             b,,0.0000,0,12,track_end,,800,\n"
        );
    }

    /// Replays one made-up pass of `n` frames at `fps` with a recogniser that
    /// answers `reads` in turn (the last one for ever).
    fn one_pass(reads: &[&'static str], plate_px: f32, n: usize, fps: f64) -> Row {
        struct Scripted(Vec<&'static str>, AtomicU32);
        impl PlateRecogniser for Scripted {
            fn read(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<RawRead, AlprError> {
                let i = self.1.fetch_add(1, Ordering::SeqCst) as usize;
                let text = self.0[i.min(self.0.len() - 1)];
                Ok(RawRead {
                    chars: text.chars().map(|c| (c, 0.95)).collect(),
                })
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("p")).unwrap();
        for i in 0..n {
            write_frame(&tmp.path().join(format!("p/{i}.png")), true);
        }
        let localiser: Arc<dyn PlateLocaliser> = Arc::new(Localiser(plate_px));
        let recogniser: Arc<dyn PlateRecogniser> =
            Arc::new(Scripted(reads.to_vec(), AtomicU32::new(0)));
        let mut detect = |_: &Frame| {
            Ok(vec![Detection {
                label: "vehicle.car".into(),
                confidence: 0.9,
                bbox: VEHICLE,
                attributes: Default::default(),
            }])
        };
        let passes = find_passes(tmp.path()).unwrap();
        replay(&passes, &localiser, &recogniser, &mut detect, fps)
            .unwrap()
            .remove(0)
    }

    #[test]
    fn alpr_replay_decision_text_is_the_read_when_the_hold_ended_not_the_final() {
        // The first read decides; the later ones change the answer.
        let row = one_pass(&["AB12", "AB13", "AB13", "AB13", "AB13"], 200.0, 12, 10.0);
        let d = &row.decision;
        assert_eq!(d.kind, "read");
        assert_eq!(d.text.as_ref().map(PlateText::expose), Some("AB12"));
        assert_ne!(
            row.text.as_ref().map(PlateText::expose),
            d.text.as_ref().map(PlateText::expose)
        );
    }

    #[test]
    fn alpr_replay_a_plate_never_wide_enough_expires_its_hold_with_no_ms() {
        // A plate too narrow to read, one frame a second: the 10 s wait runs out in view.
        let row = one_pass(&["AB12"], 60.0, 20, 1.0);
        assert_eq!(row.decision.kind, "hold_expired");
        assert!(row.decision.text.is_none() && row.decision.ms.is_none());
    }

    #[test]
    fn alpr_replay_a_pass_with_no_vehicle_ends_with_the_track() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("p")).unwrap();
        write_frame(&tmp.path().join("p/0.png"), true);
        let localiser: Arc<dyn PlateLocaliser> = Arc::new(Localiser(200.0));
        let recogniser: Arc<dyn PlateRecogniser> = Arc::new(Recogniser(AtomicU32::new(0)));
        let passes = find_passes(tmp.path()).unwrap();
        let rows = replay(&passes, &localiser, &recogniser, &mut |_| Ok(vec![]), 10.0).unwrap();
        let d = &rows[0].decision;
        assert_eq!(d.kind, "track_end");
        assert!(d.text.is_none() && d.ms.is_none());
    }

    #[test]
    fn alpr_replay_quotes_a_field_holding_a_comma() {
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join("reads.csv");
        let row = Row {
            pass_id: "x,\"y\"".into(),
            text: None,
            confidence: 0.0,
            attempts: 0,
            frames: 1,
            decision: Decision::track_end(None),
        };
        write_csv(&out, &[row]).unwrap();
        assert_eq!(
            std::fs::read_to_string(&out).unwrap(),
            "pass_id,text,confidence,attempts,frames,decision_kind,decision_text,decision_ms,final_text\n\"x,\"\"y\"\"\",,0.0000,0,1,track_end,,,\n"
        );
    }
}
