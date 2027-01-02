//! `detector-compare` (SPEC-289): the closed-vocabulary detector on an
//! accelerator against the CPU over the same frames, and its speed there.
//!
//! The frames are private and passed by path; the output names none of them.

use nexus_types::Detection;
use serde::Serialize;

/// How far apart a pair may be.
const MAX_SCORE_GAP: f32 = 0.05;
const MIN_IOU: f32 = 0.9;
/// Fewer pairs than this prove too little.
const MIN_PAIRS: u32 = 50;

/// The CPU and device detections of every frame, compared.
#[derive(Debug, Default, PartialEq, Serialize)]
struct Comparison {
    /// Pairs with a score at the detector threshold or above.
    pairs: u32,
    max_score_gap: f32,
    min_iou: f32,
    /// Pairs outside [`MAX_SCORE_GAP`] or [`MIN_IOU`].
    bad_pairs: u32,
    /// Detections at the threshold or above with no partner.
    unpaired: u32,
    /// The first [`MAX_LISTED`] of both.
    differences: Vec<Difference>,
}

const MAX_LISTED: usize = 50;

/// A bad pair, or a detection one side lacks.
#[derive(Debug, PartialEq, Serialize)]
struct Difference {
    /// Position of the frame, from 1.
    frame: usize,
    label: String,
    cpu_score: Option<f32>,
    device_score: Option<f32>,
    iou: Option<f32>,
}

impl Comparison {
    fn agrees(&self) -> bool {
        self.bad_pairs == 0 && self.unpaired == 0
    }

    fn passed(&self) -> bool {
        self.agrees() && self.pairs >= MIN_PAIRS
    }
}

/// Find `v` a partner, moving others to make room (augmenting paths). One that
/// is not `needed` may lose its partner; a needed one never does.
fn place(
    v: usize,
    partners: &[Vec<usize>],
    needed: &[bool],
    mate: &mut [Option<usize>],
    seen: &mut [bool],
) -> bool {
    for &p in &partners[v] {
        if std::mem::replace(&mut seen[p], true) {
            continue;
        }
        let old = mate[p];
        if old.is_none_or(|o| !needed[o] || place(o, partners, needed, mate, seen)) {
            if let Some(o) = old.filter(|&o| mate[o] == Some(p)) {
                mate[o] = None;
            }
            (mate[p], mate[v]) = (Some(v), Some(p));
            return true;
        }
    }
    false
}

/// `frames` is (CPU detections, device detections) per frame. Both sides must
/// hold everything down to `threshold - MAX_SCORE_GAP`, so a detection that
/// slips just under the threshold on one side still shows its real score.
fn compare<'a>(
    frames: impl IntoIterator<Item = (&'a [Detection], &'a [Detection])>,
    threshold: f32,
) -> Comparison {
    let mut out = Comparison {
        min_iou: 1.0,
        ..Default::default()
    };
    for (frame, (cpu, device)) in (1..).zip(frames) {
        let mut candidates: Vec<(f32, usize, usize)> = Vec::new();
        for (c, a) in cpu.iter().enumerate() {
            for (d, b) in device.iter().enumerate() {
                let iou = a.bbox.iou(&b.bbox);
                if a.label == b.label && iou > 0.0 {
                    candidates.push((iou, c, d));
                }
            }
        }
        let gap = |c: usize, d: usize| (cpu[c].confidence - device[d].confidence).abs();
        let agree = |iou: f32, c: usize, d: usize| gap(c, d) <= MAX_SCORE_GAP && iou >= MIN_IOU;
        // The detector can put several boxes on one object. So first give as
        // many as possible a partner within both limits; what is left pairs by
        // overlap. Device detections follow the CPU's in these lists.
        let n = cpu.len();
        candidates.sort_by(|x, y| gap(x.1, x.2).total_cmp(&gap(y.1, y.2)));
        let mut partners = vec![Vec::new(); n + device.len()];
        for &(_, c, d) in candidates.iter().filter(|&&(iou, c, d)| agree(iou, c, d)) {
            partners[c].push(n + d);
            partners[n + d].push(c);
        }
        let needed: Vec<bool> = (cpu.iter().chain(device))
            .map(|d| d.confidence >= threshold)
            .collect();
        let mut mate = vec![None; needed.len()];
        for v in 0..needed.len() {
            if needed[v] && mate[v].is_none() {
                let mut seen = vec![false; needed.len()];
                place(v, &partners, &needed, &mut mate, &mut seen);
            }
        }
        let mated = |c: usize, d: usize| mate[c] == Some(n + d);
        candidates
            .sort_by(|x, y| (mated(y.1, y.2).cmp(&mated(x.1, x.2))).then(y.0.total_cmp(&x.0)));
        let (mut cpu_used, mut device_used) = (vec![false; cpu.len()], vec![false; device.len()]);
        for (iou, c, d) in candidates {
            if cpu_used[c] || device_used[d] {
                continue;
            }
            (cpu_used[c], device_used[d]) = (true, true);
            if cpu[c].confidence.max(device[d].confidence) < threshold {
                continue;
            }
            let gap = gap(c, d);
            out.pairs += 1;
            out.max_score_gap = out.max_score_gap.max(gap);
            out.min_iou = out.min_iou.min(iou);
            if !agree(iou, c, d) {
                out.bad_pairs += 1;
                out.differences.push(Difference {
                    frame,
                    label: cpu[c].label.clone(),
                    cpu_score: Some(cpu[c].confidence),
                    device_score: Some(device[d].confidence),
                    iou: Some(iou),
                });
            }
        }
        for (dets, used, on_cpu) in [(cpu, &cpu_used, true), (device, &device_used, false)] {
            for (d, _) in dets
                .iter()
                .zip(used)
                .filter(|(d, used)| !**used && d.confidence >= threshold)
            {
                out.unpaired += 1;
                out.differences.push(Difference {
                    frame,
                    label: d.label.clone(),
                    cpu_score: on_cpu.then_some(d.confidence),
                    device_score: (!on_cpu).then_some(d.confidence),
                    iou: None,
                });
            }
        }
    }
    out.differences.truncate(MAX_LISTED);
    out
}

/// The value at `q` (0..=1) of `sorted`, nearest rank.
fn quantile(sorted: &[f64], q: f64) -> f64 {
    let rank = (q * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

#[cfg(feature = "ort")]
pub(crate) use run::{run, Args};

#[cfg(feature = "ort")]
mod run {
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    use anyhow::{bail, ensure, Context, Result};
    use nexus_inference::detectors::Detector;
    use nexus_inference::session_tuning::SessionTuning;
    use nexus_inference::yolo::YoloOrtDetector;
    use nexus_types::{Detection, Frame};
    use serde::Serialize;

    use super::{compare, quantile, Comparison, MAX_SCORE_GAP};
    use crate::detector_eval::{parse_shape, read_frame};

    /// Runs before the clock starts: the first ones include warm-up.
    const WARM_UP: usize = 20;

    #[derive(Debug, clap::Args)]
    pub(crate) struct Args {
        /// Directory of 16:9 JPEG or PNG frames.
        #[arg(long)]
        frames: PathBuf,
        /// Detector input shape, `<W>x<H>` on the model ladder (e.g. 512x288).
        #[arg(long, value_parser = parse_shape)]
        shape: (u32, u32),
        /// Detector size: `n` (nano) or `s` (small).
        #[arg(long, default_value = "s", value_parser = ["n", "s"])]
        size: String,
        /// The accelerator, as written in `ep_priority`. Not `openvino`, which
        /// can pick OpenVINO's own CPU device.
        #[arg(long, default_value = "npu", value_parser = ["npu", "gpu"])]
        device: String,
        /// Directory holding `yolo26<size>_<W>x<H>.onnx`.
        #[arg(long, default_value = "models")]
        models: PathBuf,
        /// How long to time the accelerator for.
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(1..=600))]
        seconds: u64,
        /// Also write the report here as JSON.
        #[arg(long)]
        report: Option<PathBuf>,
    }

    #[derive(Debug, Serialize)]
    struct Report {
        model: String,
        shape: String,
        device: String,
        /// PCI device id of the Intel NPU, when that is the device.
        npu: Option<String>,
        kernel: Option<String>,
        /// The ONNX Runtime, OpenVINO and NPU driver files loaded; their names
        /// carry the versions.
        libraries: Vec<String>,
        frames: usize,
        detector_threshold: f32,
        comparison: Comparison,
        timed_frames: usize,
        median_ms: f64,
        p95_ms: f64,
        frames_per_second: f64,
        npu_busy_percent: Option<f64>,
        passed: bool,
    }

    /// The Intel NPU's sysfs directory; `npu_busy_time_us` counts its work.
    fn npu_dir() -> Option<PathBuf> {
        (0..4)
            .map(|n| PathBuf::from(format!("/sys/class/accel/accel{n}/device")))
            .find(|dir| dir.join("npu_busy_time_us").is_file())
    }

    fn read(path: &Path) -> Option<String> {
        Some(std::fs::read_to_string(path).ok()?.trim().to_owned())
    }

    fn loaded_libraries() -> Vec<String> {
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap_or_default();
        let mut names: Vec<String> = maps
            .lines()
            .filter_map(|l| l.rsplit('/').next())
            .filter(|n| {
                ["libonnxruntime", "libopenvino", "libze_", "libnpu"]
                    .iter()
                    .any(|k| n.starts_with(k))
            })
            .map(str::to_owned)
            .collect();
        names.sort();
        names.dedup();
        names
    }

    fn load_frames(dir: &Path) -> Result<Vec<Frame>> {
        let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
            .with_context(|| format!("read {}", dir.display()))?
            .map(|e| e.map(|e| e.path()))
            .collect::<std::io::Result<_>>()?;
        paths.retain(|p| {
            p.extension().is_some_and(|e| {
                ["jpg", "jpeg", "png"]
                    .iter()
                    .any(|k| e.eq_ignore_ascii_case(k))
            })
        });
        paths.sort();
        ensure!(!paths.is_empty(), "no JPEG or PNG in {}", dir.display());
        // Named by position: a private file name must not reach the output.
        (1..)
            .zip(&paths)
            .map(|(n, p)| read_frame(p, n).with_context(|| format!("frame {n} by name order")))
            .collect()
    }

    pub(crate) fn run(args: Args) -> Result<()> {
        let device = args.device;
        let npu = if device == "npu" {
            Some(npu_dir().context("no Intel NPU that reports its busy time")?)
        } else {
            None
        };
        let busy_us = || -> Result<Option<u64>> {
            let Some(dir) = &npu else { return Ok(None) };
            let text = read(&dir.join("npu_busy_time_us")).context("read the NPU's busy time")?;
            Ok(Some(text.parse().context("parse the NPU's busy time")?))
        };

        let (w, h) = args.shape;
        let model = format!("yolo26{}", args.size);
        let path = args.models.join(format!("{model}_{w}x{h}.onnx"));
        ensure!(path.is_file(), "{} does not exist", path.display());
        let threshold = nexus_config::InferenceConfig::default()
            .model
            .score_threshold;
        // See `compare`; the hair keeps a score exactly on the limit.
        let floor = threshold - MAX_SCORE_GAP - 1e-4;
        let frames = load_frames(&args.frames)?;

        let open = |ep: &str, no_cpu_fallback: bool| {
            YoloOrtDetector::open(
                &path,
                w,
                h,
                floor,
                &[ep.to_owned()],
                SessionTuning {
                    no_cpu_fallback,
                    ..Default::default()
                },
            )
            .map_err(|e| anyhow::anyhow!("open the detector on {ep}: {e}"))
        };
        // The ORT detector uses block_in_place, which needs a multi-thread runtime.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()?;
        let detect = |detector: &YoloOrtDetector, frame: &Frame| -> Result<Vec<Detection>> {
            rt.block_on(detector.detect(frame, &[]))
                .map_err(|e| anyhow::anyhow!("detect: {e}"))
        };

        // The CPU session is dropped before the device is timed.
        let on_cpu: Vec<Vec<Detection>> = {
            let cpu = open("cpu", false)?;
            frames
                .iter()
                .map(|f| detect(&cpu, f))
                .collect::<Result<_>>()?
        };
        let accelerator = open(&device, true)?;
        let on_device: Vec<Vec<Detection>> = frames
            .iter()
            .map(|f| detect(&accelerator, f))
            .collect::<Result<_>>()?;
        let comparison = compare(
            on_cpu.iter().zip(&on_device).map(|(c, d)| (&c[..], &d[..])),
            threshold,
        );

        let mut looped = frames.iter().cycle();
        for frame in looped.by_ref().take(WARM_UP) {
            detect(&accelerator, frame)?;
        }
        let busy_before = busy_us()?;
        let started = Instant::now();
        let mut millis = Vec::new();
        for frame in looped {
            let t = Instant::now();
            detect(&accelerator, frame)?;
            millis.push(t.elapsed().as_secs_f64() * 1e3);
            if started.elapsed() >= Duration::from_secs(args.seconds) {
                break;
            }
        }
        let elapsed = started.elapsed();
        let npu_busy_percent = match (busy_before, busy_us()?) {
            (Some(a), Some(b)) => {
                Some(b.saturating_sub(a) as f64 * 100.0 / elapsed.as_micros() as f64)
            }
            _ => None,
        };
        millis.sort_by(f64::total_cmp);

        // Other work on the NPU can only raise this, so it catches an idle NPU
        // and is not a measure of this model alone.
        let ran_on_device = npu_busy_percent.is_none_or(|p| p >= 1.0);
        let report = Report {
            passed: comparison.passed() && ran_on_device,
            model,
            shape: format!("{w}x{h}"),
            npu: npu.as_deref().and_then(|d| read(&d.join("device"))),
            device,
            kernel: read(Path::new("/proc/sys/kernel/osrelease")),
            libraries: loaded_libraries(),
            frames: frames.len(),
            detector_threshold: threshold,
            comparison,
            timed_frames: millis.len(),
            median_ms: quantile(&millis, 0.5),
            p95_ms: quantile(&millis, 0.95),
            frames_per_second: millis.len() as f64 / elapsed.as_secs_f64(),
            npu_busy_percent,
        };
        let json = serde_json::to_string_pretty(&report)?;
        println!("{json}");
        if let Some(path) = &args.report {
            std::fs::write(path, &json).with_context(|| format!("write {}", path.display()))?;
        }
        if !ran_on_device {
            bail!("the NPU stayed idle, so the model did not run on it");
        }
        ensure!(
            report.comparison.agrees(),
            "{} does not match the CPU on these frames",
            report.device
        );
        ensure!(
            report.passed,
            "they match, but {} pairs is too few to pass; use more frames",
            report.comparison.pairs
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_types::BBox;

    fn det(label: &str, confidence: f32, x1: f32) -> Detection {
        Detection {
            label: label.into(),
            confidence,
            bbox: BBox {
                x1,
                y1: 0.0,
                x2: x1 + 100.0,
                y2: 100.0,
            },
            attributes: Default::default(),
        }
    }

    fn one(cpu: &[Detection], device: &[Detection]) -> Comparison {
        compare([(cpu, device)], 0.3)
    }

    #[test]
    fn close_scores_and_boxes_pass() {
        let c = one(&[det("person", 0.80, 0.0)], &[det("person", 0.77, 2.0)]);
        assert!(c.agrees(), "{c:?}");
        assert_eq!((c.pairs, c.bad_pairs, c.unpaired), (1, 0, 0));
    }

    #[test]
    fn a_score_a_box_or_a_label_that_differs_fails() {
        let cpu = [det("person", 0.80, 0.0)];
        for device in [
            det("person", 0.70, 0.0),
            det("person", 0.80, 20.0),
            det("vehicle.car", 0.80, 0.0),
        ] {
            let c = one(&cpu, std::slice::from_ref(&device));
            assert!(!c.agrees(), "{device:?}: {c:?}");
        }
    }

    #[test]
    fn a_detection_on_one_side_fails_even_just_above_the_threshold() {
        let sure = det("person", 0.80, 0.0);
        for score in [0.60, 0.31] {
            let more = [sure.clone(), det("person", score, 300.0)];
            assert_eq!(one(std::slice::from_ref(&sure), &more).unpaired, 1);
            assert_eq!(one(&more, std::slice::from_ref(&sure)).unpaired, 1);
        }
    }

    #[test]
    fn a_detection_that_slips_under_the_threshold_is_judged_by_its_score() {
        let c = one(&[det("person", 0.31, 0.0)], &[det("person", 0.28, 0.0)]);
        assert!(c.agrees() && c.pairs == 1, "{c:?}");
        let c = one(&[det("person", 0.33, 0.0)], &[det("person", 0.26, 0.0)]);
        assert_eq!(c.bad_pairs, 1, "{c:?}");
    }

    #[test]
    fn detections_both_sides_drop_are_ignored() {
        let c = one(
            &[det("person", 0.28, 0.0), det("person", 0.27, 300.0)],
            &[det("person", 0.28, 40.0)],
        );
        assert_eq!((c.pairs, c.bad_pairs, c.unpaired), (0, 0, 0));
    }

    #[test]
    fn differences_name_the_frame_and_both_scores() {
        let same = [det("person", 0.80, 0.0)];
        let cpu = [det("person", 0.80, 0.0), det("person", 0.60, 300.0)];
        let device = [det("person", 0.50, 0.0)];
        let c = compare([(&same[..], &same[..]), (&cpu[..], &device[..])], 0.3);
        let listed: Vec<_> = c
            .differences
            .iter()
            .map(|d| (d.frame, d.cpu_score, d.device_score))
            .collect();
        assert_eq!(listed, [(2, Some(0.80), Some(0.50)), (2, Some(0.60), None)]);
    }

    #[test]
    fn two_boxes_on_one_object_pair_by_score() {
        let both = [det("person", 0.80, 0.0), det("person", 0.50, 0.0)];
        let reversed = [both[1].clone(), both[0].clone()];
        assert!(one(&both, &reversed).agrees());
    }

    #[test]
    fn a_closer_overlap_does_not_take_another_boxs_partner() {
        // Each true partner is half a pixel away; the other box is exact.
        let cpu = [det("person", 0.80, 0.0), det("person", 0.50, 0.5)];
        let device = [det("person", 0.79, 0.5), det("person", 0.51, 0.0)];
        let c = one(&cpu, &device);
        assert!(c.agrees(), "{c:?}");

        // A duplicate below the threshold must not take it either.
        let cpu = [det("person", 0.80, 0.0), det("person", 0.26, 1.0)];
        let c = one(&cpu, &[det("person", 0.80, 1.0)]);
        assert!(c.agrees(), "{c:?}");

        // Taking the closest scores first would leave 0.80 with 0.73.
        let cpu = [det("person", 0.80, 0.0), det("person", 0.76, 0.0)];
        let device = [det("person", 0.77, 0.0), det("person", 0.73, 0.0)];
        let c = one(&cpu, &device);
        assert!(c.agrees(), "{c:?}");
    }

    #[test]
    fn a_full_matching_is_found_when_the_best_scores_would_block_it() {
        // 0.80 with 0.80 is a valid pair, but leaves the other two 12 apart.
        let cpu = [det("person", 0.80, 10.0), det("person", 0.79, 18.0)];
        let device = [det("person", 0.80, 14.0), det("person", 0.79, 6.0)];
        let c = one(&cpu, &device);
        assert!(c.agrees(), "{c:?}");
        assert_eq!(c.pairs, 2);
    }

    #[test]
    fn a_detection_under_the_threshold_gives_way_to_one_above_it() {
        // 0.33 is closest to 0.297, which needs no partner; 0.37 does.
        let cpu = [det("person", 0.33, 0.0)];
        let device = [det("person", 0.297, 0.0), det("person", 0.37, 0.0)];
        for (a, b) in [(&cpu[..], &device[..]), (&device[..], &cpu[..])] {
            let c = one(a, b);
            assert!(c.agrees(), "{c:?}");
        }
    }

    #[test]
    fn too_few_pairs_do_not_pass() {
        let frame = [det("person", 0.80, 0.0)];
        let run = |n: u32| compare((0..n).map(|_| (&frame[..], &frame[..])), 0.3);
        assert!(!run(0).passed());
        assert!(!run(MIN_PAIRS - 1).passed());
        assert!(run(MIN_PAIRS).passed());
    }

    #[test]
    fn quantiles_use_the_nearest_rank() {
        let ms: Vec<f64> = (1..=20).map(f64::from).collect();
        assert_eq!((quantile(&ms, 0.5), quantile(&ms, 0.95)), (10.0, 19.0));
        assert_eq!(quantile(&[7.0], 0.95), 7.0);
    }
}
