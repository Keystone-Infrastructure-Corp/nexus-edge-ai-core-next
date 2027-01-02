//! `detector-compare` (SPEC-289): the closed-vocabulary detector on an
//! accelerator against the CPU over the same frames, and its speed there.
//!
//! The frames are private and passed by path; the output names none of them.

use nexus_types::Detection;
use serde::Serialize;

/// How far apart a pair may be, and how near the detector threshold a
/// detection may be to go missing on one side.
const MAX_SCORE_GAP: f32 = 0.05;
const MIN_IOU: f32 = 0.9;

/// The CPU and device detections of every frame, compared.
#[derive(Debug, Default, PartialEq, Serialize)]
struct Comparison {
    pairs: u32,
    max_score_gap: f32,
    min_iou: f32,
    /// Pairs outside [`MAX_SCORE_GAP`] or [`MIN_IOU`].
    bad_pairs: u32,
    /// Detections with no partner, other than those at the threshold.
    unpaired: u32,
    unpaired_at_threshold: u32,
}

impl Comparison {
    /// Nothing compared proves nothing.
    fn passed(&self) -> bool {
        self.pairs > 0 && self.bad_pairs == 0 && self.unpaired == 0
    }
}

/// `frames` is (CPU detections, device detections) per frame.
fn compare<'a>(
    frames: impl IntoIterator<Item = (&'a [Detection], &'a [Detection])>,
    threshold: f32,
) -> Comparison {
    let mut out = Comparison {
        min_iou: 1.0,
        ..Default::default()
    };
    for (cpu, device) in frames {
        let mut candidates: Vec<(f32, usize, usize)> = Vec::new();
        for (c, a) in cpu.iter().enumerate() {
            for (d, b) in device.iter().enumerate() {
                let iou = a.bbox.iou(&b.bbox);
                if a.label == b.label && iou > 0.0 {
                    candidates.push((iou, c, d));
                }
            }
        }
        // The detector can put two boxes on one object, so equal overlaps go
        // to the closest scores.
        let gap = |c: usize, d: usize| (cpu[c].confidence - device[d].confidence).abs();
        candidates.sort_by(|x, y| {
            y.0.total_cmp(&x.0)
                .then(gap(x.1, x.2).total_cmp(&gap(y.1, y.2)))
        });
        let (mut cpu_used, mut device_used) = (vec![false; cpu.len()], vec![false; device.len()]);
        for (iou, c, d) in candidates {
            if cpu_used[c] || device_used[d] {
                continue;
            }
            (cpu_used[c], device_used[d]) = (true, true);
            let gap = gap(c, d);
            out.pairs += 1;
            out.max_score_gap = out.max_score_gap.max(gap);
            out.min_iou = out.min_iou.min(iou);
            out.bad_pairs += u32::from(gap > MAX_SCORE_GAP || iou < MIN_IOU);
        }
        let lone = |dets: &[Detection], used: &[bool]| -> Vec<f32> {
            dets.iter()
                .zip(used)
                .filter(|(_, used)| !**used)
                .map(|(d, _)| d.confidence)
                .collect()
        };
        for score in lone(cpu, &cpu_used)
            .into_iter()
            .chain(lone(device, &device_used))
        {
            if score <= threshold + MAX_SCORE_GAP {
                out.unpaired_at_threshold += 1;
            } else {
                out.unpaired += 1;
            }
        }
    }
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

    use super::{compare, quantile, Comparison};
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
        /// The accelerator, as written in `ep_priority`.
        #[arg(long, default_value = "npu")]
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
        (0..).zip(&paths).map(|(id, p)| read_frame(p, id)).collect()
    }

    pub(crate) fn run(args: Args) -> Result<()> {
        let device = args.device.trim().to_ascii_lowercase();
        ensure!(device != "cpu", "--device is what the CPU is compared with");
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
        let frames = load_frames(&args.frames)?;

        let open = |ep: &str, no_cpu_fallback: bool| {
            YoloOrtDetector::open(
                &path,
                w,
                h,
                threshold,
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
            report.passed,
            "{} does not match the CPU on these frames",
            report.device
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
        assert!(c.passed(), "{c:?}");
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
            assert!(!c.passed(), "{device:?}: {c:?}");
        }
    }

    #[test]
    fn a_detection_on_one_side_fails_unless_it_sits_at_the_threshold() {
        let sure = det("person", 0.80, 0.0);
        let extra = [sure.clone(), det("person", 0.60, 300.0)];
        assert_eq!(one(std::slice::from_ref(&sure), &extra).unpaired, 1);
        assert_eq!(one(&extra, std::slice::from_ref(&sure)).unpaired, 1);

        let at_cut = [sure.clone(), det("person", 0.33, 300.0)];
        let c = one(&at_cut, std::slice::from_ref(&sure));
        assert!(c.passed(), "{c:?}");
        assert_eq!(c.unpaired_at_threshold, 1);
    }

    #[test]
    fn two_boxes_on_one_object_pair_by_score() {
        let both = [det("person", 0.80, 0.0), det("person", 0.50, 0.0)];
        let reversed = [both[1].clone(), both[0].clone()];
        assert!(one(&both, &reversed).passed());
    }

    #[test]
    fn a_run_that_compared_nothing_does_not_pass() {
        assert!(!one(&[], &[]).passed());
        assert!(!one(&[det("person", 0.31, 0.0)], &[]).passed());
    }

    #[test]
    fn quantiles_use_the_nearest_rank() {
        let ms: Vec<f64> = (1..=20).map(f64::from).collect();
        assert_eq!((quantile(&ms, 0.5), quantile(&ms, 0.95)), (10.0, 19.0));
        assert_eq!(quantile(&[7.0], 0.95), 7.0);
    }
}
