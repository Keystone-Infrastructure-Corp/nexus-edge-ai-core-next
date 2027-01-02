//! `detector-eval` (SPEC-226): precision and recall of the closed-vocabulary
//! detector over a labelled frame set.
//!
//! The frame set is private and passed by path. `<dataset>/annotations.json`
//! is COCO: `images` (`id`, `file_name` relative to the dataset),
//! `categories` (`id`, `name`) and `annotations` (`image_id`, `category_id`,
//! `bbox` as `[x, y, width, height]` in frame pixels). Category names are the
//! engine's domain labels (`person`, `vehicle.car`, ...).
//!
//! A detection matches an unmatched label of the same group at IoU >= 0.5,
//! highest score first; every `vehicle.*` label is one group. A second
//! detection on a matched label is a false box. "Small" is a box under 32
//! pixels high in the frame: small recall counts small labels, small
//! precision counts small detections.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use nexus_types::{BBox, Detection};
use serde::{Deserialize, Serialize};

const MIN_IOU: f32 = 0.5;
const SMALL_PX: f32 = 32.0;

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    /// Directory holding `annotations.json` (COCO) and the frames it names.
    #[arg(long)]
    dataset: PathBuf,
    /// Detector input shape, `<W>x<H>` on the model ladder (e.g. 512x288).
    #[arg(long, value_parser = parse_shape)]
    shape: (u32, u32),
    /// Second confidence cut, the score a rule needs to fire.
    #[arg(long, default_value_t = 0.6)]
    rule_threshold: f32,
    /// Detector size (SPEC-227): `n` (nano) or `s` (small).
    #[arg(long, default_value = "n", value_parser = ["n", "s"])]
    size: String,
    /// Directory holding `yolo26<size>_<W>x<H>.onnx`.
    #[arg(long, default_value = "models")]
    models: PathBuf,
    /// JSON report path. Defaults to `<dataset>/detector-eval-<W>x<H>.json`,
    /// with `-s` before `.json` for the small size.
    #[arg(long)]
    report: Option<PathBuf>,
}

pub(crate) fn parse_shape(s: &str) -> Result<(u32, u32), String> {
    let (w, h) = s.split_once('x').ok_or("expected <W>x<H>")?;
    Ok((
        w.parse().map_err(|_| "bad width")?,
        h.parse().map_err(|_| "bad height")?,
    ))
}

#[derive(Debug, Deserialize)]
pub(crate) struct Coco {
    images: Vec<CocoImage>,
    categories: Vec<CocoCategory>,
    annotations: Vec<CocoAnnotation>,
}

#[derive(Debug, Deserialize)]
struct CocoImage {
    id: u64,
    #[cfg_attr(
        not(any(feature = "ort", test)),
        expect(dead_code, reason = "read by the ort path")
    )]
    file_name: String,
    /// Optional COCO size; when given it must match the decoded frame.
    #[serde(default)]
    width: Option<u32>,
    #[serde(default)]
    height: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct CocoCategory {
    id: u64,
    name: String,
}

#[derive(Debug, Deserialize)]
struct CocoAnnotation {
    image_id: u64,
    category_id: u64,
    bbox: [f32; 4],
}

/// Precision and recall for one label at one confidence cut.
/// `None` when the denominator is zero.
#[derive(Debug, Default, PartialEq, Serialize)]
pub(crate) struct Figures {
    pub precision: Option<f64>,
    pub recall: Option<f64>,
    pub small_precision: Option<f64>,
    pub small_recall: Option<f64>,
}

#[derive(Debug, PartialEq, Serialize)]
pub(crate) struct Row {
    pub label: String,
    pub boxes: u32,
    pub small_boxes: u32,
    pub at_detector_threshold: Figures,
    pub at_rule_threshold: Figures,
}

pub(crate) fn load(dataset: &Path) -> Result<Coco> {
    let path = dataset.join("annotations.json");
    let bytes = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
}

/// `vehicle.car` and `vehicle.truck` are one group; every other label is its own.
fn group(label: &str) -> &str {
    if label.starts_with("vehicle.") {
        "vehicle"
    } else {
        label
    }
}

fn is_small(b: &BBox) -> bool {
    b.height() < SMALL_PX
}

/// Matched and total counts for one label at one confidence cut.
#[derive(Debug, Default, Clone, Copy)]
struct Tally {
    labels_hit: u32,
    small_labels_hit: u32,
    dets: u32,
    dets_hit: u32,
    small_dets: u32,
    small_dets_hit: u32,
}

fn ratio(hit: u32, of: u32) -> Option<f64> {
    (of > 0).then(|| f64::from(hit) / f64::from(of))
}

/// Score every label. Matching uses [`group`]; figures stay per label, so a
/// car detection on a truck label is a hit for both rows. `detections` is
/// keyed by COCO image id.
pub(crate) fn evaluate(
    coco: &Coco,
    detections: &HashMap<u64, Vec<Detection>>,
    rule_threshold: f32,
) -> Result<Vec<Row>> {
    let names: HashMap<u64, &str> = coco
        .categories
        .iter()
        .map(|c| (c.id, c.name.as_str()))
        .collect();
    let mut labels: HashMap<u64, Vec<(&str, BBox)>> = HashMap::new();
    for i in &coco.images {
        if labels.insert(i.id, Vec::new()).is_some() {
            bail!("image id {} appears twice", i.id);
        }
    }
    for a in &coco.annotations {
        let Some(name) = names.get(&a.category_id) else {
            bail!("annotation names unknown category {}", a.category_id);
        };
        if !labels.contains_key(&a.image_id) {
            bail!("annotation names unknown image {}", a.image_id);
        }
        let [x, y, w, h] = a.bbox;
        labels.entry(a.image_id).or_default().push((
            name,
            BBox {
                x1: x,
                y1: y,
                x2: x + w,
                y2: y + h,
            },
        ));
    }

    // (boxes, small boxes) per label, then one tally per cut.
    let mut boxes: BTreeMap<&str, (u32, u32)> = BTreeMap::new();
    for (name, b) in labels.values().flatten() {
        let e = boxes.entry(name).or_default();
        e.0 += 1;
        e.1 += u32::from(is_small(b));
    }
    let mut cuts: [BTreeMap<&str, Tally>; 2] = Default::default();
    for (id, frame_labels) in &labels {
        let mut dets: Vec<&Detection> = detections.get(id).into_iter().flatten().collect();
        dets.sort_by(|a, b| b.confidence.total_cmp(&a.confidence));
        for (cut, min_score) in cuts.iter_mut().zip([f32::MIN, rule_threshold]) {
            let mut taken = vec![false; frame_labels.len()];
            for d in dets.iter().filter(|d| d.confidence >= min_score) {
                let g = group(&d.label);
                let best = frame_labels
                    .iter()
                    .enumerate()
                    .filter(|(i, (name, _))| !taken[*i] && group(name) == g)
                    .map(|(i, (_, b))| (i, b.iou(&d.bbox)))
                    .filter(|(_, iou)| *iou >= MIN_IOU)
                    .max_by(|a, b| a.1.total_cmp(&b.1));
                let small = is_small(&d.bbox);
                let t = cut.entry(d.label.as_str()).or_default();
                t.dets += 1;
                t.small_dets += u32::from(small);
                if let Some((i, _)) = best {
                    taken[i] = true;
                    t.dets_hit += 1;
                    t.small_dets_hit += u32::from(small);
                    let (name, b) = frame_labels[i];
                    let l = cut.entry(name).or_default();
                    l.labels_hit += 1;
                    l.small_labels_hit += u32::from(is_small(&b));
                }
            }
        }
    }

    let mut names: Vec<&str> = boxes.keys().copied().collect();
    names.extend(cuts.iter().flat_map(|c| c.keys().copied()));
    names.sort_unstable();
    names.dedup();
    Ok(names
        .into_iter()
        .map(|g| {
            let (n, small_n) = boxes.get(g).copied().unwrap_or_default();
            let [at_detector_threshold, at_rule_threshold] = cuts.each_ref().map(|c| {
                let t = c.get(g).copied().unwrap_or_default();
                Figures {
                    precision: ratio(t.dets_hit, t.dets),
                    recall: ratio(t.labels_hit, n),
                    small_precision: ratio(t.small_dets_hit, t.small_dets),
                    small_recall: ratio(t.small_labels_hit, small_n),
                }
            });
            Row {
                label: g.to_string(),
                boxes: n,
                small_boxes: small_n,
                at_detector_threshold,
                at_rule_threshold,
            }
        })
        .collect())
}

#[derive(Debug, Serialize)]
struct Report<'a> {
    model: String,
    shape: String,
    frames: usize,
    detector_threshold: f32,
    rule_threshold: f32,
    labels: &'a [Row],
}

pub(crate) fn run(args: Args) -> Result<()> {
    // The range is checked here; the detector's own cut once it is known.
    check_rule_threshold(args.rule_threshold, 0.0)?;
    let coco = load(&args.dataset)?;
    let (detector_threshold, detections) = detect(&args, &coco)?;
    let rows = evaluate(&coco, &detections, args.rule_threshold)?;
    let (w, h) = args.shape;
    let report = Report {
        model: format!("yolo26{}", args.size),
        shape: format!("{w}x{h}"),
        frames: coco.images.len(),
        detector_threshold,
        rule_threshold: args.rule_threshold,
        labels: &rows,
    };
    print!("{}", render(&report));
    let path = args.report.unwrap_or_else(|| {
        let suffix = if args.size == "s" { "-s" } else { "" };
        args.dataset
            .join(format!("detector-eval-{w}x{h}{suffix}.json"))
    });
    std::fs::write(&path, serde_json::to_string_pretty(&report)?)
        .with_context(|| format!("write {}", path.display()))?;
    println!("report: {}", path.display());
    Ok(())
}

fn render(r: &Report<'_>) -> String {
    let pct = |v: Option<f64>| v.map_or("-".to_string(), |v| format!("{:.1}", v * 100.0));
    let mut out = format!(
        "{} {} over {} frames; P/R in percent at the detector threshold {} and the rule threshold {}\n\
         {:<18}{:>6}{:>7}{:>7}{:>7}{:>7} |{:>6}{:>7}{:>7}{:>7}{:>7}\n",
        r.model, r.shape, r.frames, r.detector_threshold, r.rule_threshold,
        "label", "boxes", "P@det", "R@det", "P@rule", "R@rule",
        "<32px", "P@det", "R@det", "P@rule", "R@rule",
    );
    for row in r.labels {
        let (d, u) = (&row.at_detector_threshold, &row.at_rule_threshold);
        out += &format!(
            "{:<18}{:>6}{:>7}{:>7}{:>7}{:>7} |{:>6}{:>7}{:>7}{:>7}{:>7}\n",
            row.label,
            row.boxes,
            pct(d.precision),
            pct(d.recall),
            pct(u.precision),
            pct(u.recall),
            row.small_boxes,
            pct(d.small_precision),
            pct(d.small_recall),
            pct(u.small_precision),
            pct(u.small_recall),
        );
    }
    out
}

/// The rule cut is a confidence in 0..=1 no lower than the detector's own, or
/// its column would repeat the detector figures under another number.
fn check_rule_threshold(rule: f32, detector: f32) -> Result<()> {
    anyhow::ensure!(
        (detector..=1.0).contains(&rule),
        "--rule-threshold {rule} must be between the detector threshold {detector} and 1"
    );
    Ok(())
}

/// The engine letterboxes a camera into a 16:9 supervisor frame before the
/// detector, which then resizes without a letterbox; a frame of another
/// shape would be squashed here, so it is refused.
#[cfg_attr(
    not(any(feature = "ort", test)),
    expect(dead_code, reason = "called by the ort path")
)]
fn check_frame(image: &CocoImage, w: u32, h: u32) -> Result<()> {
    if image.width.is_some_and(|cw| cw != w) || image.height.is_some_and(|ch| ch != h) {
        bail!(
            "{} decodes as {w}x{h}, not the size its labels give",
            image.file_name
        );
    }
    check_16_by_9(w, h).with_context(|| image.file_name.clone())
}

#[cfg_attr(
    not(any(feature = "ort", test)),
    expect(dead_code, reason = "called by the ort path")
)]
fn check_16_by_9(w: u32, h: u32) -> Result<()> {
    // Within one pixel of height, so 854x480 passes.
    if (i64::from(w) * 9 - i64::from(h) * 16).abs() > 16 {
        bail!("{w}x{h} is not 16:9 like a supervisor frame");
    }
    Ok(())
}

/// Decode an image as the supervisor frame the detector would see. Errors leave
/// the file name to the caller.
#[cfg(feature = "ort")]
pub(crate) fn read_frame(path: &Path, id: u64) -> Result<nexus_types::Frame> {
    let rgb = image::open(path).context("decode")?.into_rgb8();
    check_16_by_9(rgb.width(), rgb.height())?;
    Ok(nexus_types::Frame {
        camera_id: 0,
        frame_id: id,
        captured_at: chrono::Utc::now(),
        captured_mono: std::time::Instant::now(),
        width: rgb.width(),
        height: rgb.height(),
        format: nexus_types::PixelFormat::Rgb24,
        data: std::sync::Arc::new(rgb.into_raw()),
        trace_id: String::new(),
    })
}

/// Runs the engine's ORT detector session over every frame.
#[cfg(feature = "ort")]
fn detect(args: &Args, coco: &Coco) -> Result<(f32, HashMap<u64, Vec<Detection>>)> {
    use nexus_inference::detectors::Detector;

    let mut cfg = nexus_config::InferenceConfig::default();
    cfg.model.pack_path = Some(args.models.clone());
    (cfg.model.input_width, cfg.model.input_height) = args.shape;
    cfg.model.size = serde_json::from_value(serde_json::Value::String(args.size.clone()))?;
    check_rule_threshold(args.rule_threshold, cfg.model.score_threshold)?;
    let detector = nexus_inference::yolo::YoloOrtDetector::from_config(&cfg)
        .map_err(|e| anyhow::anyhow!("open detector: {e}"))?;
    // The ORT detector uses block_in_place, which needs a multi-thread runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()?;
    let mut out = HashMap::new();
    for image in &coco.images {
        let path = args.dataset.join(&image.file_name);
        let frame = read_frame(&path, image.id).with_context(|| path.display().to_string())?;
        check_frame(image, frame.width, frame.height)?;
        let dets = rt
            .block_on(detector.detect(&frame, &[]))
            .map_err(|e| anyhow::anyhow!("detect {}: {e}", path.display()))?;
        out.insert(image.id, dets);
    }
    Ok((cfg.model.score_threshold, out))
}

/// Without the `ort` feature, rebuild with it and hand over. The feature stays
/// off by default so workspace builds and tests never pull in ONNX Runtime.
#[cfg(not(feature = "ort"))]
fn detect(_: &Args, _: &Coco) -> Result<(f32, HashMap<u64, Vec<Detection>>)> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let status = std::process::Command::new(cargo)
        .args(["run", "--quiet", "--release", "--locked"])
        .args(["--package", "xtask", "--bin", "xtask"])
        .args(["--features", "ort", "--"])
        .args(std::env::args_os().skip(1))
        .status()
        .context("run cargo")?;
    std::process::exit(status.code().unwrap_or(1));
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/detector-eval");

    fn fixture_rows() -> Vec<Row> {
        let coco = load(Path::new(FIXTURE)).expect("fixture annotations");
        let dets: HashMap<u64, Vec<Detection>> = serde_json::from_slice(
            &std::fs::read(Path::new(FIXTURE).join("detections.json")).expect("fixture detections"),
        )
        .expect("fixture detections parse");
        evaluate(&coco, &dets, 0.6).expect("evaluate")
    }

    fn row<'a>(rows: &'a [Row], label: &str) -> &'a Row {
        rows.iter()
            .find(|r| r.label == label)
            .unwrap_or_else(|| panic!("no row for {label}: {rows:?}"))
    }

    fn f(precision: Option<f64>, recall: Option<f64>, sp: Option<f64>, sr: Option<f64>) -> Figures {
        Figures {
            precision,
            recall,
            small_precision: sp,
            small_recall: sr,
        }
    }

    #[test]
    fn person_counts_the_duplicate_the_false_boxes_and_the_missed_small_box() {
        let rows = fixture_rows();
        let person = row(&rows, "person");
        assert_eq!((person.boxes, person.small_boxes), (2, 1));
        // 0.9 matches; the 0.5 duplicate, the small 0.7 false box and the 0.65
        // box on the frame with no labels do not; the small person is missed.
        assert_eq!(
            person.at_detector_threshold,
            f(Some(0.25), Some(0.5), Some(0.0), Some(0.0))
        );
        // At 0.6 the duplicate is gone.
        assert_eq!(
            person.at_rule_threshold,
            f(Some(1.0 / 3.0), Some(0.5), Some(0.0), Some(0.0))
        );
    }

    #[test]
    fn vehicle_labels_match_as_one_group_but_report_per_label() {
        let rows = fixture_rows();
        assert_eq!(
            rows.iter().map(|r| r.label.as_str()).collect::<Vec<_>>(),
            ["person", "vehicle.car", "vehicle.truck"]
        );
        // Both car detections hit: one on the car, one on the truck.
        let car = row(&rows, "vehicle.car");
        assert_eq!((car.boxes, car.small_boxes), (1, 0));
        assert_eq!(
            car.at_detector_threshold,
            f(Some(1.0), Some(1.0), None, None)
        );
        assert_eq!(car.at_rule_threshold, f(Some(1.0), Some(1.0), None, None));
        // The truck is found by the 0.4 car, which falls under 0.6.
        let truck = row(&rows, "vehicle.truck");
        assert_eq!((truck.boxes, truck.small_boxes), (1, 0));
        assert_eq!(truck.at_detector_threshold, f(None, Some(1.0), None, None));
        assert_eq!(truck.at_rule_threshold, f(None, Some(0.0), None, None));
    }

    #[test]
    fn a_detection_of_another_group_does_not_match() {
        let coco: Coco = serde_json::from_str(
            r#"{"images":[{"id":1,"file_name":"a.png"}],
                "categories":[{"id":1,"name":"person"}],
                "annotations":[{"image_id":1,"category_id":1,"bbox":[0,0,100,100]}]}"#,
        )
        .expect("coco");
        let car = Detection {
            label: "vehicle.car".into(),
            confidence: 0.9,
            bbox: BBox {
                x1: 0.0,
                y1: 0.0,
                x2: 100.0,
                y2: 100.0,
            },
            attributes: Default::default(),
        };
        let rows = evaluate(&coco, &HashMap::from([(1, vec![car])]), 0.6).expect("evaluate");
        assert_eq!(row(&rows, "person").at_detector_threshold.recall, Some(0.0));
        assert_eq!(
            row(&rows, "vehicle.car").at_detector_threshold.precision,
            Some(0.0)
        );
    }

    #[test]
    fn a_duplicate_image_id_is_refused() {
        let coco: Coco = serde_json::from_str(
            r#"{"images":[{"id":1,"file_name":"a.png"},{"id":1,"file_name":"b.png"}],
                "categories":[],"annotations":[]}"#,
        )
        .expect("coco");
        assert!(evaluate(&coco, &HashMap::new(), 0.6).is_err());
    }

    #[test]
    fn the_rule_threshold_is_a_confidence_no_lower_than_the_detectors() {
        assert!(check_rule_threshold(0.6, 0.3).is_ok());
        assert!(check_rule_threshold(0.3, 0.3).is_ok());
        assert!(check_rule_threshold(0.2, 0.3).is_err());
        assert!(check_rule_threshold(1.5, 0.3).is_err());
        assert!(check_rule_threshold(f32::NAN, 0.0).is_err());
    }

    #[test]
    fn a_frame_must_be_16_by_9_and_the_size_its_labels_give() {
        let image = |width, height| CocoImage {
            id: 1,
            file_name: "a.png".into(),
            width,
            height,
        };
        assert!(check_frame(&image(None, None), 512, 288).is_ok());
        assert!(check_frame(&image(None, None), 854, 480).is_ok());
        assert!(check_frame(&image(Some(512), Some(288)), 512, 288).is_ok());
        assert!(check_frame(&image(None, None), 640, 480).is_err());
        assert!(check_frame(&image(Some(1024), Some(576)), 512, 288).is_err());
    }

    #[test]
    fn a_detection_under_half_overlap_is_a_false_box() {
        let coco: Coco = serde_json::from_str(
            r#"{"images":[{"id":1,"file_name":"a.png"}],
                "categories":[{"id":1,"name":"person"}],
                "annotations":[{"image_id":1,"category_id":1,"bbox":[0,0,100,100]}]}"#,
        )
        .expect("coco");
        // Half the label's width: IoU 0.5 matches, a hair less does not.
        let det = |x2: f32| Detection {
            label: "person".into(),
            confidence: 0.9,
            bbox: BBox {
                x1: 0.0,
                y1: 0.0,
                x2,
                y2: 100.0,
            },
            attributes: Default::default(),
        };
        let at = |x2| {
            let rows =
                evaluate(&coco, &HashMap::from([(1, vec![det(x2)])]), 0.6).expect("evaluate");
            row(&rows, "person").at_detector_threshold.recall
        };
        assert_eq!(at(50.0), Some(1.0));
        assert_eq!(at(49.0), Some(0.0));
    }

    #[test]
    fn an_annotation_with_an_unknown_category_or_image_is_refused() {
        let refused = |image: u64, category: u64| {
            let coco: Coco = serde_json::from_str(&format!(
                r#"{{"images":[{{"id":1,"file_name":"a.png"}}],"categories":[{{"id":1,"name":"person"}}],
                    "annotations":[{{"image_id":{image},"category_id":{category},"bbox":[0,0,1,1]}}]}}"#
            ))
            .expect("coco");
            evaluate(&coco, &HashMap::new(), 0.6).is_err()
        };
        assert!(!refused(1, 1));
        assert!(refused(1, 9));
        assert!(refused(9, 1));
    }

    #[test]
    fn shape_parses_w_by_h() {
        assert_eq!(parse_shape("512x288"), Ok((512, 288)));
        assert!(parse_shape("512").is_err());
    }
}
