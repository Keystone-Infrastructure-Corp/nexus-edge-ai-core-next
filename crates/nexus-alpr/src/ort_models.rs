//! The ONNX Runtime plate localiser and plate recogniser.
//!
//! The pre- and post-processing here is pure and always compiled, so it is
//! tested in the default build. The two session-backed types and [`load`]
//! are behind the `ort` feature.
//!
//! - Localiser: the vehicle crop is letterboxed into the model input
//!   (aspect kept, grey padding, centred), RGB, NCHW `f32` in `0..1`. The
//!   output is `[1, N, 6]` rows `x1, y1, x2, y2, score, class` in input
//!   pixels, the layout of the detectors in the model pack; boxes are mapped
//!   back to crop pixels.
//! - Recogniser: the plate crop is resized to the model input, same tensor
//!   layout. The output is `[1, slots, alphabet length]`: arg-max per slot,
//!   pad characters dropped, the slot's value is the character confidence.

use nexus_reid::crop_and_resize;
use nexus_types::BBox;

use crate::manifest::PlateOcr;
#[cfg(feature = "ort")]
use crate::{
    manifest::{ModelFile, PlateModelFiles},
    PlateLocaliser, PlateRecogniser,
};
use crate::{AlprError, PlateBox, RawRead};
#[cfg(feature = "ort")]
use std::sync::Arc;

/// Lowest localiser score kept as a plate.
pub const MIN_PLATE_SCORE: f32 = 0.3;

/// Grey used for letterbox padding, as the detectors are trained with.
const PAD_GREY: f32 = 114.0 / 255.0;

/// Where a crop landed inside the model input: resized to `w` by `h` and
/// placed at `(pad_x, pad_y)`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Letterbox {
    pub w: u32,
    pub h: u32,
    pub pad_x: u32,
    pub pad_y: u32,
}

/// The NCHW input tensor for a `in_w` by `in_h` model holding the packed
/// RGB24 crop of `w` by `h` pixels, letterboxed, and where it landed.
pub fn letterbox_input(
    rgb: &[u8],
    w: u32,
    h: u32,
    in_w: u32,
    in_h: u32,
) -> Result<(Vec<f32>, Letterbox), AlprError> {
    let scale = (in_w as f32 / w.max(1) as f32).min(in_h as f32 / h.max(1) as f32);
    let rw = ((w as f32 * scale).round() as u32).clamp(1, in_w);
    let rh = ((h as f32 * scale).round() as u32).clamp(1, in_h);
    let lb = Letterbox {
        w: rw,
        h: rh,
        pad_x: (in_w - rw) / 2,
        pad_y: (in_h - rh) / 2,
    };
    Ok((nchw(rgb, w, h, in_w, in_h, &lb)?, lb))
}

/// The NCHW `f32` tensor of an `in_w` by `in_h` input, grey everywhere but
/// where `lb` places the crop, resized.
fn nchw(
    rgb: &[u8],
    w: u32,
    h: u32,
    in_w: u32,
    in_h: u32,
    lb: &Letterbox,
) -> Result<Vec<f32>, AlprError> {
    let whole = BBox {
        x1: 0.0,
        y1: 0.0,
        x2: w as f32,
        y2: h as f32,
    };
    let resized = crop_and_resize(rgb, w, h, &whole, lb.w, lb.h)?;
    let plane = (in_w * in_h) as usize;
    let mut out = vec![PAD_GREY; 3 * plane];
    for y in 0..lb.h as usize {
        for x in 0..lb.w as usize {
            let src = (y * lb.w as usize + x) * 3;
            let dst = (y + lb.pad_y as usize) * in_w as usize + x + lb.pad_x as usize;
            for c in 0..3 {
                out[c * plane + dst] = f32::from(resized[src + c]) / 255.0;
            }
        }
    }
    Ok(out)
}

/// Plates from a localiser output of `shape` `[1, N, 6]`, in the pixels of
/// the `crop_w` by `crop_h` crop that `lb` placed.
pub fn decode_plates(
    out: &[f32],
    shape: &[usize],
    lb: &Letterbox,
    crop_w: u32,
    crop_h: u32,
) -> Result<Vec<PlateBox>, AlprError> {
    let [1, n, 6] = *shape else {
        return Err(AlprError::Inference(format!(
            "localiser output shape {shape:?}, expected [1, N, 6]"
        )));
    };
    if out.len() != n * 6 {
        return Err(AlprError::Inference(format!(
            "localiser output holds {} values for shape {shape:?}",
            out.len()
        )));
    }
    let (sx, sy) = (crop_w as f32 / lb.w as f32, crop_h as f32 / lb.h as f32);
    let x = |v: f32| ((v - lb.pad_x as f32) * sx).clamp(0.0, crop_w as f32);
    let y = |v: f32| ((v - lb.pad_y as f32) * sy).clamp(0.0, crop_h as f32);
    Ok(out
        .as_chunks::<6>()
        .0
        .iter()
        .filter(|r| r[4] >= MIN_PLATE_SCORE)
        .map(|r| PlateBox {
            bbox: BBox {
                x1: x(r[0]),
                y1: y(r[1]),
                x2: x(r[2]),
                y2: y(r[3]),
            },
            confidence: r[4],
        })
        .filter(|p| p.bbox.width() > 0.0 && p.bbox.height() > 0.0)
        .collect())
}

/// The read in a recogniser output of `shape` `[1, slots, alphabet length]`.
pub fn decode_read(out: &[f32], shape: &[usize], ocr: &PlateOcr) -> Result<RawRead, AlprError> {
    let alphabet: Vec<char> = ocr.alphabet.chars().collect();
    let expected = [1, ocr.slots, alphabet.len()];
    if alphabet.is_empty() || shape != expected || out.len() != ocr.slots * alphabet.len() {
        return Err(AlprError::Inference(format!(
            "recogniser output shape {shape:?}, expected {expected:?}"
        )));
    }
    // Probabilities, with room for float rounding; NaN fails the range too.
    let probability = |p: &f32| (-1e-4..=1.0 + 1e-4).contains(p);
    if let Some(i) = out
        .chunks_exact(alphabet.len())
        .position(|slot| !slot.iter().all(probability))
    {
        return Err(AlprError::Inference(format!(
            "recogniser output slot {i} is not a probability"
        )));
    }
    let chars = out
        .chunks_exact(alphabet.len())
        .filter_map(|slot| {
            // First best on a tie.
            let (best, p) =
                slot.iter()
                    .enumerate()
                    .fold((0, f32::MIN), |b, (i, &p)| if p > b.1 { (i, p) } else { b });
            (alphabet[best] != ocr.pad).then_some((alphabet[best], p))
        })
        .collect();
    Ok(RawRead { chars })
}

/// A localiser and a recogniser, as the two traits.
#[cfg(feature = "ort")]
pub type PlateModels = (Arc<dyn PlateLocaliser>, Arc<dyn PlateRecogniser>);

/// The localiser and the recogniser of a model pack.
#[cfg(feature = "ort")]
pub fn load(files: &PlateModelFiles) -> Result<PlateModels, AlprError> {
    Ok((
        Arc::new(OrtLocaliser::open(&files.localiser)?),
        Arc::new(OrtRecogniser::open(&files.recogniser, files.ocr.clone())?),
    ))
}

/// One CPU session and its model input size. `run` takes `&mut`, hence
/// the mutex.
#[cfg(feature = "ort")]
struct Model {
    session: std::sync::Mutex<nexus_inference::session_tuning::OrtSession>,
    width: u32,
    height: u32,
}

#[cfg(feature = "ort")]
impl Model {
    fn open(model: &ModelFile) -> Result<Self, AlprError> {
        use nexus_inference::session_tuning::{build_session, SessionTuning};
        let built = build_session(&model.path, &[], &SessionTuning::default()).map_err(|e| {
            // The runtime's message can carry the full path; name the file only.
            let e = e.replace(&*model.path.to_string_lossy(), &model.file);
            AlprError::Inference(format!("{}: {e}", model.file))
        })?;
        Ok(Self {
            session: std::sync::Mutex::new(built.session),
            width: model.width,
            height: model.height,
        })
    }

    /// The first output and its shape, for an NCHW input of the model size.
    #[allow(unsafe_code, reason = "`ort::inputs!` expands to an unsafe block")]
    fn run(&self, input: &[f32]) -> Result<(Vec<f32>, Vec<usize>), AlprError> {
        let fail = |what: &str, e: ort::Error| AlprError::Inference(format!("{what}: {e}"));
        let dims = [1, 3, self.height as usize, self.width as usize];
        let tensor =
            ort::value::TensorRef::from_array_view((dims, input)).map_err(|e| fail("tensor", e))?;
        let mut session = self
            .session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let outputs = session
            .run(ort::inputs![tensor])
            .map_err(|e| fail("session run", e))?;
        let (shape, data) = outputs[0]
            .try_extract_tensor::<f32>()
            .map_err(|e| fail("output", e))?;
        let shape = shape
            .iter()
            .map(|&d| usize::try_from(d).unwrap_or(0))
            .collect();
        Ok((data.to_vec(), shape))
    }
}

/// The plate localiser on ONNX Runtime, CPU only.
#[cfg(feature = "ort")]
pub struct OrtLocaliser(Model);

#[cfg(feature = "ort")]
impl OrtLocaliser {
    pub fn open(model: &ModelFile) -> Result<Self, AlprError> {
        Model::open(model).map(Self)
    }
}

#[cfg(feature = "ort")]
impl PlateLocaliser for OrtLocaliser {
    fn locate(&self, rgb: &[u8], w: u32, h: u32) -> Result<Vec<PlateBox>, AlprError> {
        let (input, lb) = letterbox_input(rgb, w, h, self.0.width, self.0.height)?;
        let (out, shape) = self.0.run(&input)?;
        decode_plates(&out, &shape, &lb, w, h)
    }
}

/// The plate recogniser on ONNX Runtime, CPU only.
#[cfg(feature = "ort")]
pub struct OrtRecogniser {
    model: Model,
    ocr: PlateOcr,
}

#[cfg(feature = "ort")]
impl OrtRecogniser {
    pub fn open(model: &ModelFile, ocr: PlateOcr) -> Result<Self, AlprError> {
        Ok(Self {
            model: Model::open(model)?,
            ocr,
        })
    }
}

#[cfg(feature = "ort")]
impl PlateRecogniser for OrtRecogniser {
    fn read(&self, rgb: &[u8], w: u32, h: u32) -> Result<RawRead, AlprError> {
        let (in_w, in_h) = (self.model.width, self.model.height);
        let whole = Letterbox {
            w: in_w,
            h: in_h,
            pad_x: 0,
            pad_y: 0,
        };
        let input = nchw(rgb, w, h, in_w, in_h, &whole)?;
        let (out, shape) = self.model.run(&input)?;
        decode_read(&out, &shape, &self.ocr)
    }
}

#[cfg(test)]
#[cfg(feature = "ort")]
mod ort_tests {
    use super::*;
    use crate::manifest::{plate_models, MANIFEST_FILE};

    /// A model with float input `x` of `in_dims` (unused) and output `y` of
    /// `out_dims` holding `values`, hand-encoded protobuf as `neg_model()`
    /// in `nexus_inference::session_tuning` is, so no model file is needed.
    fn constant_model(in_dims: &[u64], out_dims: &[u64], values: &[f32]) -> Vec<u8> {
        fn varint(mut v: u64, out: &mut Vec<u8>) {
            loop {
                let byte = (v & 0x7f) as u8;
                v >>= 7;
                if v == 0 {
                    out.push(byte);
                    return;
                }
                out.push(byte | 0x80);
            }
        }
        fn int(field: u64, v: u64, out: &mut Vec<u8>) {
            varint(field << 3, out);
            varint(v, out);
        }
        fn bytes(field: u64, v: &[u8], out: &mut Vec<u8>) {
            varint((field << 3) | 2, out);
            varint(v.len() as u64, out);
            out.extend_from_slice(v);
        }
        let value_info = |name: &[u8], dims: &[u64]| {
            // TensorShapeProto { dim: [{ dim_value }] }.
            let mut shape = Vec::new();
            for &d in dims {
                let mut dim = Vec::new();
                int(1, d, &mut dim);
                bytes(1, &dim, &mut shape);
            }
            // TypeProto { tensor_type: { elem_type: FLOAT, shape } }.
            let mut tensor = Vec::new();
            int(1, 1, &mut tensor);
            bytes(2, &shape, &mut tensor);
            let mut ty = Vec::new();
            bytes(1, &tensor, &mut ty);
            let mut v = Vec::new();
            bytes(1, name, &mut v);
            bytes(2, &ty, &mut v);
            v
        };
        // TensorProto { dims, data_type: FLOAT, name: "c", raw_data }.
        let mut init = Vec::new();
        for &d in out_dims {
            int(1, d, &mut init);
        }
        int(2, 1, &mut init);
        bytes(8, b"c", &mut init);
        let raw: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        bytes(9, &raw, &mut init);
        // NodeProto { input: "c", output: "y", op_type: "Identity" }.
        let mut node = Vec::new();
        bytes(1, b"c", &mut node);
        bytes(2, b"y", &mut node);
        bytes(4, b"Identity", &mut node);
        let mut graph = Vec::new();
        bytes(1, &node, &mut graph);
        bytes(2, b"g", &mut graph);
        bytes(5, &init, &mut graph);
        bytes(11, &value_info(b"x", in_dims), &mut graph);
        bytes(12, &value_info(b"y", out_dims), &mut graph);
        let mut opset = Vec::new();
        int(2, 13, &mut opset);
        // ModelProto { ir_version: 8, graph, opset_import: [13] }.
        let mut model = Vec::new();
        int(1, 8, &mut model);
        bytes(7, &graph, &mut model);
        bytes(8, &opset, &mut model);
        model
    }

    /// A models folder holding an 8x8 localiser whose output is one fixed
    /// plate row and a 12x4 recogniser whose output is a fixed one-hot read.
    fn pack() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        let loc = constant_model(&[1, 3, 8, 8], &[1, 1, 6], &[2.0, 2.0, 6.0, 4.0, 0.9, 0.0]);
        // Alphabet "AB7_", three slots: 7, B, pad.
        let read = [
            0.0, 0.0, 1.0, 0.0, //
            0.0, 1.0, 0.0, 0.0, //
            0.0, 0.0, 0.0, 1.0,
        ];
        let ocr = constant_model(&[1, 3, 4, 12], &[1, 3, 4], &read);
        std::fs::write(dir.path().join("loc.onnx"), loc).expect("write");
        std::fs::write(dir.path().join("ocr.onnx"), ocr).expect("write");
        let manifest = serde_json::json!({"models": [
            {"task": "plate_detect", "input": {"width": 8, "height": 8},
             "artifacts": [{"backend": "onnx", "path": "loc.onnx"}]},
            {"task": "plate_ocr", "input": {"width": 12, "height": 4},
             "plate_ocr": {"alphabet": "AB7_", "slots": 3, "pad": "_"},
             "artifacts": [{"backend": "onnx", "path": "ocr.onnx"}]},
        ]});
        std::fs::write(dir.path().join(MANIFEST_FILE), manifest.to_string()).expect("write");
        dir
    }

    /// Needs the ONNX Runtime library, which CI loads only in the
    /// system-libs job (`ORT_DYLIB_PATH`); elsewhere it returns early.
    #[test]
    fn the_models_of_a_pack_find_the_plate_and_read_it() {
        if std::env::var_os("ORT_DYLIB_PATH").is_none() {
            eprintln!("skipped: ORT_DYLIB_PATH is not set");
            return;
        }
        let dir = pack();
        let files = plate_models(dir.path())
            .expect("manifest")
            .expect("plate models");
        let (localiser, recogniser) = load(&files).expect("load");

        // A 16x8 crop lands half-size with two rows of padding above.
        let plates = localiser
            .locate(&vec![0u8; 16 * 8 * 3], 16, 8)
            .expect("locate");
        assert_eq!(
            plates,
            vec![PlateBox {
                bbox: BBox {
                    x1: 4.0,
                    y1: 0.0,
                    x2: 12.0,
                    y2: 4.0
                },
                confidence: 0.9
            }]
        );

        let read = recogniser
            .read(&vec![0u8; 30 * 10 * 3], 30, 10)
            .expect("read");
        assert_eq!(read.chars, vec![('7', 1.0), ('B', 1.0)]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ocr() -> PlateOcr {
        PlateOcr {
            alphabet: "AB7_".into(),
            slots: 3,
            pad: '_',
        }
    }

    #[test]
    fn a_wide_crop_is_scaled_to_the_input_width_and_centred_vertically() {
        // 4x2 crop into an 8x8 input: scale 2, 8x4, 2 rows of padding above.
        let rgb = vec![255u8; 4 * 2 * 3];
        let (input, lb) = letterbox_input(&rgb, 4, 2, 8, 8).expect("letterbox");
        assert_eq!(
            lb,
            Letterbox {
                w: 8,
                h: 4,
                pad_x: 0,
                pad_y: 2
            }
        );
        assert_eq!(input.len(), 3 * 8 * 8);
        let at = |c: usize, y: usize, x: usize| input[c * 64 + y * 8 + x];
        for c in 0..3 {
            assert_eq!(at(c, 0, 0), PAD_GREY);
            assert_eq!(at(c, 1, 7), PAD_GREY);
            assert_eq!(at(c, 2, 0), 1.0);
            assert_eq!(at(c, 5, 7), 1.0);
            assert_eq!(at(c, 6, 3), PAD_GREY);
        }
    }

    #[test]
    fn a_plate_box_is_mapped_back_to_crop_pixels() {
        let lb = Letterbox {
            w: 8,
            h: 4,
            pad_x: 0,
            pad_y: 2,
        };
        // A 16x8 crop: input pixels are half-size, two rows of padding.
        let out = [2.0, 2.0, 6.0, 4.0, 0.9, 0.0];
        let plates = decode_plates(&out, &[1, 1, 6], &lb, 16, 8).expect("decode");
        assert_eq!(
            plates,
            vec![PlateBox {
                bbox: BBox {
                    x1: 4.0,
                    y1: 0.0,
                    x2: 12.0,
                    y2: 4.0
                },
                confidence: 0.9
            }]
        );
    }

    #[test]
    fn low_scores_are_dropped_and_boxes_are_clamped_to_the_crop() {
        let lb = Letterbox {
            w: 8,
            h: 8,
            pad_x: 0,
            pad_y: 0,
        };
        let out = [
            0.0, 0.0, 4.0, 4.0, 0.1, 0.0, // below the score floor
            -3.0, 6.0, 12.0, 9.0, 0.8, 0.0, // reaches past the edges
            6.0, 6.0, 6.0, 7.0, 0.8, 0.0, // no width
        ];
        let plates = decode_plates(&out, &[1, 3, 6], &lb, 8, 8).expect("decode");
        assert_eq!(plates.len(), 1);
        assert_eq!(
            plates[0].bbox,
            BBox {
                x1: 0.0,
                y1: 6.0,
                x2: 8.0,
                y2: 8.0
            }
        );
    }

    #[test]
    fn a_localiser_output_of_another_shape_is_an_error() {
        let lb = Letterbox {
            w: 8,
            h: 8,
            pad_x: 0,
            pad_y: 0,
        };
        let err = decode_plates(&[0.0; 5], &[1, 1, 5], &lb, 8, 8).expect_err("shape");
        assert!(err.to_string().contains("[1, 1, 5]"), "{err}");
    }

    #[test]
    fn the_read_takes_the_best_character_per_slot_and_drops_the_pad() {
        // Slots: 7 (0.8), B (0.6), pad.
        let out = [
            0.1, 0.05, 0.8, 0.05, //
            0.2, 0.6, 0.1, 0.1, //
            0.0, 0.1, 0.0, 0.9,
        ];
        let read = decode_read(&out, &[1, 3, 4], &ocr()).expect("decode");
        assert_eq!(read.chars, vec![('7', 0.8), ('B', 0.6)]);
    }

    #[test]
    fn a_recogniser_value_that_is_not_a_probability_is_an_error_naming_its_slot() {
        let nan = f32::NAN;
        for (bad, slot) in [
            ([nan, nan, nan, nan], 1),
            ([2.5, -1.0, 0.3, 0.1], 1),
            ([0.1, 0.2, -0.3, 0.1], 1),
        ] {
            let mut out = vec![0.1, 0.05, 0.8, 0.05, 0.0, 0.0, 0.0, 0.0, 0.0, 0.1, 0.0, 0.9];
            out[4..8].copy_from_slice(&bad);
            let err = decode_read(&out, &[1, 3, 4], &ocr()).expect_err("not a probability");
            assert!(matches!(err, AlprError::Inference(_)), "{err}");
            let shown = err.to_string();
            assert!(shown.contains(&format!("slot {slot}")), "{shown}");
            assert!(!shown.contains("2.5") && !shown.contains("NaN"), "{shown}");
        }
        // Float rounding just past 0 and 1 is accepted.
        let out = [
            1.000_001, 0.0, 0.0, 0.0, //
            -0.000_001, 1.0, 0.0, 0.0, //
            0.0, 0.0, 0.0, 1.0,
        ];
        let read = decode_read(&out, &[1, 3, 4], &ocr()).expect("decode");
        assert_eq!(read.chars.len(), 2);
    }

    #[test]
    fn a_recogniser_output_that_does_not_fit_the_alphabet_is_an_error() {
        let err = decode_read(&[0.0; 9], &[1, 3, 3], &ocr()).expect_err("shape");
        let shown = err.to_string();
        assert!(
            shown.contains("[1, 3, 3]") && shown.contains("[1, 3, 4]"),
            "{shown}"
        );
    }
}
