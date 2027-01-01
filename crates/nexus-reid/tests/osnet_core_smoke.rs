//! Engine-core smoke for the second re-ID model: open a REAL OSNet-AIN
//! x1.0 ONNX (128 wide, 256 high, 512-dim) through the same extractor the
//! engine uses. The path comes from `NEXUS_TEST_OSNET_AIN_MODEL`, or the
//! model pack in `NEXUS_TEST_PACK`; each test skips when neither is set.
//!
//! ```bash
//! ORT_DYLIB_PATH=/opt/homebrew/lib/libonnxruntime.dylib \
//! NEXUS_TEST_OSNET_AIN_MODEL=/path/to/osnet_ain_x1_0_256x128.onnx \
//!   cargo test --locked -p nexus-reid --features ep-cpu \
//!   --test osnet_core_smoke -- --nocapture
//! ```
#![cfg(feature = "ort")]
#![allow(clippy::expect_used, clippy::print_stderr)]

use std::path::PathBuf;
use std::sync::Arc;

use nexus_inference::session_tuning::SessionTuning;
use nexus_reid::ort_dinov2::DinoV2Extractor;
use nexus_reid::{Embedding, Extractor, ExtractorError};
use nexus_types::{BBox, Frame, PixelFormat};

fn osnet_onnx() -> Option<PathBuf> {
    let path = std::env::var_os("NEXUS_TEST_OSNET_AIN_MODEL")
        .map(PathBuf::from)
        .or_else(|| {
            let pack = std::env::var_os("NEXUS_TEST_PACK")?;
            Some(PathBuf::from(pack).join("osnet_ain_x1_0_256x128.onnx"))
        });
    if path.is_none() {
        eprintln!("[osnet-core] no model path set, skipping");
    }
    path
}

fn open(
    model: &std::path::Path,
    input_w: u32,
    input_h: u32,
    dim: usize,
) -> Result<DinoV2Extractor, ExtractorError> {
    DinoV2Extractor::open(
        model,
        "osnet-ain-x1.0-v1",
        input_w,
        input_h,
        dim,
        &["cpu".into()],
        SessionTuning::default(),
    )
}

fn synth_rgb(w: u32, h: u32) -> Vec<u8> {
    (0..h)
        .flat_map(|y| (0..w).map(move |x| ((x + y) % 255) as u8))
        .flat_map(|v| [v, 255 - v, (v / 2) + 64])
        .collect()
}

fn assert_unit_512(emb: &Embedding) {
    assert_eq!(emb.model_id, "osnet-ain-x1.0-v1");
    assert_eq!(emb.dim, 512);
    assert_eq!(emb.vec.len(), 512);
    let norm: f32 = emb.vec.iter().map(|v| v * v).sum::<f32>().sqrt();
    assert!((norm - 1.0).abs() < 1e-3, "L2 norm = {norm}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn osnet_emits_512_dim_unit_vectors_on_every_path() {
    let Some(model) = osnet_onnx() else { return };
    let ex = open(&model, 128, 256, 512).expect("osnet extractor must open");
    assert_eq!(ex.dim(), 512);
    assert_eq!(ex.expected_crop_dims(), (128, 256));

    let frame = Arc::new(Frame {
        camera_id: 1,
        frame_id: 1,
        captured_at: chrono::Utc::now(),
        captured_mono: std::time::Instant::now(),
        width: 640,
        height: 384,
        format: PixelFormat::Rgb24,
        data: Arc::new(synth_rgb(640, 384)),
        trace_id: "osnet-core-smoke".into(),
    });
    let bbox = BBox {
        x1: 40.0,
        y1: 40.0,
        x2: 160.0,
        y2: 300.0,
    };
    assert_unit_512(&ex.extract(&frame, &bbox).await.expect("extract"));
    let batch = ex
        .extract_batch(&[(frame.clone(), bbox), (frame, bbox)])
        .await;
    assert_eq!(batch.len(), 2);
    for emb in batch {
        assert_unit_512(&emb.expect("extract_batch"));
    }

    let crop = Arc::new(synth_rgb(128, 256));
    assert_unit_512(&ex.extract_crop(&crop, 128, 256).await.expect("crop"));
    let batch = ex
        .extract_crop_batch(&[(crop.clone(), 128, 256), (crop, 128, 256)])
        .await;
    assert_eq!(batch.len(), 2);
    for emb in batch {
        assert_unit_512(&emb.expect("extract_crop_batch"));
    }
}

#[test]
fn osnet_opened_with_the_wrong_dimension_is_refused() {
    let Some(model) = osnet_onnx() else { return };
    let result = open(&model, 128, 256, 384);
    assert!(matches!(result, Err(ExtractorError::ModelLoad(_))));
}

#[test]
fn osnet_opened_with_the_wrong_input_shape_is_refused() {
    let Some(model) = osnet_onnx() else { return };
    // Width and height swapped, then the DINOv2-S size.
    for (w, h) in [(256, 128), (224, 224)] {
        let result = open(&model, w, h, 512);
        assert!(
            matches!(result, Err(ExtractorError::ModelLoad(_))),
            "{w}x{h} must be refused"
        );
    }
}
