//! Finds the two plate models in the model pack's `models-manifest.json`.
//!
//! The localiser is the first entry with `task == "plate_detect"` and an
//! `onnx` artifact, the recogniser the first with `task == "plate_ocr"`. The
//! recogniser entry also carries a `plate_ocr` block: the alphabet, the slot
//! count and the pad character. Nothing here logs; errors name files relative
//! to the models folder, never the folder itself.

use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::AlprError;

/// The manifest's file name inside the models folder.
pub const MANIFEST_FILE: &str = "models-manifest.json";

/// One plate model file and the input size its entry declares.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelFile {
    /// The artifact path as the manifest gives it, relative to the models
    /// folder. Safe to name in a log or an error.
    pub file: String,
    /// The models folder joined with [`Self::file`]. Do not log it.
    pub path: PathBuf,
    pub width: u32,
    pub height: u32,
}

/// How the recogniser's output reads: `[1, slots, alphabet length]`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PlateOcr {
    pub alphabet: String,
    pub slots: usize,
    /// The character that fills unused slots; dropped from a read.
    pub pad: char,
}

/// The two plate models of a model pack.
#[derive(Debug, Clone, PartialEq)]
pub struct PlateModelFiles {
    pub localiser: ModelFile,
    pub recogniser: ModelFile,
    pub ocr: PlateOcr,
}

#[derive(Deserialize)]
struct Input {
    width: u32,
    height: u32,
}

/// The plate models listed in `<models_dir>/models-manifest.json`.
///
/// `None` when the manifest is absent or lists no localiser or no
/// recogniser with an `onnx` artifact. An error when a listed file is
/// missing, or an entry lacks its `input` block (or the recogniser its
/// `plate_ocr` block).
pub fn plate_models(models_dir: &Path) -> Result<Option<PlateModelFiles>, AlprError> {
    let bytes = match std::fs::read(models_dir.join(MANIFEST_FILE)) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(AlprError::Manifest(format!("{MANIFEST_FILE}: {e}"))),
    };
    let manifest: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|e| AlprError::Manifest(format!("{MANIFEST_FILE}: {e}")))?;
    let entries = manifest["models"].as_array().map_or(&[][..], Vec::as_slice);
    let find = |task: &str| {
        entries.iter().filter(|e| e["task"] == task).find_map(|e| {
            let artifacts = e["artifacts"].as_array()?;
            let onnx = artifacts.iter().find(|a| a["backend"] == "onnx")?;
            Some((e, onnx["path"].as_str()?))
        })
    };
    let (Some(loc), Some(ocr)) = (find("plate_detect"), find("plate_ocr")) else {
        return Ok(None);
    };
    Ok(Some(PlateModelFiles {
        localiser: model_file(models_dir, loc)?,
        recogniser: model_file(models_dir, ocr)?,
        ocr: serde_json::from_value(ocr.0["plate_ocr"].clone())
            .map_err(|e| AlprError::Manifest(format!("{}: plate_ocr block: {e}", ocr.1)))?,
    }))
}

fn model_file(
    models_dir: &Path,
    (entry, file): (&serde_json::Value, &str),
) -> Result<ModelFile, AlprError> {
    let path = models_dir.join(file);
    if !path.is_file() {
        return Err(AlprError::Manifest(format!("{file} is listed but missing")));
    }
    let input: Input = serde_json::from_value(entry["input"].clone())
        .map_err(|e| AlprError::Manifest(format!("{file}: input block: {e}")))?;
    if input.width == 0 || input.height == 0 {
        return Err(AlprError::Manifest(format!("{file}: input size is zero")));
    }
    Ok(ModelFile {
        file: file.to_owned(),
        path,
        width: input.width,
        height: input.height,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn entry(task: &str, file: &str) -> serde_json::Value {
        json!({
            "id": task,
            "task": task,
            "input": {"width": 96, "height": 32, "channels": 3, "format": "RGB"},
            "artifacts": [
                {"backend": "hef", "path": "other.hef"},
                {"backend": "onnx", "path": file},
            ],
        })
    }

    fn ocr_entry(file: &str) -> serde_json::Value {
        let mut e = entry("plate_ocr", file);
        e["plate_ocr"] = json!({"alphabet": "AB7_", "slots": 3, "pad": "_"});
        e
    }

    /// A models folder with `models` as its manifest's entries and `files`
    /// present.
    fn pack(models: Vec<serde_json::Value>, files: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = json!({"version": 1, "models": models});
        std::fs::write(dir.path().join(MANIFEST_FILE), manifest.to_string()).expect("manifest");
        for f in files {
            std::fs::write(dir.path().join(f), b"onnx").expect("model file");
        }
        dir
    }

    #[test]
    fn both_entries_give_both_files_and_the_alphabet() {
        let dir = pack(
            vec![
                entry("detect", "yolo.onnx"),
                entry("plate_detect", "loc.onnx"),
                ocr_entry("ocr.onnx"),
                entry("plate_detect", "second.onnx"),
            ],
            &["loc.onnx", "ocr.onnx"],
        );
        let files = plate_models(dir.path()).expect("ok").expect("some");
        assert_eq!(files.localiser.file, "loc.onnx");
        assert_eq!(files.localiser.path, dir.path().join("loc.onnx"));
        assert_eq!((files.localiser.width, files.localiser.height), (96, 32));
        assert_eq!(files.recogniser.file, "ocr.onnx");
        assert_eq!(files.recogniser.path, dir.path().join("ocr.onnx"));
        assert_eq!(
            files.ocr,
            PlateOcr {
                alphabet: "AB7_".into(),
                slots: 3,
                pad: '_'
            }
        );
    }

    #[test]
    fn a_missing_entry_gives_none() {
        let dir = pack(vec![entry("plate_detect", "loc.onnx")], &["loc.onnx"]);
        assert_eq!(plate_models(dir.path()).expect("ok"), None);
        let dir = pack(vec![ocr_entry("ocr.onnx")], &["ocr.onnx"]);
        assert_eq!(plate_models(dir.path()).expect("ok"), None);
    }

    #[test]
    fn an_entry_without_an_onnx_artifact_is_not_a_plate_model() {
        let mut loc = entry("plate_detect", "loc.onnx");
        loc["artifacts"] = json!([{"backend": "hef", "path": "loc.hef"}]);
        let dir = pack(vec![loc, ocr_entry("ocr.onnx")], &["ocr.onnx"]);
        assert_eq!(plate_models(dir.path()).expect("ok"), None);
    }

    #[test]
    fn a_listed_file_that_is_missing_is_an_error_naming_the_file_only() {
        let dir = pack(
            vec![entry("plate_detect", "loc.onnx"), ocr_entry("ocr.onnx")],
            &["loc.onnx"],
        );
        let err = plate_models(dir.path())
            .expect_err("missing file")
            .to_string();
        assert!(err.contains("ocr.onnx"), "{err}");
        let folder = dir.path().to_string_lossy();
        assert!(!err.contains(&*folder), "{err}");
    }

    #[test]
    fn a_recogniser_without_its_plate_ocr_block_is_an_error() {
        let dir = pack(
            vec![
                entry("plate_detect", "loc.onnx"),
                entry("plate_ocr", "ocr.onnx"),
            ],
            &["loc.onnx", "ocr.onnx"],
        );
        let err = plate_models(dir.path()).expect_err("no plate_ocr block");
        assert!(err.to_string().contains("plate_ocr"), "{err}");
    }

    #[test]
    fn a_zero_input_size_is_an_error_naming_the_file() {
        for (width, height) in [(0, 32), (96, 0)] {
            let mut loc = entry("plate_detect", "loc.onnx");
            loc["input"]["width"] = json!(width);
            loc["input"]["height"] = json!(height);
            let dir = pack(vec![loc, ocr_entry("ocr.onnx")], &["loc.onnx", "ocr.onnx"]);
            let err = plate_models(dir.path()).expect_err("zero input size");
            assert!(matches!(err, AlprError::Manifest(_)), "{err}");
            assert!(err.to_string().contains("loc.onnx"), "{err}");
        }
    }

    #[test]
    fn no_manifest_gives_none() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert_eq!(plate_models(dir.path()).expect("ok"), None);
    }

    #[test]
    fn the_committed_manifest_lists_no_plate_models() {
        let models = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../models");
        assert!(models.join(MANIFEST_FILE).is_file());
        assert_eq!(plate_models(&models).expect("ok"), None);
    }
}
