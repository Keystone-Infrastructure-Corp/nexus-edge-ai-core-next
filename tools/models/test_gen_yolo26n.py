"""Tests for the pure helpers in gen_yolo26n.py (no ultralytics needed).

Run from the repo root: python3 -m unittest tools/models/test_gen_yolo26n.py
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_yolo26n as gen  # noqa: E402


class NamesFollowTheSize(unittest.TestCase):
    def test_nano_names_are_unchanged(self):
        self.assertEqual(gen.static_artifact_path("n", 512, 288), "yolo26n_512x288.onnx")
        self.assertEqual(gen.static_output_for("n", 1024, 576).name, "yolo26n_1024x576.onnx")

    def test_small_names_every_ladder_rung(self):
        self.assertEqual(
            [gen.static_artifact_path("s", w, h) for w, h in gen.STATIC_SHAPES],
            ["yolo26s_512x288.onnx", "yolo26s_1024x576.onnx", "yolo26s_1536x864.onnx"],
        )


class ManifestShaPatchesTheSizesEntry(unittest.TestCase):
    def test_patches_only_the_matching_model_and_path(self):
        manifest = {
            "models": [
                {"id": "yolo26n", "artifacts": [{"path": "yolo26n_512x288.onnx", "sha256": "a"}]},
                {"id": "yolo26s", "artifacts": [{"path": "yolo26s_512x288.onnx", "sha256": "b"}]},
            ]
        }
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "models-manifest.json"
            path.write_text(json.dumps(manifest))
            old, gen.MODELS_DIR = gen.MODELS_DIR, Path(d)
            try:
                gen.update_manifest_sha("yolo26s", "yolo26s_512x288.onnx", "c")
            finally:
                gen.MODELS_DIR = old
            got = json.loads(path.read_text())
        self.assertEqual(got["models"][0]["artifacts"][0]["sha256"], "a")
        self.assertEqual(got["models"][1]["artifacts"][0]["sha256"], "c")


if __name__ == "__main__":
    unittest.main()
