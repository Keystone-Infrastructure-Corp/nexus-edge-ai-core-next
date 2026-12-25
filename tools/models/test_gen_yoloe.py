"""Tests for gen_yoloe.py main() with export and smoke faked (no ultralytics needed).

Run from the repo root: python3 -m unittest tools/models/test_gen_yoloe.py
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_yoloe as gen  # noqa: E402

PLATE_PROMPTS = Path(__file__).resolve().parent / "yoloe_plate_prompts.txt"
MANIFEST = {"version": "v2", "models": [{"id": "other", "artifacts": []}]}


def fake_export(*, base_model, prompts, w, h, opset, output):
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(b"onnx")


class MainManifestFlag(unittest.TestCase):
    def run_main(self, models_dir, extra):
        argv = ["gen_yoloe.py", "--shape", "1536x864", "--manifest-id", "plate"] + extra
        with mock.patch.object(gen, "MODELS_DIR", models_dir), \
                mock.patch.object(gen, "export_yoloe", fake_export), \
                mock.patch.object(gen, "smoke_check", lambda *a: None), \
                mock.patch.object(sys, "argv", argv):
            return gen.main()

    def test_no_manifest_leaves_manifest_bytes_and_writes_output(self):
        with tempfile.TemporaryDirectory() as d:
            models = Path(d) / "models"
            models.mkdir()
            manifest = models / "models-manifest.json"
            manifest.write_text(json.dumps(MANIFEST))
            before = manifest.read_bytes()
            out = Path(d) / "private" / "plate.onnx"
            rc = self.run_main(models, ["--output", str(out), "--no-manifest"])
            self.assertEqual(rc, 0)
            self.assertEqual(manifest.read_bytes(), before)
            self.assertEqual(out.read_bytes(), b"onnx")

    def test_default_still_writes_the_manifest_entry(self):
        with tempfile.TemporaryDirectory() as d:
            models = Path(d) / "models"
            models.mkdir()
            manifest = models / "models-manifest.json"
            manifest.write_text(json.dumps(MANIFEST))
            out = models / "plate.onnx"
            rc = self.run_main(models, ["--output", str(out)])
            self.assertEqual(rc, 0)
            entry = next(m for m in json.loads(manifest.read_text())["models"] if m["id"] == "plate")
            self.assertEqual(entry["artifacts"][0]["path"], "plate.onnx")
            self.assertEqual(entry["artifacts"][0]["sha256"], gen.sha256_file(out))


class NoManifestRefusals(unittest.TestCase):
    def refused(self, extra, out_rel):
        with tempfile.TemporaryDirectory() as d:
            models = Path(d) / "models"
            models.mkdir()
            args = [a.replace("OUT", str(Path(d) / out_rel)) for a in extra]
            with mock.patch.object(sys, "stderr"), self.assertRaises(SystemExit) as cm:
                MainManifestFlag.run_main(self, models, args + ["--no-manifest"])
            self.assertEqual(cm.exception.code, 2)
            self.assertEqual(list(Path(d).rglob("*.onnx")), [])

    def test_without_output(self):
        self.refused([], "x")

    def test_with_all_static(self):
        self.refused(["--output", "OUT", "--all-static"], "private/p.onnx")

    def test_output_inside_the_repository(self):
        for name in ("models/p.onnx", "weights.onnx"):
            target = gen.REPO_ROOT / name
            with tempfile.TemporaryDirectory() as d, mock.patch.object(sys, "stderr"), \
                    self.assertRaises(SystemExit) as cm:
                MainManifestFlag.run_main(self, Path(d), ["--output", str(target), "--no-manifest"])
            self.assertEqual(cm.exception.code, 2)
            self.assertFalse(target.exists())


class PlatePromptFile(unittest.TestCase):
    def test_reads_as_one_prompt(self):
        self.assertEqual(gen.read_prompts(PLATE_PROMPTS), ["license plate"])


if __name__ == "__main__":
    unittest.main()
