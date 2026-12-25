"""Tests for the plate model runners and the crop harvest (SPEC-251). Synthetic tensors and
frames only: no model file, no network.

Run from the repo root: python3 -m unittest tools/models/test_plate_models.py
"""

import csv
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import cv2
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plate_harvest  # noqa: E402
import plate_models as pm  # noqa: E402


def raw_head(boxes, n=50):
    """A raw `[1, 4+1, N]` head: each box is (cx, cy, w, h, score); the other anchors score 0."""
    out = np.zeros((1, 5, n), np.float32)
    for i, b in enumerate(boxes):
        out[0, :, i] = b
    return out


def rows(boxes, cols):
    """A `[1, 300, cols]` row output: each box is (x1, y1, x2, y2, score, class); zero padded."""
    out = np.zeros((1, 300, cols), np.float32)
    for i, b in enumerate(boxes):
        out[0, i, :6] = b
    return out


class DecodeRecoversTheBox(unittest.TestCase):
    def test_raw_head_centre_size_becomes_corners(self):
        got = pm.decode([raw_head([(200, 100, 80, 20, 0.9)])])
        self.assertEqual(len(got), 1)
        np.testing.assert_allclose(got[0], (160, 90, 240, 110, 0.9), rtol=1e-6)

    def test_raw_head_overlapping_boxes_collapse_to_the_best(self):
        got = pm.decode([raw_head([(200, 100, 80, 20, 0.8), (202, 101, 80, 20, 0.9)])])
        self.assertEqual(len(got), 1)
        np.testing.assert_allclose(got[0], (162, 91, 242, 111, 0.9), rtol=1e-6)

    def test_raw_head_keeps_separate_boxes_best_first(self):
        got = pm.decode([raw_head([(200, 100, 80, 20, 0.6), (600, 300, 80, 20, 0.9)])])
        self.assertEqual([round(b[4], 2) for b in got], [0.9, 0.6])

    def test_transposed_raw_head_is_read_like_the_engine_does(self):
        got = pm.decode([raw_head([(200, 100, 80, 20, 0.9)]).transpose(0, 2, 1)])
        self.assertEqual(len(got), 1)
        np.testing.assert_allclose(got[0], (160, 90, 240, 110, 0.9), rtol=1e-6)

    def test_two_output_rows_are_read_as_corners(self):
        protos = np.zeros((1, 32, 216, 384), np.float32)
        got = pm.decode([rows([(160, 90, 240, 110, 0.9, 0)], 38), protos])
        self.assertEqual(len(got), 1)
        np.testing.assert_allclose(got[0], (160, 90, 240, 110, 0.9), rtol=1e-6)

    def test_end_to_end_rows_are_read_as_corners(self):
        got = pm.decode([rows([(160, 90, 240, 110, 0.9, 0)], 6)])
        self.assertEqual(len(got), 1)
        np.testing.assert_allclose(got[0], (160, 90, 240, 110, 0.9), rtol=1e-6)


class FakeSession:
    """Stands in for an onnxruntime session with a static 1536x864 input."""

    def __init__(self, out):
        self.out, self.fed = out, None

    def get_inputs(self):
        return [SimpleNamespace(name="images", shape=[1, 3, 864, 1536])]

    def run(self, names, feed):
        self.fed = feed["images"]
        return [self.out]


class LocateFeedsRgbNchw(unittest.TestCase):
    def test_bgr_frame_becomes_rgb_unit_range_nchw(self):
        frame = np.zeros((864, 1536, 3), np.uint8)
        frame[..., 0] = 255  # blue in OpenCV order
        session = FakeSession(rows([(160, 90, 240, 110, 0.9, 0)], 6))
        got = pm.locate(session, frame)
        self.assertEqual(session.fed.shape, (1, 3, 864, 1536))
        self.assertEqual(session.fed.dtype, np.float32)
        self.assertEqual(float(session.fed[0, 2].min()), 1.0)
        self.assertEqual(float(session.fed[0, 0].max()), 0.0)
        np.testing.assert_allclose(got[0], (160, 90, 240, 110, 0.9), rtol=1e-6)


class AnalysisFrameGeometry(unittest.TestCase):
    def test_four_by_three_is_padded_left_and_right(self):
        frame = np.full((1080, 1440, 3), 255, np.uint8)
        img, scale, ox, oy = pm.analysis_frame(frame)
        self.assertEqual(img.shape, (864, 1536, 3))
        self.assertAlmostEqual(scale, 0.8)
        self.assertEqual((ox, oy), (192, 0))
        self.assertEqual(int(img[:, :192].max()), 0)
        self.assertEqual(int(img[:, 1344:].max()), 0)
        self.assertEqual(int(img[:, 192:1344].min()), 255)

    def test_box_maps_back_to_full_resolution_pixels(self):
        np.testing.assert_allclose(pm.to_full((272, 100, 352, 140), 0.8, 192, 0), (100, 125, 200, 175))


class OutsideRepo(unittest.TestCase):
    def test_refuses_a_path_under_the_checkout(self):
        with self.assertRaises(SystemExit):
            pm.outside_repo(Path(__file__).resolve().parent / "out")

    def test_accepts_a_path_outside(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(pm.outside_repo(d), Path(d).resolve())


class ReadTrimsPadConfidences(unittest.TestCase):
    def test_one_confidence_per_character(self):
        seen = {}

        def run_one(img, return_confidence):
            seen["shape"] = img.shape
            probs = np.array([0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.99, 0.98, 0.97], np.float32)
            return SimpleNamespace(plate="ABC1234", char_probs=probs)

        rec = SimpleNamespace(config=SimpleNamespace(image_color_mode="grayscale"), run_one=run_one)
        text, conf = pm.read(rec, np.zeros((40, 120, 3), np.uint8))
        self.assertEqual(text, "ABC1234")
        np.testing.assert_allclose(conf, [0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3], rtol=1e-6)
        self.assertEqual(seen["shape"], (40, 120))


class HarvestOneClip(unittest.TestCase):
    def test_writes_wide_crops_once_and_keeps_existing_columns(self):
        with tempfile.TemporaryDirectory() as d:
            data = Path(d)
            clip = data / "clips" / "site-a" / "cam-1" / "c.avi"
            clip.parent.mkdir(parents=True)
            # 4:3 clip, 5 fps, 2 seconds: two sampled frames.
            w = cv2.VideoWriter(str(clip), cv2.VideoWriter_fourcc(*"MJPG"), 5, (1440, 1080))
            self.assertTrue(w.isOpened(), "no MJPG writer")
            for _ in range(10):
                w.write(np.full((1080, 1440, 3), 128, np.uint8))
            w.release()
            (data / "crops.csv").write_text("crop_id,note\nold-1,keep\n")

            def locate(img):
                self.assertEqual(img.shape, (864, 1536, 3))
                return [(272, 100, 352, 140, 0.9), (400, 100, 460, 140, 0.8)]  # 80 px and 60 px wide

            self.assertEqual(plate_harvest.harvest_clip(data, clip, locate), 2)
            self.assertEqual(plate_harvest.harvest_clip(data, clip, locate), 0)
            with open(data / "crops.csv", newline="") as f:
                got = list(csv.DictReader(f))
            self.assertEqual(got[0], {**{k: "" for k in got[0]}, "crop_id": "old-1", "note": "keep"})
            new = got[1:]
            self.assertEqual(len(new), 2)
            self.assertEqual([r["t"] for r in new], ["0.0", "1.0"])
            r = new[0]
            self.assertEqual((r["site"], r["camera"], r["clip"]), ("site-a", "cam-1", "site-a/cam-1/c.avi"))
            self.assertEqual((r["x1"], r["y1"], r["x2"], r["y2"], r["score"]), ("272", "100", "352", "140", "0.9"))
            self.assertEqual(cv2.imread(str(data / "frames" / r["frame"])).shape, (864, 1536, 3))
            self.assertEqual(cv2.imread(str(data / "crops" / f"{r['crop_id']}.jpg")).shape, (50, 100, 3))


def write_clip(path, fps, frames, size=(1440, 1080)):
    path.parent.mkdir(parents=True, exist_ok=True)
    w = cv2.VideoWriter(str(path), cv2.VideoWriter_fourcc(*"MJPG"), fps, size)
    assert w.isOpened(), "no MJPG writer"
    for _ in range(frames):
        w.write(np.full((size[1], size[0], 3), 128, np.uint8))
    w.release()


def csv_rows(data):
    with open(data / "crops.csv", newline="") as f:
        return list(csv.DictReader(f))


class HarvestFixes(unittest.TestCase):
    def test_t_is_the_clip_second_of_the_sampled_frame(self):
        with tempfile.TemporaryDirectory() as d:
            data = Path(d)
            clip = data / "clips" / "site-a" / "cam-1" / "c.avi"
            write_clip(clip, 12.5, 25)  # every 12th frame: 0, 12, 24
            plate_harvest.harvest_clip(data, clip, lambda img: [(272, 100, 352, 140, 0.9)])
            self.assertEqual([r["t"] for r in csv_rows(data)], ["0.0", "0.96", "1.92"])

    def test_frame_image_is_written_once_for_many_boxes(self):
        with tempfile.TemporaryDirectory() as d:
            data = Path(d)
            clip = data / "clips" / "site-a" / "cam-1" / "c.avi"
            write_clip(clip, 5, 1)
            boxes = [(272, 100, 352, 140, 0.9), (400, 100, 500, 140, 0.8), (600, 100, 700, 140, 0.7)]
            with mock.patch.object(cv2, "imwrite", wraps=cv2.imwrite) as iw:
                self.assertEqual(plate_harvest.harvest_clip(data, clip, lambda img: boxes), 3)
            frames = [c for c in iw.call_args_list if "frames" in str(c.args[0])]
            self.assertEqual(len(frames), 1)

    def test_box_is_clamped_to_the_picture_before_the_width_check(self):
        with tempfile.TemporaryDirectory() as d:
            data = Path(d)
            clip = data / "clips" / "site-a" / "cam-1" / "c.avi"
            write_clip(clip, 5, 1)  # 4:3: picture spans x 192..1344 of the analysis frame
            boxes = [(150, 100, 260, 140, 0.9), (150, 100, 300, 140, 0.8)]  # 68 px and 108 px inside
            self.assertEqual(plate_harvest.harvest_clip(data, clip, lambda img: boxes), 1)
            r = csv_rows(data)[0]
            self.assertEqual((r["x1"], r["x2"]), ("192", "300"))

    def test_clip_outside_site_camera_folders_exits_with_a_message(self):
        with tempfile.TemporaryDirectory() as d:
            data = Path(d)
            for rel in ("c.avi", "site-a/c.avi"):
                clip = data / "clips" / rel
                write_clip(clip, 5, 1)
                with self.assertRaises(SystemExit) as cm:
                    plate_harvest.harvest_clip(data, clip, lambda img: [])
                self.assertIn("clips/<site>/<camera>/", str(cm.exception))


if __name__ == "__main__":
    unittest.main()
