"""Tests for the CCT plate recogniser dataset building (SPEC-251). Synthetic frames and made-up
plates only: no training, no model file, no network.

Run from the repo root: python3 -m unittest tools/models/test_train_plate_cct.py
"""

import builtins
import csv
import shutil
import subprocess
import sys
import tempfile
import unittest
import weakref
from pathlib import Path
from unittest import mock

import cv2
import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import train_plate_cct as tp  # noqa: E402

COLUMNS = ["crop_id", "site", "camera", "clip", "t", "frame", "x1", "y1", "x2", "y2", "score", "plate", "part"]


def tmpdir(test):
    path = Path(tempfile.mkdtemp())
    test.addCleanup(shutil.rmtree, path)
    return path


def make_data(test, rows):
    """A private data folder in a temporary directory: one 1536x864 frame and crops.csv with `rows`,
    each (crop_id, plate, part)."""
    data = tmpdir(test)
    (data / "frames").mkdir()
    frame = np.zeros((864, 1536, 3), np.uint8)
    frame[100:160, 100:300] = 255
    cv2.imwrite(str(data / "frames" / "f-00001.jpg"), frame)
    with open(data / "crops.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, COLUMNS)
        w.writeheader()
        for crop_id, plate, part in rows:
            w.writerow(dict(crop_id=crop_id, site="site-a", camera="cam-1", clip="site-a/cam-1/a.mp4", t=1,
                            frame="f-00001.jpg", x1=100, y1=100, x2=300, y2=160, score=0.9, plate=plate, part=part))
    return data


def listed(out, name):
    with open(out / name, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


class Build(unittest.TestCase):
    def setUp(self):
        self.out = tmpdir(self)

    def test_excluded_row_never_reaches_training(self):
        data = make_data(self, [("c1", "ABC1234", "train"), ("c2", "XYZ987", "excluded"), ("c3", "", "train")])
        tp.build_dataset(data, self.out)
        texts = [r["plate_text"] for r in listed(self.out, "train.csv") + listed(self.out, "val.csv")]
        self.assertEqual(texts, ["ABC1234"])
        self.assertFalse((self.out / "crops" / "c2.png").exists())

    def test_no_folded_plate_on_both_sides(self):
        # Each plate has a twin that folds to the same string (B and 8, O and 0).
        plates = [f"B{n:03d}OXY" for n in range(40)]
        rows = [(f"a{i}", p, "train") for i, p in enumerate(plates)]
        rows += [(f"b{i}", p.replace("B", "8").replace("O", "0"), "train") for i, p in enumerate(plates)]
        data = make_data(self, rows)
        tp.build_dataset(data, self.out)
        fold = lambda t: t.replace("B", "8").replace("O", "0")
        train = {fold(r["plate_text"]) for r in listed(self.out, "train.csv")}
        val = {fold(r["plate_text"]) for r in listed(self.out, "val.csv")}
        self.assertTrue(train and val)
        self.assertEqual(len(train) + len(val), 40)
        self.assertEqual(train & val, set())

    def test_plate_outside_the_alphabet_is_dropped_and_counted(self):
        data = make_data(self, [("c1", "abc1234", "train"), ("c2", "ÄBC123", "train"), ("c3", "AB-123", "train"),
                          ("c4", "ABCDEFGHJK", "train"), ("c5", "--", "train"), ("c6", "ABCDEFGH9", "train")])
        stats = tp.build_dataset(data, self.out)
        self.assertEqual(stats["dropped"], 4)
        kept = listed(self.out, "train.csv") + listed(self.out, "val.csv")
        self.assertEqual(sorted(r["plate_text"] for r in kept), ["ABC1234", "ABCDEFGH9"])
        self.assertEqual(stats["train"] + stats["val"], 2)

    def test_crop_is_cut_from_the_frame_with_the_box(self):
        data = make_data(self, [("c1", "ABC1234", "train")])
        tp.build_dataset(data, self.out)
        row = (listed(self.out, "train.csv") + listed(self.out, "val.csv"))[0]
        crop = cv2.imread(str(self.out / row["image_path"]))
        self.assertEqual(crop.shape[:2], (60, 200))
        self.assertGreater(crop.mean(), 250)

    def test_passes_csv_is_never_opened(self):
        data = make_data(self, [("c1", "ABC1234", "train")])
        (data / "passes.csv").write_text("pass_id,plate\np1,ABC1234\n")
        opened = []
        real = builtins.open

        def spy(file, *a, **k):
            opened.append(str(file))
            return real(file, *a, **k)

        with mock.patch("builtins.open", spy), mock.patch("io.open", spy):
            tp.build_dataset(data, self.out)
        self.assertTrue(any(p.endswith("crops.csv") for p in opened))
        self.assertFalse(any(p.endswith("passes.csv") for p in opened))

    def test_one_decoded_frame_is_held_at_a_time(self):
        # Three frames with two crops each; thousands of decoded frames held at once would not fit in memory.
        data = make_data(self, [(f"c{i}", f"ABC{i}234", "train") for i in range(6)])
        rows = listed(data, "crops.csv")
        for i, r in enumerate(rows):
            r["frame"] = f"f-{i // 2}.jpg"
            shutil.copy(data / "frames" / "f-00001.jpg", data / "frames" / r["frame"])
        with open(data / "crops.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, COLUMNS)
            w.writeheader()
            w.writerows(rows)
        decoded, alive = [], []
        real_read, real_write = cv2.imread, cv2.imwrite

        def read(path):
            img = real_read(path)
            decoded.append(weakref.ref(img))
            return img

        def write(path, crop):
            alive.append(sum(ref() is not None for ref in decoded))
            return real_write(path, crop)

        with mock.patch.object(tp.cv2, "imread", read), mock.patch.object(tp.cv2, "imwrite", write):
            tp.build_dataset(data, self.out)
        self.assertEqual(len(decoded), 3)  # crops of one frame are listed together: each frame is decoded once
        self.assertEqual(max(alive), 1)


class StaleSplit(unittest.TestCase):
    def test_a_plate_in_dev_and_train_stops_training_before_any_file_is_written(self):
        data, out = make_data(self, [("c1", "ACK7777", "train")]), tmpdir(self) / "out"
        (data / "passes.csv").write_text("pass_id,plate,readable,part\np1,ACK7777,1,dev\n")
        with mock.patch.object(sys, "argv", ["x", "--data", str(data), "--out", str(out)]):
            with self.assertRaises(SystemExit) as caught:
                tp.main()
        self.assertIn("ACK7777", str(caught.exception))
        self.assertFalse(out.exists() and any(out.iterdir()))


class DeviceName(unittest.TestCase):
    def test_a_given_name_starts_no_process(self):
        with mock.patch.object(tp.subprocess, "run", side_effect=AssertionError("started a process")):
            self.assertEqual(tp.device_used("mps"), "mps")

    def test_no_name_asks_keras_and_takes_the_last_output_line(self):
        fake = mock.Mock(stdout="warning text\ncuda:0\n")
        with mock.patch.object(tp.subprocess, "run", return_value=fake) as run:
            self.assertEqual(tp.device_used(None), "cuda:0")
        self.assertEqual(run.call_args.kwargs["env"]["KERAS_BACKEND"], "torch")


class PlateConfig(unittest.TestCase):
    def test_written_plate_config_loads_for_inference(self):
        from fast_plate_ocr.inference.config import PlateConfig as InferenceConfig

        out = tmpdir(self)
        plate_path, _ = tp.write_configs(out)
        cfg = InferenceConfig.from_yaml(plate_path)
        self.assertEqual(cfg.max_plate_slots, 9)
        self.assertEqual(sorted(cfg.alphabet.replace(cfg.pad_char, "")),
                         sorted("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"))
        self.assertEqual(len(cfg.alphabet), 37)
        self.assertEqual((cfg.img_height, cfg.img_width, cfg.image_color_mode), (64, 128, "rgb"))
        self.assertFalse(cfg.keep_aspect_ratio)
        self.assertEqual(cfg.interpolation, "linear")


class ModelConfig(unittest.TestCase):
    def test_written_model_config_validates_with_the_published_depth(self):
        from fast_plate_ocr.train.model.model_schema import load_model_config_from_yaml

        _, model_path = tp.write_configs(tmpdir(self))
        cfg = load_model_config_from_yaml(model_path)
        self.assertEqual(len(cfg.tokenizer.blocks), 5)
        self.assertEqual(cfg.transformer_encoder.layers, 5)
        self.assertEqual(cfg.transformer_encoder.projection_dim, 112)


class Cli(unittest.TestCase):
    def run_script(self, *args):
        return subprocess.run([sys.executable, "-B", str(HERE / "train_plate_cct.py"), *args],
                              capture_output=True, text=True)

    def test_out_inside_the_checkout_is_refused(self):
        data = make_data(self, [("c1", "ACK7777", "train")])
        inside = HERE / "cct-out-must-not-exist"
        r = self.run_script("--data", str(data), "--out", str(inside))
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("inside the checkout", r.stderr)
        self.assertFalse(inside.exists())

    def test_help_does_not_import_the_training_stack(self):
        script = str(HERE / "train_plate_cct.py")
        code = ("import runpy, sys; sys.argv = [%r, '--help']; sys.path.insert(0, %r)\n"
                "try: runpy.run_path(sys.argv[0], run_name='__main__')\n"
                "except SystemExit as e: assert e.code == 0, e.code\n"
                "bad = [m for m in ('torch', 'keras', 'tensorflow') if m in sys.modules]\n"
                "assert not bad, bad\n") % (script, str(HERE))
        r = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr[-500:])


if __name__ == "__main__":
    unittest.main()
