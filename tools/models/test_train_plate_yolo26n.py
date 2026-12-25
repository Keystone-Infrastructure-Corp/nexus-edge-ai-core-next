"""Tests for the dataset building in train_plate_yolo26n.py (no training, no download).

Run from the repo root: python3 -m unittest tools/models/test_train_plate_yolo26n.py
"""

import csv
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plate_models  # noqa: E402
import train_plate_yolo26n as tr  # noqa: E402

COLUMNS = ["crop_id", "site", "camera", "clip", "t", "frame", "x1", "y1", "x2", "y2", "score", "plate", "part"]
# By the SPEC-251 holdout rule: fold("ABC0026") = "A8C0026" is a validation plate, ABC0000 and ABC0001 are not.
VAL, TRAIN, TRAIN2 = "ABC0026", "ABC0000", "ABC0001"


def row(frame, plate, part="train", box=(100, 100, 200, 140)):
    x1, y1, x2, y2 = box
    return {"crop_id": f"{frame}-{plate}", "site": "site-a", "camera": "cam-1", "clip": "c.mp4", "t": "1",
            "frame": frame, "x1": x1, "y1": y1, "x2": x2, "y2": y2, "score": "0.9", "plate": plate, "part": part}


class Built(unittest.TestCase):
    def build(self, rows):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        data, out = Path(tmp.name) / "data", Path(tmp.name) / "out"
        (data / "frames").mkdir(parents=True)
        for r in rows:
            (data / "frames" / r["frame"]).write_bytes(b"not really a jpeg")
        with open(data / "crops.csv", "w", newline="") as f:
            w = csv.DictWriter(f, COLUMNS)
            w.writeheader()
            w.writerows(rows)
        self.data, self.out = data, out
        return tr.build_dataset(data, out)

    def frames(self, split):
        d = self.out / "images" / split
        return sorted(p.name for p in d.iterdir()) if d.exists() else []


class ExcludedFrame(Built):
    def test_a_frame_with_any_excluded_box_is_left_out_whole(self):
        counts = self.build([row("f1.jpg", TRAIN), row("f1.jpg", TRAIN2, part="excluded"), row("f2.jpg", TRAIN)])
        self.assertEqual(self.frames("train"), ["f2.jpg"])
        self.assertEqual(self.frames("val"), [])
        self.assertFalse((self.out / "labels" / "train" / "f1.txt").exists())
        self.assertEqual(counts["left_out"]["excluded"], 1)

    def test_a_frame_with_no_plated_training_box_is_left_out(self):
        counts = self.build([row("f1.jpg", ""), row("f2.jpg", TRAIN)])
        self.assertEqual(self.frames("train"), ["f2.jpg"])
        self.assertEqual(counts["left_out"]["no_plate"], 1)


class BoxLines(Built):
    def test_boxes_are_normalised_to_the_frame_and_clamped(self):
        self.build([row("f1.jpg", TRAIN, box=(384, 216, 768, 432)), row("f1.jpg", TRAIN2, box=(1500, -10, 1600, 20))])
        lines = (self.out / "labels" / "train" / "f1.txt").read_text().splitlines()
        self.assertEqual(lines, ["0 0.375000 0.375000 0.250000 0.250000",
                                 "0 1.000000 0.005787 0.065104 0.034722"])


class Holdout(Built):
    def test_no_folded_plate_is_on_both_sides(self):
        counts = self.build([row("f1.jpg", VAL), row("f2.jpg", "a8c-0026"),
                             row("f3.jpg", TRAIN), row("f4.jpg", "A8C 0000")])
        self.assertEqual(self.frames("val"), ["f1.jpg", "f2.jpg"])
        self.assertEqual(self.frames("train"), ["f3.jpg", "f4.jpg"])
        self.assertEqual((counts["train_frames"], counts["val_frames"], counts["boxes"], counts["plates"]), (2, 2, 4, 2))

    def test_a_frame_mixing_both_sides_is_left_out_and_counted(self):
        counts = self.build([row("f1.jpg", VAL), row("f1.jpg", TRAIN), row("f2.jpg", TRAIN)])
        self.assertEqual(self.frames("train"), ["f2.jpg"])
        self.assertEqual(self.frames("val"), [])
        self.assertEqual(counts["left_out"]["mixed"], 1)

    def test_the_description_file_names_one_class_and_both_folders(self):
        self.build([row("f1.jpg", VAL), row("f2.jpg", TRAIN)])
        desc = json.loads((self.out / "data.yaml").read_text())
        self.assertEqual(desc, {"path": str(self.out), "train": "images/train", "val": "images/val", "names": ["plate"]})


class PassesNeverRead(Built):
    def test_passes_csv_is_never_opened(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        data = Path(tmp.name)
        (data / "frames").mkdir()
        (data / "frames" / "f1.jpg").write_bytes(b"x")
        with open(data / "crops.csv", "w", newline="") as f:
            w = csv.DictWriter(f, COLUMNS)
            w.writeheader()
            w.writerow(row("f1.jpg", TRAIN))
        passes = data / "passes.csv"
        passes.write_text("pass_id,plate\np1,ABC1234\n")
        os.chmod(passes, 0)  # any open now raises PermissionError
        self.addCleanup(os.chmod, passes, 0o600)
        tr.build_dataset(data, data / "out")
        self.assertEqual(sorted(p.name for p in (data / "out" / "images" / "train").iterdir()), ["f1.jpg"])


class PathsInsideTheCheckout(unittest.TestCase):
    def test_out_inside_the_checkout_is_refused(self):
        inside = plate_models.REPO / "plate-train-out"
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(SystemExit) as caught:
            tr.main(["--data", tmp, "--out", str(inside)])
        self.assertIn("inside the checkout", str(caught.exception))
        self.assertFalse(inside.exists())

    def test_data_inside_the_checkout_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(SystemExit) as caught:
            tr.main(["--data", str(plate_models.REPO), "--out", tmp])
        self.assertIn("inside the checkout", str(caught.exception))


class StaleSplit(unittest.TestCase):
    def test_a_plate_in_dev_and_train_stops_training_before_any_file_is_written(self):
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(SystemExit) as caught:
            data, out = Path(tmp) / "data", Path(tmp) / "out"
            data.mkdir()
            (data / "passes.csv").write_text("pass_id,plate,readable,part\np1,ACK7777,1,dev\n")
            with open(data / "crops.csv", "w", newline="") as f:
                w = csv.DictWriter(f, COLUMNS)
                w.writeheader()
                w.writerow(row("f1.jpg", "ACK7777"))
            tr.main(["--data", str(data), "--out", str(out)])
        self.assertIn("ACK7777", str(caught.exception))
        self.assertFalse(out.exists() and any(out.iterdir()))


if __name__ == "__main__":
    unittest.main()
