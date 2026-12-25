"""Tests for the SPEC-251 scoring harness. Fake `locate` and `read` functions, made-up plates and
tiny synthetic clips written into a temporary folder: no model file, no footage, no network.

Run from the repo root: python3 -m unittest tools/models/test_plate_eval.py
"""

import contextlib
import csv
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import cv2
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plate_eval  # noqa: E402

PASS_COLUMNS = ["pass_id", "site", "camera", "clip", "start_s", "end_s", "light", "rain", "readable",
                "plate", "state", "t", "x1", "y1", "x2", "y2", "part"]
WIDE = (100, 300, 260, 340, 0.9)  # 160 px wide in the analysis frame


def write_clip(path, w=768, h=432, fps=5, seconds=2):
    """A tiny grey MJPG clip; its frame size sets the analysis scale (768x432 is half of 1536x864)."""
    out = cv2.VideoWriter(str(path), cv2.VideoWriter_fourcc(*"MJPG"), fps, (w, h))
    for i in range(fps * seconds):
        out.write(np.full((h, w, 3), 40 + i, np.uint8))
    out.release()


def a_pass(pass_id, **kw):
    row = dict(pass_id=pass_id, site="site-a", camera="cam-1", clip="c.avi", start_s="0", end_s="0.4",
               light="day", rain="0", readable="1", plate="ABC1234", state="CA", t="0.2",
               x1="100", y1="200", x2="160", y2="210", part="dev")
    row.update(kw)
    return row


def fake_read(*outputs):
    """A recogniser that gives the outputs in turn, then repeats the last one."""
    calls = []

    def read(crop):
        calls.append(crop.shape)
        return outputs[min(len(calls) - 1, len(outputs) - 1)]

    read.calls = calls
    return read


def sure(text):
    return text, [0.95] * len(text)


class DataFolder:
    def __init__(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.data = self.root / "data"
        (self.data / "clips").mkdir(parents=True)
        write_clip(self.data / "clips" / "c.avi")

    def passes(self, rows):
        with open(self.data / "passes.csv", "w", newline="") as f:
            w = csv.DictWriter(f, PASS_COLUMNS)
            w.writeheader()
            w.writerows(rows)

    def cleanup(self):
        self._tmp.cleanup()


def run(d, rows, locate, read, threshold=100, min_conf=0.5, fps=5):
    return plate_eval.score(d.data, rows, locate, read, threshold, min_conf, fps)


class ConsensusVote(unittest.TestCase):
    def test_minority_length_is_dropped_and_one_wrong_character_is_outvoted(self):
        reads = [sure("ABC1234"), sure("ABC1234"), sure("ABC1294"), sure("ABC123")]
        text, share = plate_eval.consensus(reads)
        self.assertEqual(text, "ABC1234")
        # Six positions agree at 0.95; the seventh is 0.95 * 2 / 3.
        self.assertAlmostEqual(share, (6 * 0.95 + 0.95 * 2 / 3) / 7)

    def test_length_tie_goes_to_the_reads_with_more_summed_confidence(self):
        reads = [("ABC123", [0.4] * 6), ("XYZ9876", [0.9] * 7)]
        self.assertEqual(plate_eval.consensus(reads)[0], "XYZ9876")
        reads = [("ABC123", [0.9] * 6), ("XYZ9876", [0.4] * 7)]
        self.assertEqual(plate_eval.consensus(reads)[0], "ABC123")

    def test_single_read_share_is_its_mean_confidence(self):
        text, share = plate_eval.consensus([("ABC1234", [0.9, 0.9, 0.9, 0.5, 0.5, 0.5, 0.5])])
        self.assertEqual(text, "ABC1234")
        self.assertAlmostEqual(share, (3 * 0.9 + 4 * 0.5) / 7)

    def test_no_reads_gives_no_text(self):
        self.assertEqual(plate_eval.consensus([]), (None, 0.0))


class WilsonInterval(unittest.TestCase):
    def test_five_of_ten(self):
        r = plate_eval.rate(5, 10)
        self.assertEqual((r["count"], r["n"], r["rate"]), (5, 10, 0.5))
        self.assertAlmostEqual(r["low"], 0.2366, places=4)
        self.assertAlmostEqual(r["high"], 0.7634, places=4)


class PassOutcomes(unittest.TestCase):
    def setUp(self):
        self.d = DataFolder()
        self.addCleanup(self.d.cleanup)

    def test_consensus_over_the_frames_of_a_pass_gives_an_exact_read(self):
        read = fake_read(sure("ABC1234"), sure("ABC1294"), sure("ABC1234"), sure("AB1234"), sure("ABC1234"))
        rep = run(self.d, [a_pass("p1")], lambda img: [WIDE], read)
        self.assertEqual(len(read.calls), 3)  # frames at 0, 0.2 and 0.4 s
        exact = rep["groups"]["all"]["all"]["exact"]
        self.assertEqual((exact["count"], exact["n"]), (1, 1))
        self.assertEqual(rep["mean_reads"], 3)

    def test_a_low_share_gives_no_read(self):
        read = fake_read(("ABC1234", [0.3] * 7))
        rep = run(self.d, [a_pass("p1")], lambda img: [WIDE], read, min_conf=0.5)
        g = rep["groups"]["all"]["all"]
        self.assertEqual([g[k]["count"] for k in ("exact", "wrong", "capture")], [0, 0, 0])

    def test_a_confident_different_read_is_wrong_and_captured(self):
        rep = run(self.d, [a_pass("p1", plate="abc-1234")], lambda img: [WIDE], fake_read(sure("ABC1235")))
        g = rep["groups"]["all"]["all"]
        self.assertEqual([g[k]["count"] for k in ("exact", "wrong", "capture")], [0, 1, 1])

    def test_label_and_read_are_normalised_before_comparing(self):
        rep = run(self.d, [a_pass("p1", plate="abc 1234")], lambda img: [WIDE], fake_read(sure("ABC1234")))
        self.assertEqual(rep["groups"]["all"]["all"]["exact"]["count"], 1)

    def test_a_pass_with_no_box_fails_in_every_rate(self):
        read = fake_read(sure("ABC1234"))
        rep = run(self.d, [a_pass("p1"), a_pass("p2")], lambda img: [], read)
        self.assertEqual(read.calls, [])
        for name in ("exact", "wrong", "capture"):
            r = rep["groups"]["all"]["all"][name]
            self.assertEqual((r["count"], r["n"]), (0, 2), name)

    def test_boxes_below_the_threshold_are_not_read_and_the_best_wide_box_is(self):
        narrow = (0, 0, 99, 20, 0.99)
        small = (100, 300, 200, 330, 0.5)  # 100 px wide, lower score
        read = fake_read(sure("ABC1234"))
        rep = run(self.d, [a_pass("p1")], lambda img: [narrow, small, WIDE], read)
        self.assertEqual(set(read.calls), {(40, 160, 3)})
        self.assertEqual(rep["multi_box_frames"]["count"], 3)
        self.assertEqual(rep["multi_box_frames"]["n"], 3)
        rep = run(self.d, [a_pass("p1")], lambda img: [narrow, WIDE], fake_read(sure("ABC1234")))
        self.assertEqual(rep["multi_box_frames"]["count"], 0)

    def test_unreadable_passes_are_left_out_and_counted_in_their_share(self):
        rows = [a_pass("p1"), a_pass("p2", readable="0", plate=""), a_pass("p3", readable="", plate=""),
                a_pass("p4", readable="1", plate="")]
        rep = run(self.d, rows, lambda img: [WIDE], fake_read(sure("ABC1234")))
        self.assertEqual(rep["groups"]["all"]["all"]["exact"]["n"], 1)
        u = rep["unreadable"]
        self.assertEqual((u["count"], u["n"]), (1, 3))
        self.assertEqual(rep["unanswered"], 1)

    def test_width_bins_use_the_marked_width_at_the_analysis_size(self):
        # The clip is 768 wide, so marked widths double: 55 -> 110 and 80 -> 160.
        rows = [a_pass("p1", x1="100", x2="155"), a_pass("p2", x1="100", x2="180")]
        rep = run(self.d, rows, lambda img: [WIDE], fake_read(sure("ABC1234")))
        bins = rep["groups"]["width"]
        self.assertEqual(list(bins), ["<100", "100-127", "128-159", "160-199", ">=200"])
        self.assertEqual([bins[b]["exact"]["n"] for b in bins], [0, 1, 0, 1, 0])

    def test_groups_by_light_site_state_and_rain_only_when_present(self):
        rows = [a_pass("p1", light="night", site="site-b", state="NV"), a_pass("p2")]
        rep = run(self.d, rows, lambda img: [WIDE], fake_read(sure("ABC1234")))
        self.assertEqual(sorted(rep["groups"]["light"]), ["day", "night"])
        self.assertEqual(sorted(rep["groups"]["site"]), ["site-a", "site-b"])
        self.assertEqual(sorted(rep["groups"]["state"]), ["CA", "NV"])
        self.assertNotIn("rain", rep["groups"])
        rows[0]["rain"] = "1"
        rep = run(self.d, rows, lambda img: [WIDE], fake_read(sure("ABC1234")))
        self.assertEqual(sorted(rep["groups"]["rain"]), ["0", "1"])

    def test_marked_plate_found_share(self):
        # Marked midpoint (130, 205) at full size is (260, 410) in the analysis frame.
        def locate(img):
            return [(240, 400, 280, 420, 0.4)]

        rows = [a_pass("p1"), a_pass("p2", x1="600", x2="700")]
        rep = run(self.d, rows, locate, fake_read(sure("ABC1234")))
        m = rep["marked_found"]
        self.assertEqual((m["count"], m["n"]), (1, 2))

    def test_every_rate_has_an_interval(self):
        rows = [a_pass("p1"), a_pass("p2", readable="0", plate="")]
        rep = run(self.d, rows, lambda img: [WIDE], fake_read(sure("ABC1234")))
        found = []

        def walk(node):
            if isinstance(node, dict):
                if "count" in node:
                    found.append(node)
                    self.assertTrue({"n", "rate", "low", "high"} <= node.keys(), node)
                for v in node.values():
                    walk(v)

        walk(rep)
        self.assertGreater(len(found), 20)


class CommandLine(unittest.TestCase):
    def setUp(self):
        self.d = DataFolder()
        self.addCleanup(self.d.cleanup)
        self.d.passes([a_pass("p1"), a_pass("p2", part="test"), a_pass("p3", part="test", light="night")])
        self.models = []
        for name in ("loc.onnx", "rec.onnx", "rec.yaml"):
            p = self.d.root / name
            p.write_bytes(name.encode())
            self.models.append(str(p))
        self.report = self.d.root / "report.json"

    def main(self, *args):
        argv = ["--data", str(self.d.data), "--localiser", self.models[0], "--recogniser", self.models[1],
                "--recogniser-config", self.models[2], "--report", str(self.report), *args]
        fakes = (lambda img: [WIDE], fake_read(sure("ABC1234")))
        with mock.patch.object(plate_eval, "load", return_value=fakes) as load, \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            plate_eval.main(argv)
        return load

    def refused(self, *args):
        with self.assertRaises(SystemExit) as cm:
            self.main(*args)
        self.assertNotIn(cm.exception.code, (0, None))

    def dev(self, *extra, threshold="110"):
        return ("--part", "dev", "--threshold-px", threshold, "--min-confidence", "0.6", "--fps", "5", *extra)

    def scorings(self):
        with open(self.d.data / "scorings.csv", newline="") as f:
            return list(csv.DictReader(f))

    def test_development_run_writes_the_report_and_freezes(self):
        self.main(*self.dev("--freeze"))
        rep = json.loads(self.report.read_text())
        self.assertEqual(rep["groups"]["all"]["all"]["exact"]["n"], 1)
        self.assertEqual(rep["settings"]["threshold_px"], 110)
        self.assertNotIn("counts_toward_exit", rep)
        frozen = json.loads((self.d.data / "frozen.json").read_text())
        self.assertEqual((frozen["threshold_px"], frozen["min_confidence"], frozen["fps"]), (110, 0.6, 5))
        self.assertEqual(frozen["localiser_sha256"], rep["sha256"]["localiser"])

    def test_yardstick_is_stamped_and_cannot_be_frozen(self):
        self.main(*self.dev("--yardstick"))
        self.assertIs(json.loads(self.report.read_text())["counts_toward_exit"], False)
        self.refused(*self.dev("--yardstick", "--freeze"))
        self.assertFalse((self.d.data / "frozen.json").exists())

    def test_development_threshold_outside_100_to_128_is_refused(self):
        for bad in ("99", "129"):
            self.refused(*self.dev(threshold=bad))
        self.refused("--part", "dev", "--threshold-px", "110", "--min-confidence", "1.5", "--fps", "5")
        self.assertFalse(self.report.exists())

    def test_test_run_needs_the_frozen_file_and_only_it(self):
        self.main(*self.dev("--freeze"))
        frozen = str(self.d.data / "frozen.json")
        self.refused("--part", "test")
        self.refused("--part", "test", "--frozen", frozen, "--threshold-px", "110")
        self.refused("--part", "test", "--frozen", frozen, "--yardstick")
        self.refused("--part", "dev", "--frozen", frozen, "--threshold-px", "110", "--min-confidence", "0.6",
                     "--fps", "5")
        self.assertFalse((self.d.data / "scorings.csv").exists())

    def test_test_run_refuses_a_changed_model_file_before_scoring(self):
        self.main(*self.dev("--freeze"))
        self.report.unlink()
        Path(self.models[1]).write_bytes(b"retrained")
        with self.assertRaises(SystemExit) as cm:
            self.main("--part", "test", "--frozen", str(self.d.data / "frozen.json"))
        self.assertNotIn(cm.exception.code, (0, None))
        self.assertFalse(self.report.exists())
        self.assertFalse((self.d.data / "scorings.csv").exists())

    def test_every_test_run_appends_one_scorings_line_with_the_frozen_settings(self):
        self.main(*self.dev("--freeze"))
        frozen = str(self.d.data / "frozen.json")
        self.main("--part", "test", "--frozen", frozen)
        self.main("--part", "test", "--frozen", frozen)
        lines = self.scorings()
        self.assertEqual(len(lines), 2)
        line = lines[0]
        self.assertEqual((line["threshold_px"], line["min_confidence"], line["fps"]), ("110", "0.6", "5.0"))
        self.assertEqual(line["eligible_passes"], "2")
        self.assertEqual((line["exact_all"], line["exact_day"], line["exact_night"]), ("1.0", "1.0", "1.0"))
        self.assertEqual(line["report"], str(self.report.resolve()))
        rep = json.loads(self.report.read_text())
        self.assertEqual(rep["settings"]["part"], "test")
        self.assertEqual(rep["settings"]["threshold_px"], 110)

    def test_report_and_data_inside_the_checkout_are_refused(self):
        inside = str(Path(plate_eval.__file__).resolve().parent / "report.json")
        argv_report = self.report
        self.report = Path(inside)
        self.refused(*self.dev())
        self.report = argv_report
        self.assertFalse(Path(inside).exists())


if __name__ == "__main__":
    unittest.main()
