"""Tests for the SPEC-252 frame dump and scoring script. Made-up passes, tiny synthetic clips and
reads in a temporary folder: no model file, no footage, no network.

Run from the repo root: python3 -m unittest tools/models/test_plate_replay.py
"""

import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path

import cv2

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plate_replay  # noqa: E402
from test_plate_eval import PASS_COLUMNS, a_pass, write_clip  # noqa: E402

from plate_eval import SCORINGS  # noqa: E402

READS = ["pass_id", "text", "confidence", "attempts", "frames"]
LIST = ["decision_kind", "decision_text", "decision_ms", "final_text"]


class Folder(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.data = self.root / "data"
        (self.data / "clips").mkdir(parents=True)
        write_clip(self.data / "clips" / "c.avi")

    def write(self, name, header, rows):
        with open(self.data / name, "w", newline="") as f:
            w = csv.DictWriter(f, header)
            w.writeheader()
            w.writerows(rows)

    def passes(self, rows):
        self.write("passes.csv", PASS_COLUMNS, rows)

    def reads(self, rows, header=READS):
        base = dict(attempts="1", frames="2")
        self.write("../reads.csv", header, [{k: v for k, v in {**base, **r}.items() if k in header} for r in rows])
        return self.root / "reads.csv"

    def frozen(self, min_conf=0.5):
        (self.data / "frozen.json").write_text(json.dumps(
            {"threshold_px": 110, "min_confidence": min_conf, "fps": 5}))

    def score(self, part="dev", *extra):
        argv = ["score", "--data", str(self.data), "--part", part, "--reads", str(self.root / "reads.csv"),
                "--report", str(self.root / "r.json"), *extra]
        plate_replay.main(argv)
        return json.loads((self.root / "r.json").read_text())


class Frames(Folder):
    def test_writes_one_numbered_png_per_frame_in_a_folder_per_pass_of_the_part(self):
        self.passes([a_pass("p1"), a_pass("p2", part="test")])
        out = self.root / "out"
        plate_replay.main(["frames", "--data", str(self.data), "--part", "dev", "--fps", "5", "--out", str(out)])
        self.assertEqual(sorted(p.name for p in out.iterdir()), ["p1"])
        names = sorted(p.name for p in (out / "p1").iterdir())
        self.assertEqual(names, ["0.png", "1.png", "2.png"])  # 0 to 0.4 s at 5 fps
        img = cv2.imread(str(out / "p1" / "0.png"))
        self.assertEqual(img.shape[:2], (864, 1536))

    def test_a_second_run_into_a_folder_holding_a_pass_is_refused_and_writes_nothing(self):
        out = self.root / "out"
        out.mkdir()  # an empty output folder is fine
        self.passes([a_pass("p1")])
        argv = ["frames", "--data", str(self.data), "--part", "dev", "--fps", "5", "--out", str(out)]
        plate_replay.main(argv)
        before = {p: p.stat().st_mtime_ns for p in out.rglob("*")}
        # p0 comes first: a refused run must not write it either.
        self.passes([a_pass("p0"), a_pass("p1")])
        with self.assertRaises(SystemExit) as e:
            plate_replay.main(argv)
        self.assertIn("p1", str(e.exception))
        self.assertEqual({p: p.stat().st_mtime_ns for p in out.rglob("*")}, before)

    def test_a_pass_with_no_readable_frame_is_an_error(self):
        self.passes([a_pass("p1", start_s="50", end_s="51")])
        with self.assertRaises(SystemExit):
            plate_replay.main(["frames", "--data", str(self.data), "--part", "dev", "--fps", "5",
                               "--out", str(self.root / "out")])

    def test_a_path_inside_the_repository_is_refused(self):
        self.passes([a_pass("p1")])
        with self.assertRaises(SystemExit):
            plate_replay.main(["frames", "--data", str(self.data), "--part", "dev", "--fps", "5",
                               "--out", str(Path(__file__).resolve().parent / "nope")])


class Scoring(Folder):
    def setUp(self):
        super().setUp()
        self.frozen()
        self.passes([
            a_pass("d1", plate="AAA111"), a_pass("d2", plate="BBB222"), a_pass("n1", light="night", plate="CCC333"),
            a_pass("n2", light="night", plate="DDD444"), a_pass("u1", readable="0", plate=""),
            a_pass("t1", part="test", plate="EEE555"),
        ])

    def test_shares_by_light_with_confidence_threshold_and_missing_reads(self):
        self.reads([
            {"pass_id": "d1", "text": "aaa-111", "confidence": "0.9000"},  # exact after normalising
            {"pass_id": "d2", "text": "BBB999", "confidence": "0.8000"},  # confident wrong
            {"pass_id": "n1", "text": "CCC333", "confidence": "0.2000"},  # below the threshold
            {"pass_id": "u1", "text": "ZZZ", "confidence": "0.9"},  # not eligible
        ])
        r = self.score()
        self.assertEqual(r["eligible"], 4)
        self.assertEqual((r["all"]["exact"]["count"], r["all"]["wrong"]["count"]), (1, 1))
        self.assertEqual((r["day"]["exact"]["count"], r["day"]["exact"]["n"]), (1, 2))
        self.assertEqual((r["night"]["exact"]["count"], r["night"]["wrong"]["count"]), (0, 0))
        self.assertIsNone(r["points_vs_slice0"])

    def test_difference_in_points_from_the_last_slice0_line(self):
        self.write("scorings.csv", SCORINGS, [
            dict(zip(SCORINGS, ["d", "l", "r", "c", "110", "0.5", "5", "4", "0.25", "0.25", "0.75", "x"]))])
        self.reads([{"pass_id": "d1", "text": "AAA111", "confidence": "0.9"},
                    {"pass_id": "n1", "text": "CCC333", "confidence": "0.9"},
                    {"pass_id": "n2", "text": "DDD444", "confidence": "0.9"}])
        r = self.score()
        self.assertEqual(r["points_vs_slice0"], {"all": 50.0, "day": 25.0, "night": 25.0})

    def test_output_never_holds_a_plate_text(self):
        import contextlib
        import io

        self.reads([{"pass_id": "d1", "text": "AAA111", "confidence": "0.9"}])
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.score()
        self.assertNotIn("AAA", buf.getvalue() + (self.root / "r.json").read_text())

    def test_dev_scoring_appends_nothing(self):
        self.reads([])
        self.score()
        self.assertFalse((self.data / "scorings.csv").exists())

    def test_test_scoring_appends_one_line_and_a_second_needs_a_reason(self):
        self.reads([{"pass_id": "t1", "text": "EEE555", "confidence": "0.9"}])
        self.score("test")
        with open(self.data / "scorings.csv", newline="") as f:
            lines = list(csv.DictReader(f))
        self.assertEqual(len(lines), 1)
        self.assertEqual((lines[0]["localiser_sha256"], lines[0]["exact_all"], lines[0]["eligible_passes"]),
                         ("replay", "1.0", "1"))
        with self.assertRaises(SystemExit):
            self.score("test")
        self.score("test", "--reason", "reads file regenerated")
        with open(self.data / "scorings.csv", newline="") as f:
            lines = list(csv.DictReader(f))
        self.assertEqual((len(lines), lines[1]["recogniser_config_sha256"]), (2, "reads file regenerated"))

    def listed(self, *rows):
        """Reads of d1, d2, n1, n2 (eligible) with list-decision columns; `rows` are the four decisions."""
        ids = ["d1", "d2", "n1", "n2"]
        return self.reads([{"pass_id": i, "text": "", "confidence": "0", **dict(zip(LIST, r))}
                           for i, r in zip(ids, rows)], READS + LIST)

    def test_list_decision_numbers_over_eligible_passes(self):
        import contextlib
        import io

        self.listed(("read", "AAA111", "1500", ""),        # right, in time
                    ("read", "BBB999", "2000", "BBB222"),  # wrong at the decision, exactly 2 s
                    ("hold_expired", "", "9000", "CCC333"),  # late: differs from its final
                    ("track_end", "", "", ""))             # never reached the threshold
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            r = self.score()["list_decision"]
        self.assertEqual((r["wrong"]["count"], r["wrong"]["n"]), (1, 4))
        self.assertEqual(r["unreadable"]["count"], 2)
        self.assertEqual(r["differs"]["count"], 3)  # decision_text "AAA111" differs from the empty final
        self.assertEqual((r["max_ms"], r["within_2s"]["count"], r["within_2s"]["n"]), (9000, 2, 3))
        self.assertNotIn("BBB", buf.getvalue() + (self.root / "r.json").read_text())

    def test_an_old_reads_file_scores_as_before_and_says_the_list_numbers_are_missing(self):
        import contextlib
        import io

        self.reads([{"pass_id": "d1", "text": "AAA111", "confidence": "0.9"}])
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            r = self.score()
        self.assertNotIn("list_decision", r)
        self.assertEqual(r["all"]["exact"]["count"], 1)
        self.assertEqual(buf.getvalue().count("list-decision numbers are not in the reads file"), 1)

    def test_a_list_decision_test_scoring_is_recorded_as_slice_4_exit_under_its_own_once_only_rule(self):
        self.reads([{"pass_id": "t1", "text": "EEE555", "confidence": "0.9"}])
        self.score("test")  # an earlier replay scoring, without the list columns
        self.reads([{"pass_id": "t1", "text": "EEE555", "confidence": "0.9", "decision_kind": "read",
                     "decision_text": "EEE555", "decision_ms": "10", "final_text": "EEE555"}], READS + LIST)
        self.score("test")  # the first Slice 4 exit one is not the second replay one
        with self.assertRaises(SystemExit):
            self.score("test")
        with open(self.data / "scorings.csv", newline="") as f:
            marks = [r["localiser_sha256"] for r in csv.DictReader(f)]
        self.assertEqual(marks, ["replay", "slice-4-exit"])

    def test_missing_frozen_file_is_an_error(self):
        (self.data / "frozen.json").unlink()
        self.reads([])
        with self.assertRaises(SystemExit):
            self.score()


if __name__ == "__main__":
    unittest.main()
