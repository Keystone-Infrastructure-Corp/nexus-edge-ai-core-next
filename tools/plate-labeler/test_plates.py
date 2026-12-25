"""Tests for plates.py and the review.py measure server (standard library only).

Run from the repo root: python3 -m unittest tools/plate-labeler/test_plates.py
"""

import contextlib
import io
import json
import struct
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plates  # noqa: E402
import review  # noqa: E402

PASS_COLUMNS = ["pass_id", "site", "camera", "clip", "start_s", "end_s", "light", "rain", "readable", "plate"]


def pass_row(pass_id, site, plate, readable="1", light="day", part=""):
    return {"pass_id": pass_id, "site": site, "camera": "cam-1", "clip": f"{site}/c.mp4", "start_s": "0",
            "end_s": "5", "light": light, "rain": "0", "readable": readable, "plate": plate, "part": part}


def write(data, name, rows):
    fields = list(dict.fromkeys(k for r in rows for k in r))
    plates.write_rows(data / name, fields, rows)


def parts_by_id(data):
    return {r["pass_id"]: r["part"] for r in plates.read_rows(data / "passes.csv")[1]}


class TempData(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.data = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()


class Folding(unittest.TestCase):
    def test_each_confusable_set_folds_to_one_string(self):
        for group in ("OQD0", "IL1", "B8", "S5", "Z2", "G6"):
            self.assertEqual({plates.fold(f"AB{c}12") for c in group}, {plates.fold(f"AB{group[-1]}12")}, group)

    def test_normalize_keeps_upper_case_letters_and_digits(self):
        self.assertEqual(plates.normalize(" abc-12 34\n"), "ABC1234")


class AnalysisWidth(unittest.TestCase):
    def test_16_9_frame_scales_to_1536(self):
        self.assertAlmostEqual(plates.analysis_width(1000, 1262, 3840, 2160), 104.8)

    def test_4_3_frame_uses_the_height_scale(self):
        # 2880x2160 fits 864 high (scale 0.4); the width scale 1536/2880 would give 139.7
        self.assertAlmostEqual(plates.analysis_width(1262, 1000, 2880, 2160), 104.8)


class Split(TempData):
    def test_plate_seen_at_two_sites_lands_in_one_part(self):
        rows = [pass_row(f"p{i}", site, plate) for i, (site, plate) in enumerate(
            [(s, p) for p in ("ABC1234", "A8C1234", "XYZ9876", "KLM5555", "QRS2020") for s in ("site-a", "site-b")])]
        write(self.data, "passes.csv", rows)
        with contextlib.redirect_stdout(io.StringIO()):
            plates.split(self.data, "site-t", 0.5)
        parts = parts_by_id(self.data)
        by_plate = {}
        for r in rows:
            by_plate.setdefault(plates.fold(r["plate"]), set()).add(parts[r["pass_id"]])
        self.assertTrue(all(len(p) == 1 and p <= {"dev", "test"} for p in by_plate.values()), by_plate)
        self.assertEqual(json.loads((self.data / "split.json").read_text()),
                         {"test_only_site": "site-t", "dev_share": 0.5})

    def test_plate_at_test_only_site_pulls_all_its_passes_into_test(self):
        write(self.data, "passes.csv", [pass_row("p1", "site-a", "ABC1234"), pass_row("p2", "site-t", "A8C1234"),
                                        pass_row("p3", "site-b", "XYZ9876"), pass_row("p4", "site-a", "", readable="")])
        # dev share 1.0 would put every other plate in dev
        with contextlib.redirect_stdout(io.StringIO()):
            plates.split(self.data, "site-t", 1.0)
        self.assertEqual(parts_by_id(self.data), {"p1": "test", "p2": "test", "p3": "dev", "p4": ""})

    def test_crops_are_excluded_at_test_only_site_or_when_their_plate_is_evaluated(self):
        write(self.data, "passes.csv", [pass_row("p1", "site-a", "ABC1234")])
        write(self.data, "crops.csv", [{"crop_id": "c1", "site": "site-b", "plate": "ABC1Z34"},
                                       {"crop_id": "c2", "site": "site-t", "plate": "NEW1111"},
                                       {"crop_id": "c3", "site": "site-b", "plate": "NEW2222"},
                                       {"crop_id": "c4", "site": "site-b", "plate": ""}])
        with contextlib.redirect_stdout(io.StringIO()):
            plates.split(self.data, "site-t", 0.5)
        crops = {r["crop_id"]: r["part"] for r in plates.read_rows(self.data / "crops.csv")[1]}
        self.assertEqual(crops, {"c1": "excluded", "c2": "excluded", "c3": "train", "c4": "train"})


class CheckSplit(TempData):
    def test_fails_when_a_training_crop_differs_from_a_test_plate_only_by_o_against_0(self):
        write(self.data, "passes.csv", [pass_row("p1", "site-a", "ABC1O34", part="test")])
        write(self.data, "crops.csv", [{"crop_id": "c1", "site": "site-b", "plate": "ABC1034", "part": "train"}])
        problems = plates.check_split(self.data)
        self.assertEqual(len(problems), 1)
        self.assertIn(plates.fold("ABC1034"), problems[0])

    def test_fails_when_a_training_crop_comes_from_the_test_only_site(self):
        write(self.data, "passes.csv", [pass_row("p1", "site-a", "ABC1234", part="test")])
        write(self.data, "crops.csv", [{"crop_id": "c1", "site": "site-t", "plate": "XYZ9876", "part": "train"}])
        (self.data / "split.json").write_text(json.dumps({"test_only_site": "site-t", "dev_share": 0.5}))
        self.assertEqual(len(plates.check_split(self.data)), 1)

    def test_a_clean_split_passes(self):
        write(self.data, "passes.csv", [pass_row("p1", "site-a", "ABC1234", part="test"),
                                        pass_row("p2", "site-a", "XYZ9876", part="dev")])
        self.assertEqual(plates.check_split(self.data), [])


def line(lines, label):
    return next(x for x in lines if x.startswith(label))


class Stats(TempData):
    def test_a_part_one_pass_below_its_target_is_short(self):
        rows = [pass_row(f"t{i}", "site-a", f"T{i:05d}", part="test") for i in range(1999)]
        rows += [pass_row(f"d{i}", "site-b", f"D{i:05d}", part="dev") for i in range(500)]
        write(self.data, "passes.csv", rows)
        lines = plates.stats(self.data)
        self.assertTrue(line(lines, "eligible passes in test").endswith("short"))
        self.assertTrue(line(lines, "eligible passes in dev").endswith("ok"))

        write(self.data, "passes.csv", rows + [pass_row("t-last", "site-a", "TLAST1", part="test")])
        self.assertTrue(line(plates.stats(self.data), "eligible passes in test").endswith("ok"))

    def test_missing_files_count_as_empty(self):
        lines = plates.stats(self.data)
        self.assertTrue(line(lines, "eligible passes in test").endswith("short"))

    def test_blind_disagreement_counts_readable_and_plate_differences(self):
        write(self.data, "passes.csv", [pass_row("p1", "site-a", "ABC1234", part="test"),
                                        pass_row("p2", "site-a", "XYZ9876", part="test")])
        write(self.data, "second_pass.csv", [{"pass_id": "p1", "readable": "1", "plate": "abc 1234"},
                                             {"pass_id": "p2", "readable": "0", "plate": ""}])
        self.assertIn("1/2", line(plates.stats(self.data), "blind disagreement"))


class Helpers(unittest.TestCase):
    def test_wilson_interval(self):
        self.assertEqual(plates.wilson(0, 0), (0.0, 1.0))
        low, high = plates.wilson(5, 10)
        self.assertAlmostEqual(low, 0.2366, places=4)
        self.assertAlmostEqual(high, 0.7634, places=4)

    def test_blind_selection_is_a_fixed_tenth(self):
        picked = [plates.blind_selected(f"pass-{i}") for i in range(5000)]
        self.assertEqual(picked, [plates.blind_selected(f"pass-{i}") for i in range(5000)])
        self.assertAlmostEqual(sum(picked) / 5000, 0.1, delta=0.015)

    def test_outside_repo_refuses_the_checkout(self):
        with self.assertRaises(SystemExit):
            plates.outside_repo(Path(__file__).resolve().parent / "data")
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(plates.outside_repo(tmp), Path(tmp).resolve())

    def test_write_rows_fills_missing_cells_and_reads_back(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.csv"
            self.assertEqual(plates.read_rows(path), ([], []))
            plates.write_rows(path, ["a", "b"], [{"a": "1"}])
            self.assertEqual(plates.read_rows(path), (["a", "b"], [{"a": "1", "b": ""}]))
            self.assertEqual([p.name for p in Path(tmp).iterdir()], ["x.csv"])


def tiny_png(w=4, h=3):
    def chunk(kind, body):
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body))
    raw = b"".join(b"\x00" + b"\x80" * w * 3 for _ in range(h))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))


class MeasureServer(unittest.TestCase):
    def test_two_clicks_return_the_width_at_the_analysis_size(self):
        with tempfile.TemporaryDirectory() as tmp:
            frame = Path(tmp) / "frame.png"
            frame.write_bytes(tiny_png())
            server = review.make_server(*review.measure_routes(frame))
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            base = f"http://127.0.0.1:{server.server_address[1]}"
            try:
                self.assertEqual(urllib.request.urlopen(base + "/image").read(), frame.read_bytes())
                self.assertIn(b"<html", urllib.request.urlopen(base + "/").read())
                with self.assertRaises(urllib.error.HTTPError):
                    urllib.request.urlopen(base + "/plates.py")
                body = json.dumps({"x1": 1000, "x2": 1262, "frame_w": 3840, "frame_h": 2160}).encode()
                req = urllib.request.Request(base + "/measure", body, {"Content-Type": "application/json"})
                with contextlib.redirect_stdout(io.StringIO()) as out:
                    reply = json.loads(urllib.request.urlopen(req).read())
                self.assertEqual(reply, {"width": 104.8})
                self.assertIn("104.8", out.getvalue())
            finally:
                server.shutdown()
                server.server_close()
                thread.join()


if __name__ == "__main__":
    unittest.main()
