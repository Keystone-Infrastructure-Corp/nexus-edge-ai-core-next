"""Tests for the review.py passes, blind and crops modes: synthetic clips, made-up plates, a fake proposal.

Run from the repo root: python3 -m unittest tools/plate-labeler/test_review.py
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import cv2
import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import plates  # noqa: E402
import review  # noqa: E402

PASS_COLUMNS = ["pass_id", "site", "camera", "clip", "start_s", "end_s", "light", "rain"]
CROP_COLUMNS = ["crop_id", "site", "camera", "clip", "t", "frame", "x1", "y1", "x2", "y2", "score",
                "proposal", "state", "proposal_confidence", "unreadable", "plate", "source"]
BLIND_IDS = [p for p in (f"p{i}" for i in range(200)) if plates.blind_selected(p)]
OTHER_IDS = [p for p in (f"p{i}" for i in range(200)) if not plates.blind_selected(p)]


def write_clip(path, w=320, h=180, frames=10, fps=5):
    path.parent.mkdir(parents=True, exist_ok=True)
    out = cv2.VideoWriter(str(path), cv2.VideoWriter_fourcc(*"MJPG"), fps, (w, h))
    for i in range(frames):
        out.write(np.full((h, w, 3), 20 * i, np.uint8))
    out.release()


def pass_row(pass_id, **extra):
    row = {"pass_id": pass_id, "site": "site-a", "camera": "cam-1", "clip": "site-a/cam-1/c.avi",
           "start_s": "0", "end_s": "1.8", "light": "day", "rain": "0"}
    row.update(extra)
    return row


def crop_row(crop_id, source="auto", plate="ABC1234"):
    return {"crop_id": crop_id, "site": "site-a", "camera": "cam-1", "clip": "site-a/cam-1/c.avi", "t": "1",
            "frame": f"{crop_id}.jpg", "x1": "100", "y1": "400", "x2": "200", "y2": "450", "score": "0.9",
            "proposal": plate, "state": "CA", "proposal_confidence": "0.950", "unreadable": "0",
            "plate": plate if source == "auto" else "", "source": source}


def save(path, rows):
    plates.write_rows(path, list(dict.fromkeys(k for r in rows for k in r)), rows)


def fake_proposer(plate="ABC1234", confidence=0.8):
    calls = []

    def proposer(jpeg):
        calls.append(jpeg)
        return {"plate": plate, "state": "CA", "confidence": confidence, "unreadable": False}
    proposer.calls = calls
    return proposer


class TempData(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.data = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def rows(self, name):
        return {r.get("pass_id") or r.get("crop_id"): r for r in plates.read_rows(self.data / name)[1]}


class Blind(TempData):
    def test_blind_tenth_is_the_same_on_every_run_and_is_a_tenth(self):
        save(self.data / "passes.csv", [pass_row(f"q{i}", readable="1", plate="ABC1234", part="dev")
                                        for i in range(2000)])
        first = [r["pass_id"] for r in review.blind_queue(self.data)]
        self.assertEqual(first, [r["pass_id"] for r in review.blind_queue(self.data)])
        self.assertTrue(150 <= len(first) <= 250, len(first))

    def test_queue_takes_only_answered_dev_and_test_passes_without_a_second_answer(self):
        a, b, c, d, e = BLIND_IDS[:5]
        save(self.data / "passes.csv", [
            pass_row(a, readable="1", plate="ABC1234", part="dev"),
            pass_row(b, readable="0", plate="", part="test"),
            pass_row(c, readable="", plate="", part=""),
            pass_row(d, readable="1", plate="XYZ9876", part="dev"),
            pass_row(e, readable="1", plate="XYZ9877", part="train"),
            pass_row(OTHER_IDS[0], readable="1", plate="XYZ9878", part="dev"),
        ])
        save(self.data / "second_pass.csv", [{"pass_id": d, "readable": "1", "plate": "XYZ9876"}])
        self.assertEqual([r["pass_id"] for r in review.blind_queue(self.data)], [a, b])

    def test_blind_payload_holds_no_proposal_and_no_first_answer(self):
        row = pass_row(BLIND_IDS[0], readable="1", plate="ABC1234", state="CA", t="0.6", x1="100", y1="90",
                       x2="160", y2="92", proposal="ABC1Z34", proposal_confidence="0.870", part="dev")
        payload = review.blind_payload(row)
        self.assertEqual(set(payload), {"pass_id", "t", "points", "start_s", "end_s"})
        self.assertEqual(payload["points"], [[100, 90], [160, 92]])
        self.assertEqual(payload["t"], 0.6)
        text = json.dumps(payload)
        for secret in ("ABC1234", "ABC1Z34", "CA", "0.870"):
            self.assertNotIn(secret, text)

    def test_unreadable_pass_with_no_marked_frame_starts_at_the_pass_start(self):
        payload = review.blind_payload(pass_row(BLIND_IDS[0], start_s="2.5", readable="0", plate="", t="",
                                                x1="", y1="", x2="", y2="", part="test"))
        self.assertEqual((payload["t"], payload["points"], payload["start_s"]), (2.5, None, 2.5))

    def test_blind_answer_goes_to_second_pass_and_a_repeat_is_refused(self):
        p = BLIND_IDS[0]
        save(self.data / "passes.csv", [pass_row(p, readable="1", plate="ABC1234", part="dev")])
        review.submit_blind(self.data, {"pass_id": p, "readable": "1", "plate": "abc-1234"})
        self.assertEqual(plates.read_rows(self.data / "second_pass.csv"),
                         (["pass_id", "readable", "plate"], [{"pass_id": p, "readable": "1", "plate": "ABC1234"}]))
        with self.assertRaises(ValueError):
            review.submit_blind(self.data, {"pass_id": p, "readable": "0", "plate": ""})
        with self.assertRaises(ValueError):
            review.submit_blind(self.data, {"pass_id": BLIND_IDS[1], "readable": "1", "plate": ""})


class Passes(TempData):
    def setUp(self):
        super().setUp()
        write_clip(self.data / "clips/site-a/cam-1/c.avi")
        save(self.data / "passes.csv", [pass_row("p1"), pass_row("p2", readable="1", plate="XYZ9876")])
        self.clicks = {"pass_id": "p1", "t": 0.6, "x1": 100, "y1": 90, "x2": 160, "y2": 92}

    def test_queue_is_every_pass_with_no_answer(self):
        self.assertEqual([r["pass_id"] for r in review.passes_queue(self.data)], ["p1"])

    def test_a_pass_gets_a_plate_only_through_the_submit_handler(self):
        before = (self.data / "passes.csv").read_bytes()
        proposals = {}
        reply = review.propose_pass(self.data, self.clicks, fake_proposer(), proposals)
        self.assertEqual((reply["plate"], reply["state"]), ("ABC1234", "CA"))
        self.assertEqual(reply["width"], 288.0)  # 60 px in a 320x180 frame is 288 px at 1536x864
        self.assertEqual((self.data / "passes.csv").read_bytes(), before)
        review.submit_pass(self.data, dict(self.clicks, readable="1", plate="abc 1234", state="ca"), proposals)
        row = self.rows("passes.csv")["p1"]
        self.assertEqual({k: row[k] for k in ("readable", "plate", "state", "t", "x1", "y1", "x2", "y2")},
                         {"readable": "1", "plate": "ABC1234", "state": "CA", "t": "0.6", "x1": "100",
                          "y1": "90", "x2": "160", "y2": "92"})
        self.assertEqual(self.rows("passes.csv")["p2"]["plate"], "XYZ9876")
        self.assertEqual(plates.read_rows(self.data / "passes.csv")[0][:8], PASS_COLUMNS)

    def test_proposal_is_cut_around_the_clicks_from_the_full_resolution_frame(self):
        proposer = fake_proposer()
        review.propose_pass(self.data, self.clicks, proposer, {})
        crop = cv2.imdecode(np.frombuffer(proposer.calls[0], np.uint8), cv2.IMREAD_COLOR)
        h, w = crop.shape[:2]
        self.assertTrue(60 < w < 320 and 30 < h < w, (w, h))

    def test_submit_stores_the_server_proposal_not_the_browser_one(self):
        proposals = {}
        review.propose_pass(self.data, self.clicks, fake_proposer("ABC1234", 0.8), proposals)
        review.submit_pass(self.data, dict(self.clicks, readable="1", plate="ABC1235", state="",
                                           proposal="ZZZ9999", proposal_confidence="1.000"), proposals)
        row = self.rows("passes.csv")["p1"]
        self.assertEqual((row["plate"], row["proposal"], row["proposal_confidence"]), ("ABC1235", "ABC1234", "0.800"))

    def test_proposal_for_other_clicks_is_not_stored(self):
        proposals = {}
        review.propose_pass(self.data, self.clicks, fake_proposer(), proposals)
        review.submit_pass(self.data, dict(self.clicks, x2=170, readable="1", plate="ABC1234", state=""), proposals)
        self.assertEqual(self.rows("passes.csv")["p1"]["proposal"], "")

    def test_an_answer_lands_only_on_the_entry_made_for_its_own_clicks(self):
        proposals = {}
        inner_clicks = dict(self.clicks, x2=170)

        def proposer(jpeg):
            # The second request arrives while the first is still waiting for its answer.
            review.propose_pass(self.data, inner_clicks, fake_proposer("INN1234", 0.5), proposals)
            return {"plate": "OUT1234", "state": "CA", "confidence": 0.9, "unreadable": False}
        review.propose_pass(self.data, self.clicks, proposer, proposals)
        self.assertEqual(proposals["p1"]["key"], review._clicks(inner_clicks))
        self.assertEqual((proposals["p1"]["proposal"], proposals["p1"]["proposal_confidence"]), ("INN1234", "0.500"))

    def test_failed_proposal_reports_an_error(self):
        def broken(jpeg):
            raise RuntimeError("service down")
        reply = review.propose_pass(self.data, self.clicks, broken, {})
        self.assertIn("service down", reply["error"])

    def test_submit_without_a_plate_or_without_clicks_is_refused(self):
        before = (self.data / "passes.csv").read_bytes()
        with self.assertRaises(ValueError):
            review.submit_pass(self.data, dict(self.clicks, readable="1", plate=" - ", state=""), {})
        no_clicks = {"pass_id": "p1", "t": 0.6, "readable": "1", "plate": "ABC1234", "state": ""}
        with self.assertRaises((KeyError, ValueError)):
            review.submit_pass(self.data, no_clicks, {})
        self.assertEqual((self.data / "passes.csv").read_bytes(), before)

    def test_unreadable_pass_needs_no_clicks_and_keeps_no_plate(self):
        review.submit_pass(self.data, {"pass_id": "p1", "readable": "0", "plate": "ABC1234", "state": ""}, {})
        row = self.rows("passes.csv")["p1"]
        self.assertEqual((row["readable"], row["plate"]), ("0", ""))

    def test_serving_a_frame_writes_no_file(self):
        before = sorted(p for p in self.data.rglob("*"))
        get, _ = review.routes("passes", self.data, proposer=fake_proposer())
        content_type, jpeg = get["/frame"]({"id": ["p1"], "t": ["0.6"]})
        self.assertEqual(content_type, "image/jpeg")
        self.assertEqual(cv2.imdecode(np.frombuffer(jpeg, np.uint8), cv2.IMREAD_COLOR).shape, (180, 320, 3))
        self.assertEqual(sorted(p for p in self.data.rglob("*")), before)


class Crops(TempData):
    def setUp(self):
        super().setUp()
        save(self.data / "crops.csv", [crop_row(f"c{i:02d}") for i in range(20)] +
             [crop_row("h1", source=""), crop_row("h2", source="person")])

    def test_queue_without_sample_is_every_auto_row(self):
        self.assertEqual(len(review.crops_queue(self.data, None)), 20)

    def test_sample_draws_only_auto_rows_and_is_the_same_on_every_run(self):
        first = [r["crop_id"] for r in review.crops_queue(self.data, 5)]
        self.assertEqual(len(first), 5)
        self.assertTrue(all(c.startswith("c") for c in first))
        self.assertEqual(first, [r["crop_id"] for r in review.crops_queue(self.data, 5)])
        self.assertEqual(len(review.crops_queue(self.data, 100)), 20)

    def test_sample_skips_answered_rows_and_keeps_its_draw(self):
        first = [r["crop_id"] for r in review.crops_queue(self.data, 5)]
        review.submit_crop(self.data, {"crop_id": first[0], "action": "accept"}, 5)
        review.submit_crop(self.data, {"crop_id": first[1], "action": "correct", "plate": "abc1235"}, 5)
        self.assertEqual([r["crop_id"] for r in review.crops_queue(self.data, 5)], first[2:])
        self.assertEqual(plates.read_rows(self.data / "auto_sample.csv")[1],
                         [{"crop_id": first[0], "correct": "1"}, {"crop_id": first[1], "correct": "0"}])
        rows = self.rows("crops.csv")
        self.assertEqual(rows[first[0]]["source"], "auto")
        self.assertEqual((rows[first[1]]["plate"], rows[first[1]]["source"]), ("ABC1235", "person"))

    def test_corrected_crop_becomes_source_person(self):
        review.submit_crop(self.data, {"crop_id": "c00", "action": "correct", "plate": "XYZ 9876"}, None)
        review.submit_crop(self.data, {"crop_id": "c01", "action": "accept"}, None)
        review.submit_crop(self.data, {"crop_id": "c02", "action": "unreadable"}, None)
        rows = self.rows("crops.csv")
        self.assertEqual((rows["c00"]["plate"], rows["c00"]["source"]), ("XYZ9876", "person"))
        self.assertEqual((rows["c01"]["plate"], rows["c01"]["source"]), ("ABC1234", "person"))
        self.assertEqual((rows["c02"]["plate"], rows["c02"]["unreadable"], rows["c02"]["source"]), ("", "1", "person"))
        self.assertNotIn("c00", [r["crop_id"] for r in review.crops_queue(self.data, None)])
        self.assertFalse((self.data / "auto_sample.csv").exists())

    def test_correction_without_a_plate_is_refused(self):
        with self.assertRaises(ValueError):
            review.submit_crop(self.data, {"crop_id": "c00", "action": "correct", "plate": ""}, None)

    def test_box_maps_back_to_full_resolution_at_the_analysis_width_scale(self):
        # A 4:3 frame is pillarboxed: scale 864/1440 = 0.6, picture 1152 wide starting at x=192.
        box = review.to_full((192 + 60, 120, 192 + 120, 150), 1920, 1440)
        self.assertEqual([round(v, 6) for v in box], [100, 200, 200, 250])
        self.assertAlmostEqual(plates.analysis_width(box[0], box[2], 1920, 1440), 60)

    def test_item_has_the_box_in_full_resolution_pixels(self):
        write_clip(self.data / "clips/site-a/cam-1/c.avi", w=640, h=360)
        get, _ = review.routes("crops", self.data, sample=None)
        item = json.loads(get["/item"]({})[1])
        self.assertEqual((item["mode"], item["left"]), ("crops", 20))
        self.assertEqual(item["item"]["crop_id"], "c00")
        self.assertEqual(item["item"]["box"], [round(100 / 2.4), round(400 / 2.4), round(200 / 2.4), round(450 / 2.4)])
        self.assertEqual(item["item"]["plate"], "ABC1234")


STUB_RUN = """
import json, sys
from pathlib import Path
stubs, here, data, pass_id = sys.argv[1:5]
sys.path[:0] = [stubs, here]
import review

class Server:
    server_address = ("127.0.0.1", 1)
    def serve_forever(self):
        raise KeyboardInterrupt
    def server_close(self):
        pass

made = []
review.make_server = lambda get, post: made.append((get, post)) or Server()
for argv in (["blind", "--data", data], ["crops", "--data", data, "--sample", "3"]):
    sys.argv = ["review.py"] + argv
    review.main()
get, post = made[0]
assert json.loads(get["/item"]({})[1])["item"]["pass_id"] == pass_id
post["/submit"]({"pass_id": pass_id, "readable": "1", "plate": "ABC1234"})
get, post = made[1]
assert json.loads(get["/item"]({})[1])["item"]["crop_id"].startswith("c")
assert "anthropic" not in sys.modules and "propose" not in sys.modules
print("ran")
"""


class NoVisionModel(TempData):
    def test_blind_and_crops_run_where_the_proposal_code_cannot_be_imported(self):
        stubs = self.data / "stubs"
        stubs.mkdir()
        for name in ("anthropic", "propose"):
            (stubs / f"{name}.py").write_text("raise ImportError('the vision model must not be loaded')\n")
        data = self.data / "data"
        write_clip(data / "clips/site-a/cam-1/c.avi")
        save(data / "passes.csv", [pass_row(BLIND_IDS[0], readable="1", plate="ABC1234", part="dev", t="0.6",
                                            x1="100", y1="90", x2="160", y2="92")])
        save(data / "crops.csv", [crop_row(f"c{i}") for i in range(5)])
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        out = subprocess.run([sys.executable, "-B", "-c", STUB_RUN, str(stubs), str(HERE), str(data), BLIND_IDS[0]],
                             capture_output=True, text=True, env=env, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr[-2000:])
        self.assertIn("ran", out.stdout)
        self.assertEqual(plates.read_rows(data / "second_pass.csv")[1][0]["plate"], "ABC1234")


class Server(TempData):
    def setUp(self):
        super().setUp()
        save(self.data / "crops.csv", [crop_row("c00")])
        write_clip(self.data / "clips/site-a/cam-1/c.avi")
        self.server = review.make_server(*review.routes("crops", self.data, sample=None))
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()
        self.port = self.server.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        super().tearDown()

    def status(self, path, data=None, headers=None):
        req = urllib.request.Request(self.base + path, data, headers or {})
        try:
            return urllib.request.urlopen(req).status
        except urllib.error.HTTPError as e:
            return e.code

    def test_other_host_header_is_refused(self):
        self.assertEqual(self.status("/item"), 200)
        self.assertEqual(self.status("/item", headers={"Host": f"localhost:{self.port}"}), 200)
        self.assertEqual(self.status("/item", headers={"Host": f"evil.example:{self.port}"}), 403)
        self.assertEqual(self.status("/item", headers={"Host": "127.0.0.1"}), 403)

    def test_post_that_is_not_json_is_refused(self):
        body = json.dumps({"crop_id": "c00", "action": "accept"}).encode()
        self.assertEqual(self.status("/submit", body, {"Content-Type": "text/plain"}), 415)
        self.assertEqual(self.rows("crops.csv")["c00"]["source"], "auto")
        self.assertEqual(self.status("/submit", body, {"Content-Type": "application/json"}), 200)
        self.assertEqual(self.rows("crops.csv")["c00"]["source"], "person")

    def test_refused_submit_returns_its_reason(self):
        body = json.dumps({"crop_id": "c00", "action": "correct", "plate": ""}).encode()
        req = urllib.request.Request(self.base + "/submit", body, {"Content-Type": "application/json"})
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(req)
        self.assertEqual(caught.exception.code, 400)
        self.assertIn("plate", json.loads(caught.exception.read())["error"])


if __name__ == "__main__":
    unittest.main()
