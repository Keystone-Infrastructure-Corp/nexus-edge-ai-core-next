"""Tests for propose.py with a fake client: no network, no model id.

Run from the repo root: python3 -m unittest tools/plate-labeler/test_propose.py
"""

import base64
import builtins
import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plates  # noqa: E402
import propose  # noqa: E402

CROP_COLUMNS = ["crop_id", "site", "camera", "clip", "t", "frame", "x1", "y1", "x2", "y2", "score"]
JPEG = b"\xff\xd8\xff\xe0synthetic"


class FakeClient:
    """Answers each messages.create call with the next item of `answers`; an exception item is raised."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls = []
        self.messages = self

    def create(self, **kwargs):
        self.calls.append(kwargs)
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, SimpleNamespace):  # a raw reply, for the shapes a model can return
            return answer
        text = json.dumps(answer)
        return SimpleNamespace(content=[SimpleNamespace(type="text", text=text)], stop_reason="end_turn")


def answer(plate="ABC1234", state="", confidence=0.95, unreadable=False):
    return {"plate": plate, "state": state, "confidence": confidence, "unreadable": unreadable}


def crop_row(crop_id, **extra):
    row = {"crop_id": crop_id, "site": "site-a", "camera": "cam-1", "clip": "site-a/c.mp4", "t": "1.0",
           "frame": f"f-{crop_id}", "x1": "10", "y1": "10", "x2": "60", "y2": "30", "score": "0.8"}
    row.update(extra)
    return row


class DataFolder:
    """A private data folder in a temporary directory, with a crops.csv and one jpg per listed crop."""

    def __init__(self, rows, files=None, columns=CROP_COLUMNS):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name)
        (self.path / "crops").mkdir()
        for crop_id in files if files is not None else [r["crop_id"] for r in rows]:
            (self.path / "crops" / f"{crop_id}.jpg").write_bytes(JPEG)
        plates.write_rows(self.path / "crops.csv", columns, rows)

    def rows(self):
        return {r["crop_id"]: r for r in plates.read_rows(self.path / "crops.csv")[1]}

    def fill(self, client):
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(out):
            propose.fill(self.path, "test-model", client)
        return out.getvalue()


class ProposeTest(unittest.TestCase):
    def folder(self, *args, **kwargs):
        data = DataFolder(*args, **kwargs)
        self.addCleanup(data.tmp.cleanup)
        return data

    def test_answer_is_parsed_and_normalised(self):
        client = FakeClient(answer(plate=" abc-12 34", state="ca", confidence=0.93))
        self.assertEqual(propose.propose(JPEG, "test-model", client),
                         {"plate": "ABC1234", "state": "CA", "confidence": 0.93, "unreadable": False})
        call, = client.calls
        self.assertEqual(call["model"], "test-model")
        self.assertEqual(call["output_config"]["format"]["type"], "json_schema")
        images = [block for m in call["messages"] for block in m["content"] if block["type"] == "image"]
        self.assertEqual([i["source"] for i in images],
                         [{"type": "base64", "media_type": "image/jpeg", "data": base64.b64encode(JPEG).decode()}])

    def test_empty_plate_after_normalising_is_unreadable(self):
        client = FakeClient(answer(plate=" - ", confidence=0.99))
        result = propose.propose(JPEG, "test-model", client)
        self.assertTrue(result["unreadable"])
        self.assertEqual(result["plate"], "")

    def test_unreadable_answer_is_never_accepted(self):
        data = self.folder([crop_row("c1")])
        data.fill(FakeClient(answer(plate="ABC1234", confidence=0.99, unreadable=True)))
        row = data.rows()["c1"]
        self.assertEqual((row["unreadable"], row["plate"], row["source"], row["proposal"]), ("1", "", "", ""))

    def test_confidence_below_threshold_is_a_proposal_not_a_label(self):
        data = self.folder([crop_row("low"), crop_row("edge")])
        data.fill(FakeClient(answer(plate="ABC1234", state="CA", confidence=0.89),
                             answer(plate="XYZ987", confidence=0.9)))
        low, edge = data.rows()["low"], data.rows()["edge"]
        self.assertEqual((low["proposal"], low["state"], low["unreadable"], low["plate"], low["source"]),
                         ("ABC1234", "CA", "0", "", ""))
        self.assertAlmostEqual(float(low["proposal_confidence"]), 0.89)
        self.assertEqual((edge["proposal"], edge["plate"], edge["source"]), ("XYZ987", "XYZ987", "auto"))

    def test_rows_already_answered_are_not_touched(self):
        rows = [crop_row("person", plate="PER5ON1", source="person"),
                crop_row("proposed", proposal="OLD1234", proposal_confidence="0.5", unreadable="0"),
                crop_row("unreadable", unreadable="1"),
                crop_row("new")]
        columns = CROP_COLUMNS + ["proposal", "state", "proposal_confidence", "unreadable", "plate", "source"]
        data = self.folder(rows, columns=columns)
        client = FakeClient(answer(plate="NEW1234", confidence=0.95))
        data.fill(client)
        self.assertEqual(len(client.calls), 1)
        got = data.rows()
        self.assertEqual((got["person"]["plate"], got["person"]["source"], got["person"]["proposal"]),
                         ("PER5ON1", "person", ""))
        self.assertEqual((got["proposed"]["proposal"], got["proposed"]["plate"]), ("OLD1234", ""))
        self.assertEqual((got["unreadable"]["unreadable"], got["unreadable"]["proposal"]), ("1", ""))
        self.assertEqual((got["new"]["plate"], got["new"]["source"]), ("NEW1234", "auto"))

    def test_missing_crop_file_is_reported_and_skipped(self):
        data = self.folder([crop_row("gone"), crop_row("here")], files=["here"])
        out = data.fill(FakeClient(answer()))
        self.assertIn("gone", out)
        self.assertEqual(data.rows()["gone"]["unreadable"], "")
        self.assertEqual(data.rows()["here"]["source"], "auto")

    def test_error_saves_answers_so_far_and_rerun_continues(self):
        data = self.folder([crop_row("c1"), crop_row("c2"), crop_row("c3")])
        failing = FakeClient(answer(plate="AAA1111"), RuntimeError("service down"))
        with self.assertRaisesRegex(RuntimeError, "service down"):
            data.fill(failing)
        got = data.rows()
        self.assertEqual((got["c1"]["plate"], got["c2"]["unreadable"]), ("AAA1111", ""))

        again = FakeClient(answer(plate="BBB2222"))
        data.fill(again)
        self.assertEqual(len(again.calls), 2)
        got = data.rows()
        self.assertEqual([got[c]["plate"] for c in ("c1", "c2", "c3")], ["AAA1111", "BBB2222", "BBB2222"])

    def test_unparseable_reply_is_stored_unreadable_and_run_continues(self):
        def reply(content, stop="end_turn"):
            return SimpleNamespace(content=content, stop_reason=stop)

        def text(t):
            return [SimpleNamespace(type="text", text=t)]

        bad = {
            "no text block": reply([SimpleNamespace(type="thinking", thinking="hm")]),
            "not json": reply(text("I cannot read this")),
            "refused": reply(text(json.dumps(answer())), stop="refusal"),
            "cut off": reply(text('{"plate": "ABC1'), stop="max_tokens"),
            "missing field": reply(text(json.dumps({"plate": "ABC1234", "state": "", "confidence": 0.99}))),
            "wrong type": reply(text(json.dumps(answer(confidence="high")))),
        }
        for name, bad_reply in bad.items():
            with self.subTest(name):
                data = self.folder([crop_row("bad"), crop_row("next")])
                out = data.fill(FakeClient(bad_reply, answer(plate="NEW1234")))
                got = data.rows()
                self.assertEqual((got["bad"]["unreadable"], got["bad"]["plate"], got["bad"]["source"],
                                  got["bad"]["proposal"], got["bad"]["proposal_confidence"]),
                                 ("1", "", "", "", "0.000"))
                self.assertEqual(got["next"]["plate"], "NEW1234")
                self.assertIn("bad", out)

    def test_saves_every_fifty_answers_and_at_the_end(self):
        data = self.folder([crop_row(f"c{i}") for i in range(120)])
        with mock.patch.object(plates, "write_rows", wraps=plates.write_rows) as write:
            data.fill(FakeClient(answer()))
        self.assertEqual(write.call_count, 3)

    def test_passes_csv_is_never_opened(self):
        data = self.folder([crop_row("c1")])
        (data.path / "passes.csv").write_text("pass_id,site\np1,site-a\n")
        requested = []
        real_open, real_read = builtins.open, plates.read_rows

        def spy_open(path, *args, **kwargs):
            requested.append(str(path))
            return real_open(path, *args, **kwargs)

        def spy_read(path):
            requested.append(str(path))
            return real_read(path)

        with mock.patch("builtins.open", spy_open), mock.patch("io.open", spy_open), \
                mock.patch.object(plates, "read_rows", spy_read):
            data.fill(FakeClient(answer()))
        self.assertTrue(any(p.endswith("crops.csv") for p in requested))
        self.assertFalse([p for p in requested if p.endswith("passes.csv")])

    def test_source_names_nothing_under_tools_models(self):
        source = Path(propose.__file__).read_text()
        self.assertNotIn("tools/models", source)
        self.assertNotIn("plate_models", source)


if __name__ == "__main__":
    unittest.main()
