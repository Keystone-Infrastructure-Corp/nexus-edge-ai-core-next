"""Local review page for SPEC-251 plate labels, served on 127.0.0.1 by the standard library.

measure: click the two edges of a plate in a full-resolution frame and get its width at 1536x864.
passes:  answer each development and test pass, starting from a vision-model proposal for the clicked plate.
blind:   a blind second answer for a fixed tenth of the answered passes, with no proposal and no first answer.
crops:   confirm or correct the auto-labelled training crops, or check a fixed random sample of them.
"""
import argparse
import json
import mimetypes
import random
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import plates

PAGE = Path(__file__).resolve().parent / "page.html"
PASS_COLUMNS = ["readable", "plate", "state", "t", "x1", "y1", "x2", "y2", "proposal", "proposal_confidence"]
LOCK = threading.Lock()  # one read-modify-write of a CSV at a time, so two submits cannot lose one another


def make_server(get, post):
    """A server on 127.0.0.1 and a port the system picks. `get` maps a path to a function of the
    parsed query string returning (content type, bytes); `post` maps a path to a function of the
    JSON body returning a JSON value. Nothing else is served."""
    class Handler(BaseHTTPRequestHandler):
        def refused(self):
            # Another Host is a page elsewhere reaching this port by DNS rebinding; another body type is a
            # cross-site form post that the browser sends without asking this server first.
            port = self.server.server_address[1]
            if self.headers.get("Host") not in (f"127.0.0.1:{port}", f"localhost:{port}"):
                self.fail(403, "this page is served only to 127.0.0.1 and localhost")
                return True
            if self.command == "POST" and \
                    self.headers.get("Content-Type", "").split(";")[0].strip().lower() != "application/json":
                self.fail(415, "send application/json")
                return True

        def do_GET(self):
            if self.refused():
                return
            url = urlparse(self.path)
            route = get.get(url.path)
            if route is None:
                return self.fail(404, "not found")
            self.run(lambda: route(parse_qs(url.query)))

        def do_POST(self):
            if self.refused():
                return
            route = post.get(urlparse(self.path).path)
            if route is None:
                return self.fail(404, "not found")
            length = int(self.headers.get("Content-Length", 0))
            self.run(lambda: _json(route(json.loads(self.rfile.read(length) or b"{}"))))

        def run(self, answer):
            try:
                self.reply(200, *answer())
            except (KeyError, ValueError, TypeError) as e:
                self.fail(400, f"refused: {e}")
            except Exception as e:  # shown on the page; the server keeps running
                self.fail(500, f"server error: {e!r}")

        def fail(self, code, message):
            self.reply(code, *_json({"error": message}))

        def reply(self, code, content_type, data):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


def _json(value):
    return "application/json", json.dumps(value).encode()


def page(query=None):
    return "text/html; charset=utf-8", PAGE.read_bytes()


def measure_routes(frame):
    image = Path(frame).read_bytes()
    image_type = mimetypes.guess_type(str(frame))[0] or "application/octet-stream"

    def measure(body):
        width = round(plates.analysis_width(float(body["x1"]), float(body["x2"]),
                                            float(body["frame_w"]), float(body["frame_h"])), 1)
        print(f"plate width at 1536x864: {width} px (clicks at x={body['x1']} and x={body['x2']} "
              f"in a {body['frame_w']}x{body['frame_h']} frame)", flush=True)
        return {"width": width}

    get = {"/": page, "/image": lambda query: (image_type, image), "/item": lambda query: _json({"mode": "measure"})}
    return get, {"/measure": measure}


# Frames are read from the clip and encoded in memory; nothing is written to disk.

def read_frame(clip, t):
    """The full-resolution frame of `clip` at `t` seconds, as a BGR array."""
    import cv2
    cap = cv2.VideoCapture(str(clip))
    try:
        if not cap.isOpened():
            raise ValueError(f"cannot open {clip}")
        cap.set(cv2.CAP_PROP_POS_FRAMES, round(float(t) * (cap.get(cv2.CAP_PROP_FPS) or 1.0)))
        ok, frame = cap.read()
    finally:
        cap.release()
    if not ok:
        raise ValueError(f"no frame at {t} s in {clip}")
    return frame


def clip_size(clip):
    """(width, height) of the frames of `clip`."""
    import cv2
    cap = cv2.VideoCapture(str(clip))
    try:
        if not cap.isOpened():
            raise ValueError(f"cannot open {clip}")
        return int(cap.get(cv2.CAP_PROP_FRAME_WIDTH)), int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
    finally:
        cap.release()


def jpeg(image):
    import cv2
    ok, data = cv2.imencode(".jpg", image)
    if not ok:
        raise ValueError("JPEG encoding failed")
    return data.tobytes()


def to_full(box, frame_w, frame_h):
    """An analysis-frame box (x1, y1, x2, y2) in full-resolution pixels: the inverse of fitting the
    frame inside 1536x864 with its aspect kept and centred, at the scale of plates.analysis_width."""
    s = min(1536 / frame_w, 864 / frame_h)
    ox, oy = (1536 - round(frame_w * s)) // 2, (864 - round(frame_h * s)) // 2
    x1, y1, x2, y2 = (float(v) for v in box)
    return (x1 - ox) / s, (y1 - oy) / s, (x2 - ox) / s, (y2 - oy) / s


def _row(rows, key, value):
    for r in rows:
        if r.get(key) == value:
            return r
    raise ValueError(f"no row with {key} {value!r}")


def _answer(body):
    """(readable, normalised plate) of a submit; a readable answer with no plate is refused."""
    readable = str(body["readable"])
    if readable not in ("0", "1"):
        raise ValueError("readable must be 0 or 1")
    plate = plates.normalize(body.get("plate")) if readable == "1" else ""
    if readable == "1" and not plate:
        raise ValueError("a readable answer needs a plate")
    return readable, plate


def _clicks(body):
    """The chosen second and the two clicked points, as written to passes.csv."""
    return (f"{float(body['t']):g}",) + tuple(str(round(float(body[k]))) for k in ("x1", "y1", "x2", "y2"))


# passes: the first answer to each development and test pass.

def passes_queue(data):
    return [r for r in plates.read_rows(data / "passes.csv")[1] if not r.get("readable")]


def pass_payload(row):
    return {"pass_id": row["pass_id"], "t": float(row["start_s"]), "points": None,
            "start_s": float(row["start_s"]), "end_s": float(row["end_s"])}


def propose_pass(data, body, proposer, proposals):
    """Cut the plate around the two clicks from the full-resolution frame and ask `proposer` (JPEG
    bytes to a propose.propose answer) to read it. The answer is kept in `proposals` for the submit."""
    pass_id = body["pass_id"]
    key = _clicks(body)
    row = _row(plates.read_rows(data / "passes.csv")[1], "pass_id", pass_id)
    frame = read_frame(data / "clips" / row["clip"], body["t"])
    h, w = frame.shape[:2]
    x1, y1, x2, y2 = (float(v) for v in key[1:])
    # A plate is about twice as wide as high: the crop is twice its width and one width high.
    half_w = max(abs(x2 - x1), 8)
    cx, cy = (x1 + x2) / 2, (y1 + y2) / 2
    crop = frame[max(0, round(cy - half_w / 2)):min(h, round(cy + half_w / 2)),
                 max(0, round(cx - half_w)):min(w, round(cx + half_w))]
    width = round(plates.analysis_width(x1, x2, w, h), 1)
    entry = proposals[pass_id] = {"key": key}  # a slower earlier request must not write onto a newer entry
    try:
        answer = proposer(jpeg(crop))
    except Exception as e:  # the person types the plate instead
        return {"error": f"proposal failed: {e}", "width": width}
    entry.update(proposal=answer["plate"], proposal_confidence=f"{answer['confidence']:.3f}")
    return dict(answer, width=width)


def submit_pass(data, body, proposals):
    """Write the person's answer to one pass, with the proposal the server got for these clicks."""
    readable, plate = _answer(body)
    clicks = _clicks(body) if readable == "1" or body.get("x1") not in (None, "") else ("",) * 5
    stored = proposals.get(body["pass_id"], {})
    proposal = stored if stored.get("key") == clicks else {}
    with LOCK:
        fields, rows = plates.read_rows(data / "passes.csv")
        row = _row(rows, "pass_id", body["pass_id"])
        row.update(readable=readable, plate=plate, state=plates.normalize(body.get("state")),
                   proposal=proposal.get("proposal", ""), proposal_confidence=proposal.get("proposal_confidence", ""),
                   **dict(zip(("t", "x1", "y1", "x2", "y2"), clicks)))
        plates.write_rows(data / "passes.csv", fields + [c for c in PASS_COLUMNS if c not in fields], rows)
    return {"saved": body["pass_id"]}


# blind: a second answer to a fixed tenth of the answered development and test passes.

def blind_queue(data):
    done = {r["pass_id"] for r in plates.read_rows(data / "second_pass.csv")[1]}
    return [r for r in plates.read_rows(data / "passes.csv")[1]
            if r.get("part") in ("dev", "test") and r.get("readable") in ("0", "1")
            and plates.blind_selected(r["pass_id"]) and r["pass_id"] not in done]


def blind_payload(row):
    """Only what shows the pass: never the first answer, its state or the proposal."""
    marked = all(row.get(k) for k in ("t", "x1", "y1", "x2", "y2"))
    points = [[round(float(row["x1"])), round(float(row["y1"]))],
              [round(float(row["x2"])), round(float(row["y2"]))]] if marked else None
    return {"pass_id": row["pass_id"], "t": float(row["t"] if marked else row["start_s"]), "points": points,
            "start_s": float(row["start_s"]), "end_s": float(row["end_s"])}


def submit_blind(data, body):
    readable, plate = _answer(body)
    with LOCK:
        _row(plates.read_rows(data / "passes.csv")[1], "pass_id", body["pass_id"])
        fields, rows = plates.read_rows(data / "second_pass.csv")
        if any(r["pass_id"] == body["pass_id"] for r in rows):
            raise ValueError(f"pass {body['pass_id']} already has a second answer")
        rows.append({"pass_id": body["pass_id"], "readable": readable, "plate": plate})
        plates.write_rows(data / "second_pass.csv", fields or ["pass_id", "readable", "plate"], rows)
    return {"saved": body["pass_id"]}


# crops: the auto-labelled training crops, all of them or a fixed sample.

def crops_queue(data, sample):
    rows = plates.read_rows(data / "crops.csv")[1]
    if sample is None:
        return [r for r in rows if r.get("source") == "auto"]
    done = {r["crop_id"] for r in plates.read_rows(data / "auto_sample.csv")[1]}
    # Answered rows stay in the pool, so a correction (source becomes person) keeps the same draw.
    pool = sorted((r for r in rows if r.get("source") == "auto" or r["crop_id"] in done), key=lambda r: r["crop_id"])
    return [r for r in random.Random(251).sample(pool, min(sample, len(pool))) if r["crop_id"] not in done]


def crop_payload(data, row):
    w, h = clip_size(data / "clips" / row["clip"])
    box = [round(v) for v in to_full((row["x1"], row["y1"], row["x2"], row["y2"]), w, h)]
    return {"crop_id": row["crop_id"], "t": float(row["t"]), "box": box, "plate": row.get("plate", ""),
            "state": row.get("state", "")}


def submit_crop(data, body, sample):
    """accept, correct (with a plate) or unreadable; with a sample, also record whether the label was right."""
    action = body["action"]
    if action not in ("accept", "correct", "unreadable"):
        raise ValueError("action must be accept, correct or unreadable")
    plate = plates.normalize(body.get("plate"))
    if action == "correct" and not plate:
        raise ValueError("a correction needs a plate")
    with LOCK:
        fields, rows = plates.read_rows(data / "crops.csv")
        row = _row(rows, "crop_id", body["crop_id"])
        if sample is not None:
            # The sample answer is saved first: a crash before the crop fix leaves the crop for a full review.
            sfields, srows = plates.read_rows(data / "auto_sample.csv")
            if any(r["crop_id"] == row["crop_id"] for r in srows):
                raise ValueError(f"crop {row['crop_id']} is already in the sample")
            srows.append({"crop_id": row["crop_id"], "correct": "1" if action == "accept" else "0"})
            plates.write_rows(data / "auto_sample.csv", sfields or ["crop_id", "correct"], srows)
            if action == "accept":
                return {"saved": row["crop_id"]}
        if action == "correct":
            row.update(plate=plate, source="person")
        elif action == "unreadable":
            row.update(unreadable="1", plate="", source="person")
        else:
            row["source"] = "person"
        plates.write_rows(data / "crops.csv", fields, rows)
    return {"saved": row["crop_id"]}


def routes(mode, data, sample=None, proposer=None):
    """(get, post) routes of the passes, blind or crops page over the data folder."""
    if mode == "crops":
        queue, payload, table, key = lambda: crops_queue(data, sample), lambda r: crop_payload(data, r), \
            "crops.csv", "crop_id"
        post = {"/submit": lambda body: submit_crop(data, body, sample)}
    elif mode == "blind":
        queue, payload, table, key = lambda: blind_queue(data), blind_payload, "passes.csv", "pass_id"
        post = {"/submit": lambda body: submit_blind(data, body)}
    else:
        proposals = {}
        queue, payload, table, key = lambda: passes_queue(data), pass_payload, "passes.csv", "pass_id"
        post = {"/submit": lambda body: submit_pass(data, body, proposals),
                "/propose": lambda body: propose_pass(data, body, proposer, proposals)}

    def item(query):
        rows = queue()
        return _json({"mode": mode, "item": payload(rows[0]) if rows else None, "left": len(rows)})

    def frame(query):
        row = _row(plates.read_rows(data / table)[1], key, query["id"][0])
        return "image/jpeg", jpeg(read_frame(data / "clips" / row["clip"], query["t"][0]))

    return {"/": page, "/item": item, "/frame": frame}, post


def serve(server, hint):
    print(f"open http://127.0.0.1:{server.server_address[1]}/ {hint}; Ctrl-C to stop", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="command", required=True)
    m = sub.add_parser("measure", help="measure a plate width in one full-resolution frame")
    m.add_argument("--frame", required=True, type=Path, help="a saved main-stream frame (JPEG or PNG)")
    for name, text in (("passes", "first answers to the development and test passes"),
                       ("blind", "blind second answers"), ("crops", "check the auto-labelled training crops")):
        p = sub.add_parser(name, help=text)
        p.add_argument("--data", required=True, type=Path, help="private data folder, outside every checkout")
    sub.choices["passes"].add_argument("--model", required=True, help="vision model id")
    sub.choices["crops"].add_argument("--sample", type=int, help="check N auto-labelled crops drawn with a fixed seed")
    args = ap.parse_args()
    if args.command == "measure":
        return serve(make_server(*measure_routes(args.frame)), "and click the left and right plate edges")
    data = plates.outside_repo(args.data)
    proposer = None
    if args.command == "passes":
        import anthropic  # only this mode calls the vision model
        import propose
        client = anthropic.Anthropic()
        proposer = lambda jpeg_bytes: propose.propose(jpeg_bytes, args.model, client)
    serve(make_server(*routes(args.command, data, getattr(args, "sample", None), proposer)),
          f"to review in {args.command} mode")


if __name__ == "__main__":
    main()
