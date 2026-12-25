"""Plate string proposals from a vision model for harvested training crops (SPEC-251).

Fills the proposal columns of crops.csv and auto-labels the confident answers. See README.md for the
data layout. The client resolves its credentials from the environment; this script never sees them.
"""
import argparse
import base64
import json
import sys
from pathlib import Path

import anthropic

import plates

ACCEPT = 0.9  # SPEC-251: an answer at or above this confidence becomes a training label with no person
SAVE_EVERY = 50
COMPLETE = ("end_turn", "stop_sequence")  # the other stop reasons mean refused, cut off or paused
COLUMNS = ["proposal", "state", "proposal_confidence", "unreadable", "plate", "source"]
PROMPT = ("This image is a crop of one vehicle licence plate. Read its characters exactly as printed. "
          "Give the issuing state as a two-letter code only if it is legible on the plate, otherwise leave it "
          "empty. If you cannot read every character with certainty, set unreadable to true instead of "
          "guessing. Give your confidence from 0 to 1 that the characters are exactly right.")
SCHEMA = {
    "type": "object",
    "properties": {
        "plate": {"type": "string"},
        "state": {"type": "string"},
        "confidence": {"type": "number"},
        "unreadable": {"type": "boolean"},
    },
    "required": ["plate", "state", "confidence", "unreadable"],
    "additionalProperties": False,
}


def propose(jpeg_bytes, model, client):
    """One plate crop to the vision model: dict of plate, state, confidence (0..1) and unreadable."""
    response = client.messages.create(
        model=model,
        max_tokens=1024,  # small, with room for the thinking some models always do before the answer
        messages=[{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg",
                                         "data": base64.b64encode(jpeg_bytes).decode()}},
            {"type": "text", "text": PROMPT},
        ]}],
        output_config={"format": {"type": "json_schema", "schema": SCHEMA}},
    )
    try:
        if response.stop_reason not in COMPLETE:  # refused, cut off, or not an answer at all
            raise ValueError(response.stop_reason)
        answer = json.loads(next(b.text for b in response.content if b.type == "text"))
        plate, state = answer["plate"], answer["state"]
        confidence, unreadable = answer["confidence"], answer["unreadable"]
        if not (isinstance(plate, str) and isinstance(state, str) and isinstance(unreadable, bool)
                and isinstance(confidence, (int, float)) and not isinstance(confidence, bool)):
            raise TypeError("field type")
    except (ValueError, TypeError, KeyError, StopIteration):
        # One undecodable reply must not stop the run: store it as unreadable (confidence 0.0, nothing else).
        return {"plate": "", "state": "", "confidence": 0.0, "unreadable": True}
    plate = plates.normalize(plate)
    state = plates.normalize(state)
    unreadable = unreadable or not plate
    return {"plate": "" if unreadable else plate, "state": state if len(state) == 2 else "",
            "confidence": min(1.0, max(0.0, float(confidence))), "unreadable": unreadable}


def fill(data, model, client):
    """Propose a plate for every crop with no answer yet; save every SAVE_EVERY answers and on any exit."""
    path = data / "crops.csv"
    if not path.exists():
        raise SystemExit(f"{path} does not exist; run the harvest first")
    fields, rows = plates.read_rows(path)
    fields += [c for c in COLUMNS if c not in fields]
    answered = accepted = 0
    try:
        for r in rows:
            if r.get("proposal") or r.get("unreadable") or r.get("source") == "person":
                continue
            crop = data / "crops" / f"{r['crop_id']}.jpg"
            if not crop.exists():
                print(f"crop {r['crop_id']}: {crop} is missing, skipped", file=sys.stderr)
                continue
            a = propose(crop.read_bytes(), model, client)
            if a["unreadable"] and a["confidence"] == 0.0:  # also an answer of "cannot read" at zero confidence
                print(f"crop {r['crop_id']}: no usable answer, stored as unreadable", file=sys.stderr)
            ok = not a["unreadable"] and a["confidence"] >= ACCEPT
            r.update(proposal=a["plate"], state=a["state"], proposal_confidence=f"{a['confidence']:.3f}",
                     unreadable="1" if a["unreadable"] else "0",
                     plate=a["plate"] if ok else "", source="auto" if ok else "")
            answered += 1
            accepted += ok
            if answered % SAVE_EVERY == 0:
                plates.write_rows(path, fields, rows)
    finally:
        plates.write_rows(path, fields, rows)
    print(f"{answered} crops answered, {accepted} auto-labelled")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--data", required=True, type=Path, help="private data folder, outside every checkout")
    ap.add_argument("--model", required=True, help="vision model id")
    args = ap.parse_args()
    fill(plates.outside_repo(args.data), args.model, anthropic.Anthropic())


if __name__ == "__main__":
    main()
