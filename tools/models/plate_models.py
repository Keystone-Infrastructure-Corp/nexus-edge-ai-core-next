"""Plate model runners for the SPEC-251 ALPR evaluation: frame geometry, plate localisation
and plate text reading, shared by the training crop harvest and the scoring harness.

The recogniser is run through the `fast-plate-ocr` inference class, pinned at 1.1.0 in
requirements-plate.txt, so that published and self-trained weights are decoded the same way.
That package and onnxruntime are imported only where they are used, so the decode and
geometry helpers need only numpy and OpenCV.
"""

from pathlib import Path

import cv2
import numpy as np

REPO = Path(__file__).resolve().parents[2]
ANALYSIS_W, ANALYSIS_H = 1536, 864
SCORE_FLOOR = 0.25
NMS_IOU = 0.50  # default_nms_iou_threshold in crates/nexus-inference/src/yoloe.rs


def outside_repo(path):
    """The resolved path; exits when it lies inside this checkout, which is a public repository."""
    p = Path(path).resolve()
    if p == REPO or REPO in p.parents:
        raise SystemExit(f"refusing {p}: it is inside the checkout {REPO}; use a folder outside it")
    return p


def analysis_frame(frame):
    """The frame fitted inside 1536x864 with its aspect ratio kept, centred and padded with black,
    as (image, scale, x offset, y offset). Follows analysis_frame in tools/reid-eval/reid_eval.py;
    the padding is the engine's letterbox of a non-16:9 camera."""
    h, w = frame.shape[:2]
    s = min(ANALYSIS_W / w, ANALYSIS_H / h)
    nw, nh = round(w * s), round(h * s)
    ox, oy = (ANALYSIS_W - nw) // 2, (ANALYSIS_H - nh) // 2
    out = np.zeros((ANALYSIS_H, ANALYSIS_W) + frame.shape[2:], frame.dtype)
    out[oy : oy + nh, ox : ox + nw] = cv2.resize(frame, (nw, nh))
    return out, s, ox, oy


def to_full(box, scale, ox, oy):
    """An analysis-frame box (x1, y1, x2, y2, ...) as (x1, y1, x2, y2) in full-resolution pixels."""
    x1, y1, x2, y2 = box[:4]
    return (x1 - ox) / scale, (y1 - oy) / scale, (x2 - ox) / scale, (y2 - oy) / scale


def decode(outputs):
    """Boxes (x1, y1, x2, y2, score) in model-input pixels, best score first, from the raw output
    arrays of one image. The layout is picked from the output count and shapes:
    - two outputs, the first `[1, 300, 6+M]`: rows of x1, y1, x2, y2, score, class, then mask
      coefficients, already suppressed (crates/nexus-inference/src/yoloe.rs, path (b));
    - one output `[1, 300, 6]`: the end-to-end head, rows of x1, y1, x2, y2, score, class,
      already suppressed (the 6-column end2end output0 in crates/nexus-inference/src/yolo.rs);
    - one output `[1, 4+C, N]` or its transpose `[1, N, 4+C]`: the raw head, cx, cy, w, h and one
      score per class (crates/nexus-inference/src/yoloe.rs, path (a)); the best class score is the
      box score, then the score floor and non-maximum suppression. The orientation follows
      orient_pred_rows in crates/nexus-inference/src/detectors.rs: the larger axis is the anchors."""
    first = outputs[0][0]
    if len(outputs) >= 2 or first.shape[-1] == 6:
        keep = first[first[:, 4] >= SCORE_FLOOR]
        keep = keep[np.argsort(-keep[:, 4], kind="stable")]
        return [tuple(float(v) for v in r[:5]) for r in keep]
    if first.shape[0] < first.shape[1]:
        first = first.T  # now [N, 4+C]
    cx, cy, w, h = first[:, :4].T
    score = first[:, 4:].max(axis=1)
    xywh = np.stack([cx - w / 2, cy - h / 2, w, h], axis=1)
    idx = np.asarray(cv2.dnn.NMSBoxes(xywh.tolist(), score.tolist(), SCORE_FLOOR, NMS_IOU)).reshape(-1)
    idx = sorted(idx, key=lambda i: -score[i])
    return [
        (float(xywh[i, 0]), float(xywh[i, 1]), float(xywh[i, 0] + w[i]), float(xywh[i, 1] + h[i]), float(score[i]))
        for i in idx
    ]


def locate(session, frame):
    """Plate boxes (x1, y1, x2, y2, score) in pixels of `frame`, best score first. `frame` is a
    BGR 1536x864 uint8 analysis frame as OpenCV reads it; `session` an onnxruntime session.
    Preprocessing is the engine's: RGB, 0..1, NCHW, resized to a static model input
    (preprocess_nchw in crates/nexus-inference/src/yolo.rs; tools/models/gen_yolo26n.py does the same)."""
    inp = session.get_inputs()[0]
    fh, fw = frame.shape[:2]
    ih, iw = inp.shape[2:]
    if not (isinstance(ih, int) and isinstance(iw, int)):
        ih, iw = fh, fw
    img = frame if (iw, ih) == (fw, fh) else cv2.resize(frame, (iw, ih))
    x = cv2.cvtColor(img, cv2.COLOR_BGR2RGB).transpose(2, 0, 1)[None].astype(np.float32) / 255.0
    sx, sy = fw / iw, fh / ih
    boxes = decode(session.run(None, {inp.name: x}))
    return [(x1 * sx, y1 * sy, x2 * sx, y2 * sy, s) for x1, y1, x2, y2, s in boxes]


def recogniser(onnx_path, config_path):
    """A recogniser for `read`, from an ONNX file and its plate config YAML, on the CPU."""
    from fast_plate_ocr import LicensePlateRecognizer

    return LicensePlateRecognizer(onnx_model_path=onnx_path, plate_config_path=config_path, device="cpu")


def read(recogniser, crop):
    """(text, one confidence per character) for a BGR crop as OpenCV reads it."""
    # The class expects an array already in its config's colour mode.
    code = cv2.COLOR_BGR2GRAY if recogniser.config.image_color_mode == "grayscale" else cv2.COLOR_BGR2RGB
    p = recogniser.run_one(cv2.cvtColor(crop, code), return_confidence=True)
    # char_probs covers every slot; the pad slots trail the text and are stripped with it.
    return p.plate, [float(c) for c in p.char_probs[: len(p.plate)]]
