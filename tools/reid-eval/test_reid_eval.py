"""Tests for the pure scoring functions. Run with pytest or `python test_reid_eval.py`."""
import contextlib
import io
import pickle
import tempfile
import zipfile
from pathlib import Path

import numpy as np

import reid_eval as R


def unit(x):
    return x / np.linalg.norm(x, axis=1, keepdims=True)


def synthetic(clustered, people=6, cams=4, per=10, dim=64, seed=0):
    """One row per (person, camera, crop); each (person, camera) is its own track."""
    rng = np.random.default_rng(seed)
    centres = unit(rng.normal(size=(people, dim)))
    person, cam, track, emb = [], [], [], []
    for p in range(people):
        for c in range(cams):
            for _ in range(per):
                person.append(f"p{p}")
                cam.append(f"cam{c}")
                track.append(p * 100 + c)
                v = centres[p] + 0.02 * rng.normal(size=dim) if clustered else rng.normal(size=dim)
                emb.append(v)
    return unit(np.array(emb)), np.array(person), np.array(cam), np.array(track)


def pairs(person, cam, track, clip=None, ts=None, seed=1):
    """labelled_pairs with each track in its own clip at time 0 unless given."""
    clip = track if clip is None else clip
    ts = np.zeros(len(person)) if ts is None else ts
    return R.labelled_pairs(person, cam, track, clip, ts, np.random.default_rng(seed))


def test_clustered_people_give_perfect_cross_camera_recall():
    emb, person, cam, track = synthetic(clustered=True)
    pos, neg = pairs(person, cam, track)["cross"]
    assert len(pos) > 50 and len(neg) > 50
    assert (cam[pos[:, 0]] != cam[pos[:, 1]]).all() and (person[pos[:, 0]] == person[pos[:, 1]]).all()
    assert (cam[neg[:, 0]] != cam[neg[:, 1]]).all() and (person[neg[:, 0]] != person[neg[:, 1]]).all()
    assert R.recall_at(emb, pos, neg, 0.01) == 1.0
    assert R.recall_at(emb, pos, neg, 0.05) == 1.0


def test_same_camera_pairs_use_different_tracks_only():
    emb, person, cam, track = synthetic(clustered=True)
    # a second track for p0 on cam0 so a same-camera positive exists
    person = np.append(person, ["p0"] * 5)
    cam = np.append(cam, ["cam0"] * 5)
    track = np.append(track, [9999] * 5)
    emb = np.vstack([emb, np.tile(emb[0], (5, 1))])
    pos, neg = pairs(person, cam, track)["same"]
    assert len(pos) > 0
    assert (track[pos[:, 0]] != track[pos[:, 1]]).all()
    assert (cam[pos[:, 0]] == cam[pos[:, 1]]).all() and (cam[neg[:, 0]] == cam[neg[:, 1]]).all()


def test_random_embeddings_give_recall_near_false_match_rate():
    emb, person, cam, track = synthetic(clustered=False, per=20)
    pos, neg = pairs(person, cam, track)["cross"]
    assert abs(R.recall_at(emb, pos, neg, 0.05) - 0.05) < 0.03
    assert R.recall_at(emb, pos, neg, 0.01) < 0.05


def write_csv(text):
    d = tempfile.mkdtemp()
    f = Path(d) / "labels.csv"
    f.write_text(text)
    return f


def test_label_csv_labels_only_crops_inside_a_window():
    windows = R.read_labels(write_csv("clip,start_s,end_s,person\nsolo_a,0,10,p1\nsolo_b,5,15,p2\n"))
    names = ["solo_a", "solo_b", "other"]
    clip = np.array([0, 0, 0, 1, 1, 2])
    trk = np.zeros(6, int)  # one track per clip; the late crop of a labelled track is unlabelled
    ts = np.array([1.0, 3.0, 20.0, 6.0, 8.0, 2.0])
    assert list(R.crop_persons(names, clip, trk, ts, windows)) == ["p1", "p1", "", "p2", "p2", ""]


def test_track_crossing_two_windows_gets_both_people():
    windows = R.read_labels(write_csv("clip,start_s,end_s,person\nc,0,10,p1\nc,15,25,p2\n"))
    got = R.crop_persons(["c"], np.zeros(4, int), np.zeros(4, int), np.array([1.0, 12.0, 20.0, 30.0]), windows)
    assert list(got) == ["p1", "", "p2", ""]


def test_label_csv_strips_and_accepts_video_suffix():
    windows = R.read_labels(write_csv("clip,start_s,end_s,person\n door__p1.mp4 ,0,10, p1 \n"))
    assert windows == [("door__p1", 0.0, 10.0, "p1")]


def test_label_csv_with_wrong_header_stops_with_message():
    try:
        R.read_labels(write_csv("name,start,end,who\na,0,1,p1\n"))
    except SystemExit as e:
        assert "clip,start_s,end_s,person" in str(e)
    else:
        raise AssertionError("no SystemExit")


def test_unlabelled_rows_never_appear_in_pairs():
    emb, person, cam, track = synthetic(clustered=False)
    extra = 30
    person = np.append(person, [""] * extra)
    cam = np.append(cam, ["cam0", "cam1", "cam2"] * 10)
    track = np.append(track, [5000 + i % 3 for i in range(extra)])
    unlabelled = person == ""
    for kind, (pos, neg) in pairs(person, cam, track).items():
        assert len(neg)
        assert not unlabelled[pos].any() and not unlabelled[neg].any()


def test_same_camera_positives_need_separate_passes():
    # one person, one camera, two tracks: 0..4 s and a second one starting at `later`
    person = np.array(["p"] * 10)
    cam = np.array(["c"] * 10)
    track = np.array([1] * 5 + [2] * 5)
    for clip2, later, expected in ((0, 10.0, False), (0, 34.0, True), (1, 10.0, True)):
        clip = np.array([0] * 5 + [clip2] * 5)
        ts = np.array([0.0, 1, 2, 3, 4] + [later + i for i in range(5)])
        pos, _ = pairs(person, cam, track, clip, ts)["same"]
        assert (len(pos) > 0) == expected, (clip2, later)


def test_recall_column_is_na_when_too_few_negatives():
    emb, person, cam, track = synthetic(clustered=True)
    pos = np.array([(0, 1)] * 25)
    neg = np.array([(0, 11 + i % 40) for i in range(500)])
    line = R.row("x", emb, pos, neg)
    assert "recall@1%    n/a" in line and "recall@5% 100.0%" in line, line


def test_empty_clip_folder_stops_with_message():
    try:
        R.load_detections(Path(tempfile.mkdtemp()), Path("."), Path(tempfile.mkdtemp()))
    except SystemExit as e:
        assert "video" in str(e)
    else:
        raise AssertionError("no SystemExit")


def test_stale_detection_cache_stops_with_message():
    clips, work = Path(tempfile.mkdtemp()), Path(tempfile.mkdtemp())
    (clips / "a.mp4").write_bytes(b"1234")
    np.savez(work / "dets_native.npz", sig=np.array("[]"))
    try:
        R.load_detections(clips, Path("."), work)
    except SystemExit as e:
        assert "delete" in str(e)
    else:
        raise AssertionError("no SystemExit")


def test_camera_is_file_stem_up_to_double_underscore():
    assert R.camera_of(Path("lobby__p1.mp4")) == "lobby"
    assert R.camera_of(Path("door.mkv")) == "door"


def test_label_free_pairs_are_same_track_two_seconds_apart_and_same_frame_negatives():
    # two tracks in one clip seen together at t = 0..5; one extra track alone at t = 9
    clip = np.zeros(13, int)
    trk = np.array([0] * 6 + [1] * 6 + [2])
    ts = np.array(list(range(6)) * 2 + [9.0])
    pos, neg = R.label_free_pairs(clip, trk, ts, np.random.default_rng(1))
    assert len(pos) > 0 and len(neg) > 0
    assert (trk[pos[:, 0]] == trk[pos[:, 1]]).all()
    assert (ts[pos[:, 1]] - ts[pos[:, 0]] >= 2.0).all()
    assert (trk[neg[:, 0]] != trk[neg[:, 1]]).all() and (ts[neg[:, 0]] == ts[neg[:, 1]]).all()


def printed(fn, *args):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        fn(*args)
    return out.getvalue()


def test_track_average_recall_is_na_when_too_few_negatives():
    # 40 clips, each with two tracks seen together at t = 0..5: 80 long tracks, 40 co-visible track pairs
    clip = np.repeat(np.arange(40), 12)
    trk = np.tile(np.array([0] * 6 + [1] * 6), 40)
    ts = np.tile(np.array(list(range(6)) * 2, float), 40)
    emb = unit(np.random.default_rng(3).normal(size=(len(clip), 16)))
    line = [l for l in printed(R.label_free_report, emb, clip, trk, ts, np.random.default_rng(1)).splitlines()
            if "track averages" in l][0]
    assert "recall@1%    n/a" in line and "recall@5%    n/a" in line and "40 diff pairs" in line, line


def test_labelled_report_without_a_labelled_crop_reports_too_few_pairs():
    emb, person, cam, track = synthetic(clustered=True)
    n = len(person)
    out = printed(R.labelled_report, emb, np.array([""] * n), cam, np.zeros(n, int), track, np.arange(n, dtype=float),
                  np.random.default_rng(1))
    assert out.count("too few pairs") == 4, out


class FakeDetector:
    def __init__(self, rows):
        self.rows = np.array(rows, np.float32)

    def run(self, _outputs, _inputs):
        return [self.rows[None]]


def test_detector_layouts_keep_people_only():
    frame = np.zeros((576, 1024, 3), np.uint8)
    # end-to-end layout: x1, y1, x2, y2, score, class id; class 0 is person, 2 is car
    six = FakeDetector([[10, 10, 60, 160, 0.9, 0], [300, 300, 500, 400, 0.9, 2]])
    assert R.detect(six, frame).round().tolist() == [[10, 10, 60, 160]]
    # pre-selection layout: four box values then 80 class scores; the first score is person
    person, car = [10, 10, 60, 160] + [0.0] * 80, [300, 300, 500, 400] + [0.0] * 80
    person[4], car[6] = 0.9, 0.9
    assert R.detect(FakeDetector([person, car]), frame).round().tolist() == [[10, 10, 60, 160]]
    try:
        R.detect(FakeDetector([[0.0] * 7]), frame)
    except SystemExit as e:
        assert "7" in str(e)
    else:
        raise AssertionError("no SystemExit")


def stops(fn, *args):
    try:
        fn(*args)
    except SystemExit as e:
        return str(e)
    raise AssertionError("no SystemExit")


def test_a_model_that_cannot_tell_people_apart_scores_zero():
    # every embedding identical: all distances tie, so no threshold keeps false matches at 1%
    emb = unit(np.ones((60, 8)))
    pos = np.array([(i, i + 1) for i in range(0, 40, 2)])
    neg = np.array([(i, 59 - i) for i in range(25)])
    assert R.recall_at(emb, pos, neg, 0.01) == 0.0 and R.recall_at(emb, pos, neg, 0.05) == 0.0


def test_analysis_frame_keeps_the_aspect_ratio():
    wide, scale = R.analysis_frame(np.zeros((1080, 1920, 3), np.uint8), (512, 288))
    assert wide.shape[:2] == (288, 512) and abs(scale - 512 / 1920) < 1e-9
    # a 4:3 camera fills 384x288 of the 512x288 analysis frame; the rest is border
    narrow, scale = R.analysis_frame(np.zeros((480, 640, 3), np.uint8), (512, 288))
    assert narrow.shape[:2] == (288, 384) and abs(scale - 0.6) < 1e-9


def test_export_picks_one_legacy_checkpoint_or_stops():
    import export_osnet as E
    d = Path(tempfile.mkdtemp())
    assert E.pick_checkpoint(d, "m", "m_msmt17*") is None
    (d / "m_msmt17_a.pth").write_bytes(b"legacy")
    assert E.pick_checkpoint(d, "m", "m_msmt17*").name == "m_msmt17_a.pth"
    (d / "m_msmt17_b.pth").write_bytes(b"legacy")
    assert "more than one" in stops(E.pick_checkpoint, d, "m", "m_msmt17*")
    (d / "m_msmt17_b.pth").unlink()
    with zipfile.ZipFile(d / "m_msmt17_a.pth", "w") as z:
        z.writestr("data.pkl", b"x")
    assert "zip" in stops(E.pick_checkpoint, d, "m", "m_msmt17*")


def test_export_unpickler_blocks_names_off_the_allowlist():
    import export_osnet as E
    try:
        E.SAFE.load(io.BytesIO(pickle.dumps(Path)))
    except pickle.UnpicklingError as e:
        assert "blocked" in str(e)
    else:
        raise AssertionError("loaded a class off the allowlist")


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
