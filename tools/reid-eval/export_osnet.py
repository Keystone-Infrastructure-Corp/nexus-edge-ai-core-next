"""Export OSNet variants to ONNX (256x128 input, dynamic batch) for reid_eval.py.

  export_osnet.py --torchreid <dir with osnet.py and osnet_ain.py> --weights <dir> --out <dir>

Needs the packages marked "export only" in requirements.txt.
"""
import argparse
import collections
import importlib.util
import pickle
import types
import zipfile
from pathlib import Path

# Legacy (pre-1.6) checkpoints cannot use weights_only=True; unpickle through an allowlist instead of trusting the file.
ALLOWED = {("collections", "OrderedDict"), ("torch._utils", "_rebuild_tensor_v2"), ("torch._utils", "_rebuild_parameter"),
           ("torch", "FloatStorage"), ("torch", "LongStorage"), ("torch", "HalfStorage"), ("torch", "IntStorage")}


class _U(pickle.Unpickler):
    def find_class(self, mod, name):
        if (mod, name) not in ALLOWED:
            raise pickle.UnpicklingError(f"blocked global {mod}.{name}")
        return super().find_class(mod, name)


SAFE = types.SimpleNamespace(Unpickler=_U, load=lambda f, **k: _U(f, **k).load(), __name__="safe_pickle")


def load_mod(folder, name):
    spec = importlib.util.spec_from_file_location(name, folder / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def pick_checkpoint(weights, name, pattern):
    """The one legacy checkpoint matching pattern, or None when there is none. Stops on any doubt."""
    found = sorted(weights.glob(pattern))
    if not found:
        return None
    if len(found) > 1:
        raise SystemExit(f"{name}: more than one checkpoint matches {pattern}: {', '.join(p.name for p in found)}")
    if zipfile.is_zipfile(found[0]):  # a zip can take a load path that skips the allowlisted unpickler
        raise SystemExit(f"{found[0].name} is a zip archive: only legacy non-zip checkpoints are supported")
    return found[0]


def main():
    import onnx  # imported here so the checks above can be tested without the export-only packages
    import torch
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--torchreid", required=True, type=Path, help="folder with osnet.py and osnet_ain.py")
    ap.add_argument("--weights", required=True, type=Path, help="folder with the MSMT17 checkpoints")
    ap.add_argument("--out", required=True, type=Path, help="folder for the ONNX files")
    args = ap.parse_args()
    osnet, osnet_ain = load_mod(args.torchreid, "osnet"), load_mod(args.torchreid, "osnet_ain")
    variants = {"osnet_x1_0": (osnet.osnet_x1_0, "osnet_x1_0_msmt17*"),
                "osnet_ain_x1_0": (osnet_ain.osnet_ain_x1_0, "osnet_ain_x1_0_msmt17*")}
    args.out.mkdir(parents=True, exist_ok=True)
    for name, (ctor, pattern) in variants.items():
        checkpoint = pick_checkpoint(args.weights, name, pattern)
        if checkpoint is None:
            print(f"skipping {name}: no weight file matching {pattern}")
            continue
        ck = torch.load(checkpoint, map_location="cpu", weights_only=False, pickle_module=SAFE)
        sd = ck.get("state_dict", ck)
        sd = {k.removeprefix("module."): v for k, v in sd.items() if "classifier" not in k}
        m = ctor(num_classes=1, pretrained=False, loss="softmax")
        missing, unexpected = m.load_state_dict(sd, strict=False)
        assert all("classifier" in k for k in missing) and not unexpected, (missing, unexpected)
        m.eval()
        x = torch.randn(1, 3, 256, 128)
        assert m(x).shape == (1, 512)
        out = args.out / f"{name}_256x128.onnx"
        torch.onnx.export(m, x, str(out), input_names=["images"], output_names=["embedding"], opset_version=17,
                          dynamic_axes={"images": {0: "b"}, "embedding": {0: "b"}}, dynamo=False)
        g = onnx.load(str(out))
        onnx.checker.check_model(g)
        ops = collections.Counter(n.op_type for n in g.graph.node)
        print(f"{name}: {out.stat().st_size / 1e6:.1f} MB, ops={dict(ops)}")


if __name__ == "__main__":
    main()
