"""CPU cost of one run of an ONNX model, for SPEC-251: one thread, random input, no footage.

    python plate_bench.py --model <onnx>

Needs only numpy and onnxruntime, so this file can be copied alone to the machine whose cost is
wanted. The input is random and shaped like the model's first input: a dynamic or non-integer
dimension is taken as 1. Input types handled: float32, float16, float64, uint8, int8, int32,
int64. Runs on the CPU provider with one intra-op and one inter-op thread, after a warm-up, and
prints the median and 95th percentile of one run in milliseconds. A plate read costs one run of
the recogniser; a pass costs this times its reads.
"""

import argparse
import platform
import time
from pathlib import Path

import numpy as np
import onnxruntime as ort

WARMUP_RUNS = 30
MEASURE_SECONDS = 20
TYPES = {"float": np.float32, "float16": np.float16, "double": np.float64, "uint8": np.uint8,
         "int8": np.int8, "int32": np.int32, "int64": np.int64}


def cpu_name():
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def random_input(spec):
    name = spec.type[len("tensor(") : -1]
    if name not in TYPES:
        raise SystemExit(f"input type {spec.type} is not handled; handled: {', '.join(f'tensor({t})' for t in TYPES)}")
    shape = [d if isinstance(d, int) and d > 0 else 1 for d in spec.shape]
    dtype = TYPES[name]
    if np.issubdtype(dtype, np.floating):
        return np.random.rand(*shape).astype(dtype)
    return np.random.randint(0, 100, size=shape).astype(dtype)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model", required=True, help="ONNX file to time")
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = opts.inter_op_num_threads = 1
    session = ort.InferenceSession(ap.parse_args().model, opts, providers=["CPUExecutionProvider"])
    spec = session.get_inputs()[0]
    feed = {spec.name: random_input(spec)}
    for _ in range(WARMUP_RUNS):
        session.run(None, feed)
    ms, end = [], time.perf_counter() + MEASURE_SECONDS
    while time.perf_counter() < end:
        t = time.perf_counter()
        session.run(None, feed)
        ms.append((time.perf_counter() - t) * 1000)
    print(f"median {np.median(ms):.3f} ms, 95th percentile {np.percentile(ms, 95):.3f} ms, "
          f"{len(ms)} runs, input {spec.type} {list(feed[spec.name].shape)}")
    print(f"onnxruntime {ort.__version__}, cpu {cpu_name()}")


if __name__ == "__main__":
    main()
