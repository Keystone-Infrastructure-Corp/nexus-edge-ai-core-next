"""Tests for the pure helpers in gen_yolo26n_hailo.py (no Hailo compiler needed).

Run from the repo root: python3 -m unittest tools/models/test_gen_yolo26n_hailo.py
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_yolo26n_hailo as gen  # noqa: E402


def network(*outputs):
    """A parsed network with one output layer per (source, grid height, channels)."""
    return {
        "layers": {
            f"net/output_layer{i}": {
                "type": "output_layer",
                "input": [f"net/{name}"],
                "input_shapes": [[-1, h, h * 16 // 9, channels]],
            }
            for i, (name, h, channels) in enumerate(outputs)
        }
        | {"net/conv1": {"type": "conv", "input": ["net/input_layer1"]}}
    }


class NamesFollowTheSize(unittest.TestCase):
    def test_each_size_has_its_own_files(self):
        self.assertEqual(gen.hef_path_for("n", 512, 288).name, "yolo26n_512x288_hailo.hef")
        self.assertEqual(gen.hef_path_for("s", 1024, 576).name, "yolo26s_1024x576_hailo.hef")
        self.assertEqual(gen.onnx_path_for("s", 512, 288).name, "yolo26s_512x288.onnx")


class TheClampFollowsTheNetwork(unittest.TestCase):
    def test_nano_names_leave_the_recipe_unchanged(self):
        hn = network(
            ("conv61", 36, 4), ("conv80", 18, 80), ("conv64", 36, 80),
            ("conv77", 18, 4), ("conv94", 9, 80), ("conv91", 9, 4),
        )
        self.assertEqual(gen.class_layers(hn), ["conv64", "conv80", "conv94"])
        self.assertEqual(gen.alls_text(hn), (gen.ALLS_DIR / "yolo26n.alls").read_text())

    def test_other_names_take_the_clamp(self):
        hn = network(("conv70", 36, 80), ("conv86", 18, 80), ("conv99", 9, 80), ("conv1", 9, 4))
        clamped = [
            line for line in gen.alls_text(hn).splitlines()
            if line.startswith("quantization_param(")
        ]
        self.assertEqual(
            clamped,
            [
                f"quantization_param({name}, force_range_out=[-10.0, 10.0])"
                for name in ("conv70", "conv86", "conv99")
            ],
        )

    def test_a_network_without_three_class_outputs_is_refused(self):
        with self.assertRaises(ValueError):
            gen.class_layers(network(("conv64", 36, 80), ("conv80", 18, 80)))


if __name__ == "__main__":
    unittest.main()
