import { describe, expect, it } from "vitest";

import { withCameraSize } from "@/lib/model-sizes";

describe("withCameraSize", () => {
  it("gives a yolo override the size its core needs", () => {
    expect(withCameraSize({ kind: "yolo", score_threshold: 0.4 }, "s")).toEqual({
      kind: "yolo",
      score_threshold: 0.4,
      size: "s",
    });
    // One saved before the core changed size.
    expect(withCameraSize({ kind: "yolo", size: "n" }, "s").size).toBe("s");
  });

  it("covers the other names of the same detector", () => {
    for (const kind of ["yolo26n", "closed_vocab"]) {
      expect(withCameraSize({ kind }, "s")).toEqual({ kind, size: "s" });
    }
  });

  it("keeps the saved size where a camera may choose", () => {
    expect(withCameraSize({ kind: "yolo", size: "s" }, undefined).size).toBe("s");
    expect(withCameraSize({ kind: "yolo" }, undefined)).toEqual({ kind: "yolo" });
  });

  it("drops the size when the kind has none", () => {
    expect(withCameraSize({ kind: "yolo_world", size: "s" }, "s")).toEqual({
      kind: "yolo_world",
    });
  });
});
