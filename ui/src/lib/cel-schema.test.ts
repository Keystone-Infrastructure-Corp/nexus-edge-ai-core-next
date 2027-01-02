// @vitest-environment jsdom
//
// SPEC-250: the rule help and templates must say what the engine evaluates.
// The engine side is `now_to_cel` and `BOX_KEYS` in
// crates/nexus-rules/src/lib.rs and `motion.dwell_seconds` in
// crates/nexus-tracker/src/annotator.rs.

import { snippetCompletion } from "@codemirror/autocomplete";
import { EditorState } from "@codemirror/state";
import { EditorView } from "@codemirror/view";
import { CompletionContext } from "@codemirror/autocomplete";
import { describe, expect, it } from "vitest";

import { makeCelCompletionSource } from "@/lib/cel-completion";

import {
  ATTRIBUTE_KEYS,
  CEL_SNIPPETS,
  CEL_VARIABLES,
  OBJECT_TYPES,
  type CelSnippet,
} from "@/lib/cel-schema";

const prop = (type: string, name: string) =>
  OBJECT_TYPES[type]?.properties.find((p) => p.name === name);
const snippet = (label: string) => CEL_SNIPPETS.find((s) => s.label === label);

// Picks the template the way the editor's completion list does
// (`snippetCompletion` in cel-completion.ts) and returns the inserted text.
function insert(s: CelSnippet): string {
  const view = new EditorView({ state: EditorState.create({ doc: "" }) });
  const completion = snippetCompletion(s.template, { label: s.label });
  (completion.apply as (v: EditorView, c: typeof completion, from: number, to: number) => void)(
    view,
    completion,
    0,
    0,
  );
  const text = view.state.doc.toString();
  view.destroy();
  return text;
}

describe("now", () => {
  it("describes hour and day_of_week as UTC, weekdays 1 Monday to 7 Sunday", () => {
    expect(prop("Now", "hour")?.doc).toMatch(/UTC.*0.23/);
    expect(prop("Now", "day_of_week")?.doc).toMatch(/UTC.*1.*Monday.*7.*Sunday/);
    expect(CEL_VARIABLES.find((v) => v.name === "now")?.doc).toMatch(/UTC/);
  });

  it("lists the local pair in the delivery settings' time zone", () => {
    expect(prop("Now", "local_hour")?.doc).toMatch(/delivery settings' time zone/);
    expect(prop("Now", "local_day_of_week")?.doc).toMatch(
      /delivery settings' time zone.*1.*Monday.*7.*Sunday/,
    );
  });
});

describe("box", () => {
  it("has the engine's keys", () => {
    expect(OBJECT_TYPES.Box?.properties.map((p) => p.name)).toEqual([
      "x1",
      "y1",
      "x2",
      "y2",
      "width",
      "height",
    ]);
  });

  it("is in pixels of the analysis frame, 512 by 288 by default", () => {
    expect(prop("Object", "box")?.doc).toMatch(/analysis frame.*512 by 288 by default/);
  });
});

describe("dwell", () => {
  it("counts from first seen, moving or not", () => {
    const dwell = ATTRIBUTE_KEYS.motion.find((k) => k.name === "motion.dwell_seconds");
    expect(dwell?.doc).toMatch(/first seen.*moving or not/);
    expect(snippet("loitering")?.detail).toMatch(/first seen.*moving or not/);
  });
});

describe("templates", () => {
  it("weekend activity matches Saturday and Sunday in local time", () => {
    expect(snippet("weekend activity")?.template).toBe("now.local_day_of_week >= 6");
  });

  // A `${22}` placeholder is an empty numbered tab stop to CodeMirror, so a
  // picked template lost its numbers.
  it.each([
    ["person · high confidence", "object.label == 'person' && object.confidence >= 0.7"],
    ["loitering", "object.attributes['motion.dwell_seconds'] >= 30"],
    ["crowd forming", "object.attributes['group.size'] >= 3"],
    ["after hours", "now.local_hour >= 22 || now.local_hour < 6"],
    ["weekend activity", "now.local_day_of_week >= 6"],
    ["specific camera", "camera.id == ''"],
  ])("%s inserts %s", (label, text) => {
    const s = snippet(label);
    expect(s).toBeDefined();
    expect(insert(s!)).toBe(text);
  });
});

// SPEC-255: the rule help publishes the plate list hold. The engine side is
// the plate list state the rule engine reads.
describe("plate_list", () => {
  // `object.attributes[` reads the `motion` catalog, so the keys live there.
  const key = (name: string) => ATTRIBUTE_KEYS.motion.find((k) => k.name === name);

  it("lists its five states and publishes the hold", () => {
    const k = key("plate_list");
    expect(k?.type).toBe("string");
    expect(k?.enumValues).toEqual(["pending", "allow", "watch", "unlisted", "unreadable"]);
    expect(k?.doc).toContain("2 s");
    expect(k?.doc).toContain("12 s");
    expect(key("plate_list_possible")?.type).toBe("bool");
  });

  it("completes inside the brackets with no dot in the key", async () => {
    const doc = "object.attributes['pl";
    const state = EditorState.create({ doc });
    const res = await makeCelCompletionSource()(new CompletionContext(state, doc.length, true));
    const o = res?.options.find((x) => x.label === "plate_list");
    expect(o?.apply).toBe("plate_list']");
  });
});
