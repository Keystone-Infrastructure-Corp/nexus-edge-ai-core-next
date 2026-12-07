// @vitest-environment jsdom
//
// BUG-390: a live event must not claim to be an alert. Its disposition is the
// stored one (or the one the stream carries from the store); an event nobody
// has classified yet is shown as such and is neither an alert nor audit-only.

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { EventsPage } from "@/pages/events";

function event(id: string, label: string, extra: Record<string, unknown> = {}) {
  return {
    event_id: id,
    camera_id: 1,
    rule_id: "rule-1",
    track_id: null,
    label,
    severity: "low",
    bbox: null,
    frame_id: 1,
    captured_at: new Date().toISOString(),
    trace_id: `trace-${id}`,
    artifacts: {},
    context: {},
    frame_w: 0,
    frame_h: 0,
    ...extra,
  };
}

let sources: FakeEventSource[] = [];
class FakeEventSource {
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  constructor() {
    sources.push(this);
    queueMicrotask(() => this.onopen?.());
  }
  close() {}
}

function stubStored(rows: unknown[], failFrom = Infinity) {
  let calls = 0;
  vi.stubGlobal(
    "fetch",
    vi.fn((input: RequestInfo | URL) => {
      const path = new URL(String(input), "http://engine").pathname;
      const isList = path === "/api/v1/events";
      const failing = isList && calls++ >= failFrom;
      const body = failing ? { error: "boom" } : isList ? rows : { error: "not stubbed" };
      return Promise.resolve(
        new Response(JSON.stringify(body), {
          status: failing ? 500 : isList ? 200 : 404,
          headers: { "content-type": "application/json" },
        }),
      );
    }),
  );
}

function renderEvents() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <EventsPage />
    </QueryClientProvider>,
  );
  return client;
}

async function stream(payload: unknown) {
  await waitFor(() => expect(sources.length).toBeGreaterThan(0));
  act(() => sources[0]!.onmessage?.({ data: JSON.stringify(payload) }));
}

const row = (label: string) => screen.getByText(label).closest("tr") as HTMLElement;
const show = (name: string) => fireEvent.click(screen.getByRole("button", { name }));

beforeEach(() => {
  sources = [];
  vi.stubGlobal("EventSource", FakeEventSource);
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("events page live disposition", () => {
  it("keeps a stored audit-only event audit-only when it also streams live", async () => {
    stubStored([event("e1", "off-hours person", { alerted: false })]);
    renderEvents();
    await screen.findByText("off-hours person");
    await stream(event("e1", "off-hours person"));
    expect(within(row("off-hours person")).getByText("Audit only")).toBeTruthy();
    show("Alerts");
    expect(screen.queryByText("off-hours person")).toBeNull();
    show("Audit only");
    expect(screen.getByText("off-hours person")).toBeTruthy();
  });

  it("lets the stored disposition beat a live alerted=true", async () => {
    stubStored([event("e1", "off-hours person", { alerted: false })]);
    renderEvents();
    await screen.findByText("off-hours person");
    await stream(event("e1", "off-hours person", { alerted: true }));
    expect(within(row("off-hours person")).getByText("Audit only")).toBeTruthy();
  });

  it("uses the disposition the stream carries for an event not yet listed", async () => {
    stubStored([]);
    renderEvents();
    await stream(event("e2", "streamed audit", { alerted: false }));
    await screen.findByText("streamed audit");
    expect(within(row("streamed audit")).getByText("Audit only")).toBeTruthy();
    show("Alerts");
    expect(screen.queryByText("streamed audit")).toBeNull();
  });

  it("shows an unclassified live event as unclassified, not as an alert", async () => {
    stubStored([]);
    renderEvents();
    await stream(event("e3", "unclassified person"));
    await screen.findByText("unclassified person");
    expect(within(row("unclassified person")).getByText("Classifying")).toBeTruthy();
    show("Alerts");
    expect(screen.queryByText("unclassified person")).toBeNull();
    show("Audit only");
    expect(screen.queryByText("unclassified person")).toBeNull();
  });

  it("keeps one row for duplicate live arrivals", async () => {
    stubStored([]);
    renderEvents();
    await stream(event("e4", "dup", { alerted: true }));
    await stream(event("e4", "dup", { alerted: true }));
    await screen.findByText("dup");
    expect(screen.getAllByText("dup")).toHaveLength(1);
  });

  it("says the list failed instead of reporting no matching events", async () => {
    stubStored([], 0);
    renderEvents();
    const err = await screen.findByText(/could not load events/i);
    expect(err.closest("[role=alert]")).toBeTruthy();
    expect(screen.queryByText(/No events match/)).toBeNull();
  });

  it("keeps events under a status notice when a later refresh fails", async () => {
    stubStored([event("e1", "kept person", { alerted: true })], 1);
    const client = renderEvents();
    await screen.findByText("kept person");
    await client.refetchQueries({ queryKey: ["events", "list", 200] });
    const note = await screen.findByText(/showing the last successful read/i);
    expect(note.closest("[role=status]")).toBeTruthy();
    expect(screen.getByText("kept person")).toBeTruthy();
  });

  it("labels an empty list stale when a refresh fails after a successful empty read", async () => {
    stubStored([], 1);
    const client = renderEvents();
    await screen.findByText(/No events match/);
    await client.refetchQueries({ queryKey: ["events", "list", 200] });
    await screen.findByText(/could not refresh events/i);
  });
});
