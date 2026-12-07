// @vitest-environment jsdom
//
// BUG-391: a failed sink-health read is an error, not "No sinks configured.";
// a refresh that fails after a good read says the cards may be stale.

import { onlineManager, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { AuthProvider } from "@/lib/auth";
import { DeliveryPage } from "@/pages/delivery";

const HEALTH = {
  windows: [{ label: "1h", secs: 3600 }],
  sinks: [{ sink_id: "webhook:foo", configured: true, counts: {} }],
};

type Answer = () => Response;
const ok = (body: unknown): Answer => () =>
  new Response(JSON.stringify(body), { status: 200, headers: { "content-type": "application/json" } });
const fail: Answer = () =>
  new Response(JSON.stringify({ error: "boom" }), { status: 500, headers: { "content-type": "application/json" } });

/** Only sink health is scripted; every other read 404s, which the page tolerates. */
function stubHealth(answers: Answer[]) {
  let i = 0;
  vi.stubGlobal(
    "fetch",
    vi.fn((input: RequestInfo | URL) => {
      const path = new URL(String(input), "http://engine").pathname;
      if (path === "/api/v1/admin/sinks/health") {
        return Promise.resolve(answers[Math.min(i++, answers.length - 1)]!());
      }
      return Promise.resolve(new Response(JSON.stringify({ error: "nf" }), { status: 404 }));
    }),
  );
}

function renderPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <AuthProvider>
        <DeliveryPage />
      </AuthProvider>
    </QueryClientProvider>,
  );
  return client;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("delivery page sink health reads", () => {
  it("does not report a failure while the first read is paused offline", async () => {
    onlineManager.setOnline(false);
    try {
      stubHealth([ok(HEALTH)]);
      renderPage();
      await screen.findByText("Sink health");
      expect(screen.queryByText(/could not load sink health/i)).toBeNull();
    } finally {
      onlineManager.setOnline(true);
    }
  });

  it("does not say No sinks configured when the read failed", async () => {
    stubHealth([fail]);
    renderPage();
    await screen.findByText(/could not load sink health/i);
    expect(screen.queryByText("No sinks configured.")).toBeNull();
  });

  it("says No sinks configured only for a successful empty read", async () => {
    stubHealth([ok({ windows: [], sinks: [] })]);
    renderPage();
    await screen.findByText("No sinks configured.");
    expect(screen.queryByText(/could not load sink health/i)).toBeNull();
  });

  it("labels the cards stale when a later refresh fails, and recovers", async () => {
    stubHealth([ok(HEALTH), fail, ok(HEALTH)]);
    const client = renderPage();
    await screen.findByText("webhook:foo");
    await client.refetchQueries({ queryKey: ["delivery", "sinks-health"] });
    const note = await screen.findByText(/showing the last successful read/i);
    expect(note.closest("[role=status]")).toBeTruthy();
    expect(screen.getByText("webhook:foo")).toBeTruthy();
    await client.refetchQueries({ queryKey: ["delivery", "sinks-health"] });
    await waitFor(() => expect(screen.queryByText(/showing the last successful read/i)).toBeNull());
  });

  it("labels an empty result stale when a refresh fails after a successful empty read", async () => {
    stubHealth([ok({ windows: [], sinks: [] }), fail]);
    const client = renderPage();
    await screen.findByText("No sinks configured.");
    await client.refetchQueries({ queryKey: ["delivery", "sinks-health"] });
    await screen.findByText(/could not refresh sink health/i);
  });
});
