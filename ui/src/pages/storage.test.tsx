// @vitest-environment jsdom
//
// SPEC-204: the Metered connection switch on the cold replica card.

import "@testing-library/jest-dom/vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { StorageResponse } from "@/api/types";
import { AuthProvider } from "@/lib/auth";
import { StoragePage } from "@/pages/storage";

const NOW = "2026-12-24T00:00:00Z";
const backend = (handle: string, kind: string) => ({
  handle,
  kind,
  config: {},
  created_at: NOW,
  updated_at: NOW,
});

/** The cloud row comes from the store, so it is listed with the tunnel down. */
function storage(handle: string, selection: "all" | "rule_matches"): StorageResponse {
  return {
    hot: {
      recorder_kind: "stub",
      panic: false,
      clips_dir: "/var/clips",
      fs_total_bytes: 100,
      fs_used_bytes: 10,
      fs_free_bytes: 90,
      free_pct: 90,
      watermark_state: "ok",
      watermark_low_pct: 5,
      watermark_panic_pct: 2,
      per_camera: [],
    },
    cold: {
      handle,
      kind: "unknown",
      throttle_bps: 2048,
      updated_at: NOW,
      pending_count: 0,
      replicated_count: 0,
      cold_only_count: 0,
      lifetime_uploaded_bytes: 0,
      health: { status: "not_registered" },
      upload_selection: selection,
      upload_all_since: null,
      held_count: 0,
      held_bytes: 0,
    },
    backends: [backend("cloud", "azure_blob"), backend("vault", "lan")],
    cold_only_count: 0,
    usb: { attached: [], preferred_label: null, preferred_active: false },
  } as StorageResponse;
}

let puts: unknown[] = [];

/** `hold` keeps the PUT in flight until it resolves. */
function stub(view: StorageResponse, hold: Promise<void> = Promise.resolve()) {
  vi.stubGlobal(
    "fetch",
    vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const path = new URL(String(input), "http://engine").pathname;
      const json = (body: unknown) =>
        new Response(JSON.stringify(body), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      if (path === "/api/v1/storage") return Promise.resolve(json(view));
      if (path === "/api/v1/admin/storage/cold" && init?.method === "PUT") {
        const body = JSON.parse(String(init.body));
        puts.push(body);
        return hold.then(() => json(body));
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
        <StoragePage />
      </AuthProvider>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  puts = [];
  // A Map, as in auth.test.tsx: Node 26 shadows jsdom's localStorage.
  const saved = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    getItem: (k: string) => saved.get(k) ?? null,
    setItem: (k: string, v: string) => saved.set(k, v),
    removeItem: (k: string) => saved.delete(k),
  });
  const far = Date.now() + 3_600_000;
  localStorage.setItem(
    "nexus_session",
    JSON.stringify({
      access_token: "a",
      refresh_token: "r",
      access_expires_at: far,
      refresh_expires_at: far,
      user: { id: "1", username: "admin", role: "admin", force_password_reset: false },
    }),
  );
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("Metered connection switch", () => {
  it("turns on with the current handle and throttle", async () => {
    stub(storage("cloud", "all"));
    renderPage();
    const sw = await screen.findByRole("switch", { name: "Metered connection" });
    expect(sw).not.toBeChecked();
    expect(sw).toBeEnabled();

    fireEvent.click(sw);
    await waitFor(() => expect(puts).toHaveLength(1));
    expect(puts[0]).toEqual({
      handle: "cloud",
      throttle_bps: 2048,
      upload_selection: "rule_matches",
    });
  });

  it("turns off with all and explains what is held while on", async () => {
    stub(storage("cloud", "rule_matches"));
    renderPage();
    const sw = await screen.findByRole("switch", { name: "Metered connection" });
    expect(sw).toBeChecked();
    expect(sw).toHaveAccessibleDescription(
      "Only clips with a rule match, and the clip before and after each, upload. Other clips stay on this core and can be fetched on request.",
    );

    fireEvent.click(sw);
    await waitFor(() => expect(puts).toHaveLength(1));
    expect(puts[0]).toEqual({ handle: "cloud", throttle_bps: 2048, upload_selection: "all" });
  });

  it("locks the backend select while its save is in flight", async () => {
    let release = () => {};
    stub(
      storage("cloud", "all"),
      new Promise<void>((r) => (release = r)),
    );
    renderPage();
    const sw = await screen.findByRole("switch", { name: "Metered connection" });
    const select = screen.getByDisplayValue("cloud (azure_blob)");
    expect(select).toBeEnabled();

    // The save resends the old handle, so a backend change made meanwhile would be undone.
    fireEvent.click(sw);
    await waitFor(() => expect(puts).toHaveLength(1));
    expect(select).toBeDisabled();

    release();
    await waitFor(() => expect(select).toBeEnabled());
  });

  // SPEC-249: a backend change stores `all`, so it ends metered mode.
  const ENDS_METERED =
    "Changing the backend turns Metered connection off. Every new clip will be copied to the new backend. Continue?";

  it("changing the backend while metered asks first, and cancelling changes nothing", async () => {
    stub(storage("cloud", "rule_matches"));
    const confirm = vi.fn(() => false);
    vi.stubGlobal("confirm", confirm);
    renderPage();
    await screen.findByRole("switch", { name: "Metered connection" });
    const select = screen.getByDisplayValue("cloud (azure_blob)");

    fireEvent.change(select, { target: { value: "vault" } });
    expect(confirm).toHaveBeenCalledWith(ENDS_METERED);
    await new Promise((r) => setTimeout(r, 0));
    expect(puts).toHaveLength(0);
    expect(select).toHaveValue("cloud");
  });

  it("choosing disabled while metered asks with its own wording, and cancelling changes nothing", async () => {
    stub(storage("cloud", "rule_matches"));
    const confirm = vi.fn(() => false);
    vi.stubGlobal("confirm", confirm);
    renderPage();
    await screen.findByRole("switch", { name: "Metered connection" });
    const select = screen.getByDisplayValue("cloud (azure_blob)");

    fireEvent.change(select, { target: { value: "" } });
    expect(confirm).toHaveBeenCalledWith(
      "Turning the backend off also turns Metered connection off. Continue?",
    );
    await new Promise((r) => setTimeout(r, 0));
    expect(puts).toHaveLength(0);
    expect(select).toHaveValue("cloud");
  });

  it("accepting sends the change", async () => {
    stub(storage("cloud", "rule_matches"));
    vi.stubGlobal("confirm", vi.fn(() => true));
    renderPage();
    await screen.findByRole("switch", { name: "Metered connection" });

    fireEvent.change(screen.getByDisplayValue("cloud (azure_blob)"), {
      target: { value: "vault" },
    });
    await waitFor(() => expect(puts).toHaveLength(1));
    expect(puts[0]).toEqual({ handle: "vault", throttle_bps: 2048 });
  });

  it("changing the backend while not metered does not ask", async () => {
    stub(storage("cloud", "all"));
    const confirm = vi.fn(() => false);
    vi.stubGlobal("confirm", confirm);
    renderPage();
    await screen.findByRole("switch", { name: "Metered connection" });

    fireEvent.change(screen.getByDisplayValue("cloud (azure_blob)"), {
      target: { value: "vault" },
    });
    await waitFor(() => expect(puts).toHaveLength(1));
    expect(confirm).not.toHaveBeenCalled();
  });

  function signInAsViewer() {
    const session = JSON.parse(localStorage.getItem("nexus_session")!);
    session.user.role = "viewer";
    localStorage.setItem("nexus_session", JSON.stringify(session));
  }

  it("a viewer is told only an admin can change this", async () => {
    signInAsViewer();
    stub(storage("cloud", "all"));
    renderPage();
    const sw = await screen.findByRole("switch", { name: "Metered connection" });
    expect(sw).toBeDisabled();
    expect(sw).toHaveAccessibleDescription("Only an admin can change this.");
  });

  it("a viewer on a metered core still reads what the switch does", async () => {
    signInAsViewer();
    stub(storage("cloud", "rule_matches"));
    renderPage();
    const sw = await screen.findByRole("switch", { name: "Metered connection" });
    expect(sw).toBeDisabled();
    expect(sw).toHaveAccessibleDescription(
      "Only clips with a rule match, and the clip before and after each, upload. Other clips stay on this core and can be fetched on request. Only an admin can change this.",
    );
  });

  it("is disabled for any backend other than the cloud one", async () => {
    stub(storage("vault", "all"));
    renderPage();
    const sw = await screen.findByRole("switch", { name: "Metered connection" });
    expect(sw).toBeDisabled();
    expect(sw).toHaveAccessibleDescription("Available when the cloud is the active backend.");
  });
});

// SPEC-249: the cloud tunnel owns the `cloud` backend row.
describe("Reserved cloud backend", () => {
  it("the cloud backend row has no edit or delete button", async () => {
    stub(storage("cloud", "all"));
    renderPage();
    const cloudRow = (await screen.findByText("cloud", { selector: "td" })).closest("tr")!;
    const vaultRow = screen.getByText("vault", { selector: "td" }).closest("tr")!;
    expect(within(cloudRow).queryAllByRole("button")).toHaveLength(0);
    expect(within(vaultRow).getAllByRole("button")).toHaveLength(2);
  });

  it("a row named cloud of another kind has no edit or delete button", async () => {
    const view = storage("vault", "all");
    view.backends = [backend("cloud", "lan"), backend("vault", "lan")];
    stub(view);
    renderPage();
    const cloudRow = (await screen.findByText("cloud", { selector: "td" })).closest("tr")!;
    expect(within(cloudRow).queryAllByRole("button")).toHaveLength(0);
  });

  it("a new backend cannot be named cloud", async () => {
    const view = storage("vault", "all");
    view.backends = [backend("vault", "lan")];
    stub(view);
    renderPage();
    fireEvent.click(await screen.findByRole("button", { name: "Add backend" }));
    fireEvent.change(screen.getByLabelText("Handle"), { target: { value: "cloud" } });
    fireEvent.change(screen.getByLabelText("Root path"), { target: { value: "/mnt/x" } });
    fireEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(await screen.findByText('Handle "cloud" is reserved.')).toBeInTheDocument();
  });
});
