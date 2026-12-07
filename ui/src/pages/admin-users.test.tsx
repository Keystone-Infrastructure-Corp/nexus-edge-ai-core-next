// @vitest-environment jsdom
//
// BUG-391: a failed users read is an error, not "No users."; a refresh that
// fails after a good read says the list may be stale.

import { onlineManager, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { AdminUsersPage } from "@/pages/admin-users";

const USER = {
  id: "u1",
  username: "alice",
  role: "viewer",
  disabled: false,
  locked: false,
  must_change_password: false,
  last_login_at: null,
  created_at: new Date().toISOString(),
  deleted_at: null,
};

function stub(answers: Array<() => Response | Promise<Response>>) {
  let i = 0;
  vi.stubGlobal(
    "fetch",
    vi.fn(() => Promise.resolve(answers[Math.min(i++, answers.length - 1)]!())),
  );
}
const ok = (body: unknown) => () =>
  new Response(JSON.stringify(body), { status: 200, headers: { "content-type": "application/json" } });
const fail = () => new Response(JSON.stringify({ error: "boom" }), { status: 500, headers: { "content-type": "application/json" } });

function renderPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <AdminUsersPage />
    </QueryClientProvider>,
  );
  return client;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("admin users page reads", () => {
  it("does not report a failure while the first read is paused offline", async () => {
    onlineManager.setOnline(false);
    try {
      stub([ok({ users: [USER] })]);
      renderPage();
      await screen.findByText("New user");
      expect(screen.queryByText(/could not load users/i)).toBeNull();
    } finally {
      onlineManager.setOnline(true);
    }
  });

  it("does not say No users when the read failed", async () => {
    stub([fail]);
    renderPage();
    await screen.findByText(/could not load users/i);
    expect(screen.queryByText("No users.")).toBeNull();
  });

  it("says No users only for a successful empty read", async () => {
    stub([ok({ users: [] })]);
    renderPage();
    await screen.findByText("No users.");
    expect(screen.queryByText(/could not load users/i)).toBeNull();
  });

  it("labels the list stale when a later refresh fails, and recovers", async () => {
    stub([ok({ users: [USER] }), fail, ok({ users: [USER] })]);
    const client = renderPage();
    await screen.findByText("alice");
    await client.refetchQueries({ queryKey: ["admin", "users"] });
    const note = await screen.findByText(/showing the last successful read/i);
    expect(note.closest("[role=status]")).toBeTruthy();
    expect(screen.getByText("alice")).toBeTruthy();
    await client.refetchQueries({ queryKey: ["admin", "users"] });
    await waitFor(() => expect(screen.queryByText(/showing the last successful read/i)).toBeNull());
    expect(screen.getByText("alice")).toBeTruthy();
  });

  it("labels an empty list stale when a refresh fails after a successful empty read", async () => {
    stub([ok({ users: [] }), fail]);
    const client = renderPage();
    await screen.findByText("No users.");
    await client.refetchQueries({ queryKey: ["admin", "users"] });
    await screen.findByText(/could not refresh users/i);
  });
});
