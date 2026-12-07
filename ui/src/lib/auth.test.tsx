// @vitest-environment jsdom
//
// SPEC-114 / BUG-389: logout and login hand the API client the new session
// synchronously, before React's effect re-runs, so a refresh still in
// flight for the old session sees it was superseded and is discarded.

import { act, render } from "@testing-library/react";
import { expect, it, vi } from "vitest";

import { getAccessToken } from "@/api/client";
import { AuthProvider, useAuth } from "@/lib/auth";

const user = { id: "1", username: "admin", role: "admin" as const, force_password_reset: false };

it("login and logout update the client before effects run", () => {
  // Node 26 (seen locally) ships a global localStorage that shadows
  // jsdom's and is unusable without --localstorage-file; CI's Node 22
  // has none.
  const saved = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    getItem: (k: string) => saved.get(k) ?? null,
    setItem: (k: string, v: string) => saved.set(k, v),
    removeItem: (k: string) => saved.delete(k),
  });
  localStorage.setItem(
    "nexus_session",
    JSON.stringify({
      access_token: "A1",
      refresh_token: "R1",
      access_expires_at: 0,
      refresh_expires_at: 0,
      user,
    }),
  );
  let auth!: ReturnType<typeof useAuth>;
  function Probe() {
    auth = useAuth();
    return null;
  }
  render(
    <AuthProvider>
      <Probe />
    </AuthProvider>,
  );
  expect(getAccessToken()).toBe("A1");

  // Effects flush when act() returns; check inside it.
  act(() => {
    auth.setSessionFromTokens({
      access_token: "B1",
      refresh_token: "S1",
      expires_in: 900,
      refresh_expires_in: 2_592_000,
      user,
    });
    expect(getAccessToken()).toBe("B1");
  });
  act(() => {
    auth.clearSession();
    expect(getAccessToken()).toBeNull();
  });
  vi.unstubAllGlobals();
});
