// SPEC-114 / BUG-389: requests that 401 together share one refresh, a late
// 401 from an older access token reuses the newer one, and a refresh that
// lands after logout or a different login never restores the old session.
// The mock refresh endpoint is single-use, like the engine's.

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { api, ApiError, configureClient, getAccessToken, setTokens } from "@/api/client";

interface Gate {
  promise: Promise<void>;
  open: () => void;
}

function gate(): Gate {
  let open!: () => void;
  const promise = new Promise<void>((r) => (open = r));
  return { promise, open };
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function tokens(n: number) {
  return {
    access_token: `A${n}`,
    refresh_token: `R${n}`,
    expires_in: 900,
    refresh_expires_in: 2_592_000,
    user: { id: "1", username: "admin", role: "admin" as const, force_password_reset: false },
  };
}

const onRotate = vi.fn();
const onClear = vi.fn();
let refreshes: string[];
let gates: Map<string, Gate>;
// Server state: the access token the API accepts and the one refresh token
// it will rotate. The client starts with A1/R1 and A1 has expired.
let acceptedAccess: string;
let acceptedRefresh: string | null;
let generation: number;

function hold(key: string): Gate {
  const g = gate();
  gates.set(key, g);
  return g;
}

async function server(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
  const url = String(input);
  let key: string;
  let answer: () => Response;
  if (url === "/api/v1/auth/refresh") {
    const sent = JSON.parse(String(init?.body)).refresh_token as string;
    refreshes.push(sent);
    key = "refresh";
    if (sent === acceptedRefresh) {
      const t = tokens(++generation);
      acceptedAccess = t.access_token;
      acceptedRefresh = t.refresh_token;
      answer = () => json(t);
    } else {
      answer = () => json({ error: "invalid_credentials" }, 401);
    }
  } else {
    const bearer = (init?.headers as Record<string, string>).Authorization ?? "";
    key = `${bearer} ${url}`;
    // Decide at arrival, answer when the gate opens: a held 401 is a
    // response the server already sent for the token it was given.
    const ok = bearer === `Bearer ${acceptedAccess}`;
    answer = () => (ok ? json({ ok: url }) : json({ error: "unauthorized" }, 401));
  }
  const g = gates.get(key);
  if (g) {
    gates.delete(key);
    await g.promise;
  }
  if (init?.signal?.aborted) throw new DOMException("aborted", "AbortError");
  return answer();
}

// Lets every pending promise chain settle.
const settle = () => new Promise((r) => setTimeout(r, 0));

beforeEach(() => {
  refreshes = [];
  gates = new Map();
  acceptedAccess = "";
  acceptedRefresh = "R1";
  generation = 1;
  onRotate.mockReset();
  onClear.mockReset();
  vi.stubGlobal("fetch", vi.fn(server));
  configureClient({ accessToken: "A1", refreshToken: "R1", onRotate, onClear });
});

afterEach(async () => {
  await settle();
  vi.unstubAllGlobals();
});

describe("401 refresh", () => {
  it("concurrent 401s share one refresh", async () => {
    const a = hold("Bearer A1 /api/v1/a");
    const b = hold("Bearer A1 /api/v1/b");
    const pa = api.get("/a");
    const pb = api.get("/b");
    await settle();
    a.open();
    b.open();

    await expect(Promise.all([pa, pb])).resolves.toEqual([
      { ok: "/api/v1/a" },
      { ok: "/api/v1/b" },
    ]);
    expect(refreshes).toEqual(["R1"]);
    expect(onRotate).toHaveBeenCalledTimes(1);
    expect(onClear).not.toHaveBeenCalled();
    expect(getAccessToken()).toBe("A2");
  });

  it("a delayed 401 from the old access token reuses the new one", async () => {
    const late = hold("Bearer A1 /api/v1/late");
    const pLate = api.get("/late");
    await settle();
    await expect(api.get("/first")).resolves.toEqual({ ok: "/api/v1/first" });
    late.open();

    await expect(pLate).resolves.toEqual({ ok: "/api/v1/late" });
    expect(refreshes).toEqual(["R1"]);
    expect(onClear).not.toHaveBeenCalled();
  });

  it("a failed refresh clears once and retries nothing", async () => {
    acceptedRefresh = null;
    const results = await Promise.allSettled([api.get("/a"), api.get("/b")]);

    for (const r of results) {
      expect(r.status).toBe("rejected");
      expect((r as PromiseRejectedResult).reason).toBeInstanceOf(ApiError);
      expect(((r as PromiseRejectedResult).reason as ApiError).status).toBe(401);
    }
    expect(refreshes).toEqual(["R1"]);
    expect(onClear).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledTimes(3);
  });

  it("an aborted request does not cause another rotation", async () => {
    const ctrl = new AbortController();
    const refresh = hold("refresh");
    const pa = api.get("/a", { signal: ctrl.signal });
    const pb = api.get("/b");
    await settle();
    ctrl.abort();
    refresh.open();

    await expect(pa).rejects.toThrow(/abort/i);
    await expect(pb).resolves.toEqual({ ok: "/api/v1/b" });
    expect(refreshes).toEqual(["R1"]);
    expect(onClear).not.toHaveBeenCalled();
  });

  it("late refresh cannot restore a logged-out session", async () => {
    const refresh = hold("refresh");
    const pa = api.get("/a");
    await settle();
    setTokens(null, null); // logout
    refresh.open();

    await expect(pa).rejects.toBeInstanceOf(ApiError);
    expect(onRotate).not.toHaveBeenCalled();
    expect(onClear).not.toHaveBeenCalled();
    expect(getAccessToken()).toBeNull();
  });

  it("late refresh cannot replace a different login", async () => {
    const refresh = hold("refresh");
    const pa = api.get("/a");
    await settle();
    setTokens("B1", "S1"); // another login
    refresh.open();

    await expect(pa).rejects.toBeInstanceOf(ApiError);
    expect(onRotate).not.toHaveBeenCalled();
    expect(onClear).not.toHaveBeenCalled();
    expect(getAccessToken()).toBe("B1");
  });

  it("a failed refresh whose body parses after another login keeps that login", async () => {
    const parse = gate();
    const failed = json({ error: "invalid_credentials" }, 401);
    // The failure response arrives first; its body is still being read when
    // the user signs in again.
    failed.clone = () =>
      ({ json: () => parse.promise.then(() => ({ code: "idle_expired" })) }) as unknown as Response;
    vi.mocked(fetch).mockImplementation(async (input, init) =>
      String(input) === "/api/v1/auth/refresh" ? failed : server(input, init),
    );
    const idle = vi.fn();
    const events = new EventTarget();
    events.addEventListener("nexus:idle-expired", idle);
    vi.stubGlobal("window", events);
    const pa = api.get("/a");
    await settle();
    setTokens("B1", "S1"); // another login
    parse.open();

    await expect(pa).rejects.toBeInstanceOf(ApiError);
    expect(onClear).not.toHaveBeenCalled();
    expect(idle).not.toHaveBeenCalled();
    expect(getAccessToken()).toBe("B1");
  });

  it("a new session does not join the old session's pending refresh", async () => {
    const refresh = hold("refresh");
    const pa = api.get("/a");
    await settle();
    setTokens("B1", "S1"); // another login, whose access token has expired
    acceptedAccess = "";
    acceptedRefresh = "S1";
    const pb = api.get("/b");
    await settle();
    refresh.open();

    await expect(pb).resolves.toEqual({ ok: "/api/v1/b" });
    await expect(pa).rejects.toBeInstanceOf(ApiError);
    expect(refreshes).toEqual(["R1", "S1"]);
    expect(onRotate).toHaveBeenCalledTimes(1);
    expect(getAccessToken()).toBe("A3");
  });

  it("a late 401 from a previous session is not retried with the new one", async () => {
    const late = hold("Bearer A1 /api/v1/late");
    const pLate = api.get("/late");
    await settle();
    setTokens("B1", "S1"); // logout, then another user signs in
    acceptedAccess = "B1";
    late.open();

    await expect(pLate).rejects.toBeInstanceOf(ApiError);
    expect(refreshes).toEqual([]);
    expect(fetch).toHaveBeenCalledTimes(1);
  });
});
