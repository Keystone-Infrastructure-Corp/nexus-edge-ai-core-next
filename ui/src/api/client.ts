// HTTP client with bearer auth + transparent 401 -> refresh -> retry-once.
//
// Auth flow (matches engine /api/v1/auth/* contract):
//   1. Every request reads access_token from the in-memory session.
//   2. On 401, we try POST /api/v1/auth/refresh ONCE. If that succeeds,
//      the original request is retried with the new access_token.
//      Requests that 401 while a refresh is in flight share it (the
//      refresh token is single-use: a second refresh with it is a replay
//      and the engine revokes the whole chain), and a 401 for a request
//      sent with an access token that has since been replaced retries
//      with the current one instead of rotating again. SPEC-114.
//   3. If refresh itself 401s, we clear the session and emit an event
//      that the AuthProvider picks up to bounce the user to /login.
//   4. A refresh that completes after logout or a different login is
//      discarded: it neither restores nor clears the session. A 401 for a
//      request from an ended session is neither refreshed nor retried.
//
// Multi-tab: each tab has its own copy of this module and so its own
// in-flight refresh. Two tabs refreshing the same token are a replay to
// the engine, which revokes the chain; there is no cross-tab coordination.
//
// We deliberately do NOT call the refresh endpoint pre-emptively on TTL
// expiry. Server time and client time can drift; 401-driven refresh is
// the correct trigger.
//
// 204 No Content is returned as `undefined`. Callers must type their
// return as `Promise<void>` for endpoints like POST /v1/auth/logout
// and POST /v1/auth/change-password.

import type { TokenResponse } from "@/api/types";

const BASE = "/api/v1";

// In-memory mirror of the session. Owned by AuthProvider; this module
// just reads/writes via setters so we don't introduce a React import
// in non-component code.
let currentAccessToken: string | null = null;
let currentRefreshToken: string | null = null;
let onSessionRotated: ((tokens: TokenResponse) => void) | null = null;
let onSessionCleared: (() => void) | null = null;
let pendingRefresh: { token: string | null; result: Promise<boolean> } | null = null;
// Bumped when logout or another login replaces the session; our own
// rotation keeps it, so a 401 can tell "same session" from "another one".
let sessionEpoch = 0;

export function configureClient(opts: {
  accessToken: string | null;
  refreshToken: string | null;
  onRotate: (tokens: TokenResponse) => void;
  onClear: () => void;
}) {
  setTokens(opts.accessToken, opts.refreshToken);
  onSessionRotated = opts.onRotate;
  onSessionCleared = opts.onClear;
}

export function setTokens(access: string | null, refresh: string | null) {
  if (refresh !== currentRefreshToken) sessionEpoch++;
  currentAccessToken = access;
  currentRefreshToken = refresh;
}

/** Returns the current in-memory access token, or null if logged out.
 *  Used by callers that need to attach the bearer token to a raw
 *  `fetch()` (e.g. binary streaming endpoints that can't use
 *  `api.get()` because they need access to the Response headers). */
export function getAccessToken(): string | null {
  return currentAccessToken;
}

export class ApiError extends Error {
  status: number;
  body: unknown;
  constructor(status: number, message: string, body?: unknown) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.body = body;
  }
}

export interface RequestOptions {
  method?: string;
  body?: unknown;
  headers?: Record<string, string>;
  signal?: AbortSignal;
  /** When true, do not auto-refresh on 401 (used by the refresh call itself). */
  skipRefresh?: boolean;
  /** When true, parse response as JPEG blob URL (for camera frames). */
  asBlob?: boolean;
  /** When set, query string is appended to the path. */
  query?: Record<string, string | number | boolean | undefined>;
}

function buildUrl(path: string, query?: RequestOptions["query"]): string {
  const url = path.startsWith("/api/v1/") ? path : `${BASE}${path}`;
  if (!query) return url;
  const params = new URLSearchParams();
  for (const [k, v] of Object.entries(query)) {
    if (v === undefined || v === null) continue;
    params.set(k, String(v));
  }
  const qs = params.toString();
  return qs ? `${url}?${qs}` : url;
}

async function doFetch<T>(path: string, opts: RequestOptions): Promise<T> {
  const headers: Record<string, string> = {
    Accept: "application/json",
    ...opts.headers,
  };
  if (opts.body !== undefined && !(opts.body instanceof FormData)) {
    headers["Content-Type"] = "application/json";
  }
  const sentAccessToken = headers.Authorization ? null : currentAccessToken;
  const sentEpoch = sessionEpoch;
  if (sentAccessToken) {
    headers.Authorization = `Bearer ${sentAccessToken}`;
  }

  const res = await fetch(buildUrl(path, opts.query), {
    method: opts.method ?? "GET",
    headers,
    body:
      opts.body === undefined
        ? undefined
        : opts.body instanceof FormData
          ? opts.body
          : JSON.stringify(opts.body),
    signal: opts.signal,
  });

  // A 401 from a session that has since ended is not ours to refresh or retry.
  if (res.status === 401 && !opts.skipRefresh && currentRefreshToken && sentEpoch === sessionEpoch) {
    const replacedSinceSent = sentAccessToken !== null && sentAccessToken !== currentAccessToken;
    const refreshed = replacedSinceSent || (await sharedRefresh());
    if (refreshed) {
      return doFetch<T>(path, { ...opts, skipRefresh: true });
    }
  }

  if (!res.ok) {
    let body: unknown = undefined;
    try {
      body = await res.json();
    } catch {
      // body wasn't JSON
    }
    const message =
      (body && typeof body === "object" && "error" in body
        ? String((body as { error: unknown }).error)
        : null) ?? `HTTP ${res.status}`;
    throw new ApiError(res.status, message, body);
  }

  if (res.status === 204) {
    return undefined as T;
  }

  if (opts.asBlob) {
    return (await res.blob()) as unknown as T;
  }

  const ct = res.headers.get("content-type") ?? "";
  if (ct.includes("application/json")) {
    return (await res.json()) as T;
  }
  return (await res.text()) as unknown as T;
}

function sharedRefresh(): Promise<boolean> {
  // Only requests of the same refresh token share; a new session starts its own.
  if (pendingRefresh?.token !== currentRefreshToken) {
    const entry = {
      token: currentRefreshToken,
      result: tryRefresh().finally(() => {
        if (pendingRefresh === entry) pendingRefresh = null;
      }),
    };
    pendingRefresh = entry;
  }
  return pendingRefresh.result;
}

async function tryRefresh(): Promise<boolean> {
  const sent = currentRefreshToken;
  if (!sent) return false;
  // Logout or another login replaced the session while we waited.
  const superseded = () => currentRefreshToken !== sent;
  try {
    const res = await fetch(`${BASE}/auth/refresh`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ refresh_token: sent }),
    });
    if (superseded()) return false;
    if (!res.ok) {
      // v0.1.36 — distinguish idle_expired from generic refresh
      // failure so the AuthProvider can show a friendlier toast
      // ("signed out after 20 min idle") instead of the generic
      // "session expired" copy.
      let code: string | null = null;
      try {
        const body = (await res.clone().json()) as { code?: unknown };
        if (typeof body.code === "string") code = body.code;
      } catch {
        // body wasn't JSON
      }
      // The body read is async; logout or another login may have landed.
      if (superseded()) return false;
      onSessionCleared?.();
      if (code === "idle_expired") {
        window.dispatchEvent(new CustomEvent("nexus:idle-expired"));
      }
      return false;
    }
    const tokens = (await res.json()) as TokenResponse;
    if (superseded()) return false;
    currentAccessToken = tokens.access_token;
    currentRefreshToken = tokens.refresh_token;
    onSessionRotated?.(tokens);
    return true;
  } catch {
    if (!superseded()) onSessionCleared?.();
    return false;
  }
}

export const api = {
  get: <T>(path: string, opts?: Omit<RequestOptions, "method" | "body">) =>
    doFetch<T>(path, { ...opts, method: "GET" }),
  post: <T>(path: string, body?: unknown, opts?: Omit<RequestOptions, "method" | "body">) =>
    doFetch<T>(path, { ...opts, method: "POST", body }),
  put: <T>(path: string, body?: unknown, opts?: Omit<RequestOptions, "method" | "body">) =>
    doFetch<T>(path, { ...opts, method: "PUT", body }),
  delete: <T = void>(path: string, opts?: Omit<RequestOptions, "method" | "body">) =>
    doFetch<T>(path, { ...opts, method: "DELETE" }),
};

/** Returns the absolute URL for a streaming endpoint (used by EventSource / video src). */
export function streamUrl(path: string, query?: RequestOptions["query"]): string {
  return buildUrl(path, query);
}
