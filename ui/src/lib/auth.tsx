// AuthProvider \u2014 the single source of truth for the logged-in session.
//
// Storage:  localStorage["nexus_session"] (JSON serialised PersistedSession).
// In-memory: React state that mirrors localStorage so children re-render.
// Client:    on every mount the api/client module is wired with our setters
//            so its 401-driven refresh loop can rotate tokens without going
//            through React.
//
// 204 on POST /v1/auth/change-password: handled in <ChangePasswordForm>;
// we DO NOT call setSession on a 204 \u2014 the cached session already has
// what we need and the next request will exercise refresh naturally.

import { createContext, useCallback, useContext, useEffect, useMemo, useState } from "react";
import type { ReactNode } from "react";

import { configureClient, setTokens } from "@/api/client";
import type { AuthUser, TokenResponse } from "@/api/types";
import { useIdleLogout } from "@/lib/idle";

const STORAGE_KEY = "nexus_session";

export interface PersistedSession {
  access_token: string;
  refresh_token: string;
  access_expires_at: number;
  refresh_expires_at: number;
  user: AuthUser;
}

function loadSession(): PersistedSession | null {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as PersistedSession;
    if (
      typeof parsed.access_token === "string" &&
      typeof parsed.refresh_token === "string" &&
      parsed.user &&
      typeof parsed.user.username === "string"
    ) {
      return parsed;
    }
    return null;
  } catch {
    return null;
  }
}

function saveSession(s: PersistedSession | null) {
  if (s === null) {
    localStorage.removeItem(STORAGE_KEY);
  } else {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(s));
  }
}

function sessionFromTokens(t: TokenResponse): PersistedSession {
  const now = Date.now();
  return {
    access_token: t.access_token,
    refresh_token: t.refresh_token,
    access_expires_at: now + t.expires_in * 1000,
    refresh_expires_at: now + t.refresh_expires_in * 1000,
    user: t.user,
  };
}

interface AuthCtx {
  session: PersistedSession | null;
  setSessionFromTokens: (t: TokenResponse) => void;
  clearSession: () => void;
}

const Ctx = createContext<AuthCtx | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [session, setSession] = useState<PersistedSession | null>(() => loadSession());

  const setSessionFromTokens = useCallback((t: TokenResponse) => {
    const s = sessionFromTokens(t);
    // Hand the client the new session now, not on the next effect, so a
    // refresh still in flight for the old one is discarded (SPEC-114).
    setTokens(s.access_token, s.refresh_token);
    saveSession(s);
    setSession(s);
  }, []);

  const clearSession = useCallback(() => {
    setTokens(null, null);
    saveSession(null);
    setSession(null);
  }, []);

  // Idle / server-forced logout: clear the session AND hard-redirect so
  // the router's `_app` beforeLoad gate re-runs and lands the user on
  // /login. Clearing React state alone is NOT enough — the gate reads
  // localStorage at route-resolve time and won't re-run just because a
  // context value changed, so the current page (e.g. the live view)
  // would stay mounted. Mirrors the Sign-out button in <TopBar>.
  const endSessionAndRedirect = useCallback(() => {
    clearSession();
    window.location.assign("/");
  }, [clearSession]);

  // Wire the imperative HTTP client every time the session shape changes.
  // It captures the setters so the 401-refresh loop can rotate tokens
  // without going through React state mutation in the hot path.
  useEffect(() => {
    configureClient({
      accessToken: session?.access_token ?? null,
      refreshToken: session?.refresh_token ?? null,
      onRotate: (t) => setSessionFromTokens(t),
      // onClear fires only when the client gives up on a refresh
      // (idle timeout, refresh-token expiry, or a hard refresh
      // failure) — i.e. the session is terminally gone. Redirect so
      // the user lands on /login instead of staring at a stale page.
      onClear: () => endSessionAndRedirect(),
    });
  }, [session, setSessionFromTokens, endSessionAndRedirect]);

  // v0.1.36 — 20-minute client-side idle nudge. Server is the
  // authoritative gate; this just clears local state slightly
  // before the next refresh would have been refused so the UX
  // is a clean redirect to /login instead of a failed request.
  useIdleLogout(session !== null, endSessionAndRedirect);

  // Also listen for the global idle_expired event the api client
  // dispatches when the refresh endpoint returned the 401 first
  // (e.g. the user came back after a long lunch with a stale tab).
  useEffect(() => {
    const handler = () => endSessionAndRedirect();
    window.addEventListener("nexus:idle-expired", handler);
    return () => window.removeEventListener("nexus:idle-expired", handler);
  }, [endSessionAndRedirect]);

  const value = useMemo(
    () => ({ session, setSessionFromTokens, clearSession }),
    [session, setSessionFromTokens, clearSession],
  );

  return <Ctx.Provider value={value}>{children}</Ctx.Provider>;
}

// The hooks below are co-located with <AuthProvider> intentionally so
// the Context type doesn't have to be re-exported and re-imported.
// react-refresh wants component-only exports for full HMR; these hooks
// are stable enough that a manual page reload on auth changes is fine.
// eslint-disable-next-line react-refresh/only-export-components
export function useAuth() {
  const ctx = useContext(Ctx);
  if (!ctx) throw new Error("useAuth() must be used inside <AuthProvider>");
  return ctx;
}

// eslint-disable-next-line react-refresh/only-export-components
export function useSession() {
  return useAuth().session;
}

// eslint-disable-next-line react-refresh/only-export-components
export function useIsAdmin() {
  const s = useSession();
  return s?.user.role === "admin";
}

// The engine refuses camera writes from a viewer session (OperatorContext).
// eslint-disable-next-line react-refresh/only-export-components
export function useCanWriteCameras() {
  const role = useSession()?.user.role;
  return role === "admin" || role === "operator";
}
