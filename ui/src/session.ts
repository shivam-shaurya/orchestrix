import { api, ApiError } from "./api";
import type { DemoSession } from "./types";

// A demo session is a quota holder, not an identity: the id lives in sessionStorage for this tab,
// and is recreated if the server says it expired (401). The server enforces every limit.

const KEY = "orchestrix.demoSession";
let pending: Promise<DemoSession> | null = null;

async function fresh(): Promise<DemoSession> {
  const s = await api.createSession();
  sessionStorage.setItem(KEY, s.sessionId);
  return s;
}

/** The current session, created on first use. */
export function currentSession(): Promise<DemoSession> {
  if (pending) return pending;
  const stored = sessionStorage.getItem(KEY);
  pending = (stored ? api.session(stored).catch((e: unknown) => (e instanceof ApiError && e.status === 401 || e instanceof ApiError && e.status === 404 ? fresh() : Promise.reject(e))) : fresh())
    .finally(() => {
      pending = null;
    });
  return pending;
}

/** Runs {@code action} with the session id, recreating the session once if it expired. */
export async function withSession<T>(action: (sessionId: string) => Promise<T>): Promise<T> {
  const s = await currentSession();
  try {
    return await action(s.sessionId);
  } catch (e) {
    if (e instanceof ApiError && e.status === 401) {
      sessionStorage.removeItem(KEY);
      const again = await currentSession();
      return action(again.sessionId);
    }
    throw e;
  }
}
