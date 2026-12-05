// Countdowns use the server's clock: the API returns serverTime with each snapshot, and the
// client only adds the time elapsed locally since it received that snapshot. This avoids showing
// wrong lease or retry timers when the browser's clock is skewed.

export interface ServerClock {
  serverTimeMs: number;
  receivedAtMs: number;
}

export function serverNow(clock: ServerClock, localNowMs: number): number {
  return clock.serverTimeMs + (localNowMs - clock.receivedAtMs);
}

/** Milliseconds until {@code targetIso} by server time; negative if past; null if no target. */
export function remainingMs(targetIso: string | null, clock: ServerClock, localNowMs: number): number | null {
  if (!targetIso) return null;
  return Date.parse(targetIso) - serverNow(clock, localNowMs);
}

export function formatDuration(ms: number): string {
  const sign = ms < 0 ? "-" : "";
  const abs = Math.abs(ms);
  if (abs < 1000) return `${sign}${Math.round(abs)} ms`;
  if (abs < 60_000) return `${sign}${(abs / 1000).toFixed(1)} s`;
  const minutes = Math.floor(abs / 60_000);
  const seconds = Math.round((abs % 60_000) / 1000);
  return `${sign}${minutes} min ${seconds} s`;
}

export function formatTime(iso: string | null): string {
  if (!iso) return "–";
  const d = new Date(iso);
  return d.toLocaleTimeString(undefined, { hour12: false }) + "." + String(d.getMilliseconds()).padStart(3, "0");
}
