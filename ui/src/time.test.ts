import { describe, expect, it } from "vitest";
import { formatDuration, remainingMs } from "./time";

describe("remainingMs", () => {
  it("counts down with server time, ignoring the local clock's offset", () => {
    // Server says 12:00:00.000; the browser clock is 5 minutes ahead and 2 s have passed locally.
    const clock = { serverTimeMs: Date.parse("2026-01-01T12:00:00Z"), receivedAtMs: 1_000_000 + 300_000 };
    const lease = "2026-01-01T12:00:10Z";
    expect(remainingMs(lease, clock, 1_000_000 + 300_000 + 2_000)).toBe(8_000);
    expect(remainingMs(null, clock, 0)).toBeNull();
  });
});

describe("formatDuration", () => {
  it("formats short and long durations", () => {
    expect(formatDuration(250)).toBe("250 ms");
    expect(formatDuration(8_400)).toBe("8.4 s");
    expect(formatDuration(-1_500)).toBe("-1.5 s");
    expect(formatDuration(125_000)).toBe("2 min 5 s");
  });
});
