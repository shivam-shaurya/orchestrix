import { describe, expect, it } from "vitest";
import { lastSeq, mergeEvents } from "./events";
import type { WorkflowEvent } from "./types";

const e = (seq: number, type = "TASK_READY"): WorkflowEvent => ({ seq, type, taskKey: null, detail: null, at: "2026-01-01T00:00:00Z" });

describe("mergeEvents", () => {
  it("drops duplicates delivered again after a reconnect", () => {
    const first = mergeEvents([], [e(1), e(2), e(3)]);
    const again = mergeEvents(first.events, [e(3), e(4)]);
    expect(again.events.map((x) => x.seq)).toEqual([1, 2, 3, 4]);
    expect(again.hasGap).toBe(false);
  });

  it("orders out-of-order input and reports gaps", () => {
    const merged = mergeEvents([e(1)], [e(4), e(3)]);
    expect(merged.events.map((x) => x.seq)).toEqual([1, 3, 4]);
    expect(merged.hasGap).toBe(true);
    expect(mergeEvents(merged.events, [e(2)]).hasGap).toBe(false);
  });

  it("keeps the first copy of an event", () => {
    const merged = mergeEvents([e(1, "RUN_STARTED")], [e(1, "OTHER")]);
    expect(merged.events[0]!.type).toBe("RUN_STARTED");
    expect(lastSeq(merged.events)).toBe(1);
    expect(lastSeq([])).toBe(0);
  });
});
