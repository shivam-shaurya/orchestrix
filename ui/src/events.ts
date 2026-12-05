import type { WorkflowEvent } from "./types";

export interface MergeResult {
  events: WorkflowEvent[];
  /** True if the merged history has a hole (some seq between 1 and the max is missing). */
  hasGap: boolean;
}

/**
 * Merges newly received events into the known history: duplicates (same seq, e.g. after a
 * reconnect) are dropped, the result is in seq order, and a gap is reported so the caller can
 * backfill it from GET /events instead of showing an incomplete timeline.
 */
export function mergeEvents(known: WorkflowEvent[], incoming: WorkflowEvent[]): MergeResult {
  const bySeq = new Map<number, WorkflowEvent>();
  for (const e of known) bySeq.set(e.seq, e);
  for (const e of incoming) if (!bySeq.has(e.seq)) bySeq.set(e.seq, e);
  const events = [...bySeq.values()].sort((a, b) => a.seq - b.seq);
  const last = events.length === 0 ? 0 : events[events.length - 1]!.seq;
  return { events, hasGap: events.length !== last };
}

/** Highest seq known, for resuming a stream (afterSeq / Last-Event-ID). */
export function lastSeq(events: WorkflowEvent[]): number {
  return events.length === 0 ? 0 : events[events.length - 1]!.seq;
}
