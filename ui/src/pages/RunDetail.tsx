import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, streamUrl } from "../api";
import { ErrorNote, Section, StateBadge, SyntheticTag } from "../components/common";
import { DagView } from "../components/DagView";
import { lastSeq, mergeEvents } from "../events";
import { useNow, usePolling } from "../hooks";
import { formatDuration, formatTime, remainingMs, type ServerClock } from "../time";
import type { RunDetail as Detail, Task, Worker, WorkflowEvent } from "../types";
import { FaultButtons } from "./Overview";

type StreamState = "connecting" | "live" | "ended" | "polling";

/**
 * One run, live. The event timeline comes from the SSE stream of the durable event table (resumed
 * by seq); every event triggers a fresh snapshot from GET /runs/{id}, so task state, owners and
 * leases on screen are always the server's. If the stream cannot be used, it falls back to polling.
 */
export function RunDetail({ runId }: { runId: string }) {
  const [detail, setDetail] = useState<Detail | null>(null);
  const [clock, setClock] = useState<ServerClock | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [events, setEvents] = useState<WorkflowEvent[]>([]);
  const [stream, setStream] = useState<StreamState>("connecting");
  const [selected, setSelected] = useState<string | null>(null);
  const eventsRef = useRef<WorkflowEvent[]>([]);
  const refreshTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  const loadSnapshot = useCallback(async () => {
    try {
      const d = await api.run(runId);
      setDetail(d);
      setClock({ serverTimeMs: Date.parse(d.serverTime), receivedAtMs: Date.now() });
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }, [runId]);

  // Coalesce bursts of events into one snapshot fetch.
  const scheduleSnapshot = useCallback(() => {
    if (refreshTimer.current) return;
    refreshTimer.current = setTimeout(() => {
      refreshTimer.current = null;
      void loadSnapshot();
    }, 200);
  }, [loadSnapshot]);

  const addEvents = useCallback(async (incoming: WorkflowEvent[]) => {
    let merged = mergeEvents(eventsRef.current, incoming);
    if (merged.hasGap) {
      // Never show a timeline with holes: backfill from the durable history.
      const backfill = await api.events(runId, 0, 500).catch(() => [] as WorkflowEvent[]);
      merged = mergeEvents(merged.events, backfill);
    }
    eventsRef.current = merged.events;
    setEvents(merged.events);
  }, [runId]);

  useEffect(() => {
    eventsRef.current = [];
    setEvents([]);
    setDetail(null);
    setSelected(null);
    void loadSnapshot();

    let closed = false;
    let pollTimer: ReturnType<typeof setInterval> | null = null;
    const startPolling = () => {
      if (pollTimer || closed) return;
      setStream("polling");
      pollTimer = setInterval(async () => {
        const fresh = await api.events(runId, lastSeq(eventsRef.current), 500).catch(() => [] as WorkflowEvent[]);
        if (fresh.length > 0) void addEvents(fresh);
        void loadSnapshot();
      }, 2000);
    };

    const source = new EventSource(streamUrl(runId, 0));
    source.onopen = () => setStream("live");
    source.addEventListener("workflow-event", (msg) => {
      void addEvents([JSON.parse((msg as MessageEvent<string>).data) as WorkflowEvent]);
      scheduleSnapshot();
    });
    source.addEventListener("end", () => {
      source.close();
      setStream("ended");
      void loadSnapshot();
    });
    source.onerror = () => {
      // The browser retries transient errors itself (resuming with Last-Event-ID); a refused
      // stream (404, 429, proxy error) leaves it CLOSED, and then we poll instead.
      if (source.readyState === EventSource.CLOSED) startPolling();
    };
    return () => {
      closed = true;
      source.close();
      if (pollTimer) clearInterval(pollTimer);
      if (refreshTimer.current) clearTimeout(refreshTimer.current);
      refreshTimer.current = null;
    };
  }, [runId, loadSnapshot, scheduleSnapshot, addEvents]);

  const terminal = detail?.run.status === "SUCCEEDED" || detail?.run.status === "FAILED";
  const timersActive = !!detail?.tasks.some((t) => t.state === "RUNNING" || t.state === "RETRY_WAIT");
  const now = useNow(250, timersActive);
  const workers = usePolling(api.workers, terminal ? 0 : 2000, [terminal]);
  const info = usePolling(api.demoInfo, 0);
  const workerById = useMemo(() => new Map((workers.data ?? []).map((w) => [w.id, w])), [workers.data]);

  if (!detail) {
    return <Section title={`Run ${runId}`}><ErrorNote error={error} />{!error && <p className="muted">Loading…</p>}</Section>;
  }
  const task = detail.tasks.find((t) => t.taskKey === selected) ?? null;
  const synthetic = detail.input["synthetic"] === true;

  return (
    <div className="stack">
      <Section
        title={`${detail.run.workflow} v${detail.run.version}`}
        aside={<span className="buttons"><StateBadge state={detail.run.status} /><StreamBadge state={stream} />{synthetic && <SyntheticTag />}</span>}
      >
        <div className="meta-row">
          <span>run <span className="mono">{detail.run.runId}</span></span>
          <span>created {formatTime(detail.run.createdAt)}</span>
          <span>finished {formatTime(detail.run.finishedAt)}</span>
          {terminal && <Rerun runId={runId} />}
        </div>
        <ErrorNote error={error} />
        <DagView
          tasks={detail.tasks.map((t) => ({ id: t.taskKey, type: t.type, dependsOn: t.dependsOn, state: t.state, attempts: t.attempts, owner: t.ownerWorkerName }))}
          selected={selected}
          onSelect={setSelected}
        />
        <p className="muted small">Click a task for its attempts, lease and retry timers. Colours are the server's task states.</p>
      </Section>

      <div className="two-col">
        <Section title={task ? `Task ${task.taskKey}` : "Task"}>
          {task && clock
            ? <TaskPanel task={task} clock={clock} now={now} worker={task.ownerWorkerId ? workerById.get(task.ownerWorkerId) : undefined}
                controls={info.data?.controlsEnabled ?? false} />
            : <p className="muted">Select a task in the graph.</p>}
        </Section>
        <Section title="Event timeline" aside={<span className="muted small">{events.length} events, durable, in seq order</span>}>
          <ol className="timeline">
            {events.map((e) => (
              <li key={e.seq} className={`ev ev-${e.type}`}>
                <span className="mono muted">#{e.seq}</span> <span className="small">{formatTime(e.at)}</span> <b>{e.type}</b>
                {e.taskKey && <> · <button className="link" onClick={() => setSelected(e.taskKey)}>{e.taskKey}</button></>}
                {e.detail && <div className="small muted detail">{e.detail}</div>}
              </li>
            ))}
          </ol>
        </Section>
      </div>

      <Section title="Side effects" aside={<span className="muted small">from the effect ledger; a request count above 1 is a replay, not a second effect</span>}>
        {detail.effects.length === 0 ? <p className="muted">No ledger effects for this run (yet).</p> : (
          <table>
            <thead><tr><th>Effect key</th><th>Type</th><th>Requests</th><th>Result</th><th>First</th><th>Last request</th></tr></thead>
            <tbody>
              {detail.effects.map((e) => (
                <tr key={e.effectKey} className={e.requestCount > 1 ? "replayed" : undefined}>
                  <td className="mono small">{e.effectKey}</td>
                  <td>{e.effectType}</td>
                  <td><b>{e.requestCount}</b>{e.requestCount > 1 && <span className="tag">replayed</span>}</td>
                  <td className="mono small">{JSON.stringify(e.result)}</td>
                  <td>{formatTime(e.createdAt)}</td>
                  <td>{formatTime(e.lastRequestedAt)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </Section>

      <Section title="Input" aside={synthetic ? <SyntheticTag /> : undefined}>
        <pre className="json">{JSON.stringify(detail.input, null, 2)}</pre>
      </Section>
    </div>
  );
}

function StreamBadge({ state }: { state: StreamState }) {
  const label = { connecting: "connecting…", live: "live (SSE)", ended: "stream ended", polling: "polling (SSE unavailable)" }[state];
  return <span className={`badge stream-${state}`}>{label}</span>;
}

function TaskPanel({ task, clock, now, worker, controls }: {
  task: Task;
  clock: ServerClock;
  now: number;
  worker: Worker | undefined;
  controls: boolean;
}) {
  const lease = remainingMs(task.leaseExpiresAt, clock, now);
  const deadline = remainingMs(task.attemptDeadline, clock, now);
  const retry = task.state === "RETRY_WAIT" ? remainingMs(task.availableAt, clock, now) : null;
  return (
    <div className="stack-tight">
      <div className="meta-row"><StateBadge state={task.state} /> <span className="mono">{task.type}</span> <span>attempts {task.attempts}</span></div>
      {task.state === "RUNNING" && (
        <div className="lease">
          <div>owner <b>{task.ownerWorkerName ?? "?"}</b> <span className="mono muted small">{task.ownerWorkerId?.slice(0, 8)}</span> · fencing token <b>{task.fencingToken}</b></div>
          <div>lease {lease === null ? "–" : lease >= 0 ? <>expires in <b>{formatDuration(lease)}</b></> : <>expired {formatDuration(-lease)} ago; waiting for the reaper</>}</div>
          <div>attempt deadline in {deadline === null ? "–" : formatDuration(deadline)}</div>
          <div className="muted small">Countdowns use server time ({formatTime(new Date(clock.serverTimeMs).toISOString())} at last snapshot); the lease is renewed by the worker every few seconds.</div>
          {controls && worker && <div className="faults">Inject a fault into the owner: <FaultButtons worker={worker} /></div>}
        </div>
      )}
      {retry !== null && <div>retry becomes claimable in <b>{formatDuration(Math.max(0, retry))}</b></div>}
      {task.error && <div className="error-text">error: {task.error}</div>}
      {task.output && <pre className="json">{JSON.stringify(task.output, null, 2)}</pre>}
      <h3>Attempts</h3>
      {task.attemptHistory.length === 0 ? <p className="muted">None yet.</p> : (
        <table>
          <thead><tr><th>#</th><th>Worker</th><th>Token</th><th>Outcome</th><th>Claimed</th><th>Finished</th></tr></thead>
          <tbody>
            {task.attemptHistory.map((a) => (
              <tr key={a.attempt}>
                <td>{a.attempt}</td><td>{a.workerName} <span className="mono muted small" title="worker registration id; a restarted process registers anew">{a.workerId.slice(0, 8)}</span></td><td>{a.fencingToken}</td>
                <td><StateBadge state={a.outcome} />{a.error && <div className="small error-text">{a.error}</div>}</td>
                <td>{formatTime(a.claimedAt)}</td><td>{formatTime(a.finishedAt)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

function Rerun({ runId }: { runId: string }) {
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  return (
    <span>
      <button disabled={busy} onClick={async () => {
        setBusy(true);
        try {
          const r = await api.rerun(runId);
          window.location.hash = `#/runs/${r.runId}`;
        } catch (e) {
          setError(e instanceof Error ? e.message : String(e));
        } finally {
          setBusy(false);
        }
      }}>Rerun (same input)</button>
      {error && <span className="error-text small"> {error}</span>}
    </span>
  );
}
