import { useState } from "react";
import { api } from "../api";
import { ErrorNote, RunLink, Section, StateBadge, SyntheticTag } from "../components/common";
import { usePolling } from "../hooks";
import { withSession } from "../session";
import type { DemoInfo, Worker } from "../types";
import { formatTime } from "../time";

const DESCRIPTIONS: Record<string, string> = {
  "order-fulfillment": "Validate → fraud + stock in parallel → reserve stock → payment → notify. Payment and stock reservation go through the effect ledger.",
  "recovery-demo": "Same shape, slowed down: payment performs its effect, then holds for a few seconds so you can crash or partition its worker mid-attempt.",
  "ci-pipeline": "checkout → three parallel builds → two test stages → package → report. Fixed synthetic durations.",
};

export function Overview() {
  const stats = usePolling(api.stats, 2000);
  const workers = usePolling(api.workers, 2000);
  const info = usePolling(api.demoInfo, 0);
  const [started, setStarted] = useState<{ workflow: string; runIds: string[] }[]>([]);

  return (
    <div className="stack">
      <div className="notice">
        Everything here is computed by the orchestrator from PostgreSQL. Workloads are <SyntheticTag /> demo data
        (no real orders, payments or builds). Recovery you see is the backend's: the console only displays it.
      </div>

      <Section title="Guided recovery demo">
        <ol className="steps">
          <li>Start one <b>recovery-demo</b> run below (the default hold keeps payment running ~10 s).</li>
          <li>Open the run. When the <b>payment</b> task is RUNNING, its panel shows the worker that holds the lease.</li>
          <li>Press <b>Crash worker</b>. The worker exits on its next heartbeat; its lease expires; the reaper marks the attempt LOST and the task is retried by another worker registration (Compose restarts the crashed container, which registers under a new id).</li>
          <li>Check the <b>effects</b> table: the payment was requested twice but performed once (request count 2, same result).</li>
          <li>Or press <b>Partition</b> instead: the worker goes silent, its attempt is reaped, and its late report is rejected by the fencing token.</li>
        </ol>
      </Section>

      <Workloads info={info.data} infoError={info.error} onStarted={(w) => setStarted((s) => [w, ...s].slice(0, 10))} />

      {started.length > 0 && (
        <Section title="Started from this tab">
          <ul className="plain">
            {started.map((w, i) => (
              <li key={i}>
                {w.workflow}: {w.runIds.map((id) => <span key={id} className="sp"><RunLink runId={id} /></span>)}
              </li>
            ))}
          </ul>
        </Section>
      )}

      <Section title="System" aside={stats.data && <span className="muted">server time {formatTime(stats.data.serverTime)}</span>}>
        <ErrorNote error={stats.error} />
        {stats.data && (
          <div className="kpis">
            <Kpi label="Runs" values={stats.data.runsByStatus} />
            <Kpi label="Tasks" values={stats.data.tasksByState} />
            <Kpi label="Attempts" values={stats.data.attemptsByOutcome} />
            <div className="kpi">
              <h3>Effects</h3>
              <div>performed <b>{stats.data.effects}</b></div>
              <div>requested <b>{stats.data.effectRequests}</b></div>
              <div>replayed <b>{stats.data.effectReplays}</b></div>
              <div>late reports rejected <b>{stats.data.reportsRejected}</b></div>
            </div>
          </div>
        )}
      </Section>

      <Section title="Workers">
        <ErrorNote error={workers.error} />
        {workers.data && <WorkerTable workers={workers.data} controls={info.data?.controlsEnabled ?? false} />}
      </Section>
    </div>
  );
}

function Kpi({ label, values }: { label: string; values: Record<string, number> }) {
  const entries = Object.entries(values);
  return (
    <div className="kpi">
      <h3>{label}</h3>
      {entries.length === 0 ? <div className="muted">none</div> : entries.map(([k, v]) => (
        <div key={k}><StateBadge state={k} /> <b>{v}</b></div>
      ))}
    </div>
  );
}

function Workloads({ info, infoError, onStarted }: {
  info: DemoInfo | null;
  infoError: string | null;
  onStarted: (w: { workflow: string; runIds: string[] }) => void;
}) {
  const [workflow, setWorkflow] = useState("recovery-demo");
  const [count, setCount] = useState(1);
  const [holdMs, setHoldMs] = useState(10000);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  if (infoError) return <Section title="Start a workload"><ErrorNote error={infoError} /></Section>;
  if (!info) return null;
  if (!info.controlsEnabled) {
    return (
      <Section title="Start a workload">
        <p className="muted">Demo controls are disabled on this orchestrator (ORCHESTRIX_DEMO_CONTROLS_ENABLED=false).
          Runs can still be submitted through the API; this console stays read-only.</p>
      </Section>
    );
  }
  const maxCount = info.limits["maxRunsPerRequest"] ?? 10;
  const start = async () => {
    setBusy(true);
    setError(null);
    try {
      const res = await withSession((s) => api.startWorkload(s, workflow, count, workflow === "recovery-demo" ? holdMs : undefined));
      onStarted(res);
      if (res.runIds.length === 1) window.location.hash = `#/runs/${res.runIds[0]}`;
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };
  return (
    <Section title="Start a workload" aside={<SyntheticTag />}>
      <div className="form-row">
        <label>Workflow
          <select value={workflow} onChange={(e) => setWorkflow(e.target.value)}>
            {info.workflows.map((w) => <option key={w}>{w}</option>)}
          </select>
        </label>
        <label>Runs
          <input type="number" min={1} max={maxCount} value={count} onChange={(e) => setCount(Number(e.target.value))} />
        </label>
        {workflow === "recovery-demo" && (
          <label>Payment hold (ms)
            <input type="number" min={0} max={20000} step={1000} value={holdMs} onChange={(e) => setHoldMs(Number(e.target.value))} />
          </label>
        )}
        <button onClick={start} disabled={busy}>{busy ? "Starting…" : "Start"}</button>
      </div>
      <p className="muted">{DESCRIPTIONS[workflow] ?? ""}</p>
      <p className="muted small">Limits per browser session: {info.limits["maxRunsPerSession"]} runs, {info.limits["maxFaultsPerSession"]} injected faults,
        up to {maxCount} runs per request; sessions expire after inactivity. The server enforces these.</p>
      <ErrorNote error={error} />
    </Section>
  );
}

export function WorkerTable({ workers, controls }: { workers: Worker[]; controls: boolean }) {
  const [showStale, setShowStale] = useState(false);
  const stale = workers.filter((w) => w.health !== "HEALTHY").length;
  const shown = showStale ? workers : workers.filter((w) => w.health === "HEALTHY");
  return (
    <>
    <table>
      <thead>
        <tr><th>Name</th><th>Health</th><th>Running</th><th>Last heartbeat</th><th>Capabilities</th>{controls && <th>Demo faults</th>}</tr>
      </thead>
      <tbody>
        {shown.map((w) => (
          <tr key={w.id}>
            <td>{w.name}<div className="mono muted small">{w.id.slice(0, 8)}</div></td>
            <td><StateBadge state={w.health} /></td>
            <td>{w.runningTasks} / {w.maxConcurrency}</td>
            <td>{formatTime(w.heartbeatAt)}</td>
            <td className="small">{w.capabilities.length} task types</td>
            {controls && <td>{w.health === "HEALTHY" ? <FaultButtons worker={w} /> : <span className="muted small">–</span>}</td>}
          </tr>
        ))}
      </tbody>
    </table>
    {stale > 0 && (
      <button className="link small" onClick={() => setShowStale(!showStale)}>
        {showStale ? "hide" : "show"} {stale} stale registration{stale === 1 ? "" : "s"} (stopped or restarted worker processes)
      </button>
    )}
    </>
  );
}

export function FaultButtons({ worker }: { worker: Pick<Worker, "id" | "name" | "acceptsDemoFaults" | "pendingCommand" | "health"> }) {
  const [message, setMessage] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  if (!worker.acceptsDemoFaults) return <span className="muted small">not opted in</span>;
  if (worker.pendingCommand) return <span className="small">queued: {worker.pendingCommand}</span>;
  const send = async (kind: "crash" | "partition") => {
    if (kind === "crash" && !window.confirm(`Crash ${worker.name}? Its process exits (code 137) on its next heartbeat.`)) return;
    setBusy(true);
    try {
      const res = await withSession((s) => kind === "crash" ? api.crashWorker(s, worker.id) : api.partitionWorker(s, worker.id));
      setMessage(`queued ${res.command}`);
    } catch (e) {
      setMessage(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };
  return (
    <span className="buttons">
      <button className="danger" disabled={busy || worker.health !== "HEALTHY"} onClick={() => send("crash")}>Crash worker</button>
      <button disabled={busy || worker.health !== "HEALTHY"} onClick={() => send("partition")}>Partition</button>
      {message && <span className="small">{message}</span>}
    </span>
  );
}
