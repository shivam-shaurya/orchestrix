import type { DemoInfo, DemoSession, FailedTask, RunDetail, RunSummary, Stats, Worker, Workflow, WorkflowEvent } from "./types";

/** An error response from the API, carrying the HTTP status and the problem detail (RFC 9457). */
export class ApiError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

async function request<T>(method: string, path: string, body?: unknown, headers: Record<string, string> = {}): Promise<T> {
  const init: RequestInit = { method, headers: { Accept: "application/json", ...headers } };
  if (body !== undefined) {
    init.body = JSON.stringify(body);
    (init.headers as Record<string, string>)["Content-Type"] = "application/json";
  }
  let res: Response;
  try {
    res = await fetch(path, init);
  } catch {
    throw new ApiError(0, "orchestrator unreachable");
  }
  if (!res.ok) {
    let message = `${res.status} ${res.statusText}`;
    try {
      const problem = (await res.json()) as { detail?: string; title?: string };
      message = problem.detail ?? problem.title ?? message;
    } catch {
      // not JSON (e.g. a proxy error page): keep the status line
    }
    throw new ApiError(res.status, message);
  }
  if (res.status === 204) return undefined as T;
  return (await res.json()) as T;
}

const enc = encodeURIComponent;

export const api = {
  stats: () => request<Stats>("GET", "/api/v1/stats"),
  workers: () => request<Worker[]>("GET", "/api/v1/workers"),
  workflows: () => request<Workflow[]>("GET", "/api/v1/workflows"),
  runs: (limit = 50) => request<RunSummary[]>("GET", `/api/v1/runs?limit=${limit}`),
  run: (runId: string) => request<RunDetail>("GET", `/api/v1/runs/${enc(runId)}`),
  events: (runId: string, afterSeq: number, limit = 500) =>
    request<WorkflowEvent[]>("GET", `/api/v1/runs/${enc(runId)}/events?afterSeq=${afterSeq}&limit=${limit}`),
  rerun: (runId: string) => request<RunSummary>("POST", `/api/v1/runs/${enc(runId)}/rerun`),
  failedTasks: (limit = 100) => request<FailedTask[]>("GET", `/api/v1/failed-tasks?limit=${limit}`),
  demoInfo: () => request<DemoInfo>("GET", "/api/v1/demo"),
  createSession: () => request<DemoSession>("POST", "/api/v1/demo/sessions"),
  session: (id: string) => request<DemoSession>("GET", `/api/v1/demo/sessions/${enc(id)}`),
  startWorkload: (session: string, workflow: string, count: number, holdMs?: number) =>
    request<{ workflow: string; runIds: string[] }>("POST", "/api/v1/demo/workloads",
      holdMs === undefined ? { workflow, count } : { workflow, count, holdMs }, { "X-Demo-Session": session }),
  crashWorker: (session: string, workerId: string) =>
    request<{ workerId: string; command: string }>("POST", `/api/v1/demo/workers/${enc(workerId)}/crash`, undefined,
      { "X-Demo-Session": session }),
  partitionWorker: (session: string, workerId: string, durationMs?: number) =>
    request<{ workerId: string; command: string }>("POST", `/api/v1/demo/workers/${enc(workerId)}/partition`,
      durationMs === undefined ? {} : { durationMs }, { "X-Demo-Session": session }),
};

export function streamUrl(runId: string, afterSeq: number): string {
  return `/api/v1/runs/${enc(runId)}/stream?afterSeq=${afterSeq}`;
}
