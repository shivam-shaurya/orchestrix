// Mirrors of the public API's JSON (see /openapi.yaml). Timestamps are ISO-8601 strings.

export type RunStatus = "RUNNING" | "FAILING" | "SUCCEEDED" | "FAILED";
export type TaskState = "PENDING" | "READY" | "RUNNING" | "RETRY_WAIT" | "SUCCEEDED" | "FAILED" | "SKIPPED";

export interface RunSummary {
  runId: string;
  workflow: string;
  version: number;
  status: RunStatus;
  idempotencyKey: string | null;
  createdAt: string;
  updatedAt: string;
  finishedAt: string | null;
}

export interface Attempt {
  attempt: number;
  workerId: string;
  workerName: string;
  fencingToken: number;
  outcome: "RUNNING" | "SUCCEEDED" | "FAILED" | "LOST" | "TIMED_OUT";
  error: string | null;
  claimedAt: string;
  finishedAt: string | null;
}

export interface Task {
  taskKey: string;
  type: string;
  state: TaskState;
  attempts: number;
  dependsOn: string[];
  output: Record<string, unknown> | null;
  error: string | null;
  startedAt: string | null;
  finishedAt: string | null;
  updatedAt: string;
  ownerWorkerId: string | null;
  ownerWorkerName: string | null;
  fencingToken: number;
  leaseExpiresAt: string | null;
  attemptDeadline: string | null;
  availableAt: string | null;
  attemptHistory: Attempt[];
}

export interface Effect {
  effectKey: string;
  effectType: string;
  requestCount: number;
  result: Record<string, unknown>;
  createdAt: string;
  lastRequestedAt: string;
}

export interface RunDetail {
  run: RunSummary;
  input: Record<string, unknown>;
  tasks: Task[];
  effects: Effect[];
  serverTime: string;
}

export interface WorkflowEvent {
  seq: number;
  type: string;
  taskKey: string | null;
  detail: string | null;
  at: string;
}

export interface Worker {
  id: string;
  name: string;
  capabilities: string[];
  maxConcurrency: number;
  registeredAt: string;
  heartbeatAt: string;
  health: "HEALTHY" | "STALE";
  runningTasks: number;
  acceptsDemoFaults: boolean;
  pendingCommand: string | null;
}

export interface TaskDefinition {
  id: string;
  type: string;
  dependsOn: string[];
  timeoutMs: number | null;
  retry: { maxAttempts: number; initialBackoffMs: number; maxBackoffMs: number } | null;
}

export interface Workflow {
  id: number;
  name: string;
  version: number;
  tasks: TaskDefinition[];
  createdAt: string;
}

export interface FailedTask {
  runId: string;
  workflow: string;
  version: number;
  runStatus: RunStatus;
  taskKey: string;
  type: string;
  attempts: number;
  error: string;
  finishedAt: string | null;
}

export interface Stats {
  runsByStatus: Record<string, number>;
  tasksByState: Record<string, number>;
  attemptsByOutcome: Record<string, number>;
  reportsRejected: number;
  effects: number;
  effectRequests: number;
  effectReplays: number;
  workersHealthy: number;
  workersStale: number;
  serverTime: string;
}

export interface DemoInfo {
  controlsEnabled: boolean;
  workflows: string[];
  limits: Record<string, number>;
}

export interface DemoSession {
  sessionId: string;
  expiresAt: string;
  runsStarted: number;
  faultsInjected: number;
  limits: Record<string, number>;
}
