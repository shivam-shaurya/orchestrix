import { api } from "../api";
import { ErrorNote, RunLink, Section } from "../components/common";
import { usePolling } from "../hooks";
import { formatTime } from "../time";

export function FailedTasks() {
  const failed = usePolling(() => api.failedTasks(100), 5000);
  return (
    <Section title="Failed tasks" aside={<span className="muted small">tasks that exhausted retries or failed permanently</span>}>
      <ErrorNote error={failed.error} />
      <table>
        <thead><tr><th>Run</th><th>Workflow</th><th>Task</th><th>Attempts</th><th>Error</th><th>At</th></tr></thead>
        <tbody>
          {failed.data?.map((f) => (
            <tr key={`${f.runId}/${f.taskKey}`}>
              <td><RunLink runId={f.runId} /></td>
              <td>{f.workflow} v{f.version}</td>
              <td>{f.taskKey} <span className="mono muted small">{f.type}</span></td>
              <td>{f.attempts}</td>
              <td className="error-text">{f.error}</td>
              <td>{formatTime(f.finishedAt)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {failed.data?.length === 0 && <p className="muted">No failed tasks.</p>}
    </Section>
  );
}
