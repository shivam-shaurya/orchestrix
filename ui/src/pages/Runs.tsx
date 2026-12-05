import { api } from "../api";
import { ErrorNote, RunLink, Section, StateBadge } from "../components/common";
import { usePolling } from "../hooks";
import { formatTime } from "../time";

export function Runs() {
  const runs = usePolling(() => api.runs(100), 2000);
  return (
    <Section title="Recent runs" aside={<span className="muted small">newest 100, refreshed every 2 s</span>}>
      <ErrorNote error={runs.error} />
      <table>
        <thead><tr><th>Run</th><th>Workflow</th><th>Status</th><th>Created</th><th>Finished</th></tr></thead>
        <tbody>
          {runs.data?.map((r) => (
            <tr key={r.runId}>
              <td><RunLink runId={r.runId} /></td>
              <td>{r.workflow} v{r.version}</td>
              <td><StateBadge state={r.status} /></td>
              <td>{formatTime(r.createdAt)}</td>
              <td>{formatTime(r.finishedAt)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {runs.data?.length === 0 && <p className="muted">No runs yet.</p>}
    </Section>
  );
}
