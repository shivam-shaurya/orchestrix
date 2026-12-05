import { useState } from "react";
import { api } from "../api";
import { ErrorNote, Section } from "../components/common";
import { DagView } from "../components/DagView";
import { usePolling } from "../hooks";

export function Workflows() {
  const workflows = usePolling(api.workflows, 0);
  const [open, setOpen] = useState<string | null>(null);
  return (
    <Section title="Registered workflows">
      <ErrorNote error={workflows.error} />
      {workflows.data?.map((w) => {
        const key = `${w.name}@${w.version}`;
        return (
          <div key={key} className="workflow">
            <button className="link" onClick={() => setOpen(open === key ? null : key)}>
              {open === key ? "▾" : "▸"} <b>{w.name}</b> v{w.version} · {w.tasks.length} tasks
            </button>
            {open === key && (
              <>
                <DagView tasks={w.tasks.map((t) => ({ id: t.id, type: t.type, dependsOn: t.dependsOn }))} height={320} />
                <table>
                  <thead><tr><th>Task</th><th>Type</th><th>Depends on</th><th>Timeout</th><th>Retry</th></tr></thead>
                  <tbody>
                    {w.tasks.map((t) => (
                      <tr key={t.id}>
                        <td>{t.id}</td><td className="mono">{t.type}</td><td>{t.dependsOn.join(", ") || "–"}</td>
                        <td>{t.timeoutMs ? `${t.timeoutMs} ms` : "default"}</td>
                        <td>{t.retry ? `${t.retry.maxAttempts}× (${t.retry.initialBackoffMs}–${t.retry.maxBackoffMs} ms)` : "default"}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </>
            )}
          </div>
        );
      })}
    </Section>
  );
}
