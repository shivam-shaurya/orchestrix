import type { ReactNode } from "react";

export function StateBadge({ state }: { state: string }) {
  return <span className={`badge state-${state}`}>{state}</span>;
}

export function ErrorNote({ error }: { error: string | null }) {
  return error ? <div className="error-note">⚠ {error}</div> : null;
}

export function Section({ title, aside, children }: { title: string; aside?: ReactNode; children: ReactNode }) {
  return (
    <section className="card">
      <header className="card-head">
        <h2>{title}</h2>
        {aside}
      </header>
      {children}
    </section>
  );
}

export function RunLink({ runId }: { runId: string }) {
  return <a href={`#/runs/${runId}`} className="mono">{runId.slice(0, 8)}</a>;
}

export function SyntheticTag() {
  return <span className="tag" title="Generated demo data; no real orders, payments or builds">synthetic</span>;
}
