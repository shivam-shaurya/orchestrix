import { useHashRoute } from "./hooks";
import { FailedTasks } from "./pages/FailedTasks";
import { Overview } from "./pages/Overview";
import { RunDetail } from "./pages/RunDetail";
import { Runs } from "./pages/Runs";
import { Workflows } from "./pages/Workflows";

const NAV = [
  ["/", "Overview"],
  ["/workflows", "Workflows"],
  ["/runs", "Runs"],
  ["/failed", "Failed tasks"],
] as const;

export function App() {
  const route = useHashRoute();
  const runMatch = /^\/runs\/([0-9a-fA-F-]{36})$/.exec(route);
  let page;
  if (runMatch) page = <RunDetail key={runMatch[1]} runId={runMatch[1]!} />;
  else if (route === "/workflows") page = <Workflows />;
  else if (route === "/runs") page = <Runs />;
  else if (route === "/failed") page = <FailedTasks />;
  else page = <Overview />;
  const active = runMatch ? "/runs" : route;
  return (
    <>
      <nav className="top">
        <span className="brand">Orchestrix</span>
        {NAV.map(([path, label]) => (
          <a key={path} href={`#${path}`} className={active === path ? "active" : undefined}>{label}</a>
        ))}
        <span className="spacer" />
        <a href="/openapi.yaml" target="_blank" rel="noreferrer">OpenAPI</a>
      </nav>
      <main>{page}</main>
    </>
  );
}
