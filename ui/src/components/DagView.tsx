import { useEffect, useMemo } from "react";
import { Background, BackgroundVariant, Controls, Handle, MarkerType, Position, ReactFlow, useNodesState } from "@xyflow/react";
import type { Edge, Node, NodeProps } from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { layoutDag } from "../dag";

export interface DagTask {
  id: string;
  type: string;
  dependsOn: string[];
  state?: string;
  attempts?: number;
  owner?: string | null;
}

type TaskNodeData = { task: DagTask; selected: boolean };
type TaskNode = Node<TaskNodeData, "task">;

function TaskNodeView({ data }: NodeProps<TaskNode>) {
  const t = data.task;
  return (
    <div className={`dag-node state-${t.state ?? "DEFINED"}${data.selected ? " selected" : ""}`}>
      <Handle type="target" position={Position.Left} />
      <div className="dag-node-title">{t.id}</div>
      <div className="dag-node-type">{t.type}</div>
      {t.state && (
        <div className="dag-node-meta">
          {t.state}
          {t.attempts ? ` · attempt ${t.attempts}` : ""}
          {t.owner ? ` · ${t.owner}` : ""}
        </div>
      )}
      <Handle type="source" position={Position.Right} />
    </div>
  );
}

const nodeTypes = { task: TaskNodeView };

/** Read-only DAG. Node colours come only from server-reported task state. */
export function DagView({ tasks, selected, onSelect, height = 420 }: {
  tasks: DagTask[];
  selected?: string | null;
  onSelect?: (id: string) => void;
  height?: number;
}) {
  const structureKey = tasks.map((t) => `${t.id}<${t.dependsOn.join(",")}`).join("|");
  const layout = useMemo(() => layoutDag(tasks), // eslint-disable-line react-hooks/exhaustive-deps
    [structureKey]);
  const target: TaskNode[] = tasks.map((t) => {
    const p = layout.get(t.id)!;
    return { id: t.id, type: "task", position: { x: p.x, y: p.y }, data: { task: t, selected: t.id === selected } };
  });
  // Controlled nodes: React Flow stores each node's measured size through onNodesChange. Updates
  // only replace the data of existing nodes, so live state changes never reset measurements.
  const [nodes, setNodes, onNodesChange] = useNodesState<TaskNode>(target);
  const dataKey = JSON.stringify(target.map((n) => n.data));
  useEffect(() => {
    setNodes((current) => {
      const byId = new Map(target.map((n) => [n.id, n]));
      if (current.length !== target.length || current.some((n) => !byId.has(n.id))) return target;
      return current.map((n) => {
        const next = byId.get(n.id);
        return next ? { ...n, data: next.data } : n;
      });
    });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [dataKey, structureKey]);
  const edges: Edge[] = tasks.flatMap((t) =>
    t.dependsOn.map((p) => ({
      id: `${p}->${t.id}`,
      source: p,
      target: t.id,
      markerEnd: { type: MarkerType.ArrowClosed },
      animated: t.state === "RUNNING",
    })),
  );
  return (
    <div className="dag" style={{ height }}>
      <ReactFlow
        key={structureKey}
        nodes={nodes}
        onNodesChange={onNodesChange}
        edges={edges}
        nodeTypes={nodeTypes}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
        fitView
        proOptions={{ hideAttribution: false }}
        onNodeClick={(_, node) => onSelect?.(node.id)}
      >
        <Background variant={BackgroundVariant.Dots} gap={16} />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
