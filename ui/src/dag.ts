// Layered DAG layout for display: each node's layer is its longest path from a root, computed with
// Kahn's algorithm (the same ordering idea the engine uses), so every edge points to a later layer.

export interface DagNode {
  id: string;
  dependsOn: string[];
}

export interface Placement {
  layer: number;
  row: number;
  x: number;
  y: number;
}

export const COLUMN_WIDTH = 240;
export const ROW_HEIGHT = 110;

/** Returns positions keyed by id. Unknown parents are ignored; a cycle throws (the server rejects cycles). */
export function layoutDag(nodes: DagNode[]): Map<string, Placement> {
  const ids = new Set(nodes.map((n) => n.id));
  const children = new Map<string, string[]>();
  const indegree = new Map<string, number>();
  for (const n of nodes) {
    children.set(n.id, []);
    indegree.set(n.id, 0);
  }
  for (const n of nodes) {
    for (const p of new Set(n.dependsOn)) {
      if (!ids.has(p)) continue;
      children.get(p)!.push(n.id);
      indegree.set(n.id, indegree.get(n.id)! + 1);
    }
  }
  const layer = new Map<string, number>();
  const queue = nodes.filter((n) => indegree.get(n.id) === 0).map((n) => n.id);
  for (const id of queue) layer.set(id, 0);
  let visited = 0;
  while (queue.length > 0) {
    const id = queue.shift()!;
    visited++;
    for (const child of children.get(id)!) {
      layer.set(child, Math.max(layer.get(child) ?? 0, layer.get(id)! + 1));
      const remaining = indegree.get(child)! - 1;
      indegree.set(child, remaining);
      if (remaining === 0) queue.push(child);
    }
  }
  if (visited !== nodes.length) {
    throw new Error("graph has a cycle");
  }
  const byLayer = new Map<number, string[]>();
  for (const n of nodes) {
    const l = layer.get(n.id)!;
    if (!byLayer.has(l)) byLayer.set(l, []);
    byLayer.get(l)!.push(n.id); // input order within a layer (the server sends topological order)
  }
  const result = new Map<string, Placement>();
  for (const [l, members] of byLayer) {
    members.forEach((id, row) => {
      result.set(id, {
        layer: l,
        row,
        x: l * COLUMN_WIDTH,
        y: (row - (members.length - 1) / 2) * ROW_HEIGHT,
      });
    });
  }
  return result;
}
