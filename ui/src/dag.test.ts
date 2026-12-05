import { describe, expect, it } from "vitest";
import { layoutDag } from "./dag";

describe("layoutDag", () => {
  it("places each node one layer after its deepest parent", () => {
    const layout = layoutDag([
      { id: "validate", dependsOn: [] },
      { id: "fraud", dependsOn: ["validate"] },
      { id: "stock", dependsOn: ["validate"] },
      { id: "reserve", dependsOn: ["fraud", "stock"] },
      { id: "late", dependsOn: ["validate", "reserve"] },
    ]);
    expect(layout.get("validate")!.layer).toBe(0);
    expect(layout.get("fraud")!.layer).toBe(1);
    expect(layout.get("stock")!.layer).toBe(1);
    expect(layout.get("reserve")!.layer).toBe(2);
    expect(layout.get("late")!.layer).toBe(3); // longest path, not shortest
  });

  it("centres parallel branches vertically and keeps input order", () => {
    const layout = layoutDag([
      { id: "a", dependsOn: [] },
      { id: "b", dependsOn: ["a"] },
      { id: "c", dependsOn: ["a"] },
    ]);
    expect(layout.get("b")!.y).toBe(-layout.get("c")!.y);
    expect(layout.get("b")!.row).toBe(0);
    expect(layout.get("c")!.x).toBeGreaterThan(layout.get("a")!.x);
  });

  it("does not depend on the input being topologically ordered", () => {
    const layout = layoutDag([
      { id: "c", dependsOn: ["b"] },
      { id: "b", dependsOn: ["a"] },
      { id: "a", dependsOn: [] },
    ]);
    expect([0, 1, 2]).toEqual(["a", "b", "c"].map((id) => layout.get(id)!.layer));
  });

  it("rejects cycles", () => {
    expect(() => layoutDag([{ id: "a", dependsOn: ["b"] }, { id: "b", dependsOn: ["a"] }])).toThrow(/cycle/);
  });
});
