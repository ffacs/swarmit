import { test } from "node:test";
import assert from "node:assert/strict";
import { layout } from "../../web/graph.mjs";
import { matchingTasks } from "../../web/project.mjs";

const task = (task_id, ...depends_on) => ({ task_id, depends_on });

test("dependency levels follow the deepest path through splits and joins", () => {
  const graph = layout([
    task("join", "root", "left", "right"), task("left", "root"),
    task("right", "root", "outside"), task("outside"), task("root"),
  ]);
  assert.equal(graph.nodes.size, 5);
  assert.equal(graph.edges.length, 6);
  assert.equal(graph.nodes.get("join").level, 2);
  assert.equal(graph.nodes.get("left").x, graph.nodes.get("right").x);
  assert.notEqual(graph.nodes.get("left").y, graph.nodes.get("right").y);
  for (const { from, to, lane } of graph.edges) {
    assert.ok(from.x < to.x);
    if (from.task.task_id === "root" && to.task.task_id === "join") {
      assert.ok(lane < graph.nodes.get("left").y);
    } else assert.equal(lane, undefined);
  }
});

test("empty and long dependency chains need no recursive traversal", () => {
  assert.equal(layout([]).nodes.size, 0);
  const chain = [task("0")];
  for (let i = 1; i < 12000; i++) chain.push(task(String(i), String(i - 1)));
  const graph = layout(chain.reverse());
  assert.equal(graph.nodes.get("11999").level, 11999);
});

test("the ID lookup finds partial, uppercase and historical matches without searching task content", () => {
  const live = task("a23e9379-11cb-4392-a4cc-7bb1d5be77e9");
  const old = { ...task("b23e9379-5541-40d9-9e1b-a3548266846a"), status: "DELETED" };
  const view = { status: { tasks: [live, old] } };
  assert.deepEqual(matchingTasks(view, " 23E9379 "), [live, old]);
  assert.deepEqual(matchingTasks(view, old.task_id), [old]);
  for (const key of [" ", "DELETED", ".*", "missing"]) assert.deepEqual(matchingTasks(view, key), []);
});
