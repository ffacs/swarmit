import { test } from "node:test";
import assert from "node:assert/strict";
import { drawGraph, layout, neighborhood, nodeCaption } from "../../web/graph.mjs";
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

test("names are searchable across history and long captions retain a readable prefix", () => {
  const live = { task_id: "live", name: "Review 文稿" };
  const old = { task_id: "old", name: "REVIEW 引文", status: "DELETED" };
  const view = { status: { tasks: [live, old] } };
  assert.deepEqual(matchingTasks(view, "review"), [live, old]);
  assert.deepEqual(matchingTasks(view, "引文"), [old]);
  assert.equal(nodeCaption(live), live.name);
  assert.equal(nodeCaption({ task_id: "legacy" }), "legacy");
  assert.equal(nodeCaption({ name: "这是一个非常长的任务名称" }), "这是一个非常…");
});

test("incremental updates preserve SVG nodes, selection and current click targets", t => {
  // Only the SVG methods used by drawGraph, without a browser dependency.
  globalThis.document = {
    createElementNS(_, tag) {
      const classes = new Set();
      return {
        tag, attrs: {}, children: [], classes,
        append(...nodes) { this.children.push(...nodes); },
        setAttribute(key, value) { this.attrs[key] = value; },
        classList: { add: key => classes.add(key), remove: key => classes.delete(key) },
      };
    },
  };
  t.after(() => { delete globalThis.document; });
  const nodes = [task("a"), task("b", "a"), task("c", "b")].map(t => ({ ...t, status: "RUNNING" }));
  let selected;
  const graph = drawGraph(nodes, t => t.status, t => { selected = t; });
  const first = graph.buttons.get("a"), second = graph.buttons.get("b");
  const paths = graph.canvas.children.filter(c => c.tag === "path");
  const { width, height, viewBox } = graph.canvas.attrs;
  assert.equal(graph.zoom(250), 200);
  assert.equal(graph.canvas.attrs.width, width * 2);
  assert.equal(graph.zoom(0), 25);
  assert.equal(graph.canvas.attrs.height, height / 4);
  assert.equal(graph.canvas.attrs.viewBox, viewBox);
  graph.zoom(100);
  assert.equal(graph.canvas.attrs.width, width);
  graph.highlight("a");
  assert.deepEqual(paths.map(p => p.classes.has("active")), [true, false]);
  first.setAttribute("aria-pressed", "true");
  const done = { ...nodes[0], status: "DONE", node_version: "3" };
  graph.update([done]);
  assert.equal(graph.buttons.get("a"), first);
  assert.equal(graph.buttons.get("b"), second);
  assert.equal(first.attrs["aria-pressed"], "true");
  assert.equal(first.attrs.class, "dag-node done");
  assert.match(first.attrs["aria-label"], /DONE/);
  assert.equal(first.children.find(c => c.attrs.class === "dag-status").textContent, "DONE");
  first.onclick();
  assert.equal(selected, done);
  graph.highlight("c");
  assert.deepEqual(paths.map(p => p.classes.has("active")), [false, true]);
});

test("a neighborhood shows only direct parents and children and can move through a join", () => {
  const nodes = [task("start"), task("a", "start"), task("b", "start"), task("join", "a", "b"), task("end", "join")];
  const view = {
    byId: new Map(nodes.map(t => [t.task_id, t])),
    successors: new Map([["start", ["a", "b"]], ["a", ["join"]], ["b", ["join"]], ["join", ["end"]]]),
  };
  const left = neighborhood(view, nodes[1]);
  assert.deepEqual(left.map(t => t.task_id), ["start", "a", "join"]);
  assert.equal(layout(left).edges.length, 2);
  assert.deepEqual(neighborhood(view, nodes[3]).map(t => t.task_id), ["a", "b", "join", "end"]);
  assert.deepEqual(neighborhood(view, nodes[4]).map(t => t.task_id), ["join", "end"]);
});
