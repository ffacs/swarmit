import { state } from "./project.mjs";

const width = 144, height = 66, stepX = 200, stepY = 102, margin = 22;

// A split or maintenance edit can put an older task after a newer one.
// Place a node one column beyond its deepest current prerequisite.
export function layout(tasks) {
  const nodes = new Map(tasks.map(task => [task.task_id, { task, level: 0, degree: 0, children: [] }]));
  const edges = [];
  for (const to of nodes.values()) {
    for (const id of to.task.depends_on) {
      const from = nodes.get(id);
      if (!from) continue;
      from.children.push(to);
      to.degree++;
      edges.push({ from, to });
    }
  }
  const queue = [...nodes.values()].filter(node => !node.degree);
  const columns = [];
  let rows = 1;
  for (const node of queue) {
    const column = columns[node.level] ??= [];
    column.push(node);
    rows = Math.max(rows, column.length);
    for (const child of node.children) {
      child.level = Math.max(child.level, node.level + 1);
      if (--child.degree === 0) queue.push(child);
    }
  }
  if (queue.length !== nodes.size) throw new Error("Cyclic task graph");

  // Long edges travel above the intervening columns, clear of their nodes.
  let routes = 0;
  for (const edge of edges) {
    if (edge.to.level - edge.from.level > 1) edge.lane = 15 + 9 * (routes++ % 8);
  }
  const top = margin + Math.min(8, routes) * 9;
  for (const column of columns) {
    column.forEach((node, index) => {
      node.x = margin + node.level * stepX;
      node.y = top + (index + (rows - column.length) / 2) * stepY;
    });
  }
  return {
    nodes, edges,
    width: margin * 2 + Math.max(0, columns.length - 1) * stepX + width,
    height: top + (rows - 1) * stepY + height + margin,
  };
}

function route({ from, to, lane }) {
  const x = from.x + width, y = from.y + height / 2;
  const end = to.x - 5, target = to.y + height / 2;
  if (lane === undefined) {
    return `M${x} ${y} C${x + 30} ${y} ${end - 30} ${target} ${end} ${target}`;
  }
  return `M${x} ${y} h10 q8 0 8 -8 V${lane + 8} q0 -8 8 -8 H${end - 26} q8 0 8 8 V${target - 8} q0 8 8 8 H${end}`;
}

function svg(tag, attrs, text) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
  if (text) node.textContent = text;
  return node;
}

export function nodeCaption({ name, task_id: id }) {
  if (!name) return id.length > 14 ? id.slice(0, 8) + "…" + id.slice(-4) : id;
  let caption = "", units = 0;
  for (const char of name) {
    units += char.codePointAt(0) < 128 ? 1 : 2;
    if (units > 12) return caption + "…";
    caption += char;
  }
  return caption;
}

export function drawGraph(tasks, label, select) {
  const graph = layout(tasks);
  const canvas = svg("svg", {
    class: "dag", width: graph.width, height: graph.height,
    role: "group", "aria-label": "任务依赖图，箭头从前置任务指向后续任务",
  });
  const defs = svg("defs", {});
  for (const id of ["edge", "active-edge"]) {
    const marker = svg("marker", { id, markerWidth: 6, markerHeight: 6, refX: 5, refY: 3, orient: "auto" });
    marker.append(svg("path", { d: "M0 0 L6 3 L0 6Z" }));
    defs.append(marker);
  }
  canvas.append(defs);
  for (const edge of graph.edges) {
    canvas.append(svg("path", {
      class: "edge", d: route(edge),
      "data-from": edge.from.task.task_id, "data-to": edge.to.task.task_id,
    }));
  }
  const buttons = new Map();
  for (const { task, x, y } of graph.nodes.values()) {
    const id = task.task_id, status = label(task);
    const title = [task.name, id, status].filter(Boolean).join(" · ");
    const node = svg("g", {
      transform: `translate(${x} ${y})`, role: "button", tabindex: 0,
      class: "dag-node " + state(task).toLowerCase(),
      "aria-pressed": "false", "aria-label": title,
    });
    node.append(
      svg("title", {}, title),
      svg("rect", { width, height, rx: 9 }),
      svg("circle", { cx: 17, cy: 20, r: 4 }),
      svg("text", { x: 28, y: 25, class: "dag-status" }, status),
      svg("text", { x: 13, y: 49, class: "dag-id" }, nodeCaption(task)),
    );
    node.onclick = () => select(task, node, true);
    node.onkeydown = event => {
      if (event.key !== "Enter" && event.key !== " ") return;
      event.preventDefault();
      select(task, node, true);
    };
    buttons.set(id, node);
    canvas.append(node);
  }
  return { canvas, buttons };
}
