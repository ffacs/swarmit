import { ProjectApi } from "./api.mjs";
import { drawGraph, neighborhood } from "./graph.mjs";
import { blockedTasks, downloadFile, elapsed, issueText, metricRows, prettyJson, readAttempts, readDashboard, readHistoryPage, readResult, readTaskDefinition, readTimeline, searchPosition, state } from "./project.mjs";
import { drawTimeline, formatDuration, timelineModel } from "./timeline.mjs";

const byId = id => document.getElementById(id);
const labels = {
  READY: "已就绪", WAITING: "等待依赖", RUNNING: "运行中", DONE: "已完成",
  FAILED: "失败", REPLACED: "已拆分", DELETED: "已删除",
};
const errors = {
  PROJECT_REQUIRED: "请输入项目 ID。",
  UNAUTHENTICATED: "SSH 授权已失效，请重新连接。",
  PERMISSION_DENIED: "无权查看此项目，请检查项目 ID 和访问权限。",
  RESPONSE_TOO_LARGE: "数据超出 Master 的响应大小限制。",
  INVALID_RESPONSE: "Master 返回的数据不完整。",
};
const message = error => errors[error.code] || "无法同步项目，请检查与 Master 的连接。";
let api, view, selected, timer;
let mode = "current", zoom = 100, nearby = false, paused = false;
let historyPage, historyTimer, historyRequest, diagram;
let metricsCursor, metricsRequest;
let timelineData, timelineCursor, timelineRequest, timelineSort = "start";
const taskRows = new Map();

document.addEventListener("visibilitychange", () => {
  if (!api || !view) return;
  if (document.hidden) {
    clearTimeout(timer);
  } else if (!paused && !byId("reload")?.disabled) {
    refresh();
  }
});

function element(tag, text, className) {
  const node = document.createElement(tag);
  node.textContent = text;
  if (className) node.className = className;
  return node;
}

function taskLabel(task) {
  return task.needs_answer ? "需要协助" : labels[state(task)];
}

function badge(task) {
  return element("span", taskLabel(task), "badge " + state(task).toLowerCase());
}

function disconnect(error) {
  clearTimeout(timer);
  clearTimeout(historyTimer);
  historyPage = historyRequest = undefined;
  metricsCursor = metricsRequest = undefined;
  timelineData = timelineCursor = timelineRequest = undefined;
  timelineSort = "start";
  api?.close();
  api = view = selected = diagram = undefined;
  taskRows.clear();
  mode = "current";
  zoom = 100;
  nearby = false;
  paused = false;
  byId("workspace").replaceChildren();
  byId("login").hidden = false;
  byId("login-error").textContent = error ? message(error) : "";
  byId("open").disabled = false;
  byId("project").focus();
}

function scheduleRefresh() {
  clearTimeout(timer);
  if (api && !paused && !document.hidden) {
    timer = setTimeout(refresh, 5000);
  }
}

function syncPauseButton() {
  const button = byId("pause");
  if (!button) return;
  button.setAttribute("aria-pressed", String(paused));
  button.textContent = paused ? "继续刷新" : "暂停刷新";
}

function syncStatButtons() {
  const active = mode === "current" ? byId("filter")?.value || "" : "";
  for (const stat of document.querySelectorAll(".summary .stat")) {
    stat.setAttribute("aria-pressed", String(active !== "" && stat.dataset.filter === active));
  }
}

function installGraphPan(rows) {
  let pan = null;
  let suppressClick = false;
  rows.addEventListener("pointerdown", event => {
    if (mode !== "graph" || event.button !== 0) return;
    pan = {
      id: event.pointerId,
      x: event.clientX,
      y: event.clientY,
      left: rows.scrollLeft,
      top: rows.scrollTop,
      moved: false,
    };
  });
  rows.addEventListener("pointermove", event => {
    if (!pan || event.pointerId !== pan.id) return;
    const dx = event.clientX - pan.x;
    const dy = event.clientY - pan.y;
    if (!pan.moved && Math.hypot(dx, dy) > 5) {
      pan.moved = true;
      rows.classList.add("panning");
      try { rows.setPointerCapture(event.pointerId); } catch {}
    }
    if (pan.moved) {
      rows.scrollLeft = pan.left - dx;
      rows.scrollTop = pan.top - dy;
    }
  });
  const endPan = event => {
    if (!pan || event.pointerId !== pan.id) return;
    if (pan.moved) {
      suppressClick = true;
      setTimeout(() => { suppressClick = false; }, 0);
    }
    rows.classList.remove("panning");
    pan = null;
  };
  rows.addEventListener("pointerup", endPan);
  rows.addEventListener("pointercancel", endPan);
  rows.addEventListener("click", event => {
    if (suppressClick) {
      suppressClick = false;
      event.preventDefault();
      event.stopPropagation();
    }
  }, true);
  rows.addEventListener("wheel", event => {
    if (mode !== "graph" || !(event.ctrlKey || event.metaKey)) return;
    event.preventDefault();
    scaleGraph(zoom + (event.deltaY < 0 ? 25 : -25));
  }, { passive: false });
}

function fitGraph() {
  if (!diagram) return;
  const rows = byId("rows");
  const w = Math.max(120, rows.clientWidth - 24);
  const h = Math.max(120, rows.clientHeight - 24);
  const percent = Math.floor(Math.min(w / diagram.width, h / diagram.height) * 100);
  scaleGraph(percent);
}

byId("connect").onsubmit = event => {
  event.preventDefault();
  if (api) return;
  try {
    api = new ProjectApi(byId("project").value);
    byId("login-error").textContent = "";
    byId("open").disabled = true;
    refresh();
  } catch (error) {
    byId("login-error").textContent = message(error);
  }
};

function openDashboard() {
  byId("login").hidden = true;
  byId("workspace").append(byId("dashboard").content.cloneNode(true));
  byId("disconnect").onclick = () => disconnect();
  byId("reload").onclick = refresh;
  byId("pause").onclick = () => {
    paused = !paused;
    syncPauseButton();
    if (paused) {
      clearTimeout(timer);
      byId("updated").textContent = "自动刷新已暂停";
      byId("updated").classList.add("paused");
    } else {
      byId("updated").classList.remove("paused");
      refresh();
    }
  };
  for (const stat of document.querySelectorAll(".summary .stat")) {
    stat.onclick = () => {
      const filter = byId("filter");
      const next = mode === "current" && filter.value === stat.dataset.filter ? "" : stat.dataset.filter;
      filter.value = next;
      showTasks("current", selected);
    };
  }
  byId("metrics-details").ontoggle = loadMetrics;
  byId("slave-details").ontoggle = event => {
    if (view && event.target.open && !byId("reload").disabled) refresh();
  };
  for (const tab of ["current", "graph", "timeline", "history"]) {
    byId(tab).onclick = () => {
      if (mode === "graph") byId("filter").value = "";
      showTasks(tab, selected);
    };
  }
  byId("neighbors").onclick = () => {
    nearby = !nearby;
    showTasks("graph", selected);
  };
  byId("zoom-fit").onclick = fitGraph;
  byId("zoom-in").onclick = () => scaleGraph(zoom + 25);
  byId("zoom-out").onclick = () => scaleGraph(zoom - 25);
  byId("zoom-reset").onclick = () => scaleGraph(100);
  byId("timeline-sort").onchange = event => {
    timelineSort = event.target.value;
    if (mode === "timeline" && timelineData) renderTimeline();
  };
  installGraphPan(byId("rows"));
  byId("filter").onchange = () => showTasks("current", selected);
  byId("previous").onclick = () => loadPage(historyPage.page - 1);
  byId("next").onclick = () => loadPage(historyPage.page + 1);
  byId("query").oninput = () => {
    clearTimeout(historyTimer);
    historyRequest = undefined;
    search();
    if (mode === "history" || queryText()) historyTimer = setTimeout(() => loadPage(0), 220);
  };
  byId("lookup").onsubmit = async event => {
    event.preventDefault();
    const client = api, query = queryText(), from = selected;
    if (!query) return;
    clearTimeout(historyTimer);
    if (!pageFor(query) && !await loadPage(0)) return;
    if (client !== api || queryText() !== query) return;
    const next = searchPosition(view, query, from, pageFor(query));
    if (!next.total) return;
    if (next.id) return follow(next.id);
    if (historyPage.page !== next.page && !await loadPage(next.page)) return;
    if (client === api && queryText() === query && historyPage?.tasks[next.row]) {
      follow(historyPage.tasks[next.row].task_id);
    }
  };
  byId("back").onclick = () => byId("rows").querySelector('[aria-pressed="true"]')?.focus();
}

async function refresh() {
  clearTimeout(timer);
  const client = api;
  if (view) byId("reload").disabled = true;
  let next;
  try {
    next = await readDashboard(client, view, byId("slave-details")?.open);
  } catch (error) {
    if (api !== client) return;
    if (!view || client.closed || error.denied) return disconnect(error);
    byId("stale").textContent = "数据已过期。" + message(error);
    byId("updated").classList.add("offline");
  }
  if (api !== client) return;
  if (next) {
    if (!view) openDashboard();
    // Keep keyboard focus, text selections and scroll position on idle polls.
    const previous = view;
    const roleChanged = view?.role !== next.role;
    const reset = !view || next.changes === null || view.status.graph_version !== next.status.graph_version;
    const pageNumber = pageFor(queryText())?.page ?? 0;
    if (reset) historyPage = historyRequest = undefined;
    view = next;
    byId("stale").textContent = "";
    byId("updated").classList.remove("offline");
    byId("updated").classList.toggle("paused", paused);
    byId("updated").textContent = (paused ? "已暂停 · 上次同步 " : "上次同步 ") + new Date().toLocaleTimeString("zh-CN");
    renderSummary();
    loadMetrics();
    if (mode === "timeline") {
      if (view.role !== "admin") showTasks("current", selected);
      else loadTimeline(true);
    } else if (reset || roleChanged || !patchTasks(previous)) {
      showTasks(mode, selected, pageNumber);
    }
    if (byId("attempts")?.dataset.refresh === "true") {
      const task = view.byId.get(selected) ?? historyPage?.tasks.find(t => t.task_id === selected);
      if (task) loadAttempts(task, byId("attempts"));
    }
    if (!historyRequest && !pageFor(queryText()) && (queryText() || mode === "history")) loadPage(pageNumber, selected);
  }
  byId("reload").disabled = false;
  scheduleRefresh();
}

function renderSummary() {
  const { role, caller, status, current, counts } = view;
  byId("name").textContent = status.project_id;
  byId("caller").textContent = caller;
  byId("role").textContent = role === "admin" ? "管理员" : "成员";
  byId("timeline").hidden = role !== "admin";
  byId("completion").textContent = status.project_complete ? "已完成" : "未完成";
  byId("completion").className = status.project_complete ? "done" : "";
  for (const [key, n] of Object.entries(counts)) byId(key.toLowerCase()).textContent = n;
  byId("total").textContent = current.length;
  byId("progress").max = current.length || 1;
  byId("progress").value = counts.DONE;
  byId("connections").textContent = view.activity?.waiting_connections ?? "—";
  byId("leases").textContent = view.activity?.active_leases ?? "—";
  byId("activity-note").textContent = !view.activity ? "暂时无法获取运行状态" :
    counts.READY && view.activity.waiting_connections === "0" && view.activity.active_leases === "0" ?
      "有任务已就绪，暂无 Slave 等待领取" : "";
  renderSlaves();
  syncStatButtons();
}

// Disconnected tabs and older responses must never replace a newer sample.
async function loadMetrics() {
  if (!view || !byId("metrics-details").open) return;
  const client = api, cursor = view.status.cursor;
  if (cursor && (cursor === metricsCursor || cursor === metricsRequest?.cursor)) return;
  const token = metricsRequest = { cursor };
  const panel = byId("metrics");
  panel.textContent = "正在读取指标…";
  try {
    const { result, role } = await client.prepare({ method: "GetProjectMetrics" }).send();
    if (client !== api || metricsRequest !== token) return;
    if (role === "member" && view.role === "admin") demote();
    if (result.project_id !== view.status.project_id) throw new Error("Unexpected project");
    metricsCursor = cursor;
    panel.replaceChildren();
    for (const [label, value, sample] of metricRows(result)) {
      const cell = element("div", "");
      cell.append(element("span", label), element("strong", value), element("p", sample, "note"));
      panel.append(cell);
    }
  } catch (error) {
    if (client !== api || metricsRequest !== token) return;
    if (client.closed || error.denied) return disconnect(error);
    panel.textContent = "暂未获取运行指标，等待下次同步。";
  } finally {
    if (metricsRequest === token) metricsRequest = undefined;
  }
}

function renderSlaves() {
  const details = byId("slave-details"), list = byId("slaves");
  details.hidden = view.role !== "admin";
  list.replaceChildren();
  if (details.hidden) {
    details.open = false;
    return;
  }
  const slaves = view.activity?.slaves;
  if (!slaves?.length) {
    list.append(element("p", slaves ? "当前没有等待连接或活跃租约。" : "暂未获取执行者明细。", "note"));
    return;
  }
  for (const slave of slaves) {
    const row = element("article", "", "slave");
    const who = element("div", "");
    who.append(element("strong", slave.holder));
    if (slave.waiting_connections !== "0") who.append(element("p", `等待连接 ${slave.waiting_connections}`, "note"));
    row.append(who);
    if (slave.task_id) {
      const task = view.byId.has(slave.task_id) ? taskLink(slave.task_id) : element("code", slave.task_id);
      const times = "开始 " + localTime(slave.started_at) + "\n最近心跳 " + localTime(slave.last_heartbeat_at)
        + "\n租约到期 " + localTime(slave.expires_at);
      row.append(task, element("p", times, "note"));
    } else row.append(element("span", "等待派发", "note"));
    list.append(row);
  }
}

const queryText = () => byId("query").value.trim();
const pageFor = query => historyPage?.query === query ? historyPage : undefined;

async function loadPage(page, target) {
  const client = api, query = queryText();
  const request = historyRequest = readHistoryPage(client, query, page);
  const current = () => client === api && historyRequest === request && query === queryText();
  try {
    const data = await request;
    if (!current()) return false;
    if (page > 0 && !data.tasks.length) return loadPage(0, target);
    historyPage = data;
    if (data.role !== "admin" && view.role === "admin") {
      demote();
    } else if (mode === "history") {
      showTasks(mode, target);
      byId("rows").scrollTop = 0;
    } else search();
    return true;
  } catch (error) {
    if (!current()) return false;
    if (client.closed || error.denied) disconnect(error);
    else {
      if (mode === "history") {
        historyPage = undefined;
        byId("pages").hidden = true;
        selectTask();
        byId("rows").replaceChildren(element("p", message(error), "empty"));
      }
      byId("matches").textContent = "历史读取失败";
    }
    return false;
  } finally {
    if (historyRequest === request) historyRequest = undefined;
  }
}

function search() {
  const query = queryText(), page = query && pageFor(query);
  const { index, total } = searchPosition(view, query, selected, page || undefined);
  byId("matches").textContent = !query ? "" : !page ? "搜索中…" : !total ? "未找到" :
    index < 0 ? `${total} 项` : `${index + 1} / ${total}`;
  byId("locate").disabled = !query || Boolean(page && !total);
  byId("locate").textContent = total > 1 && index >= 0 ? "下一项" : "定位";
}

function centerNode(node) {
  if (!node) return;
  const rows = byId("rows");
  const box = rows.getBoundingClientRect(), rect = node.getBoundingClientRect();
  rows.scrollLeft += rect.left - box.left + (rect.width - box.width) / 2;
  rows.scrollTop += rect.top - box.top + (rect.height - box.height) / 2;
}

function scaleGraph(percent) {
  if (!diagram) return;
  zoom = diagram.zoom(percent);
  byId("zoom-reset").textContent = zoom + "%";
  byId("zoom-in").disabled = zoom === 200;
  byId("zoom-out").disabled = zoom === 25;
  centerNode(diagram.buttons.get(selected));
}

function chooseNode(task, row) {
  if (nearby && task.task_id !== selected) {
    showTasks("graph", task.task_id);
    if (byId("back").offsetWidth) byId("info").focus();
    else diagram.buttons.get(selected).focus({ preventScroll: true });
  } else selectTask(task, row, true);
}

function dependencyCount(task) {
  const pending = task.unfinished.length;
  return pending ? `等待 ${pending} 项` : `${task.depends_on.length} 项`;
}

// With unchanged topology, preserve the SVG, selected row and scroll offsets.
// Only rebuild a filtered list if a task enters or leaves its visible group.
function patchTasks(previous) {
  if (mode === "history") return true;
  if (mode === "graph") {
    diagram?.update(view.changes);
  } else {
    const filter = byId("filter").value || "FAILED";
    for (const task of view.changes) {
      const old = previous.byId.get(task.task_id);
      if (!old || (state(task) === filter) !== (state(old) === filter)) return false;
      const row = taskRows.get(task.task_id);
      if (!row) continue;
      row.querySelector(".badge").replaceWith(badge(task));
      row.lastElementChild.textContent = dependencyCount(task);
    }
  }
  if (selected && (view.changes.some(t => t.task_id === selected) ||
      view.failures.get(selected) !== previous.failures.get(selected) ||
      view.detailError !== previous.detailError)) {
    showDetail(view.byId.get(selected));
  }
  return true;
}

function showTasks(tab, target, pageNumber = 0) {
  diagram = undefined;
  taskRows.clear();
  if (tab === "timeline" && view.role !== "admin") tab = "current";
  mode = tab;
  const past = tab === "history", graph = tab === "graph", timeline = tab === "timeline";
  for (const name of ["current", "graph", "timeline", "history"]) {
    byId(name).setAttribute("aria-pressed", String(name === tab));
  }
  const filter = byId("filter");
  filter.hidden = tab !== "current";
  syncStatButtons();
  byId("labels").hidden = graph || timeline;
  byId("direction").hidden = !graph || !view.current.length;
  byId("timeline-bar").hidden = !timeline;
  const rows = byId("rows");
  rows.classList.toggle("diagram", graph);
  rows.classList.remove("panning");
  const page = pageFor(queryText());
  byId("pages").hidden = !past || !page || page.total <= page.page_size;
  if (timeline) {
    byId("timeline-sort").value = timelineSort;
    if (timelineData && timelineCursor === view.status.cursor) {
      renderTimeline();
    } else {
      byId("timeline-summary").textContent = "正在读取时间线…";
      rows.replaceChildren(element("p", "正在读取执行时间线…", "empty"));
      loadTimeline(false);
    }
    return;
  }
  if (past && !page) {
    rows.replaceChildren(element("p", "正在读取历史记录…", "empty"));
    selectTask();
    loadPage(pageNumber, target);
    return;
  }
  if (past) {
    byId("previous").disabled = page.page === 0;
    byId("next").disabled = (page.page + 1) * page.page_size >= page.total;
    byId("page").textContent = `第 ${page.page + 1} / ${Math.ceil(page.total / page.page_size)} 页 · 共 ${page.total} 项`;
  }
  const tasks = past ? page.tasks : view.current;
  if (graph && tasks.length) {
    const task = view.byId.get(target) || tasks.find(t => t.status === "FAILED") || tasks[0];
    byId("neighbors").setAttribute("aria-pressed", String(nearby));
    diagram = drawGraph(nearby ? neighborhood(view, task) : tasks, taskLabel, chooseNode);
    rows.replaceChildren(diagram.canvas);
    scaleGraph(zoom);
    selectTask(task, diagram.buttons.get(task.task_id));
    return;
  }
  let visible = tasks;
  if (!past) {
    // Keep failures visible even when independent tasks are still running.
    visible = filter.value ? tasks.filter(t => state(t) === filter.value) :
      [...tasks.filter(t => t.status === "FAILED"), ...tasks.filter(t => t.status !== "FAILED")];
  }
  const list = document.createDocumentFragment();
  for (const task of visible) {
    const row = element("button", "", "row");
    const identity = element("span", "", "identity");
    if (task.name) identity.append(element("strong", task.name));
    identity.append(element("code", task.task_id));
    row.append(identity, badge(task), element("span", dependencyCount(task)));
    row.setAttribute("aria-pressed", "false");
    const id = task.task_id;
    row.onclick = () => selectTask(past ? task : view.byId.get(id), row, true);
    taskRows.set(id, row);
    list.append(row);
  }
  if (!visible.length) {
    const empty = past ? "暂无历史记录" : tasks.length ? "没有符合条件的任务" : "项目中还没有任务";
    list.append(element("p", empty, "empty"));
  }
  rows.replaceChildren(list);
  const index = Math.max(0, visible.findIndex(t => t.task_id === target));
  selectTask(visible[index], rows.children[index]);
}

function follow(id) {
  byId("filter").value = "";
  const past = !view.byId.has(id);
  if (past && !pageFor(queryText())?.tasks.some(t => t.task_id === id)) {
    byId("query").value = id;
  }
  showTasks(past ? "history" : mode === "graph" ? "graph" : "current", id);
  byId("rows").querySelector('[aria-pressed="true"]')?.scrollIntoView({ block: "nearest", inline: "nearest" });
}

function taskLink(id, name) {
  const link = element("button", "", "link");
  name ??= view.byId.get(id)?.name ?? historyPage?.tasks.find(t => t.task_id === id)?.name;
  if (name) link.append(element("span", name));
  link.append(element("code", id));
  link.onclick = () => follow(id);
  return link;
}

function links(title, ids, names = []) {
  const group = element("section", "", "links");
  group.append(element("h3", title));
  if (!ids.length) group.append(element("span", "无", "note"));
  ids.forEach((id, index) => group.append(taskLink(id, names[index])));
  return group;
}

function blockedLinks(title, tasks) {
  const group = element("section", "", "links");
  group.append(element("h3", `${title}（${tasks.length}）`));
  for (const task of tasks) {
    const link = taskLink(task.task_id);
    link.append(element("span", `前置任务：${task.depends_on.join("、")}`, "note"));
    group.append(link);
  }
  return group;
}

function selectTask(task, row, clicked = false) {
  selected = task?.task_id;
  search();
  showDetail(task);
  if (!task) return;
  byId("rows").querySelector('[aria-pressed="true"]')?.setAttribute("aria-pressed", "false");
  row.setAttribute("aria-pressed", "true");
  if (mode === "graph") {
    diagram.highlight(selected);
    if (!clicked) centerNode(row);
  }
  if (clicked && byId("back").offsetWidth) byId("info").focus();
}

function renderTimeline() {
  if (mode !== "timeline" || !timelineData) return;
  const model = timelineModel(timelineData, { sort: timelineSort });
  const rows = byId("rows");
  const summary = byId("timeline-summary");
  if (!model.totalAttempts) {
    summary.textContent = "暂无执行记录";
    rows.replaceChildren(element("p", "项目中还没有任何执行记录", "empty"));
    return;
  }
  const parts = [
    `总跨度 ${formatDuration(model.spanMs)}`,
    `峰值并发 ${model.peakConcurrency}`,
    `${model.totalAttempts} 次执行`,
  ];
  if (model.truncated) parts.push("仅显示最近窗口");
  summary.textContent = parts.join(" · ");
  const viewNode = drawTimeline(model, selected, (taskId, button) => {
    const live = view.byId.get(taskId);
    if (live) {
      selectTask(live, button, true);
    } else {
      follow(taskId);
    }
  });
  rows.replaceChildren(viewNode.root);
}

async function loadTimeline(background) {
  if (!view || view.role !== "admin" || mode !== "timeline") return;
  const client = api, cursor = view.status.cursor;
  const hasRunning = view.counts.RUNNING > 0 || (view.activity?.active_leases && view.activity.active_leases !== "0");
  if (background && timelineData && cursor && cursor === timelineCursor && !hasRunning) return;
  if (timelineRequest && timelineRequest.cursor === cursor && !hasRunning) return;
  const token = timelineRequest = { cursor };
  try {
    const result = await readTimeline(client, view.status.project_id);
    if (client !== api || timelineRequest !== token || mode !== "timeline" || view.role !== "admin") return;
    timelineData = result;
    timelineCursor = cursor;
    renderTimeline();
  } catch (error) {
    if (client !== api || timelineRequest !== token) return;
    if (adminError(client, error)) return;
    byId("timeline-summary").textContent = "时间线读取失败";
    if (!timelineData) {
      byId("rows").replaceChildren(element("p", message(error), "empty"));
    }
  } finally {
    if (timelineRequest === token) timelineRequest = undefined;
  }
}

function showDetail(task) {
  const detail = byId("detail");
  detail.replaceChildren();
  if (!task) {
    detail.append(element("p", "选择任务后可查看详情", "empty"));
    return;
  }
  const meta = element("div", "", "meta");
  meta.append(badge(task), element("span", "版本 " + task.node_version));
  detail.append(meta);
  if (task.name) detail.append(element("h3", task.name, "task-name"));
  detail.append(element("code", task.task_id, "task-id"));
  if (task.status === "FAILED") showFailure(task);
  if (task.status === "REPLACED") {
    detail.append(links("拆分后的任务", Object.values(task.replacements), Object.keys(task.replacements)));
  }
  if (task.unfinished.length) detail.append(links("正在等待", task.unfinished));
  detail.append(links("全部前置任务", task.depends_on));
  if (task.status === "FAILED") {
    const { direct, indirect } = blockedTasks(view, task);
    detail.append(blockedLinks("直接阻塞的任务", direct));
    if (indirect.length) detail.append(blockedLinks("间接阻塞的任务", indirect));
  } else if (mode !== "history") {
    detail.append(links("直接后续任务", view.successors.get(task.task_id) || []));
  }
  if (view.role === "admin") {
    detail.append(definitionPanel(task));
    if (task.status === "DONE") detail.append(resultPanel(task));
    const attempts = element("section", "", "links");
    attempts.id = "attempts";
    attempts.append(element("h3", "执行记录"), element("p", "正在读取…", "note"));
    detail.append(attempts);
    loadAttempts(task, attempts);
  }
}

function demote() {
  view.role = "member";
  if (view.activity) delete view.activity.slaves;
  view.failures.clear();
  delete view.pendingList;
  timelineData = timelineCursor = timelineRequest = undefined;
  if (mode === "timeline") mode = "current";
  renderSummary();
  showTasks(mode, selected);
}

function adminError(client, error) {
  if (client !== api) return true;
  if (client.closed) disconnect(error);
  else if (error.denied) demote();
  else return false;
  return true;
}

function jsonViewer(rawText) {
  const formatted = prettyJson(rawText);
  const canFormat = formatted !== rawText;
  let pretty = canFormat;
  const box = element("div", "", "json-view");
  const tools = element("div", "", "json-tools");
  const status = element("span", "", "note");
  const pre = element("pre", pretty ? formatted : rawText);

  if (canFormat) {
    const toggle = element("button", "原始文本", "json-btn");
    toggle.type = "button";
    toggle.onclick = () => {
      pretty = !pretty;
      pre.textContent = pretty ? formatted : rawText;
      toggle.textContent = pretty ? "原始文本" : "美化 JSON";
    };
    tools.append(toggle);
  }
  const copy = element("button", "复制", "json-btn");
  copy.type = "button";
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(pretty ? formatted : rawText);
      status.textContent = "已复制";
    } catch {
      status.textContent = "复制失败";
    }
  };
  tools.append(copy, status);
  box.append(tools, pre);
  return box;
}

function definitionPanel(task) {
  const section = element("section", "", "links result definition");
  const open = element("button", "查看任务定义（Payload 与授权）", "link");
  section.append(open);
  open.onclick = () => {
    const body = element("div", "正在读取任务定义…", "publication");
    section.replaceChildren(element("h3", "任务定义"), body);
    loadDefinition(task, body);
  };
  return section;
}

async function loadDefinition(task, output) {
  const client = api;
  try {
    const def = await readTaskDefinition(client, task);
    if (!output.isConnected || api !== client || view.role !== "admin") return;
    output.replaceChildren(element("p", "Payload", "note"), jsonViewer(def.payload_json));
    output.append(element("p", "资源授权", "note scope-heading"));
    if (!def.scope.length) {
      output.append(element("p", "无资源授权", "note"));
      return;
    }
    const list = element("div", "", "scope-list");
    for (const grant of def.scope) {
      const item = element("div", "", "scope-item");
      const accessLabel = grant.access === "write" ? "写入" : "读取";
      const accessTone = grant.access === "write" ? "waiting" : "done";
      item.append(element("span", accessLabel, "badge " + accessTone), element("code", grant.id));
      const paths = grant.paths?.length ? grant.paths.join("、") : "整个制品";
      item.append(element("span", paths, "note"));
      list.append(item);
    }
    output.append(list);
  } catch (error) {
    if (adminError(client, error)) return;
    const retry = element("button", "重新读取任务定义", "link");
    retry.onclick = () => loadDefinition(task, output);
    output.replaceChildren(element("p", message(error), "note"), retry);
  }
}

function resultPanel(task) {
  const section = element("section", "", "links result");
  const open = element("button", "查看结果与附件", "link");
  section.append(open);
  open.onclick = () => {
    const output = element("div", "正在读取结果…", "publication");
    const files = element("div", "", "files");
    const more = element("button", "读取附件", "link");
    section.replaceChildren(element("h3", "已发布结果"), output, element("h3", "附件"), files, more);
    loadPublication(task, output);
    let offset = 0;
    more.onclick = async () => {
      const client = api;
      more.disabled = true;
      more.textContent = "正在读取附件…";
      try {
        const page = await readResult(client, task, offset);
        if (!section.isConnected || api !== client || view.role !== "admin") return;
        for (const file of page.attachments) files.append(fileRow(task, file));
        offset += page.attachments.length;
        if (!offset) files.append(element("p", "暂无附件", "note"));
        more.hidden = !page.has_more;
        more.textContent = "加载更多附件";
      } catch (error) {
        if (!adminError(client, error)) more.textContent = "读取附件失败，点击重试";
      } finally {
        more.disabled = false;
      }
    };
    more.click();
  };
  return section;
}

async function loadPublication(task, output) {
  const client = api;
  try {
    const result = await readResult(client, task);
    if (!output.isConnected || api !== client || view.role !== "admin") return;
    output.replaceChildren(jsonViewer(result.outputs_json));
    output.append(element("p", "交付 ID " + result.delivery_id, "note"));
    if (result.integrated_revision) {
      output.append(element("p", "集成快照 " + result.integrated_revision, "note"));
    }
    for (const artifact of result.artifacts) {
      const base = artifact.base_revision ? artifact.base_revision + " → " : "";
      output.append(element("strong", artifact.id), element("code", base + artifact.result_revision));
      if (artifact.paths.length) output.append(element("p", artifact.paths.join("、"), "note"));
    }
  } catch (error) {
    if (adminError(client, error)) return;
    const retry = element("button", "重新读取结果", "link");
    retry.onclick = () => loadPublication(task, output);
    output.replaceChildren(element("p", message(error), "note"), retry);
  }
}

function fileRow(task, file) {
  const row = element("div", "", "file");
  const button = element("button", "下载 " + file.name, "link");
  const note = element("p", "", "note");
  row.append(button, element("p", file.size_bytes + " 字节 · SHA-256 " + file.sha256, "note"), note);
  button.onclick = async () => {
    const client = api;
    button.disabled = true;
    note.textContent = "正在下载…";
    try {
      const blob = await downloadFile(client, task, file);
      if (!row.isConnected || api !== client || view.role !== "admin") return;
      const link = document.createElement("a");
      link.href = URL.createObjectURL(blob);
      link.download = file.name;
      link.click();
      setTimeout(() => URL.revokeObjectURL(link.href), 1000);
      note.textContent = "";
    } catch (error) {
      if (!adminError(client, error)) note.textContent = "附件下载失败，请重试。";
    } finally {
      button.disabled = false;
    }
  };
  return row;
}

const outcomes = {
  SUCCESS: ["已完成", "done"], FAILURE: ["失败", "failed"],
  EXPIRED: ["租约过期", "waiting"], SPLIT: ["已拆分", "replaced"],
};
const localTime = ms => ms === null ? "未记录" : new Date(Number(ms)).toLocaleString("zh-CN");

async function loadAttempts(task, panel) {
  const client = api;
  panel.dataset.refresh = "false";
  let history;
  try {
    history = await readAttempts(client, task);
  } catch (error) {
    if (adminError(client, error)) return;
  }
  // Switching tasks, signing out and role changes all detach the old panel.
  if (api !== client || !panel.isConnected || view.role !== "admin") return;
  panel.dataset.refresh = String(!history || task.status === "RUNNING");
  const attempts = history?.attempts;
  panel.replaceChildren(element("h3", attempts?.length ? `执行记录（${attempts.length}）` : "执行记录"));
  if (!attempts?.length) {
    panel.append(element("p", attempts ? "暂无执行记录" : "暂未获取到此版本的执行记录，等待下次同步。", "note"));
    return;
  }
  for (const attempt of attempts) {
    const card = element("article", "", "attempt");
    const [label, color] = outcomes[attempt.outcome] || ["运行中", "running"];
    const meta = element("div", "", "meta");
    meta.append(element("span", label, "badge " + color),
      element("strong", `第 ${attempt.attempt_no} / ${attempt.attempt_limit} 次`),
      element("span", elapsed(attempt, history.observed_at)));
    card.append(meta, element("p", "执行者 " + attempt.holder));
    const end = attempt.ended_at === null ? "租约到期 " + localTime(attempt.expires_at) :
      "结束 " + localTime(attempt.ended_at);
    card.append(element("p", "开始 " + localTime(attempt.started_at) + "\n" + end, "note"));
    if (attempt.reason) card.append(element("p", attempt.reason, "reason"));
    if (attempt.help_request) card.append(element("p", "Worker 提问：" + attempt.help_request));
    panel.append(card);
  }
}

function showFailure(task) {
  const record = view.failures.get(task.task_id);
  const box = element("div", "", "failure");
  byId("detail").append(box);
  box.append(element("h3", "失败原因"));
  if (!record) {
    const reason = view.role === "member" ? "仅项目管理员可查看失败详情。" :
      errors[view.detailError] || "暂未获取到此版本的失败详情，等待下次同步。";
    box.append(element("p", reason));
    return;
  }
  const { failure, failed_at, attempts_used, attempts_allowed } = record;
  box.append(element("p", failure.reason));
  if (failure.help_request) {
    box.append(element("h3", "Worker 提问"), element("p", failure.help_request));
  }
  const time = new Date(Number(failed_at)).toLocaleString("zh-CN");
  box.append(element("p", `尝试 ${attempts_used} / ${attempts_allowed} 次 · ${time}`, "note"));
  byId("detail").append(byId("share").content.cloneNode(true));
  byId("copy-issue").onclick = async () => {
    const note = byId("copy-note");
    try {
      await navigator.clipboard.writeText(issueText(view, task));
      note.textContent = "已复制，可粘贴到与 Agent 的对话中。";
    } catch {
      note.textContent = "无法访问剪贴板，请手动复制问题信息。";
    }
  };
}


const initialProject = new URL(location.href).searchParams.get("project");
if (initialProject) {
  byId("project").value = initialProject;
  byId("connect").requestSubmit();
}
