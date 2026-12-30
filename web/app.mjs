import { ProjectApi } from "./api.mjs";
import { blockedTasks, issueText, readProject, state } from "./project.mjs";

const byId = id => document.getElementById(id);
const labels = {
  READY: "已就绪", WAITING: "等待依赖", RUNNING: "运行中", DONE: "已完成",
  FAILED: "失败", REPLACED: "已拆分", DELETED: "已删除",
};
const errors = {
  PROJECT_REQUIRED: "请输入项目 ID。",
  INVALID_TOKEN: "请检查访问令牌的格式。",
  UNAUTHENTICATED: "令牌无效或已失效，请重新连接。",
  PERMISSION_DENIED: "无权查看此项目，请检查项目 ID 和访问权限。",
  RESPONSE_TOO_LARGE: "数据超出 Master 的响应大小限制。",
  INVALID_RESPONSE: "Master 返回的数据不完整。",
};
const message = error => errors[error.code] || "无法同步项目，请检查与 Master 的连接。";
let api, view, selected, timer;
let history = false;

function element(tag, text, className) {
  const node = document.createElement(tag);
  node.textContent = text;
  if (className) node.className = className;
  return node;
}

function badge(task) {
  const key = state(task);
  const label = task.needs_answer ? "需要协助" : labels[key];
  return element("span", label, "badge " + key.toLowerCase());
}

function disconnect(error) {
  clearTimeout(timer);
  api?.close();
  api = view = selected = undefined;
  history = false;
  byId("workspace").replaceChildren();
  byId("login").hidden = false;
  byId("login-error").textContent = error ? message(error) : "";
  byId("open").disabled = false;
  byId("token").value = "";
  byId("token").focus();
}

byId("connect").onsubmit = event => {
  event.preventDefault();
  if (api) return;
  try {
    api = new ProjectApi(byId("project").value, byId("token").value);
    byId("login-error").textContent = "";
    byId("token").value = "";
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
  byId("current").onclick = () => showTasks(false);
  byId("history").onclick = () => showTasks(true);
  byId("filter").onchange = () => showTasks(false);
  byId("back").onclick = () => byId("rows").querySelector('[aria-pressed="true"]')?.focus();
}

async function refresh() {
  clearTimeout(timer);
  const client = api;
  if (view) byId("reload").disabled = true;
  let next;
  try {
    next = await readProject(client, view);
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
    const changed = !view || view.role !== next.role ||
      view.detailError !== next.detailError || view.failures.size !== next.failures.size ||
      JSON.stringify(view.status.tasks) !== JSON.stringify(next.status.tasks);
    view = next;
    byId("stale").textContent = "";
    byId("updated").classList.remove("offline");
    byId("updated").textContent = "上次同步 " + new Date().toLocaleTimeString("zh-CN");
    renderSummary();
    if (changed) showTasks(history, selected);
  }
  byId("reload").disabled = false;
  timer = setTimeout(refresh, 5000);
}

function renderSummary() {
  const { role, caller, status, current, counts } = view;
  byId("name").textContent = status.project_id;
  byId("caller").textContent = caller;
  byId("role").textContent = role === "admin" ? "管理员" : "成员";
  byId("completion").textContent = status.project_complete ? "已完成" : "未完成";
  byId("completion").className = status.project_complete ? "done" : "";
  for (const [key, n] of Object.entries(counts)) byId(key.toLowerCase()).textContent = n;
  byId("total").textContent = current.length;
  byId("progress").max = current.length || 1;
  byId("progress").value = counts.DONE;
}

function showTasks(past, target) {
  history = past;
  byId("history").setAttribute("aria-pressed", past);
  byId("current").setAttribute("aria-pressed", !past);
  const filter = byId("filter");
  filter.hidden = past;
  const tasks = past ? view.history : view.current;
  let visible = tasks;
  if (!past) {
    // Keep failures visible even when independent tasks are still running.
    visible = filter.value ? tasks.filter(t => state(t) === filter.value) :
      [...tasks.filter(t => t.status === "FAILED"), ...tasks.filter(t => t.status !== "FAILED")];
  }
  const rows = byId("rows");
  const list = document.createDocumentFragment();
  for (const task of visible) {
    const row = element("button", "", "row");
    const pending = task.unfinished.length;
    const dependencies = pending ? `等待 ${pending} 项` : `${task.depends_on.length} 项`;
    row.append(element("code", task.task_id), badge(task), element("span", dependencies));
    row.setAttribute("aria-pressed", "false");
    row.onclick = () => selectTask(task, row, true);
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
  showTasks(view.history.some(t => t.task_id === id), id);
  byId("rows").querySelector('[aria-pressed="true"]')?.scrollIntoView({ block: "nearest" });
}

function taskLink(id, name) {
  const link = element("button", "", "link");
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
  const detail = byId("detail");
  detail.replaceChildren();
  if (!task) {
    detail.append(element("p", "选择任务后可查看详情", "empty"));
    return;
  }
  byId("rows").querySelector('[aria-pressed="true"]')?.setAttribute("aria-pressed", "false");
  row.setAttribute("aria-pressed", "true");
  const meta = element("div", "", "meta");
  meta.append(badge(task), element("span", "版本 " + task.node_version));
  detail.append(meta, element("code", task.task_id, "task-id"));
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
  } else if (!history) {
    detail.append(links("直接后续任务", view.successors.get(task.task_id) || []));
  }
  if (clicked && byId("back").offsetWidth) byId("info").focus();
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
