import { ApiError } from "./api.mjs";

// PENDING covers both tasks a Slave can claim and tasks waiting for inputs.
export function state(task) {
  if (task.status !== "PENDING") return task.status;
  return task.unfinished.length ? "WAITING" : "READY";
}

function indexTasks(result, previous) {
  if (result.delta && !previous?.status.cursor) throw new ApiError("INVALID_RESPONSE");
  const changes = result.delta ? result.tasks : null;
  if (changes?.length === 0) {
    const { current, history, byId, successors, failed, counts, status } = previous;
    result.tasks = status.tasks;
    result.pending_decisions = status.pending_decisions;
    return { current, history, byId, successors, failed, counts, changes };
  }

  // Map replacement preserves creation order. A reset drops all rows from
  // the old writer, including any remembered history and dependency links.
  const byId = new Map(result.delta ? previous.byId : []);
  for (const task of result.tasks) {
    if (result.current_only && ["DELETED", "REPLACED"].includes(task.status)) byId.delete(task.task_id);
    else byId.set(task.task_id, task);
  }
  if (result.delta) result.tasks = Array.from(byId.values());
  const current = [], history = [], failed = new Map();
  const sameGraph = result.delta && result.graph_version === previous.status.graph_version;
  const successors = sameGraph ? previous.successors : new Map();
  const counts = { DONE: 0, RUNNING: 0, READY: 0, WAITING: 0, FAILED: 0 };
  for (const task of result.tasks) {
    if (task.status === "REPLACED" || task.status === "DELETED") {
      history.push(task);
      continue;
    }
    current.push(task);
    counts[state(task)]++;
    if (!sameGraph) {
      for (const id of task.depends_on) {
        if (!successors.has(id)) successors.set(id, []);
        successors.get(id).push(task.task_id);
      }
    }
    if (task.status === "FAILED") failed.set(task.task_id, task.node_version);
  }
  if (result.delta) {
    result.pending_decisions = Array.from(failed.keys(), task_id => ({
      Task: { task_id, needs_answer: byId.get(task_id).needs_answer },
    }));
  }
  return { current, history, byId, successors, failed, counts, changes };
}

export async function readProject(api, previous) {
  const status = since => api.prepare({
    method: "GetProjectStatus", updates: true, current_only: true, since,
  }).send();
  const cursor = previous?.status.cursor;
  const { result, role, caller_id } = await status(cursor).catch(error => {
    // Retirements since the last poll can exceed the entire live graph.
    // A fresh baseline drops those rows and gives the next poll a new cursor.
    if (!cursor || error.code !== "RESPONSE_TOO_LARGE") throw error;
    return status();
  });
  const view = {
    status: result, role, caller: caller_id, failures: new Map(), ...indexTasks(result, previous),
  };
  if (role !== "admin") return view;
  const { failed } = view;
  if (result.cursor && !result.delta) previous = undefined;

  // ListFailedTasks writes a durable receipt. Reuse details for the same
  // failed version, but always derive successors from the live status.
  for (const [id, version] of failed) {
    const record = previous?.failures.get(id);
    if (record?.node_version === version) view.failures.set(id, record);
  }
  if (view.failures.size === failed.size) return view;
  // Recover an interrupted response with the original request ID. A new
  // graph or failure version needs a fresh list, never the old receipt.
  const key = JSON.stringify([result.graph_version, ...failed]);
  const request = previous?.pendingList?.key === key
    ? previous.pendingList.request : api.prepare({ method: "ListFailedTasks" });
  try {
    const list = await request.send();
    if (list.role !== "admin") {
      view.role = "member";
      view.failures.clear();
      return view;
    }
    // An agent can replace tasks between the two reads.
    for (const record of list.result.tasks) {
      if (failed.get(record.task_id) === record.node_version) {
        view.failures.set(record.task_id, record);
      }
    }
  } catch (error) {
    if (api.closed) throw error;
    if (error.denied) {
      view.role = "member";
      view.failures.clear();
    } else {
      view.detailError = error.code;
      if (error.retryable || error.code === "RESPONSE_TOO_LARGE") {
        view.pendingList = { key, request };
      }
    }
  }
  return view;
}

export async function readDashboard(api, previous, showSlaves = false) {
  const view = await readProject(api, previous);
  const details = showSlaves && view.role === "admin";
  const activity = include => api.prepare({ method: "GetProjectActivity", details: include }).send();
  try {
    const { role, result } = await activity(details).catch(error => {
      if (!details || api.closed || !(error.denied || error.code === "RESPONSE_TOO_LARGE")) throw error;
      if (error.denied) view.role = "member";
      return activity(false);
    });
    view.activity = result;
    if (role !== "admin" || view.role !== "admin") {
      view.role = "member";
      delete result.slaves;
    }
  } catch (error) {
    // A missing activity snapshot is different from an idle project.
    if (api.closed || error.denied) throw error;
  }
  if (view.role !== "admin") {
    view.failures.clear();
    delete view.pendingList;
  }
  return view;
}

export async function readAttempts(api, task) {
  const { role, result } = await api.prepare({ method: "GetTaskHistory", task_id: task.task_id }).send();
  if (role !== "admin" || result.task_id !== task.task_id || result.node_version !== task.node_version) {
    return null;
  }
  return result;
}

export function metricRows(m) {
  const duration = ms => ms === null ? "—" : ms < 1000 ? ms.toFixed(1) + " 毫秒" : (ms / 1000).toFixed(2) + " 秒";
  const rate = value => value === null ? "—" : (100 * value).toFixed(1) + "%";
  return [
    ["平均排队", duration(m.mean_queue_ms), `${m.queue_samples} 次 · 从就绪到领取`],
    ["平均执行", duration(m.mean_execution_ms), `${m.execution_samples} 次 · 从领取到结束`],
    ["失败率", rate(m.failure_rate), `${m.failed_attempts} / ${m.finished_attempts} 次结束，含 ${m.expired_attempts} 次过期`],
    ["重试率", rate(m.retry_rate), `${m.retry_attempts} / ${m.attempts} 次领取`],
  ];
}

export async function readResult(api, task, offset) {
  const method = offset === undefined ? "GetTaskResult" : "ListTaskAttachments";
  const { role, result } = await api.prepare({ method, task_id: task.task_id, offset }).send();
  if (role !== "admin") throw new ApiError("PERMISSION_DENIED", 403);
  if (result.task_id !== task.task_id) throw new ApiError("INVALID_RESPONSE");
  return result;
}

export async function readTaskDefinition(api, task) {
  const { role, result } = await api.prepare({ method: "GetTask", task_id: task.task_id }).send();
  if (role !== "admin") throw new ApiError("PERMISSION_DENIED", 403);
  if (result.task_id !== task.task_id) throw new ApiError("INVALID_RESPONSE");
  return result;
}

export async function readTimeline(api, projectId) {
  const { role, result } = await api.prepare({ method: "GetProjectTimeline" }).send();
  if (role !== "admin") throw new ApiError("PERMISSION_DENIED", 403);
  if (result.project_id !== projectId) throw new ApiError("INVALID_RESPONSE");
  return result;
}

// Format valid JSON with 2-space indentation without parsing numbers through
// IEEE-754 floats, so integers beyond 2^53 stay byte-exact.
export function prettyJson(raw) {
  if (typeof raw !== "string") return "";
  try {
    JSON.parse(raw);
  } catch {
    return raw;
  }
  let out = "", depth = 0, i = 0;
  const n = raw.length;
  const indent = level => "  ".repeat(level);
  const skipWs = () => {
    while (i < n && (raw[i] === " " || raw[i] === "\t" || raw[i] === "\n" || raw[i] === "\r")) i++;
  };
  while (i < n) {
    skipWs();
    if (i >= n) break;
    const ch = raw[i];
    if (ch === "\"") {
      let end = i + 1;
      while (end < n) {
        if (raw[end] === "\\") end += 2;
        else if (raw[end] === "\"") { end++; break; }
        else end++;
      }
      out += raw.slice(i, end);
      i = end;
    } else if (ch === "{" || ch === "[") {
      const close = ch === "{" ? "}" : "]";
      i++;
      skipWs();
      if (raw[i] === close) {
        out += ch + close;
        i++;
      } else {
        depth++;
        out += ch + "\n" + indent(depth);
      }
    } else if (ch === "}" || ch === "]") {
      depth = Math.max(0, depth - 1);
      out += "\n" + indent(depth) + ch;
      i++;
    } else if (ch === ",") {
      out += ",\n" + indent(depth);
      i++;
    } else if (ch === ":") {
      out += ": ";
      i++;
    } else {
      let end = i;
      while (end < n && !/[\s,}\]:]/.test(raw[end])) end++;
      out += raw.slice(i, end);
      i = end;
    }
  }
  return out;
}

export async function downloadFile(api, task, file) {
  const blob = await api.prepare({
    method: "DownloadTaskAttachment", task_id: task.task_id, attachment_id: file.attachment_id,
  }).send();
  if (String(blob.size) !== file.size_bytes) throw new ApiError("INVALID_RESPONSE");
  return blob;
}

export function elapsed(attempt, observed) {
  if (attempt.started_at === null) return "用时未记录";
  const ms = Number(attempt.ended_at ?? observed) - Number(attempt.started_at);
  if (ms < 1000) return `${ms} 毫秒`;
  const seconds = Math.floor(ms / 1000);
  if (seconds < 60) return `${seconds} 秒`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} 分 ${seconds % 60} 秒`;
  return `${Math.floor(minutes / 60)} 小时 ${minutes % 60} 分`;
}

export function matchingTasks(view, query) {
  const key = query.trim().toLowerCase();
  if (!key) return [];
  return view.status.tasks.filter(task => task.task_id.toLowerCase().includes(key)
    || task.name?.toLowerCase().includes(key));
}

export async function readHistoryPage(api, query, page) {
  const { role, result } = await api.prepare({ method: "GetProjectHistory", query, page }).send();
  if (result.page !== page) throw new ApiError("INVALID_RESPONSE");
  return { ...result, query, role, total: Number(result.total) };
}

// Locate the next match across current tasks and all filtered history
// pages. Only the visible page needs to be kept in memory.
export function searchPosition(view, query, selected, history) {
  const matches = matchingTasks(view, query);
  const total = matches.length + (history?.total ?? 0);
  let index = matches.findIndex(t => t.task_id === selected);
  const past = history?.tasks.findIndex(t => t.task_id === selected) ?? -1;
  if (past >= 0) index = matches.length + history.page * history.page_size + past;
  const next = total ? (index + 1) % total : 0;
  if (next < matches.length || !total) return { index, total, id: matches[next]?.task_id };
  const offset = next - matches.length;
  return { index, total, page: Math.floor(offset / history.page_size), row: offset % history.page_size };
}

export function blockedTasks(view, task) {
  const blocked = new Set(view.successors.get(task.task_id));
  // Set iteration visits newly added successors once, even when branches merge.
  for (const id of blocked) {
    for (const next of view.successors.get(id) || []) blocked.add(next);
  }
  const direct = [], indirect = [];
  for (const child of view.current) {
    if (!blocked.has(child.task_id)) continue;
    if (child.depends_on.includes(task.task_id)) direct.push(child);
    else indirect.push(child);
  }
  return { direct, indirect };
}

export function issueText(view, task) {
  const { failure } = view.failures.get(task.task_id);
  const { direct, indirect } = blockedTasks(view, task);
  const describe = child => `${child.task_id}（前置任务：${child.depends_on.join("、")}）`;
  return [
    `Swarmit 项目：${view.status.project_id}`,
    `失败任务：${task.task_id}（版本 ${task.node_version}）`,
    `前置任务：${task.depends_on.join("、") || "无"}`,
    `失败原因：${failure.reason}`,
    failure.help_request && `Worker 提问：${failure.help_request}`,
    !direct.length && "直接阻塞：无",
    ...direct.map(child => `直接阻塞：${describe(child)}`),
    ...indirect.map(child => `间接阻塞：${describe(child)}`),
  ].filter(Boolean).join("\n");
}
