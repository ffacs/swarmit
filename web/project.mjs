// PENDING covers both tasks a Slave can claim and tasks waiting for inputs.
export function state(task) {
  if (task.status !== "PENDING") return task.status;
  return task.unfinished.length ? "WAITING" : "READY";
}

export async function readProject(api, previous) {
  const { result, role, caller_id } = await api.prepare({ method: "GetProjectStatus" }).send();
  const view = {
    status: result, role, caller: caller_id,
    current: [], history: [], successors: new Map(), failures: new Map(),
    counts: { DONE: 0, RUNNING: 0, READY: 0, WAITING: 0, FAILED: 0 },
  };
  const failed = new Map();
  for (const task of result.tasks) {
    if (task.status === "REPLACED" || task.status === "DELETED") {
      view.history.push(task);
      continue;
    }
    view.current.push(task);
    view.counts[state(task)]++;
    for (const id of task.depends_on) {
      if (!view.successors.has(id)) view.successors.set(id, []);
      view.successors.get(id).push(task.task_id);
    }
    if (role === "admin" && task.status === "FAILED") {
      failed.set(task.task_id, task.node_version);
    }
  }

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
