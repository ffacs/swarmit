import { test } from "node:test";
import assert from "node:assert/strict";
import { ProjectApi } from "../../web/api.mjs";
import { blockedTasks, elapsed, issueText, metricRows, readAttempts, readDashboard, readHistoryPage, readProject, searchPosition, state } from "../../web/project.mjs";

const failed = {
  task_id: "pick", status: "FAILED", node_version: "9007199254740993", depends_on: ["prepare"],
};
const waiting = { task_id: "write", status: "PENDING", depends_on: ["pick"], unfinished: ["pick"] };
const record = {
  ...failed, failure: { reason: "Missing approval", help_request: "Which IDs?" },
  successors: ["write"], guidance: "old guidance",
};
const status = (tasks, role = "admin", graph_version = "1") => Response.json({
  role, caller_id: "owner", result: { project_id: "survey", graph_version, tasks, pending_decisions: [] },
});
const details = task => Response.json({ role: "admin", result: { tasks: [task] } });

function session(...replies) {
  const methods = [];
  const requests = [];
  const api = new ProjectApi("survey", "test-token", {
    transport(_, init) {
      methods.push(JSON.parse(init.body).operation.method);
      requests.push(init.body);
      return replies.shift();
    },
  });
  return { api, methods, requests };
}

test("members see current progress, unfinished dependencies and history across live polls", async () => {
  const ready = { task_id: "count", status: "PENDING", depends_on: [], unfinished: [] };
  const history = [
    { task_id: "old", status: "DELETED", depends_on: ["pick"] },
    { task_id: "parent", status: "REPLACED", depends_on: [], replacements: { child: "count" } },
  ];
  const { api, methods } = session(
    status([ready, failed, waiting, ...history], "member"),
    status([{ ...ready, status: "DONE" }, failed, waiting, ...history], "member"),
  );
  const first = await readProject(api);
  assert.deepEqual(first.current.map(state), ["READY", "FAILED", "WAITING"]);
  assert.deepEqual(first.history, history);
  assert.deepEqual(first.successors.get("pick"), ["write"]);
  const latest = await readProject(api, first);
  assert.deepEqual(latest.counts, { DONE: 1, READY: 0, WAITING: 1, RUNNING: 0, FAILED: 1 });
  assert.deepEqual(methods, ["GetProjectStatus", "GetProjectStatus"]);
});

test("copying a failure uses live successors without repeating the failure list or writing tasks", async () => {
  const { api, methods } = session(
    status([failed, waiting]), details(record),
    status([failed, { ...waiting, task_id: "revised" }], "admin", "2"),
    status([failed], "member", "3"),
  );
  const first = await readProject(api);
  const next = await readProject(api, first);
  const text = issueText(next, failed);
  for (const value of ["survey", "pick", failed.node_version, "prepare", "revised", "Missing approval", "Which IDs?"]) {
    assert.ok(text.includes(value), value);
  }
  assert.doesNotMatch(text, /write|test-token|old guidance/);
  const demoted = await readProject(api, next);
  assert.equal(demoted.failures.size, 0);
  assert.deepEqual(methods, ["GetProjectStatus", "ListFailedTasks", "GetProjectStatus", "GetProjectStatus"]);
});

test("a failure lists each affected task once with all its direct prerequisites", async () => {
  const count = { task_id: "count", status: "DONE", depends_on: ["prepare"] };
  const other = { task_id: "other", status: "PENDING", depends_on: [], unfinished: [] };
  const write = { ...waiting, depends_on: ["pick", "count"] };
  const review = {
    ...waiting, task_id: "review", depends_on: ["pick", "write"], unfinished: ["pick", "write"],
  };
  const merge = {
    ...waiting, task_id: "merge", depends_on: ["write", "review", "count"], unfinished: ["write", "review"],
  };
  const publish = { ...waiting, task_id: "publish", depends_on: ["merge"], unfinished: ["merge"] };
  const history = [
    { task_id: "old", status: "DELETED", depends_on: ["write"] },
    { task_id: "parent", status: "REPLACED", depends_on: ["pick"] },
  ];
  const tasks = [failed, count, write, review, merge, publish, other, ...history];
  const { api } = session(status(tasks), details(record));
  const view = await readProject(api);
  assert.deepEqual(blockedTasks(view, failed), { direct: [write, review], indirect: [merge, publish] });
  assert.deepEqual(issueText(view, failed).split("\n").filter(line => line.includes("阻塞：")), [
    "直接阻塞：write（前置任务：pick、count）",
    "直接阻塞：review（前置任务：pick、write）",
    "间接阻塞：merge（前置任务：write、review、count）",
    "间接阻塞：publish（前置任务：merge）",
  ]);
});

test("a refreshed failure drops all former descendants when it becomes a leaf", async () => {
  const publish = { ...waiting, task_id: "publish", depends_on: ["write"], unfinished: ["write"] };
  const { api } = session(status([failed, waiting, publish]), details(record), status([failed], "admin", "2"));
  const first = await readProject(api);
  assert.deepEqual(blockedTasks(first, failed), { direct: [waiting], indirect: [publish] });
  const next = await readProject(api, first);
  assert.deepEqual(blockedTasks(next, failed), { direct: [], indirect: [] });
  const text = issueText(next, failed);
  assert.match(text, /^直接阻塞：无$/m);
  assert.doesNotMatch(text, /write|publish|间接阻塞/);
});

test("a newer failed version never displays the previous reason even if the two reads race", async () => {
  const newer = { ...failed, node_version: "9007199254740994" };
  const { api } = session(
    status([failed]), details(record),
    status([newer]), details(record),
    status([newer]), details({ ...newer, failure: { reason: "New failure" } }),
  );
  const first = await readProject(api);
  const raced = await readProject(api, first);
  assert.equal(raced.failures.size, 0);
  const current = await readProject(api, raced);
  assert.match(issueText(current, newer), /New failure/);
  assert.doesNotMatch(issueText(current, newer), /Which IDs\?/);
});

test("denied failure reads also discard cached details for unchanged tasks", async () => {
  const { api } = session(
    status([failed]), details(record),
    status([failed, { ...failed, task_id: "another" }]), new Response(null, { status: 403 }),
  );
  const first = await readProject(api);
  assert.equal(first.failures.size, 1);
  const next = await readProject(api, first);
  assert.equal(next.role, "member");
  assert.equal(next.failures.size, 0);
});

test("a lost failure list is replayed only while the reviewed graph is current", async () => {
  const { api, requests } = session(
    status([failed]), new Response("partial"),
    status([failed]), new Response("partial"),
    status([failed], "admin", "2"), details(record),
  );
  const first = await readProject(api);
  assert.equal(first.detailError, "INVALID_RESPONSE");
  const second = await readProject(api, first);
  assert.equal(requests[1], requests[3]);
  const next = await readProject(api, second);
  assert.notEqual(requests[3], requests[5]);
  assert.equal(next.failures.size, 1);
});

test("dashboard counts update independently and a demotion clears administrator data", async () => {
  const activity = (role, waiting_connections) => Response.json({
    role, result: { waiting_connections, active_leases: "0", observed_at: "22" },
  });
  const { api, methods } = session(
    status([failed]), details(record), activity("admin", "1"),
    status([failed]), activity("member", "0"),
    status([failed], "member"), new Response(null, { status: 503 }),
  );
  const first = await readDashboard(api);
  assert.equal(first.activity.waiting_connections, "1");
  assert.equal(first.failures.size, 1);
  const next = await readDashboard(api, first);
  assert.equal(next.role, "member");
  assert.equal(next.failures.size, 0);
  assert.equal(next.activity.waiting_connections, "0");
  const unavailable = await readDashboard(api, next);
  assert.equal(unavailable.activity, undefined);
  assert.equal(methods.filter(method => method === "GetProjectActivity").length, 3);
  assert.ok(!methods.includes("GetTaskHistory"));
});

test("execution records belong to one selected task version and use the Master's time", async () => {
  const attempt = {
    holder: "node", attempt_no: 2, attempt_limit: 3, outcome: null,
    started_at: "5000", ended_at: null, expires_at: "120000",
  };
  const history = (fields = {}, role = "admin") => Response.json({
    role, result: { task_id: failed.task_id, node_version: failed.node_version,
      observed_at: "69000", attempts: [attempt], ...fields },
  });
  const { api, requests } = session(
    status([failed]), history({ task_id: "other" }), history({ node_version: "99" }),
    history({}, "member"), history(),
  );
  await api.prepare({ method: "GetProjectStatus" }).send();
  for (let i = 0; i < 3; i++) assert.equal(await readAttempts(api, failed), null);
  const record = await readAttempts(api, failed);
  assert.deepEqual(JSON.parse(requests.at(-1)).operation, { method: "GetTaskHistory", task_id: "pick" });
  assert.equal(elapsed(record.attempts[0], record.observed_at), "1 分 4 秒");
  assert.equal(elapsed({ ...attempt, ended_at: "5500" }, "69000"), "500 毫秒");
  assert.equal(elapsed({ ...attempt, started_at: null }, "69000"), "用时未记录");
});

test("cursor polls merge changed rows and preserve indices on idle ticks", async () => {
  const update = (cursor, delta, tasks) => Response.json({
    role: "member", caller_id: "owner",
    result: { project_id: "survey", graph_version: cursor === "writer.3" ? "6" : "5", tasks, pending_decisions: [], cursor, delta },
  });
  const parent = { task_id: "pick", status: "RUNNING", depends_on: [] };
  const ready = { ...waiting, unfinished: [] };
  const { api, requests } = session(
    update("writer.0", false, [parent, waiting]),
    update("writer.0", true, []),
    update("writer.1", true, [{ ...parent, status: "DONE" }, ready]),
    update("writer.3", true, [{ ...ready, status: "DELETED" }, { ...ready, task_id: "next" }]),
    update("restart.0", false, [parent]),
  );
  const first = await readProject(api);
  const idle = await readProject(api, first);
  assert.equal(idle.byId, first.byId);
  assert.equal(idle.current, first.current);
  assert.equal(idle.successors, first.successors);
  assert.equal(JSON.parse(requests[1]).operation.since, "writer.0");
  const finished = await readProject(api, idle);
  assert.equal(finished.successors, idle.successors);
  assert.equal(finished.counts.DONE, 1);
  assert.equal(finished.counts.READY, 1);
  assert.equal(idle.counts.WAITING, 1);
  const edited = await readProject(api, finished);
  assert.deepEqual(edited.current.map(t => t.task_id), ["pick", "next"]);
  assert.equal(edited.history[0].task_id, "write");
  assert.deepEqual(edited.successors.get("pick"), ["next"]);
  const fresh = await readProject(api, edited);
  assert.deepEqual(fresh.current, [parent]);
  assert.deepEqual(fresh.history, []);
  assert.equal(fresh.changes, null);
});

test("a large retirement delta resets the cursor once and resumes from the current tasks", async () => {
  const snapshot = (cursor, tasks) => Response.json({
    role: "member", caller_id: "owner",
    result: { project_id: "survey", graph_version: "7", current_only: true,
      tasks, pending_decisions: [], cursor, delta: false },
  });
  const large = () => Response.json({ code: "RESPONSE_TOO_LARGE" }, { status: 422 });
  const { api, requests } = session(
    snapshot("old", [waiting]), large(), snapshot("fresh", []), large(), large(),
  );
  const before = await readProject(api);
  const after = await readProject(api, before);
  assert.equal(after.changes, null);
  assert.equal(after.byId.size, 0);
  assert.equal(after.status.cursor, "fresh");
  await assert.rejects(readProject(api, after), { code: "RESPONSE_TOO_LARGE" });
  assert.deepEqual(requests.map(body => JSON.parse(body).operation.since),
    [undefined, "old", undefined, "fresh", undefined]);
});

test("retired tasks leave the current index and search wraps across history pages", async () => {
  const update = (cursor, delta, tasks) => Response.json({
    role: "member", caller_id: "owner",
    result: { project_id: "survey", graph_version: delta ? "7" : "6", current_only: true,
      tasks, pending_decisions: [], cursor, delta },
  });
  const history = (page, ids) => Response.json({
    role: "member", result: { page, page_size: 2, total: "3", graph_version: "7",
      tasks: ids.map(task_id => ({ task_id, status: "DELETED" })) },
  });
  const { api, requests } = session(
    update("first", false, [waiting, failed]),
    update("second", true, [{ ...waiting, status: "DELETED" }]),
    history(0, ["pick-old", "pick-older"]), history(1, ["pick-first"]),
  );
  const view = await readProject(api, await readProject(api));
  assert.deepEqual(view.status.tasks, [failed]);
  assert.equal(view.byId.has("write"), false);
  assert.equal(JSON.parse(requests[0]).operation.current_only, true);
  const page = await readHistoryPage(api, "pick", 0);
  assert.deepEqual(searchPosition(view, "pick", "pick", page), { index: 0, total: 4, page: 0, row: 0 });
  assert.deepEqual(searchPosition(view, "pick", "pick-older", page), { index: 2, total: 4, page: 1, row: 0 });
  const last = await readHistoryPage(api, "pick", 1);
  assert.deepEqual(searchPosition(view, "pick", "pick-first", last), { index: 3, total: 4, id: "pick" });
  assert.deepEqual(JSON.parse(requests.at(-1)).operation, { method: "GetProjectHistory", query: "pick", page: 1 });
});

test("only expanded administrator views request Slave details and demotions discard them", async () => {
  const slave = {
    holder: "worker", task_id: "count", started_at: "10", last_heartbeat_at: "35",
    expires_at: "130", waiting_connections: "0",
  };
  const counts = { waiting_connections: "0", active_leases: "1" };
  const activity = (role, result) => Response.json({ role, result });
  const { api, requests } = session(
    status([]), activity("admin", counts),
    status([]), activity("admin", { ...counts, slaves: [slave] }),
    status([]), new Response(null, { status: 403 }), activity("member", counts),
    status([], "member"), activity("member", counts),
  );
  const closed = await readDashboard(api);
  assert.equal(JSON.parse(requests[1]).operation.details, false);
  const expanded = await readDashboard(api, closed, true);
  assert.deepEqual(expanded.activity.slaves, [slave]);
  assert.equal(JSON.parse(requests[3]).operation.details, true);
  const demoted = await readDashboard(api, expanded, true);
  assert.equal(demoted.role, "member");
  assert.equal(demoted.activity.slaves, undefined);
  assert.equal(JSON.parse(requests[6]).operation.details, false);
  await readDashboard(api, demoted, true);
  assert.equal(JSON.parse(requests.at(-1)).operation.details, false);
});

test("metric summaries distinguish unknown means and rates from measured zero", () => {
  const rows = metricRows({
    queue_samples: "1", mean_queue_ms: 0, execution_samples: "0", mean_execution_ms: null,
    failed_attempts: "0", expired_attempts: "0", finished_attempts: "0", failure_rate: null,
    retry_attempts: "1", attempts: "4", retry_rate: 0.25,
  });
  assert.deepEqual(rows.map(r => r[1]), ["0.0 毫秒", "—", "—", "25.0%"]);
  assert.match(rows[3][2], /1 \/ 4/);
});
