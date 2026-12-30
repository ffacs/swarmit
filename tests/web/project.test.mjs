import { test } from "node:test";
import assert from "node:assert/strict";
import { ProjectApi } from "../../web/api.mjs";
import { issueText, readProject, state } from "../../web/project.mjs";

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
