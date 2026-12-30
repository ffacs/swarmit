import { test } from "node:test";
import assert from "node:assert/strict";
import { ProjectApi } from "../../web/api.mjs";
import { prettyJson, readTaskDefinition, readTimeline } from "../../web/project.mjs";
import { formatDuration, timelineModel } from "../../web/timeline.mjs";

const signedIn = (role = "admin") => Response.json({
  caller_id: "owner",
  role,
  result: { project_id: "survey", tasks: [], pending_decisions: [] },
});

async function open(transport) {
  let first = true;
  const api = new ProjectApi("survey", "test-token", {
    transport(...args) {
      if (!first) return transport(...args);
      first = false;
      return signedIn();
    },
  });
  await api.prepare({ method: "GetProjectStatus" }).send();
  return api;
}

test("prettyJson formats nested JSON without losing integers above 2^53 or mangling strings", () => {
  const raw = '{"id":9007199254740993,"msg":"a:b, {c} [d] \\"q\\"","empty":{},"arr":[1,{"k":true},[]]}';
  const pretty = prettyJson(raw);
  assert.ok(pretty.includes("9007199254740993"));
  assert.ok(pretty.includes('"a:b, {c} [d] \\"q\\""'));
  assert.ok(pretty.includes('"empty": {}'));
  assert.ok(pretty.includes("[]"));
  assert.deepEqual(JSON.parse(pretty), JSON.parse(raw));
  // Primitives and invalid JSON pass through safely.
  assert.equal(prettyJson("true"), "true");
  assert.equal(prettyJson("{not-json"), "{not-json");
});

test("timelineModel computes peak concurrency, queue wait, running ends and sort order", () => {
  const data = {
    project_id: "survey",
    observed_at: "2000",
    truncated: false,
    entries: [
      {
        task_id: "t1", name: "Prepare", attempt_no: 1, attempt_limit: 3, holder: "s1",
        queued_at: "1000", started_at: "1100", ended_at: "1400", expires_at: "3000", outcome: "FAILURE",
      },
      {
        task_id: "t1", name: "Prepare", attempt_no: 2, attempt_limit: 3, holder: "s2",
        queued_at: "1400", started_at: "1500", ended_at: "1800", expires_at: "3000", outcome: "SUCCESS",
      },
      {
        task_id: "t2", name: "Count", attempt_no: 1, attempt_limit: 3, holder: "s1",
        queued_at: "1100", started_at: "1200", ended_at: null, expires_at: "3000", outcome: null,
      },
    ],
  };

  const byStart = timelineModel(data, { sort: "start" });
  assert.equal(byStart.minTime, 1000);
  assert.equal(byStart.maxTime, 2000);
  assert.equal(byStart.spanMs, 1000);
  assert.equal(byStart.peakConcurrency, 2);
  assert.equal(byStart.totalAttempts, 3);
  assert.deepEqual(byStart.rows.map(r => r.task_id), ["t1", "t2"]);
  assert.equal(byStart.rows[0].attempts.length, 2);
  assert.equal(byStart.rows[0].attempts[0].queueMs, 100);
  assert.equal(byStart.rows[0].attempts[0].execMs, 300);
  assert.equal(byStart.rows[1].attempts[0].running, true);
  assert.equal(byStart.rows[1].attempts[0].execEnd, 2000);

  const byRecent = timelineModel(data, { sort: "recent" });
  assert.deepEqual(byRecent.rows.map(r => r.task_id), ["t2", "t1"]);

  const empty = timelineModel({ project_id: "survey", observed_at: "5000", truncated: false, entries: [] });
  assert.equal(empty.totalAttempts, 0);
  assert.equal(empty.peakConcurrency, 0);
  assert.deepEqual(empty.rows, []);

  assert.equal(formatDuration(250), "250 毫秒");
  assert.equal(formatDuration(1500), "1.5 秒");
  assert.equal(formatDuration(65_000), "1 分 5 秒");
});

test("readTaskDefinition and readTimeline validate admin role and exact responses", async () => {
  const replies = [
    Response.json({
      role: "admin",
      result: {
        task_id: "t1",
        name: "Count",
        node_version: "2",
        status: "PENDING",
        depends_on: [],
        payload_json: '{"big":9007199254740993}',
        scope: [{ id: "repo", access: "read", paths: ["src"] }],
      },
    }),
    Response.json({
      role: "admin",
      result: {
        project_id: "survey",
        observed_at: "2000",
        truncated: false,
        entries: [{
          task_id: "t1", attempt_no: 1, attempt_limit: 3, holder: "s1",
          queued_at: "1000", started_at: "1100", ended_at: "1500", expires_at: "3000", outcome: "SUCCESS",
        }],
      },
    }),
    Response.json({
      role: "member",
      result: {
        project_id: "survey",
        observed_at: "2000",
        truncated: false,
        entries: [],
      },
    }),
  ];
  const api = await open(() => replies.shift());

  const def = await readTaskDefinition(api, { task_id: "t1" });
  assert.equal(def.payload_json, '{"big":9007199254740993}');
  assert.equal(def.scope[0].access, "read");

  const tl = await readTimeline(api, "survey");
  assert.equal(tl.entries.length, 1);

  await assert.rejects(readTimeline(api, "survey"), { code: "PERMISSION_DENIED" });
});
