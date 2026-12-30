import { test } from "node:test";
import assert from "node:assert/strict";
import { ApiError, ProjectApi } from "../../web/api.mjs";
import { downloadFile, readResult } from "../../web/project.mjs";

const status = { method: "GetProjectStatus" };
const deletion = {
  method: "DeleteTask",
  task_id: "t1",
  expected_node_version: "9007199254740993",
};
const signedIn = (caller = "user", role = "admin") => Response.json({
  caller_id: caller,
  role,
  result: { project_id: "survey", tasks: [], pending_decisions: [] },
});

async function open(transport, options) {
  let first = true;
  const api = new ProjectApi("survey", "test-token", {
    ...options,
    transport(...args) {
      if (!first) return transport(...args);
      first = false;
      return signedIn();
    },
  });
  await api.prepare(status).send();
  return api;
}

test("only the same-origin request header carries a token and the server supplies the identity", async () => {
  assert.throws(() => new ProjectApi(" ", "test-token"), { code: "PROJECT_REQUIRED" });
  for (const token of ["", "  ", "a b", "a\nb", "bad:token", "="]) {
    assert.throws(() => new ProjectApi("survey", token), { code: "INVALID_TOKEN" });
  }
  const bodies = [];
  const api = new ProjectApi("survey", "  test-token\n", {
    transport(url, init) {
      assert.equal(url, "/api");
      assert.equal(init.headers.Authorization, "Bearer test-token");
      assert.equal(init.headers["Content-Type"], "application/json");
      assert.equal(init.method, "POST");
      assert.equal(init.mode, "same-origin");
      assert.equal(init.credentials, "omit");
      assert.equal(init.redirect, "error");
      assert.equal(init.cache, "no-store");
      assert.equal(init.referrerPolicy, "strict-origin");
      assert.equal(init.body.includes("test-token"), false);
      bodies.push(JSON.parse(init.body));
      return signedIn("member-a", "member");
    },
  });
  assert.throws(() => api.prepare(deletion), { code: "STATUS_REQUIRED" });
  assert.equal(JSON.stringify(api), "{}");
  const first = api.prepare(status);
  await first.send();
  const second = api.prepare(status);
  await second.send();
  assert.notEqual(first.id, second.id);
  assert.match(first.id, /^[a-f0-9]{32}$/);
  assert.deepEqual(bodies[0], { project_id: "survey", operation: status, request_id: first.id });
  assert.equal(bodies[1].expected_caller_id, "member-a");
  assert.equal(bodies[1].request_id, second.id);
});

test("a lost or malformed reply preserves the request ID, task and exact reviewed version", async () => {
  const sent = [];
  const result = { task_id: "t1", status: "DELETED" };
  const api = await open((_, init) => {
    sent.push(init.body);
    if (sent.length === 1) throw new Error("connection for test-token lost");
    if (sent.length === 2) return new Response("partial");
    if (sent.length === 3) return new Response("upstream failure", { status: 503 });
    if (sent.length === 4) return Response.json({ role: "admin", result: {} });
    return Response.json({ role: "admin", result });
  });
  const draft = { ...deletion };
  const write = api.prepare(draft);
  draft.task_id = "t2";
  draft.expected_node_version = "9007199254740994";
  await assert.rejects(write.send(), error => error.code === "NETWORK_ERROR" &&
    error.retryable && !String(error).includes("test-token"));
  await assert.rejects(write.send(), { code: "INVALID_RESPONSE", retryable: true });
  await assert.rejects(write.send(), { status: 503, retryable: true });
  await assert.rejects(write.send(), { code: "INVALID_RESPONSE", retryable: true });
  assert.deepEqual((await write.send()).result, result);
  assert.equal(new Set(sent).size, 1);
  assert.deepEqual(JSON.parse(sent[0]).operation, deletion);
  assert.notEqual(api.prepare(draft).id, write.id);
});

test("a business refusal is final and keeps the recorded successor IDs", async () => {
  const requests = [];
  const api = await open((_, init) => {
    requests.push(init.body);
    if (requests.length === 1) {
      return new Response(new ReadableStream({
        start(controller) { controller.error(new TypeError("interrupted")); },
      }), { status: 409 });
    }
    return Response.json({
      code: "HAS_DEPENDENTS",
      related_task_ids: ["a", "b"],
    }, { status: 409 });
  });
  const remove = api.prepare({ method: "DeleteTask", task_id: "c" });
  await assert.rejects(remove.send(), { code: "INVALID_RESPONSE", status: 409, retryable: true });
  await assert.rejects(remove.send(), error =>
    error instanceof ApiError && !error.retryable && !error.denied &&
    error.code === "HAS_DEPENDENTS" && error.relatedTaskIds.join(",") === "a,b");
  assert.equal(requests[0], requests[1]);
});

test("denial of an admin action permits a fresh member read, revocation ends the session", async () => {
  const replies = [
    new Response("denied", { status: 403 }),
    signedIn("user", "member"),
    new Response(null, { status: 403 }),
  ];
  const api = await open(() => replies.shift());
  const list = api.prepare({ method: "ListFailedTasks" });
  await assert.rejects(list.send(), { code: "PERMISSION_DENIED", denied: true, retryable: false });
  assert.equal(api.closed, false);
  assert.equal((await api.prepare(status).send()).role, "member");
  await assert.rejects(api.prepare(status).send(), { denied: true });
  assert.equal(api.closed, true);
  await assert.rejects(list.send(), { code: "SESSION_CLOSED" });
  assert.throws(() => api.prepare(status), { code: "SESSION_CLOSED" });
});

test("identity changes or unauthorized writes close the client even without a JSON error body", async () => {
  const api = await open(() => signedIn("different"));
  await assert.rejects(api.prepare(status).send(), { denied: true, status: 401 });
  assert.equal(api.closed, true);
  const other = await open(() => new Response("cut off", { status: 401 }));
  await assert.rejects(other.prepare(deletion).send(), { code: "UNAUTHENTICATED" });
  assert.equal(other.closed, true);
  const blocked = await open(() => new Response(null, { status: 403 }));
  await assert.rejects(blocked.prepare(status).send(), { code: "PERMISSION_DENIED" });
  assert.equal(blocked.closed, true);
});

test("the request deadline covers reading the response and a timeout can be replayed", async () => {
  const ids = [];
  const api = await open((_, init) => {
    ids.push(JSON.parse(init.body).request_id);
    if (ids.length > 1) return signedIn();
    return {
      status: 200,
      ok: true,
      json: () => new Promise((_, reject) => {
        init.signal.addEventListener("abort", () => reject(init.signal.reason), { once: true });
      }),
    };
  }, { timeoutMs: 10 });
  const poll = api.prepare(status);
  await assert.rejects(poll.send(), { code: "TIMEOUT", retryable: true });
  await poll.send();
  assert.deepEqual(ids, [poll.id, poll.id]);
});

test("signing out aborts pending fetches and drops a late reply even if transport ignored abort", async () => {
  const pending = [];
  const api = await open((_, init) => new Promise(resolve => {
    pending.push({ resolve, signal: init.signal });
  }));
  const a = api.prepare(status).send();
  const b = api.prepare(deletion).send();
  assert.equal(pending.length, 2);
  api.close();
  for (const call of pending) {
    assert.equal(call.signal.aborted, true);
    call.resolve(signedIn());
  }
  await assert.rejects(a, { code: "SESSION_CLOSED" });
  await assert.rejects(b, { code: "SESSION_CLOSED" });
});

test("administrator results preserve exact JSON and validate the task, role and attachment pages", async () => {
  const task = { task_id: "count" };
  const output = ' { "value": 9007199254740993123456789 } ';
  const item = { ...task, delivery_id: "d", outputs_json: output, artifacts: [] };
  const responses = [
    Response.json({ role: "admin", result: item }),
    Response.json({ role: "member", result: item }),
    Response.json({ role: "admin", result: { ...item, task_id: "other" } }),
    Response.json({ role: "admin", result: { ...task, attachments: [], has_more: true } }),
    Response.json({ role: "admin", result: { ...task, attachments: [], has_more: false } }),
  ];
  const ops = [];
  const api = await open((_, init) => {
    ops.push(JSON.parse(init.body).operation);
    return responses.shift();
  });
  assert.equal((await readResult(api, task)).outputs_json, output);
  await assert.rejects(readResult(api, task), { denied: true });
  await assert.rejects(readResult(api, task), { code: "INVALID_RESPONSE" });
  await assert.rejects(readResult(api, task, 0), { code: "INVALID_RESPONSE" });
  assert.equal((await readResult(api, task, 10)).has_more, false);
  assert.deepEqual(ops[0], { method: "GetTaskResult", ...task });
  assert.deepEqual(ops.at(-1), { method: "ListTaskAttachments", ...task, offset: 10 });
});

test("downloads use the authenticated POST and reject truncated files and nonbinary responses", async () => {
  const file = { attachment_id: "f", size_bytes: "3" };
  const task = { task_id: "a" };
  const binary = bytes => new Response(new Uint8Array(bytes), { headers: { "Content-Type": "application/octet-stream" } });
  const responses = [binary([1, 2, 3]), binary([1]), Response.json({ ok: true }), new Response(null, { status: 403 })];
  const api = await open((url, init) => {
    assert.equal(url, "/api");
    assert.equal(init.headers.Authorization, "Bearer test-token");
    assert.deepEqual(JSON.parse(init.body).operation, {
      method: "DownloadTaskAttachment", task_id: "a", attachment_id: "f",
    });
    return responses.shift();
  });
  const data = await downloadFile(api, task, file);
  assert.deepEqual(new Uint8Array(await data.arrayBuffer()), new Uint8Array([1, 2, 3]));
  await assert.rejects(downloadFile(api, task, file), { code: "INVALID_RESPONSE" });
  await assert.rejects(downloadFile(api, task, file), { code: "INVALID_RESPONSE" });
  await assert.rejects(downloadFile(api, task, file), { denied: true });
});
