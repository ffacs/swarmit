import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  ProtocolError,
  buildPrompt,
  extractJsonObject,
  parseAgentRequest,
  validateAndEncodeResponse,
} from "../../adapters/lib/protocol.mjs";
import { MAINTAINER_SCHEMA, WORKER_SCHEMA } from "../../adapters/lib/schemas.mjs";
import { buildCodexArgs } from "../../adapters/lib/backends/codex.mjs";
import { getBackend, listBackends } from "../../adapters/lib/backends/index.mjs";
import { parseCliArgs } from "../../adapters/swarmit-agent.mjs";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const ADAPTER_ENTRY = path.join(REPO_ROOT, "adapters/swarmit-agent.mjs");

function assertStrictSchema(node, pointer = "$") {
  assert.ok(node && typeof node === "object", `${pointer} must be an object`);
  const types = Array.isArray(node.type) ? node.type : [node.type];
  if (types.includes("object")) {
    assert.equal(node.additionalProperties, false, `${pointer} must set additionalProperties: false`);
    assert.ok(node.properties && typeof node.properties === "object", `${pointer} must declare properties`);
    const propKeys = Object.keys(node.properties).sort();
    assert.ok(Array.isArray(node.required), `${pointer} must declare required`);
    assert.deepEqual([...node.required].sort(), propKeys, `${pointer}.required must list all properties`);
    for (const [key, child] of Object.entries(node.properties)) {
      assertStrictSchema(child, `${pointer}.properties.${key}`);
    }
  }
  if (types.includes("array")) {
    assertStrictSchema(node.items, `${pointer}.items`);
  }
}

function runAdapter(args, stdinText, { cwd = REPO_ROOT, env = process.env } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [ADAPTER_ENTRY, ...args], {
      cwd,
      env,
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => {
      stdout += chunk.toString("utf8");
    });
    child.stderr.on("data", (chunk) => {
      stderr += chunk.toString("utf8");
    });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, stdout, stderr }));
    child.stdin.end(stdinText, "utf8");
  });
}

test("output schemas satisfy strict structured-output constraints", () => {
  assertStrictSchema(WORKER_SCHEMA, "WORKER_SCHEMA");
  assertStrictSchema(MAINTAINER_SCHEMA, "MAINTAINER_SCHEMA");
});

test("parseAgentRequest preserves exact raw context JSON including large integers", () => {
  const raw = JSON.stringify({
    role: "worker",
    system_prompt: "Execute task.",
    context: { task_id: "t1", payload: "__BIG__" },
    tools: [],
  }).replace('"__BIG__"', '{"id":9007199254740993}');

  const parsed = parseAgentRequest(raw);
  assert.equal(parsed.role, "worker");
  assert.equal(parsed.systemPrompt, "Execute task.");
  assert.ok(parsed.contextRaw.includes("9007199254740993"));

  const prompt = buildPrompt(parsed, { mode: "schema", cwd: "/tmp/attempt" });
  assert.ok(prompt.includes("9007199254740993"));
  assert.ok(prompt.includes("outputs_json"));

  assert.throws(() => parseAgentRequest("not json"), ProtocolError);
  assert.throws(
    () => parseAgentRequest(JSON.stringify({ role: "planner", system_prompt: "x", context: {} })),
    ProtocolError,
  );
});

test("validateAndEncodeResponse unwraps worker schema responses and preserves exact numbers", () => {
  const success = validateAndEncodeResponse(
    "worker",
    {
      outcome: "SUCCESS",
      outputs_json: '{"big":9007199254740993,"ok":true}',
      files: ["brief.txt"],
      artifacts: ["repo-a"],
      reason: null,
      help_request: null,
      tasks: null,
    },
    { mode: "schema" },
  );
  assert.equal(
    success,
    '{"outcome":"SUCCESS","outputs":{"big":9007199254740993,"ok":true},"files":["brief.txt"],"artifacts":["repo-a"]}',
  );

  const nullOutputs = validateAndEncodeResponse(
    "worker",
    {
      outcome: "SUCCESS",
      outputs_json: "null",
      files: [],
      artifacts: [],
      reason: null,
      help_request: null,
      tasks: null,
    },
    { mode: "schema" },
  );
  assert.equal(nullOutputs, '{"outcome":"SUCCESS","outputs":null}');

  const failure = validateAndEncodeResponse(
    "worker",
    {
      outcome: "FAILURE",
      outputs_json: null,
      files: null,
      artifacts: null,
      reason: "Missing approved quotes",
      help_request: "Which respondent IDs are approved?",
      tasks: null,
    },
    { mode: "schema" },
  );
  assert.deepEqual(JSON.parse(failure), {
    outcome: "FAILURE",
    reason: "Missing approved quotes",
    help_request: "Which respondent IDs are approved?",
  });

  const split = validateAndEncodeResponse(
    "worker",
    {
      outcome: "SPLIT",
      outputs_json: null,
      files: null,
      artifacts: null,
      reason: null,
      help_request: null,
      tasks: [
        {
          id: "count",
          depends_on: [],
          payload_json: '{"step":"count","limit":9007199254740993}',
          scope: [{ id: "survey", access: "read", paths: [] }],
        },
        {
          id: "write",
          depends_on: ["count"],
          payload_json: '"write brief"',
          scope: [{ id: "repo", access: "write", paths: ["docs/brief.md"] }],
        },
      ],
    },
    { mode: "schema" },
  );
  assert.ok(split.includes("9007199254740993"));
  assert.deepEqual(JSON.parse(split), {
    outcome: "SPLIT",
    tasks: [
      {
        id: "count",
        depends_on: [],
        payload: { step: "count", limit: 9007199254740993 },
        scope: [{ id: "survey", access: "read" }],
      },
      {
        id: "write",
        depends_on: ["count"],
        payload: "write brief",
        scope: [{ id: "repo", access: "write", paths: ["docs/brief.md"] }],
      },
    ],
  });
});

test("validateAndEncodeResponse rejects invalid worker and maintainer payloads", () => {
  assert.throws(
    () =>
      validateAndEncodeResponse(
        "worker",
        {
          outcome: "SUCCESS",
          outputs_json: "{broken",
          files: [],
          artifacts: [],
          reason: null,
          help_request: null,
          tasks: null,
        },
        { mode: "schema" },
      ),
    ProtocolError,
  );
  assert.throws(
    () =>
      validateAndEncodeResponse(
        "worker",
        {
          outcome: "FAILURE",
          outputs_json: null,
          files: null,
          artifacts: null,
          reason: "Valid reason",
          help_request: "   ",
          tasks: null,
        },
        { mode: "schema" },
      ),
    ProtocolError,
  );
  assert.throws(
    () =>
      validateAndEncodeResponse(
        "worker",
        {
          outcome: "SPLIT",
          outputs_json: null,
          files: null,
          artifacts: null,
          reason: null,
          help_request: null,
          tasks: [],
        },
        { mode: "schema" },
      ),
    ProtocolError,
  );
  assert.throws(
    () =>
      validateAndEncodeResponse(
        "worker",
        { outcome: "SUCCESS", outputs: 1, extra: true },
        { mode: "raw" },
      ),
    ProtocolError,
  );
});

test("validateAndEncodeResponse handles maintainer schema and raw responses", () => {
  const encoded = validateAndEncodeResponse(
    "maintainer",
    {
      operations: [
        {
          op: "ADD_NODE",
          node: {
            id: "lint",
            depends_on: ["build"],
            payload_json: '{"cmd":"lint"}',
            scope: [{ id: "repo", access: "read", paths: ["src"] }],
          },
          task_id: null,
          depends_on: null,
        },
        { op: "REMOVE_NODE", node: null, task_id: "dup-1", depends_on: null },
        { op: "ADD_EDGE", node: null, task_id: "t2", depends_on: "t1" },
        { op: "REMOVE_EDGE", node: null, task_id: "t3", depends_on: "t0" },
      ],
      relied_on: ["build", "dup-1"],
      artifacts: ["repo"],
    },
    { mode: "schema" },
  );
  assert.deepEqual(JSON.parse(encoded), {
    operations: [
      {
        op: "ADD_NODE",
        node: {
          id: "lint",
          depends_on: ["build"],
          payload: { cmd: "lint" },
          scope: [{ id: "repo", access: "read", paths: ["src"] }],
        },
      },
      { op: "REMOVE_NODE", task_id: "dup-1" },
      { op: "ADD_EDGE", task_id: "t2", depends_on: "t1" },
      { op: "REMOVE_EDGE", task_id: "t3", depends_on: "t0" },
    ],
    relied_on: ["build", "dup-1"],
    artifacts: ["repo"],
  });

  const extracted = extractJsonObject('Here is the result:\n```json\n{"operations":[]}\n```');
  assert.deepEqual(extracted, { operations: [] });
});

test("CLI parsing, codex args, and backend registry work as expected", () => {
  const opts = parseCliArgs([
    "--backend",
    "codex",
    "--bin",
    "/usr/local/bin/codex",
    "--model",
    "gpt-5.4",
    "--effort",
    "high",
    "--sandbox",
    "read-only",
    "--profile",
    "fast",
    "--extra-arg",
    "--no-subagents",
  ]);
  assert.equal(opts.backend, "codex");
  assert.equal(opts.bin, "/usr/local/bin/codex");
  assert.equal(opts.model, "gpt-5.4");
  assert.equal(opts.effort, "high");
  assert.equal(opts.sandbox, "read-only");
  assert.equal(opts.profile, "fast");
  assert.deepEqual(opts.extraArgs, ["--no-subagents"]);

  const workerArgs = buildCodexArgs({
    role: "worker",
    cwd: "/work",
    schemaPath: "/tmp/s.json",
    outputPath: "/tmp/o.json",
  });
  assert.ok(workerArgs.includes("workspace-write"));
  assert.equal(workerArgs.at(-1), "-");

  const maintainerArgs = buildCodexArgs({
    role: "maintainer",
    cwd: "/work",
    schemaPath: "/tmp/s.json",
    outputPath: "/tmp/o.json",
  });
  assert.ok(maintainerArgs.includes("read-only"));

  assert.deepEqual(listBackends(), ["codex", "noop", "claude", "gemini"]);
  assert.throws(() => getBackend("unknown"), /Unknown backend/);
});

test("end-to-end adapter runs mock codex without polluting workspace and cleans temp files", async () => {
  const fixtureDir = await mkdtemp(path.join(os.tmpdir(), "swarmit-adapter-test-"));
  const workspaceDir = path.join(fixtureDir, "attempt");
  const recordFile = path.join(fixtureDir, "recorded.json");
  const mockCodex = path.join(fixtureDir, "mock-codex.mjs");

  try {
    await writeFile(
      mockCodex,
      `#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
const stdin = readFileSync(0, "utf8");
const schemaIdx = args.indexOf("--output-schema");
const outIdx = args.indexOf("-o");
const schemaPath = args[schemaIdx + 1];
const outPath = args[outIdx + 1];
const mode = process.env.MOCK_MODE || "worker-success";
writeFileSync(process.env.RECORD_FILE, JSON.stringify({ args, stdin, schemaPath, outPath }));
if (mode === "fail") {
  process.stderr.write("rate limit exceeded\\n");
  process.exit(1);
}
if (mode === "bad-json") {
  writeFileSync(outPath, "not valid json");
  process.exit(0);
}
if (mode === "maintainer-ok") {
  writeFileSync(outPath, JSON.stringify({ operations: [], relied_on: [], artifacts: [] }));
  process.exit(0);
}
writeFileSync("brief.txt", "done\\n");
writeFileSync(outPath, JSON.stringify({
  outcome: "SUCCESS",
  outputs_json: '{"answer":42,"big":9007199254740993}',
  files: ["brief.txt"],
  artifacts: [],
  reason: null,
  help_request: null,
  tasks: null
}));
`,
      { encoding: "utf8", mode: 0o755 },
    );
    await chmod(mockCodex, 0o755);

    const { mkdir } = await import("node:fs/promises");
    await mkdir(workspaceDir);

    const workerRequest = JSON.stringify({
      role: "worker",
      system_prompt: "Run the worker task.",
      context: { task_id: "t-1", payload: "__BIG__" },
      tools: [],
    }).replace('"__BIG__"', '{"count":9007199254740993}');

    // 1. Successful Worker run
    const ok = await runAdapter(
      ["--backend", "codex", "--bin", mockCodex, "--model", "gpt-5.4", "--effort", "medium"],
      workerRequest,
      {
        cwd: workspaceDir,
        env: { ...process.env, RECORD_FILE: recordFile, MOCK_MODE: "worker-success" },
      },
    );
    assert.equal(ok.code, 0, ok.stderr);
    assert.equal(
      ok.stdout.trim(),
      '{"outcome":"SUCCESS","outputs":{"answer":42,"big":9007199254740993},"files":["brief.txt"]}',
    );

    const recorded = JSON.parse(await readFile(recordFile, "utf8"));
    assert.ok(recorded.args.includes("--skip-git-repo-check"));
    assert.ok(recorded.args.includes("--ephemeral"));
    assert.ok(recorded.args.includes("workspace-write"));
    assert.ok(recorded.args.includes("gpt-5.4"));
    assert.ok(recorded.args.includes("medium"));
    assert.ok(recorded.stdin.includes("9007199254740993"));
    assert.equal(recorded.schemaPath.startsWith(workspaceDir), false);
    assert.equal(recorded.outPath.startsWith(workspaceDir), false);

    // Only the Worker's own output file should exist in the attempt workspace.
    assert.deepEqual(await readdir(workspaceDir), ["brief.txt"]);

    // Temp schema/output files must be cleaned up.
    await assert.rejects(() => readFile(recorded.schemaPath, "utf8"));
    await assert.rejects(() => readFile(recorded.outPath, "utf8"));

    // 2. Worker backend failure becomes a retryable FAILURE without help_request
    const failed = await runAdapter(["--backend", "codex", "--bin", mockCodex], workerRequest, {
      cwd: workspaceDir,
      env: { ...process.env, RECORD_FILE: recordFile, MOCK_MODE: "fail" },
    });
    assert.equal(failed.code, 0);
    const failedJson = JSON.parse(failed.stdout);
    assert.equal(failedJson.outcome, "FAILURE");
    assert.match(failedJson.reason, /codex exited with code 1.*rate limit exceeded/);
    assert.equal("help_request" in failedJson, false);

    // 3. Worker invalid output becomes a retryable FAILURE
    const badJson = await runAdapter(["--backend", "codex", "--bin", mockCodex], workerRequest, {
      cwd: workspaceDir,
      env: { ...process.env, RECORD_FILE: recordFile, MOCK_MODE: "bad-json" },
    });
    assert.equal(badJson.code, 0);
    assert.equal(JSON.parse(badJson.stdout).outcome, "FAILURE");

    // 4. Maintainer defaults to read-only sandbox and exits non-zero on failure
    const maintainerRequest = JSON.stringify({
      role: "maintainer",
      system_prompt: "Review the graph.",
      context: { project_id: "demo", graph: { graph_version: 1, tasks: [] } },
      tools: [],
    });
    const mOk = await runAdapter(["--backend", "codex", "--bin", mockCodex], maintainerRequest, {
      cwd: workspaceDir,
      env: { ...process.env, RECORD_FILE: recordFile, MOCK_MODE: "maintainer-ok" },
    });
    assert.equal(mOk.code, 0, mOk.stderr);
    assert.equal(mOk.stdout.trim(), '{"operations":[]}');
    const mRecorded = JSON.parse(await readFile(recordFile, "utf8"));
    assert.ok(mRecorded.args.includes("read-only"));

    const mFail = await runAdapter(["--backend", "codex", "--bin", mockCodex], maintainerRequest, {
      cwd: workspaceDir,
      env: { ...process.env, RECORD_FILE: recordFile, MOCK_MODE: "fail" },
    });
    assert.equal(mFail.code, 1);
    assert.equal(mFail.stdout, "");

    // 5. noop Maintainer works with zero external process; rejects Worker
    const noopOk = await runAdapter(["--backend", "noop"], maintainerRequest, {
      cwd: workspaceDir,
    });
    assert.equal(noopOk.code, 0);
    assert.equal(noopOk.stdout.trim(), '{"operations":[]}');

    const noopWorker = await runAdapter(["--backend", "noop"], workerRequest, {
      cwd: workspaceDir,
    });
    assert.equal(noopWorker.code, 0);
    assert.equal(JSON.parse(noopWorker.stdout).outcome, "FAILURE");
  } finally {
    await rm(fixtureDir, { recursive: true, force: true });
  }
});
