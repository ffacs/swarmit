import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { parseCliArgs } from "../../mcp/swarmit-mcp.mjs";
import {
  DEFAULT_PROTOCOL_VERSION,
  JSON_RPC_ERRORS,
} from "../../mcp/lib/server.mjs";
import {
  TOOL_DEFINITIONS,
  ValidationError,
  buildCliInvocation,
  formatCliError,
  listTools,
  resolveDownloadDir,
  runSwarmitCli,
} from "../../mcp/lib/tools.mjs";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const MCP_SCRIPT = path.join(REPO_ROOT, "mcp/swarmit-mcp.mjs");

function createFakeSwarmit(dir) {
  const scriptPath = path.join(dir, "fake-swarmit.mjs");
  const script = `#!/usr/bin/env node
import { readFileSync } from "node:fs";

const args = process.argv.slice(2);
const stdin = readFileSync(0, "utf8");

if (args.includes("SLEEP_TASK")) {
  const timer = setTimeout(() => {
    process.stdout.write(JSON.stringify({ ok: true }) + "\\n");
  }, 15000);
  process.on("SIGTERM", () => {
    clearTimeout(timer);
    process.exit(143);
  });
} else if (args.includes("REFUSE_DELETE")) {
  process.stdout.write(JSON.stringify({
    task_id: "REFUSE_DELETE",
    refusal: {
      code: "TASK_HAS_SUCCESSORS",
      task_state: "FAILED",
      related_task_ids: ["child-1"],
    },
  }) + "\\n");
  process.stderr.write("swarmit: TASK_HAS_SUCCESSORS  deletion refused for REFUSE_DELETE\\n");
  process.exit(1);
} else if (args.includes("BOOM_TASK")) {
  process.stderr.write("swarmit: TASK_NOT_FOUND  missing task\\n");
  process.exit(1);
} else {
  // Emit a JSON response that also preserves raw stdin verbatim when present.
  const payload = {
    argv: args,
    stdin_raw: stdin,
  };
  process.stdout.write(JSON.stringify(payload) + "\\n");
}
`;
  writeFileSync(scriptPath, script, "utf8");
  chmodSync(scriptPath, 0o755);
  return scriptPath;
}

function startMcpProcess({ args = [], env = {} }) {
  const child = spawn(process.execPath, [MCP_SCRIPT, ...args], {
    stdio: ["pipe", "pipe", "pipe"],
    env: {
      PATH: process.env.PATH || "",
      ...env,
    },
  });

  const queue = [];
  const waiters = [];
  let buffer = "";
  let stderr = "";

  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    buffer += chunk;
    while (true) {
      const idx = buffer.indexOf("\n");
      if (idx === -1) break;
      const line = buffer.slice(0, idx);
      buffer = buffer.slice(idx + 1);
      if (line.trim().length === 0) continue;
      const parsed = JSON.parse(line);
      if (waiters.length > 0) {
        waiters.shift()(parsed);
      } else {
        queue.push(parsed);
      }
    }
  });

  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    stderr += chunk;
  });

  function send(obj) {
    child.stdin.write(`${JSON.stringify(obj)}\n`);
  }

  function sendRaw(line) {
    child.stdin.write(`${line}\n`);
  }

  function nextMessage(timeoutMs = 5000) {
    if (queue.length > 0) {
      return Promise.resolve(queue.shift());
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = waiters.indexOf(onMessage);
        if (idx >= 0) waiters.splice(idx, 1);
        reject(new Error(`Timed out waiting for MCP message. stderr: ${stderr}`));
      }, timeoutMs);
      const onMessage = (msg) => {
        clearTimeout(timer);
        resolve(msg);
      };
      waiters.push(onMessage);
    });
  }

  async function request(id, method, params) {
    const msg = params === undefined
      ? { jsonrpc: "2.0", id, method }
      : { jsonrpc: "2.0", id, method, params };
    send(msg);
    return nextMessage();
  }

  async function close() {
    child.stdin.end();
    await new Promise((resolve) => child.once("close", resolve));
    return { exitCode: child.exitCode, stderr };
  }

  return { child, send, sendRaw, nextMessage, request, close, getStderr: () => stderr };
}

test("parseCliArgs parses flags and env defaults and rejects invalid options", () => {
  const fromEnv = parseCliArgs([], {
    SWARMIT_BIN: "/opt/swarmit",
    SWARMIT_MASTER: "ssh://master.example:7331",
    SWARMIT_PROJECT: "alpha",
    SWARMIT_TOKEN_FILE: "/etc/swarmit/admin.token",
    SWARMIT_CA_CERT: "/etc/swarmit/ca.pem",
    SWARMIT_RESPONSE_BYTES: "4096",
    SWARMIT_DOWNLOAD_ROOT: "/tmp/dl",
    SWARMIT_MCP_TIMEOUT_MS: "15000",
  });
  assert.equal(fromEnv.swarmitBin, "/opt/swarmit");
  assert.equal(fromEnv.master, "ssh://master.example:7331");
  assert.equal(fromEnv.project, "alpha");
  assert.equal(fromEnv.tokenFile, undefined);
  assert.equal(fromEnv.caCert, undefined);
  assert.equal(fromEnv.responseBytes, 4096);
  assert.equal(fromEnv.downloadRoot, "/tmp/dl");
  assert.equal(fromEnv.timeoutMs, 15000);
  assert.equal(fromEnv.readOnly, false);

  const overridden = parseCliArgs(
    ["--project", "beta", "--read-only", "--timeout-ms", "5000"],
    { SWARMIT_PROJECT: "alpha" },
  );
  assert.equal(overridden.project, "beta");
  assert.equal(overridden.readOnly, true);
  assert.equal(overridden.timeoutMs, 5000);

  assert.throws(() => parseCliArgs(["--unknown"]), /Unknown option/);
  assert.throws(() => parseCliArgs(["--response-bytes", "512"]), />= 1024/);
  assert.throws(() => parseCliArgs(["--timeout-ms", "0"]), />= 1/);
  assert.throws(() => parseCliArgs(["--project"]), /Missing value/);
});

test("resolveDownloadDir confines targets and blocks traversal and symlink escapes", () => {
  const base = realpathSync(mkdtempSync(path.join(os.tmpdir(), "swarmit-mcp-dl-")));
  try {
    const root = path.join(base, "allowed");
    const outside = path.join(base, "outside");
    mkdirSync(root);
    mkdirSync(outside);
    symlinkSync(outside, path.join(root, "escape-link"));
    symlinkSync(path.join(root, "missing-target"), path.join(root, "dangling-link"));

    assert.equal(
      resolveDownloadDir("run-1/sub", root),
      path.join(root, "run-1/sub"),
    );
    assert.equal(
      resolveDownloadDir(path.join(root, "direct"), root),
      path.join(root, "direct"),
    );

    assert.throws(
      () => resolveDownloadDir("../outside/x", root),
      /within the configured download root/,
    );
    assert.throws(
      () => resolveDownloadDir(outside, root),
      /within the configured download root/,
    );
    assert.throws(
      () => resolveDownloadDir("escape-link/nested", root),
      /resolves outside the configured download root/,
    );
    assert.throws(
      () => resolveDownloadDir("dangling-link/nested", root),
      (err) => err instanceof ValidationError && /unresolvable symlink/.test(err.message),
    );
  } finally {
    rmSync(base, { recursive: true, force: true });
  }
});

test("the CLI supplies the saved SSH identity and project by default", () => {
  assert.deepEqual(buildCliInvocation("swarmit_status", {}, {}).argv, ["status", "--json"]);
  for (const input of ["identity", "host_key", "master", "token_file"]) {
    assert.throws(() => buildCliInvocation("swarmit_status", { [input]: "override" }, {}), /Unexpected argument/);
  }
});

test("listTools and buildCliInvocation enforce read-only mode and strict inputs", () => {
  const all = listTools({ readOnly: false });
  const ro = listTools({ readOnly: true });
  assert.equal(all.length, TOOL_DEFINITIONS.length);
  assert.equal(all.length, 26);
  assert.equal(ro.length, 15);
  assert.deepEqual(
    ro.map((t) => t.name),
    [
      "swarmit_projects",
      "swarmit_status",
      "swarmit_wait",
      "swarmit_metrics",
      "swarmit_activity",
      "swarmit_artifacts",
      "swarmit_artifact_read",
      "swarmit_artifact_diff",
      "swarmit_task_show",
      "swarmit_task_history",
      "swarmit_task_failures",
      "swarmit_task_export",
      "swarmit_task_result",
      "swarmit_task_results",
      "swarmit_task_read_attachment",
    ],
  );

  assert.throws(() => parseCliArgs(["--token-file", "secret"]), /Unknown option/);
  const cfg = {
    project: "demo",
    readOnly: true,
  };
  assert.throws(
    () => buildCliInvocation("swarmit_task_add", { payload: "hi" }, cfg),
    /--read-only/,
  );
  assert.throws(
    () => buildCliInvocation("swarmit_task_download", { task_id: "t1", output_dir: "./out" }, cfg),
    /--read-only/,
  );
  assert.throws(
    () => buildCliInvocation("swarmit_status", { token_file: "/etc/passwd" }, cfg),
    /Unexpected argument/,
  );
  assert.throws(
    () => buildCliInvocation("swarmit_task_add", { payload: 1, payload_json: "1" }, { ...cfg, readOnly: false }),
    /exactly one/,
  );
});

test("MCP stdio server handles lifecycle, all 11 tools, exact big integers, refusals, and cancellation", async () => {
  const tmp = realpathSync(mkdtempSync(path.join(os.tmpdir(), "swarmit-mcp-e2e-")));
  let client;
  try {
    const fakeBin = createFakeSwarmit(tmp);
    const dlRoot = path.join(tmp, "downloads");
    mkdirSync(dlRoot);

    client = startMcpProcess({
      args: [
        "--swarmit-bin",
        fakeBin,
        "--master",
        "ssh://127.0.0.1:7331",
        "--project",
        "survey",
        "--download-root",
        dlRoot,
      ],
    });

    // 1. Initialize negotiation
    const init = await client.request(1, "initialize", {
      protocolVersion: "2025-06-18",
      capabilities: {},
      clientInfo: { name: "test-client", version: "1.0.0" },
    });
    assert.equal(init.result.protocolVersion, "2025-06-18");
    assert.equal(init.result.serverInfo.name, "swarmit-mcp");
    assert.ok(init.result.capabilities.tools);

    // Unknown protocol version falls back cleanly
    const initFallback = await client.request(2, "initialize", {
      protocolVersion: "1999-01-01",
    });
    assert.equal(initFallback.result.protocolVersion, DEFAULT_PROTOCOL_VERSION);

    // Notification produces no reply; ping immediately succeeds with id 3
    client.send({ jsonrpc: "2.0", method: "notifications/initialized" });
    const pong = await client.request(3, "ping");
    assert.deepEqual(pong, { jsonrpc: "2.0", id: 3, result: {} });

    // 2. List tools
    const listed = await client.request(4, "tools/list");
    assert.equal(listed.result.tools.length, 26);

    // 3. Status & metrics
    const statusRes = await client.request(5, "tools/call", {
      name: "swarmit_status",
      arguments: { request_id: "req-status" },
    });
    assert.equal(statusRes.result.isError, false);
    const statusOut = JSON.parse(statusRes.result.content[0].text);
    assert.deepEqual(statusOut.argv, [
      "status",
      "--project",
      "survey",
      "--json",
      "--master",
      "ssh://127.0.0.1:7331",
      "--request-id",
      "req-status",
    ]);

    const statusFiltered = JSON.parse(
      (await client.request("5b", "tools/call", {
        name: "swarmit_status",
        arguments: { current_only: true, since: "epoch.true.3" },
      })).result.content[0].text,
    );
    assert.ok(statusFiltered.argv.includes("--current-only"));
    assert.ok(statusFiltered.argv.includes("--since"));
    assert.ok(statusFiltered.argv.includes("epoch.true.3"));

    const waitRes = JSON.parse(
      (await client.request("5c", "tools/call", {
        name: "swarmit_wait",
        arguments: {
          since_graph_version: 2,
          task_ids: ["t1", "t2"],
          current_only: true,
          timeout_ms: 12000,
        },
      })).result.content[0].text,
    );
    assert.deepEqual(waitRes.argv.slice(0, 2), ["status", "--wait"]);
    assert.ok(waitRes.argv.includes("--since-graph-version"));
    assert.ok(waitRes.argv.includes("2"));
    assert.ok(waitRes.argv.includes("--task"));
    assert.ok(waitRes.argv.includes("t1"));
    assert.ok(waitRes.argv.includes("t2"));
    assert.ok(waitRes.argv.includes("--current-only"));
    assert.ok(waitRes.argv.includes("--timeout-ms"));
    assert.ok(waitRes.argv.includes("12000"));

    const metricsRes = await client.request(6, "tools/call", {
      name: "swarmit_metrics",
      arguments: {},
    });
    const metricsOut = JSON.parse(metricsRes.result.content[0].text);
    assert.equal(metricsOut.argv[0], "status");
    assert.equal(metricsOut.argv[1], "--metrics");

    const activityOut = JSON.parse(
      (await client.request("6a", "tools/call", {
        name: "swarmit_activity",
        arguments: { details: true },
      })).result.content[0].text,
    );
    assert.deepEqual(activityOut.argv.slice(0, 3), ["status", "--activity", "--details"]);

    const artifactsRes = await client.request("6b", "tools/call", {
      name: "swarmit_artifacts",
      arguments: {},
    });
    const artifactsOut = JSON.parse(artifactsRes.result.content[0].text);
    assert.deepEqual(artifactsOut.argv.slice(0, 2), ["artifact", "list"]);

    // 4. Hyphenated task ID safely separated by `--`
    const showRes = await client.request(7, "tools/call", {
      name: "swarmit_task_show",
      arguments: { task_id: "-weird-id" },
    });
    const showOut = JSON.parse(showRes.result.content[0].text);
    assert.deepEqual(showOut.argv.slice(-2), ["--", "-weird-id"]);

    const historyOut = JSON.parse(
      (await client.request("7b", "tools/call", {
        name: "swarmit_task_history",
        arguments: { task_id: "hist-1" },
      })).result.content[0].text,
    );
    assert.deepEqual(historyOut.argv.slice(0, 2), ["task", "history"]);
    assert.deepEqual(historyOut.argv.slice(-2), ["--", "hist-1"]);

    // 5. Failures, export, result
    const failuresOut = JSON.parse(
      (await client.request(8, "tools/call", { name: "swarmit_task_failures" }))
        .result.content[0].text,
    );
    assert.deepEqual(failuresOut.argv.slice(0, 2), ["task", "failures"]);

    const exportOut = JSON.parse(
      (await client.request(9, "tools/call", {
        name: "swarmit_task_export",
        arguments: { task_id: "failed-1" },
      })).result.content[0].text,
    );
    assert.deepEqual(exportOut.argv.slice(0, 2), ["task", "export"]);
    assert.deepEqual(exportOut.argv.slice(-2), ["--", "failed-1"]);

    const resultOut = JSON.parse(
      (await client.request(10, "tools/call", {
        name: "swarmit_task_result",
        arguments: { task_id: "done-1", max_output_bytes: 2048 },
      })).result.content[0].text,
    );
    assert.deepEqual(resultOut.argv.slice(0, 4), ["task", "result", "--max-output-bytes", "2048"]);

    const resultsOut = JSON.parse(
      (await client.request("10a", "tools/call", {
        name: "swarmit_task_results",
        arguments: { task_ids: ["done-1", "done-2"], max_output_bytes: 1024 },
      })).result.content[0].text,
    );
    assert.deepEqual(resultsOut.argv.slice(0, 4), ["task", "results", "--max-output-bytes", "1024"]);
    assert.deepEqual(resultsOut.argv.slice(-3), ["--", "done-1", "done-2"]);

    const readAttOut = JSON.parse(
      (await client.request("10b", "tools/call", {
        name: "swarmit_task_read_attachment",
        arguments: { task_id: "done-1", attachment: "brief.txt", max_bytes: 4096 },
      })).result.content[0].text,
    );
    assert.deepEqual(readAttOut.argv.slice(0, 4), ["task", "read-attachment", "--max-bytes", "4096"]);
    assert.deepEqual(readAttOut.argv.slice(-3), ["--", "done-1", "brief.txt"]);

    // 6. task_add with payload_json preserving >2^53 integer, depends_on, and scope
    const addRes = await client.request(11, "tools/call", {
      name: "swarmit_task_add",
      arguments: {
        name: "Count responses",
        payload_json: '{"big":9007199254740993}',
        depends_on: ["prep-1"],
        scope: [{ id: "repo", access: "write", paths: ["src/api"] }],
      },
    });
    const addOut = JSON.parse(addRes.result.content[0].text);
    assert.equal(addOut.stdin_raw, '{"big":9007199254740993}');
    assert.ok(addOut.argv.includes("--payload-file"));
    assert.ok(addOut.argv.includes("--name"));
    assert.ok(addOut.argv.includes("Count responses"));
    assert.ok(addOut.argv.includes("--depends-on"));
    assert.ok(addOut.argv.includes("prep-1"));
    assert.ok(addOut.argv.includes("--grant"));
    assert.ok(addOut.argv.includes('{"id":"repo","access":"write","paths":["src/api"]}'));

    // 7. task_add_batch with mixed payload and payload_json
    const batchRes = await client.request(12, "tools/call", {
      name: "swarmit_task_add_batch",
      arguments: {
        tasks: [
          { id: "a", name: "Step A", payload_json: '{"id":9007199254740993}' },
          { id: "b", depends_on: ["a"], payload: { step: "B" } },
        ],
      },
    });
    const batchOut = JSON.parse(batchRes.result.content[0].text);
    assert.deepEqual(batchOut.argv.slice(0, 4), ["task", "add-batch", "--file", "-"]);
    assert.equal(
      batchOut.stdin_raw,
      '{"tasks":[{"id":"a","name":"Step A","payload":{"id":9007199254740993}},{"id":"b","depends_on":["a"],"payload":{"step":"B"}}]}',
    );

    const dryBatchOut = JSON.parse(
      (await client.request("12b", "tools/call", {
        name: "swarmit_task_add_batch",
        arguments: {
          dry_run: true,
          tasks: [{ id: "only", payload: { check: true } }],
        },
      })).result.content[0].text,
    );
    assert.ok(dryBatchOut.argv.includes("--dry-run"));

    // 8. task_rebuild with export_json
    const rebuildDoc = '{"project_id":"survey","root_task_id":"r1","graph_version":2,"big":9007199254740993}';
    const rebuildRes = await client.request(13, "tools/call", {
      name: "swarmit_task_rebuild",
      arguments: { export_json: rebuildDoc },
    });
    const rebuildOut = JSON.parse(rebuildRes.result.content[0].text);
    assert.deepEqual(rebuildOut.argv.slice(0, 4), ["task", "rebuild", "--file", "-"]);
    assert.equal(rebuildOut.stdin_raw, rebuildDoc);

    const patchRes = await client.request("13b", "tools/call", {
      name: "swarmit_task_patch_rebuild",
      arguments: {
        root_task_id: "r1",
        expected_graph_version: 2,
        updates: {
          root: { payload_json: '{"big":9007199254740993}' },
        },
        remove: ["old-child"],
        add: [{ id: "new-child", depends_on: ["r1"], payload: { ok: true } }],
      },
    });
    const patchOut = JSON.parse(patchRes.result.content[0].text);
    assert.deepEqual(patchOut.argv.slice(0, 4), ["task", "patch-rebuild", "--file", "-"]);
    assert.deepEqual(patchOut.argv.slice(-2), ["--", "r1"]);
    assert.equal(
      patchOut.stdin_raw,
      '{"expected_graph_version":2,"updates":{"root":{"payload":{"big":9007199254740993}}},"remove":["old-child"],"add":[{"id":"new-child","depends_on":["r1"],"payload":{"ok":true}}]}',
    );

    // 9. task_delete normal + refusal preserving stdout JSON
    const delOk = JSON.parse(
      (await client.request(14, "tools/call", {
        name: "swarmit_task_delete",
        arguments: { task_id: "leaf-1", expected_node_version: 3 },
      })).result.content[0].text,
    );
    assert.ok(delOk.argv.includes("--expected-node-version"));
    assert.ok(delOk.argv.includes("3"));
    assert.deepEqual(delOk.argv.slice(-2), ["--", "leaf-1"]);

    const delRefused = await client.request(15, "tools/call", {
      name: "swarmit_task_delete",
      arguments: { task_id: "REFUSE_DELETE" },
    });
    assert.equal(delRefused.result.isError, true);
    const delRefusedParsed = JSON.parse(delRefused.result.content[0].text);
    assert.equal(delRefusedParsed.error.code, "TASK_HAS_SUCCESSORS");
    assert.equal(delRefusedParsed.error.retryable, false);
    assert.equal(delRefusedParsed.error.replay_same_request_id, false);
    assert.deepEqual(delRefusedParsed.error.refusal.related_task_ids, ["child-1"]);

    const cancelOut = JSON.parse(
      (await client.request("15b", "tools/call", {
        name: "swarmit_task_cancel",
        arguments: { task_id: "run-1", reason: "no longer needed" },
      })).result.content[0].text,
    );
    assert.deepEqual(cancelOut.argv.slice(0, 4), ["task", "cancel", "--reason", "no longer needed"]);
    assert.deepEqual(cancelOut.argv.slice(-2), ["--", "run-1"]);

    const retryOut = JSON.parse(
      (await client.request("15c", "tools/call", {
        name: "swarmit_task_retry",
        arguments: {
          task_id: "fail-1",
          expected_node_version: 4,
          extra_attempts: 2,
          hint: "Use staging bucket",
        },
      })).result.content[0].text,
    );
    assert.deepEqual(retryOut.argv.slice(0, 8), [
      "task",
      "retry",
      "--expected-node-version",
      "4",
      "--extra-attempts",
      "2",
      "--hint",
      "Use staging bucket",
    ]);
    assert.deepEqual(retryOut.argv.slice(-2), ["--", "fail-1"]);

    const updateOut = JSON.parse(
      (await client.request("15d", "tools/call", {
        name: "swarmit_task_update",
        arguments: {
          task_id: "pend-1",
          expected_node_version: 2,
          name: "New Name",
          payload_json: '{"big":9007199254740993}',
          depends_on: [],
          timeout_ms: 45000,
          priority: 10,
          tags: ["gpu", "linux"],
        },
      })).result.content[0].text,
    );
    assert.ok(updateOut.argv.includes("update"));
    assert.ok(updateOut.argv.includes("--clear-depends-on"));
    assert.ok(updateOut.argv.includes("--timeout-ms"));
    assert.ok(updateOut.argv.includes("45000"));
    assert.ok(updateOut.argv.includes("--priority"));
    assert.ok(updateOut.argv.includes("10"));
    assert.ok(updateOut.argv.includes("--tag"));
    assert.ok(updateOut.argv.includes("gpu"));
    assert.ok(updateOut.argv.includes("linux"));
    assert.equal(updateOut.stdin_raw, '{"big":9007199254740993}');
    assert.deepEqual(updateOut.argv.slice(-2), ["--", "pend-1"]);

    const artReadOut = JSON.parse(
      (await client.request("15e", "tools/call", {
        name: "swarmit_artifact_read",
        arguments: {
          artifact_id: "repo",
          revision: "abc123",
          path: "src/lib.rs",
          max_bytes: 8192,
        },
      })).result.content[0].text,
    );
    assert.deepEqual(artReadOut.argv.slice(0, 8), [
      "artifact",
      "read",
      "--revision",
      "abc123",
      "--path",
      "src/lib.rs",
      "--max-bytes",
      "8192",
    ]);
    assert.deepEqual(artReadOut.argv.slice(-2), ["--", "repo"]);

    const artDiffOut = JSON.parse(
      (await client.request("15f", "tools/call", {
        name: "swarmit_artifact_diff",
        arguments: {
          artifact_id: "repo",
          base_revision: "rev1",
          target_revision: "rev2",
          paths: ["src", "tests"],
          max_bytes: 16384,
        },
      })).result.content[0].text,
    );
    assert.deepEqual(artDiffOut.argv.slice(0, 12), [
      "artifact",
      "diff",
      "--base",
      "rev1",
      "--target",
      "rev2",
      "--path",
      "src",
      "--path",
      "tests",
      "--max-bytes",
      "16384",
    ]);
    assert.deepEqual(artDiffOut.argv.slice(-2), ["--", "repo"]);

    const projectsOut = JSON.parse(
      (await client.request("15g", "tools/call", {
        name: "swarmit_projects",
        arguments: {},
      })).result.content[0].text,
    );
    assert.deepEqual(projectsOut.argv.slice(0, 2), ["project", "list"]);

    const artRegOut = JSON.parse(
      (await client.request("15h", "tools/call", {
        name: "swarmit_artifact_register",
        arguments: {
          artifact_id: "spec",
          kind: "file",
          content: "hello spec\n",
        },
      })).result.content[0].text,
    );
    assert.deepEqual(artRegOut.argv.slice(0, 6), [
      "artifact",
      "register",
      "--kind",
      "file",
      "--file",
      "-",
    ]);
    assert.equal(artRegOut.stdin_raw, "hello spec\n");
    assert.deepEqual(artRegOut.argv.slice(-2), ["--", "spec"]);

    const trigOut = JSON.parse(
      (await client.request("15i", "tools/call", {
        name: "swarmit_maintenance_trigger",
        arguments: {},
      })).result.content[0].text,
    );
    assert.deepEqual(trigOut.argv.slice(0, 2), ["project", "trigger-maintenance"]);

    // 10. task_download confined inside --download-root
    const dlOk = JSON.parse(
      (await client.request(16, "tools/call", {
        name: "swarmit_task_download",
        arguments: { task_id: "done-1", output_dir: "batch-1" },
      })).result.content[0].text,
    );
    assert.ok(dlOk.argv.includes("--output"));
    assert.ok(dlOk.argv.includes(path.join(dlRoot, "batch-1")));

    const dlBlocked = await client.request(17, "tools/call", {
      name: "swarmit_task_download",
      arguments: { task_id: "done-1", output_dir: "../escape" },
    });
    assert.equal(dlBlocked.error.code, JSON_RPC_ERRORS.INVALID_PARAMS);

    // 11. CLI error surfaces as structured JSON with isError: true
    const cliErr = await client.request(18, "tools/call", {
      name: "swarmit_task_show",
      arguments: { task_id: "BOOM_TASK" },
    });
    assert.equal(cliErr.result.isError, true);
    const cliErrParsed = JSON.parse(cliErr.result.content[0].text);
    assert.equal(cliErrParsed.error.code, "TASK_NOT_FOUND");
    assert.equal(cliErrParsed.error.retryable, false);

    // Verify retryability classification for stale graph vs transport errors
    const staleErr = JSON.parse(
      formatCliError({
        exitCode: 1,
        stdout: "",
        stderr: 'swarmit: request "req-42": STALE_GRAPH  graph version changed',
      }),
    );
    assert.equal(staleErr.error.code, "STALE_GRAPH");
    assert.equal(staleErr.error.request_id, "req-42");
    assert.equal(staleErr.error.retryable, true);
    assert.equal(staleErr.error.replay_same_request_id, false);

    const netErr = JSON.parse(
      formatCliError({
        exitCode: 1,
        stdout: "",
        stderr: 'swarmit: request "req-99": Unavailable  transport error',
      }),
    );
    assert.equal(netErr.error.code, "Unavailable");
    assert.equal(netErr.error.request_id, "req-99");
    assert.equal(netErr.error.retryable, true);
    assert.equal(netErr.error.replay_same_request_id, true);

    // 12. Protocol error cases
    client.sendRaw("{not valid json");
    const parseErr = await client.nextMessage();
    assert.equal(parseErr.error.code, JSON_RPC_ERRORS.PARSE_ERROR);

    const unknownMethod = await client.request(19, "resources/list");
    assert.equal(unknownMethod.error.code, JSON_RPC_ERRORS.METHOD_NOT_FOUND);

    const unknownTool = await client.request(20, "tools/call", {
      name: "swarmit_nonexistent",
      arguments: {},
    });
    assert.equal(unknownTool.error.code, JSON_RPC_ERRORS.INVALID_PARAMS);

    // 13. Cancellation aborts in-flight CLI child without sending a response for id 21
    client.send({
      jsonrpc: "2.0",
      id: 21,
      method: "tools/call",
      params: { name: "swarmit_task_show", arguments: { task_id: "SLEEP_TASK" } },
    });
    await new Promise((r) => setTimeout(r, 100));
    client.send({
      jsonrpc: "2.0",
      method: "notifications/cancelled",
      params: { requestId: 21, reason: "user cancelled" },
    });
    const afterCancel = await client.request(22, "ping");
    assert.equal(afterCancel.id, 22);

    const { exitCode } = await client.close();
    client = null;
    assert.equal(exitCode, 0);
  } finally {
    if (client) await client.close().catch(() => {});
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("MCP server reports missing CLI as isError and honors --read-only over stdio", async () => {
  let client = startMcpProcess({
    args: ["--read-only", "--swarmit-bin", "/missing/swarmit"],
    env: {},
  });
  try {
    const listed = await client.request(1, "tools/list");
    assert.equal(listed.result.tools.length, 15);

    const denied = await client.request(2, "tools/call", {
      name: "swarmit_task_delete",
      arguments: { task_id: "t1" },
    });
    assert.equal(denied.error.code, JSON_RPC_ERRORS.INVALID_PARAMS);
    assert.match(denied.error.message, /--read-only/);

    const missingCfg = await client.request(3, "tools/call", {
      name: "swarmit_status",
      arguments: {},
    });
    assert.equal(missingCfg.result.isError, true);
    assert.match(missingCfg.result.content[0].text, /Failed to start .*swarmit/);

    const { exitCode } = await client.close();
    client = null;
    assert.equal(exitCode, 0);
  } finally {
    if (client) await client.close().catch(() => {});
  }
});

test("MCP server supports prompts, 2025-06-18 structuredContent, and --projects allowlist", async () => {
  const tmp = realpathSync(mkdtempSync(path.join(os.tmpdir(), "swarmit-mcp-p2-")));
  let client;
  try {
    const fakeBin = createFakeSwarmit(tmp);

    client = startMcpProcess({
      args: [
        "--swarmit-bin",
        fakeBin,
        "--project",
        "alpha",
        "--projects",
        "alpha,beta",
      ],
    });

    const init = await client.request(1, "initialize", {
      protocolVersion: "2025-06-18",
      capabilities: {},
    });
    assert.ok(init.result.capabilities.prompts);

    // Prompts list & get
    const prompts = await client.request(2, "prompts/list");
    assert.equal(prompts.result.prompts.length, 3);
    assert.deepEqual(
      prompts.result.prompts.map((p) => p.name),
      ["swarmit_workflow", "swarmit_plan_dag", "swarmit_recover_failure"],
    );

    const planPrompt = await client.request(3, "prompts/get", {
      name: "swarmit_plan_dag",
      arguments: { goal: "Ship release notes" },
    });
    assert.match(planPrompt.result.messages[0].content.text, /Ship release notes/);
    assert.match(planPrompt.result.messages[0].content.text, /dry_run=true/);

    const badPrompt = await client.request(4, "prompts/get", { name: "nonexistent" });
    assert.equal(badPrompt.error.code, JSON_RPC_ERRORS.INVALID_PARAMS);

    // Multi-project allowlist exposed in tool schema and enforced per call
    const listed = await client.request(5, "tools/list");
    const statusTool = listed.result.tools.find((t) => t.name === "swarmit_status");
    assert.deepEqual(statusTool.inputSchema.properties.project.enum, ["alpha", "beta"]);

    // Default project works and returns structuredContent on 2025-06-18
    const defaultCall = await client.request(6, "tools/call", {
      name: "swarmit_status",
      arguments: {},
    });
    assert.equal(defaultCall.result.isError, false);
    assert.ok(defaultCall.result.structuredContent);
    assert.ok(defaultCall.result.structuredContent.argv.includes("alpha"));

    // Selecting another allowlisted project works
    const betaCall = await client.request(7, "tools/call", {
      name: "swarmit_status",
      arguments: { project: "beta" },
    });
    assert.equal(betaCall.result.isError, false);
    assert.ok(betaCall.result.structuredContent.argv.includes("beta"));

    // Selecting a project outside the allowlist is rejected
    const forbidden = await client.request(8, "tools/call", {
      name: "swarmit_status",
      arguments: { project: "gamma" },
    });
    assert.equal(forbidden.error.code, JSON_RPC_ERRORS.INVALID_PARAMS);
    assert.match(forbidden.error.message, /allowlist/);

    // Older protocol version omits structuredContent for compatibility
    await client.request(9, "initialize", { protocolVersion: "2025-03-26" });
    const legacyCall = await client.request(10, "tools/call", {
      name: "swarmit_status",
      arguments: {},
    });
    assert.equal("structuredContent" in legacyCall.result, false);

    const { exitCode } = await client.close();
    client = null;
    assert.equal(exitCode, 0);
  } finally {
    if (client) await client.close().catch(() => {});
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("runSwarmitCli escalates to SIGKILL when a timed-out child ignores SIGTERM", async () => {
  const script = `
    process.on("SIGTERM", () => {});
    setInterval(() => {}, 1000);
  `;
  const started = Date.now();
  await assert.rejects(
    runSwarmitCli({
      bin: process.execPath,
      argv: ["-e", script],
      timeoutMs: 100,
      graceMs: 120,
    }),
    /timed out after 100ms/,
  );
  const elapsed = Date.now() - started;
  assert.ok(elapsed < 3000, `expected fast SIGKILL escalation, took ${elapsed}ms`);
});

test("MCP server supports persistent session runner and emits progress notifications on swarmit_wait", async () => {
  const { createMcpServer } = await import("../../mcp/lib/server.mjs");
  const { createSessionRunner } = await import("../../mcp/lib/tools.mjs");
  const { PassThrough } = await import("node:stream");

  // 1. Verify createSessionRunner talks NDJSON with a mock session binary and reuses 1 PID.
  const tmp = realpathSync(mkdtempSync(path.join(os.tmpdir(), "swarmit-session-")));
  try {
    const sessionBin = path.join(tmp, "fake-session");
    writeFileSync(
      sessionBin,
      `#!${process.execPath}
const readline = require("node:readline");
if (process.argv[2] !== "session") {
  process.stdout.write(JSON.stringify({ fallback: true, argv: process.argv.slice(2) }) + "\\n");
  process.exit(0);
}
process.stdout.write('{"ready":true}\\n');
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => {
  const msg = JSON.parse(line);
  if (msg.cancel !== undefined) return;
  process.stdout.write(JSON.stringify({
    id: msg.id,
    exit_code: 0,
    stdout: JSON.stringify({ pid: process.pid, argv: msg.argv, stdin: msg.stdin || null }) + "\\n",
    stderr: "",
  }) + "\\n");
});
`,
      { mode: 0o755 },
    );
    const runner = createSessionRunner({ bin: sessionBin });
    try {
      const r1 = await runner({ bin: sessionBin, argv: ["status", "--json"] });
      const r2 = await runner({ bin: sessionBin, argv: ["project", "list", "--json"] });
      const p1 = JSON.parse(r1.stdout);
      const p2 = JSON.parse(r2.stdout);
      assert.equal(p1.pid, p2.pid, "expected persistent session to reuse one process");
      assert.equal(runner.isPersistentActive(), true);
    } finally {
      runner.close();
    }
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }

  // 2. Verify swarmit_wait emits notifications/progress and chains slices above 300s.
  const input = new PassThrough();
  const output = new PassThrough();
  const messages = [];
  let buf = "";
  output.on("data", (chunk) => {
    buf += chunk.toString("utf8");
    let nl;
    while ((nl = buf.indexOf("\n")) !== -1) {
      messages.push(JSON.parse(buf.slice(0, nl)));
      buf = buf.slice(nl + 1);
    }
  });
  let calls = 0;
  const mockRunner = async ({ argv }) => {
    calls += 1;
    assert.ok(argv.includes("--wait"));
    if (calls === 1) {
      return {
        exitCode: 0,
        signal: null,
        stdout: JSON.stringify({ changed: false, timed_out: true, cursor: "c1" }),
        stderr: "",
      };
    }
    return {
      exitCode: 0,
      signal: null,
      stdout: JSON.stringify({ changed: true, timed_out: false, cursor: "c2" }),
      stderr: "",
    };
  };
  const server = createMcpServer({
    config: { swarmitBin: "swarmit", timeoutMs: 60_000, persistent: false },
    input,
    output,
    runner: mockRunner,
  });
  const done = server.start();
  input.write(
    `${JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: {
        name: "swarmit_wait",
        arguments: { timeout_ms: 600_000 },
        _meta: { progressToken: "tok-1" },
      },
    })}\n`,
  );
  input.end();
  await done;

  assert.equal(calls, 2);
  const progressNotes = messages.filter((m) => m.method === "notifications/progress");
  assert.ok(progressNotes.length >= 2);
  assert.equal(progressNotes[0].params.progressToken, "tok-1");
  const finalReply = messages.find((m) => m.id === 1);
  assert.equal(finalReply.result.isError, false);
  assert.equal(JSON.parse(finalReply.result.content[0].text).cursor, "c2");
});
