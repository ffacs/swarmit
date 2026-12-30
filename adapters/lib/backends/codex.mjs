// Codex CLI (`codex exec`) backend for Swarmit Worker and Maintainer roles.
import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { buildPrompt } from "../protocol.mjs";
import { schemaForRole } from "../schemas.mjs";

const VALID_SANDBOXES = new Set([
  "read-only",
  "workspace-write",
  "danger-full-access",
]);

const MAX_DIAG_BYTES = 8192;

function appendBounded(current, chunk) {
  const next = current + chunk.toString("utf8");
  if (next.length <= MAX_DIAG_BYTES) return next;
  return next.slice(next.length - MAX_DIAG_BYTES);
}

function summarizeDiagnostic(stderr, stdout) {
  const text = (stderr.trim() || stdout.trim()).replace(/\s+/g, " ");
  if (!text) return "";
  return text.length > 240 ? `${text.slice(0, 237)}...` : text;
}

export function buildCodexArgs({
  role,
  cwd,
  schemaPath,
  outputPath,
  sandbox,
  model,
  effort,
  profile,
  extraArgs = [],
}) {
  const effectiveSandbox = sandbox ?? (role === "worker" ? "workspace-write" : "read-only");
  if (!VALID_SANDBOXES.has(effectiveSandbox)) {
    throw new Error(
      `Invalid --sandbox value ${JSON.stringify(effectiveSandbox)}; expected one of ${[...VALID_SANDBOXES].join(", ")}`,
    );
  }
  const args = [
    "exec",
    "--skip-git-repo-check",
    "--ephemeral",
    "--color",
    "never",
    "--sandbox",
    effectiveSandbox,
    "-C",
    cwd,
    "--output-schema",
    schemaPath,
    "-o",
    outputPath,
  ];
  if (model) args.push("-m", model);
  if (effort) args.push("--effort", effort);
  if (profile) args.push("-p", profile);
  for (const extra of extraArgs) {
    args.push(extra);
  }
  args.push("-");
  return args;
}

function runProcess(bin, args, { cwd, prompt, env, signal }) {
  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, {
      cwd,
      env,
      stdio: ["pipe", "pipe", "pipe"],
    });

    let stdout = "";
    let stderr = "";
    let settled = false;
    let killTimer = null;

    const cleanup = () => {
      if (killTimer) {
        clearTimeout(killTimer);
        killTimer = null;
      }
      if (signal) {
        signal.removeEventListener("abort", onAbort);
      }
    };

    const onAbort = () => {
      child.kill("SIGTERM");
      killTimer = setTimeout(() => {
        child.kill("SIGKILL");
      }, 2000);
      killTimer.unref();
    };

    if (signal) {
      if (signal.aborted) {
        onAbort();
      } else {
        signal.addEventListener("abort", onAbort, { once: true });
      }
    }

    child.stdout.on("data", (chunk) => {
      stdout = appendBounded(stdout, chunk);
    });
    child.stderr.on("data", (chunk) => {
      stderr = appendBounded(stderr, chunk);
    });
    child.stdin.on("error", (error) => {
      if (error.code !== "EPIPE") {
        stderr = appendBounded(stderr, Buffer.from(`stdin error: ${error.message}\n`));
      }
    });

    child.on("error", (error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(new Error(`Failed to launch ${bin}: ${error.message}`));
    });

    child.on("close", (code, termSignal) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve({ code, termSignal, stdout, stderr });
    });

    child.stdin.end(prompt, "utf8");
  });
}

export const codexBackend = {
  name: "codex",
  outputMode: "schema",

  async run(request, options = {}) {
    const cwd = options.cwd ?? process.cwd();
    const bin = options.bin ?? "codex";
    const tmpDir = await mkdtemp(path.join(os.tmpdir(), "swarmit-codex-"));
    const schemaPath = path.join(tmpDir, "schema.json");
    const outputPath = path.join(tmpDir, "last-message.json");

    try {
      const schema = schemaForRole(request.role);
      await writeFile(schemaPath, JSON.stringify(schema, null, 2), {
        encoding: "utf8",
        mode: 0o600,
      });

      const prompt = buildPrompt(request, { mode: "schema", cwd });
      const args = buildCodexArgs({
        role: request.role,
        cwd,
        schemaPath,
        outputPath,
        sandbox: options.sandbox,
        model: options.model,
        effort: options.effort,
        profile: options.profile,
        extraArgs: options.extraArgs,
      });

      const result = await runProcess(bin, args, {
        cwd,
        prompt,
        env: options.env ?? process.env,
        signal: options.signal,
      });

      if (result.termSignal) {
        throw new Error(`codex terminated by signal ${result.termSignal}`);
      }
      if (result.code !== 0) {
        const detail = summarizeDiagnostic(result.stderr, result.stdout);
        throw new Error(
          detail
            ? `codex exited with code ${result.code}: ${detail}`
            : `codex exited with code ${result.code}`,
        );
      }

      let message = "";
      try {
        message = await readFile(outputPath, "utf8");
      } catch (error) {
        if (error.code !== "ENOENT") throw error;
      }
      if (message.trim().length > 0) {
        return message;
      }
      if (result.stdout.trim().length > 0) {
        return result.stdout;
      }
      throw new Error("codex exited cleanly without writing a final message");
    } finally {
      await rm(tmpDir, { recursive: true, force: true });
    }
  },
};
