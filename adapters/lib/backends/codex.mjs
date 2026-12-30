// Codex CLI (`codex exec`) backend for Swarmit Worker and Maintainer roles.
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { buildPrompt } from "../protocol.mjs";
import { schemaForRole } from "../schemas.mjs";
import { fullDiagnostic, runProcess, summarizeDiagnostic } from "./process.mjs";

const VALID_SANDBOXES = new Set([
  "read-only",
  "workspace-write",
  "danger-full-access",
]);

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

      const prompt = buildPrompt(request, {
        mode: "schema",
        cwd,
        maxContextBytes: options.maxContextBytes,
      });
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
        const err = new Error(
          detail
            ? `codex exited with code ${result.code}: ${detail}`
            : `codex exited with code ${result.code}`,
        );
        err.diagnostics = fullDiagnostic(result.stderr, result.stdout);
        throw err;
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
