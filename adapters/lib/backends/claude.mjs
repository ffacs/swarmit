// Claude Code CLI (`claude -p`) backend for Swarmit Worker and Maintainer roles.
import { buildPrompt } from "../protocol.mjs";
import { schemaForRole } from "../schemas.mjs";
import { fullDiagnostic, runProcess, summarizeDiagnostic } from "./process.mjs";

const VALID_SANDBOXES = new Set([
  "read-only",
  "workspace-write",
  "danger-full-access",
]);

function permissionModeForSandbox(sandbox) {
  switch (sandbox) {
    case "read-only":
      return "plan";
    case "workspace-write":
      return "acceptEdits";
    case "danger-full-access":
      return "bypassPermissions";
    default:
      throw new Error(
        `Invalid --sandbox value ${JSON.stringify(sandbox)}; expected one of ${[...VALID_SANDBOXES].join(", ")}`,
      );
  }
}

export function buildClaudeArgs({
  role,
  schemaJson,
  sandbox,
  model,
  extraArgs = [],
}) {
  const effectiveSandbox = sandbox ?? (role === "worker" ? "workspace-write" : "read-only");
  const permissionMode = permissionModeForSandbox(effectiveSandbox);
  const args = [
    "-p",
    "--output-format",
    "json",
    "--permission-mode",
    permissionMode,
    "--json-schema",
    schemaJson,
  ];
  if (effectiveSandbox === "read-only") {
    args.push("--tools", "Read,Glob,Grep");
  }
  if (model) args.push("--model", model);
  for (const extra of extraArgs) {
    args.push(extra);
  }
  return args;
}

export function extractClaudeOutput(stdout) {
  const trimmed = stdout.trim();
  if (trimmed.length === 0) {
    throw new Error("claude exited cleanly without writing output");
  }
  try {
    const parsed = JSON.parse(trimmed);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      if (parsed.is_error === true) {
        const detail = typeof parsed.result === "string" ? parsed.result : "claude reported error";
        throw new Error(`claude error: ${detail}`);
      }
      if (parsed.structured_output && typeof parsed.structured_output === "object") {
        return parsed.structured_output;
      }
      if (typeof parsed.result === "string" && parsed.result.trim().length > 0) {
        return parsed.result;
      }
      // Already a direct Swarmit response envelope.
      if ("outcome" in parsed || "operations" in parsed) {
        return parsed;
      }
    }
  } catch (error) {
    if (error.message.startsWith("claude error:")) throw error;
    // Fall back to raw text extraction downstream.
  }
  return trimmed;
}

export const claudeBackend = {
  name: "claude",
  outputMode: "schema",

  async run(request, options = {}) {
    const cwd = options.cwd ?? process.cwd();
    const bin = options.bin ?? "claude";
    const schema = schemaForRole(request.role);
    const schemaJson = JSON.stringify(schema);
    const prompt = buildPrompt(request, {
      mode: "schema",
      cwd,
      maxContextBytes: options.maxContextBytes,
    });
    const args = buildClaudeArgs({
      role: request.role,
      schemaJson,
      sandbox: options.sandbox,
      model: options.model,
      extraArgs: options.extraArgs,
    });

    const result = await runProcess(bin, args, {
      cwd,
      prompt,
      env: options.env ?? process.env,
      signal: options.signal,
      captureFullStdout: true,
    });

    if (result.termSignal) {
      throw new Error(`claude terminated by signal ${result.termSignal}`);
    }
    if (result.code !== 0) {
      const detail = summarizeDiagnostic(result.stderr, result.stdout);
      const err = new Error(
        detail
          ? `claude exited with code ${result.code}: ${detail}`
          : `claude exited with code ${result.code}`,
      );
      err.diagnostics = fullDiagnostic(result.stderr, result.stdout);
      throw err;
    }

    return extractClaudeOutput(result.stdout);
  },
};
