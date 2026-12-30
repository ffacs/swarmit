// Gemini CLI (`gemini -p`) backend for Swarmit Worker and Maintainer roles.
import { buildPrompt } from "../protocol.mjs";
import { fullDiagnostic, runProcess, summarizeDiagnostic } from "./process.mjs";

const VALID_SANDBOXES = new Set([
  "read-only",
  "workspace-write",
  "danger-full-access",
]);

export function buildGeminiArgs({
  role,
  sandbox,
  model,
  extraArgs = [],
}) {
  const effectiveSandbox = sandbox ?? (role === "worker" ? "workspace-write" : "read-only");
  if (!VALID_SANDBOXES.has(effectiveSandbox)) {
    throw new Error(
      `Invalid --sandbox value ${JSON.stringify(effectiveSandbox)}; expected one of ${[...VALID_SANDBOXES].join(", ")}`,
    );
  }
  const args = ["-p", "", "--output-format", "json"];
  if (effectiveSandbox === "workspace-write") {
    args.push("--approval-mode", "auto_edit");
  } else if (effectiveSandbox === "danger-full-access") {
    args.push("--approval-mode", "yolo");
  }
  if (model) args.push("-m", model);
  for (const extra of extraArgs) {
    args.push(extra);
  }
  return args;
}

export function extractGeminiOutput(stdout) {
  const trimmed = stdout.trim();
  if (trimmed.length === 0) {
    throw new Error("gemini exited cleanly without writing output");
  }
  try {
    const parsed = JSON.parse(trimmed);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      if (parsed.error) {
        const msg =
          typeof parsed.error === "string"
            ? parsed.error
            : parsed.error.message || JSON.stringify(parsed.error);
        throw new Error(`gemini error: ${msg}`);
      }
      if (typeof parsed.response === "string" && parsed.response.trim().length > 0) {
        return parsed.response;
      }
      if ("outcome" in parsed || "operations" in parsed) {
        return parsed;
      }
    }
  } catch (error) {
    if (error.message.startsWith("gemini error:")) throw error;
    // Fall back to raw text extraction downstream.
  }
  return trimmed;
}

export const geminiBackend = {
  name: "gemini",
  outputMode: "raw",

  async run(request, options = {}) {
    const cwd = options.cwd ?? process.cwd();
    const bin = options.bin ?? "gemini";
    const prompt = buildPrompt(request, {
      mode: "raw",
      cwd,
      maxContextBytes: options.maxContextBytes,
    });
    const args = buildGeminiArgs({
      role: request.role,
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
      throw new Error(`gemini terminated by signal ${result.termSignal}`);
    }
    if (result.code !== 0) {
      const detail = summarizeDiagnostic(result.stderr, result.stdout);
      const err = new Error(
        detail
          ? `gemini exited with code ${result.code}: ${detail}`
          : `gemini exited with code ${result.code}`,
      );
      err.diagnostics = fullDiagnostic(result.stderr, result.stdout);
      throw err;
    }

    return extractGeminiOutput(result.stdout);
  },
};
