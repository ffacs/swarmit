#!/usr/bin/env node
// Stateless Swarmit Worker / Maintainer protocol adapter for local AI CLIs.
import { realpathSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { getBackend, listBackends } from "./lib/backends/index.mjs";
import {
  ProtocolError,
  buildRepairRequest,
  parseAgentRequest,
  validateAndEncodeResponse,
  workerFailureJson,
} from "./lib/protocol.mjs";

const USAGE = `Usage: swarmit-agent.mjs [options]

Reads one Swarmit AgentRequest JSON object from stdin and writes one
validated Swarmit response JSON object to stdout.

Options:
  --backend <name>     Backend to use (${listBackends().join(", ")}; default: codex)
  --bin <path>         Override backend executable path (aliases: --codex-bin, --claude-bin, --gemini-bin)
  --model <model>      Override model passed to the backend
  --effort <level>     Override reasoning effort passed to the backend
  --sandbox <mode>     Override sandbox (read-only, workspace-write, danger-full-access)
  --profile <name>     Pass backend config profile
  --max-context-bytes <n>
                       Max UTF-8 bytes for Maintainer context JSON before compaction
                       (default: 131072; pass 0 to disable compaction)
  --repair-attempts <n>
                       Number of read-only JSON format repair retries on validation error
                       (default: 1, max: 3, 0 to disable)
  --extra-arg <arg>    Append one raw argument to the backend (repeatable)
  -h, --help           Show this help message
`;

export function parseCliArgs(argv) {
  const options = {
    backend: "codex",
    bin: undefined,
    model: undefined,
    effort: undefined,
    sandbox: undefined,
    profile: undefined,
    maxContextBytes: undefined,
    repairAttempts: 1,
    extraArgs: [],
    help: false,
  };

  const requireValue = (flag, index) => {
    const value = argv[index + 1];
    if (value === undefined) {
      throw new Error(`Missing value for ${flag}`);
    }
    return value;
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    switch (arg) {
      case "-h":
      case "--help":
        options.help = true;
        break;
      case "--backend":
        options.backend = requireValue(arg, i);
        i += 1;
        break;
      case "--bin":
      case "--codex-bin":
      case "--claude-bin":
      case "--gemini-bin":
        options.bin = requireValue(arg, i);
        i += 1;
        break;
      case "--model":
        options.model = requireValue(arg, i);
        i += 1;
        break;
      case "--effort":
        options.effort = requireValue(arg, i);
        i += 1;
        break;
      case "--sandbox":
        options.sandbox = requireValue(arg, i);
        i += 1;
        break;
      case "--profile":
        options.profile = requireValue(arg, i);
        i += 1;
        break;
      case "--max-context-bytes": {
        const raw = requireValue(arg, i);
        if (!/^\d+$/.test(raw)) {
          throw new Error("--max-context-bytes must be a non-negative integer");
        }
        options.maxContextBytes = Number.parseInt(raw, 10);
        i += 1;
        break;
      }
      case "--repair-attempts": {
        const raw = requireValue(arg, i);
        if (!/^\d+$/.test(raw)) {
          throw new Error("--repair-attempts must be an integer between 0 and 3");
        }
        const parsed = Number.parseInt(raw, 10);
        if (parsed < 0 || parsed > 3) {
          throw new Error("--repair-attempts must be an integer between 0 and 3");
        }
        options.repairAttempts = parsed;
        i += 1;
        break;
      }
      case "--extra-arg":
        options.extraArgs.push(requireValue(arg, i));
        i += 1;
        break;
      default:
        throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

async function readStdin(stream = process.stdin) {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

export async function executeAdapter({ rawInput, options, cwd = process.cwd(), env = process.env, signal }) {
  const request = parseAgentRequest(rawInput);
  const backend = getBackend(options.backend);
  const maxRepairs =
    typeof options.repairAttempts === "number" ? options.repairAttempts : 1;

  try {
    let rawOutput = await backend.run(request, {
      cwd,
      env,
      signal,
      bin: options.bin,
      model: options.model,
      effort: options.effort,
      sandbox: options.sandbox,
      profile: options.profile,
      maxContextBytes: options.maxContextBytes,
      extraArgs: options.extraArgs,
    });
    let encoded;
    for (let attempt = 0; ; attempt += 1) {
      try {
        encoded = validateAndEncodeResponse(request.role, rawOutput, {
          mode: backend.outputMode,
        });
        break;
      } catch (validationError) {
        if (
          !(validationError instanceof ProtocolError) ||
          attempt >= maxRepairs ||
          signal?.aborted ||
          backend.name === "noop"
        ) {
          throw validationError;
        }
        const repairRequest = buildRepairRequest(request, rawOutput, validationError.message);
        rawOutput = await backend.run(repairRequest, {
          cwd,
          env,
          signal,
          bin: options.bin,
          model: options.model,
          effort: options.effort,
          sandbox: "read-only",
          profile: options.profile,
          maxContextBytes: options.maxContextBytes,
          extraArgs: options.extraArgs,
        });
      }
    }
    return { exitCode: 0, stdout: `${encoded}\n`, stderr: "" };
  } catch (error) {
    if (signal?.aborted) {
      return { exitCode: 1, stdout: "", stderr: `${error.message}\n` };
    }
    if (request.role === "worker") {
      return {
        exitCode: 0,
        stdout: `${workerFailureJson(error.message, error.diagnostics)}\n`,
        stderr: "",
      };
    }
    return {
      exitCode: 1,
      stdout: "",
      stderr: `${error.message}\n`,
    };
  }
}

async function main() {
  let options;
  try {
    options = parseCliArgs(process.argv.slice(2));
  } catch (error) {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 2;
    return;
  }

  if (options.help) {
    process.stdout.write(USAGE);
    return;
  }

  const controller = new AbortController();
  const abort = () => controller.abort();
  process.on("SIGTERM", abort);
  process.on("SIGINT", abort);

  try {
    const rawInput = await readStdin();
    const result = await executeAdapter({
      rawInput,
      options,
      cwd: process.cwd(),
      env: process.env,
      signal: controller.signal,
    });
    if (result.stdout) process.stdout.write(result.stdout);
    if (result.stderr) process.stderr.write(result.stderr);
    process.exitCode = result.exitCode;
  } catch (error) {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 1;
  } finally {
    process.off("SIGTERM", abort);
    process.off("SIGINT", abort);
  }
}

function isMainModule() {
  if (!process.argv[1]) return false;
  const selfPath = fileURLToPath(import.meta.url);
  try {
    return realpathSync(process.argv[1]) === realpathSync(selfPath);
  } catch {
    return path.resolve(process.argv[1]) === selfPath;
  }
}

if (isMainModule()) {
  await main();
}
