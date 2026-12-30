#!/usr/bin/env node
// Zero-dependency stdio MCP server exposing Swarmit upstream-agent operations.
import { realpathSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { createMcpServer } from "./lib/server.mjs";

const USAGE = `Usage: swarmit-mcp.mjs [options]

Starts a stdio Model Context Protocol (MCP) server for one Swarmit project.
Connection settings and token file paths are bound at startup via flags or
environment variables and are never accepted from tool arguments.

Options:
  --swarmit-bin <path>     Path to swarmit CLI (env: SWARMIT_BIN, default: swarmit)
  --master <url>           Master gRPC URL (env: SWARMIT_MASTER)
  --project <id>           Default project identifier (env: SWARMIT_PROJECT)
  --projects <id,id,...>   Allowlist of projects selectable via tool arguments (env: SWARMIT_PROJECTS)
  --token-file <path>      Bearer token file path (env: SWARMIT_TOKEN_FILE)
  --ca-cert <path>         PEM CA certificate for HTTPS Master (env: SWARMIT_CA_CERT)
  --response-bytes <n>     Max gRPC response bytes >= 1024 (env: SWARMIT_RESPONSE_BYTES)
  --download-root <dir>    Restrict swarmit_task_download targets to this directory
                           (env: SWARMIT_DOWNLOAD_ROOT)
  --timeout-ms <ms>        Per-command timeout in ms (env: SWARMIT_MCP_TIMEOUT_MS, default: 60000)
  --read-only              Expose only read-only tools (disables add/rebuild/delete/download)
  -h, --help               Show this help message
`;

function parseProjectList(raw) {
  const items = String(raw)
    .split(",")
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
  if (items.length === 0) {
    throw new Error("--projects / SWARMIT_PROJECTS must list at least one project ID");
  }
  return items;
}

function parsePositiveInt(raw, label, min = 1) {
  if (!/^\d+$/.test(String(raw))) {
    throw new Error(`${label} must be an integer >= ${min}`);
  }
  const value = Number.parseInt(String(raw), 10);
  if (!Number.isSafeInteger(value) || value < min) {
    throw new Error(`${label} must be an integer >= ${min}`);
  }
  return value;
}

export function parseCliArgs(argv, env = process.env) {
  const options = {
    swarmitBin: env.SWARMIT_BIN || "swarmit",
    master: env.SWARMIT_MASTER || undefined,
    project: env.SWARMIT_PROJECT || undefined,
    allowedProjects: env.SWARMIT_PROJECTS ? parseProjectList(env.SWARMIT_PROJECTS) : undefined,
    tokenFile: env.SWARMIT_TOKEN_FILE || undefined,
    caCert: env.SWARMIT_CA_CERT || undefined,
    responseBytes: env.SWARMIT_RESPONSE_BYTES
      ? parsePositiveInt(env.SWARMIT_RESPONSE_BYTES, "SWARMIT_RESPONSE_BYTES", 1024)
      : undefined,
    downloadRoot: env.SWARMIT_DOWNLOAD_ROOT || undefined,
    timeoutMs: env.SWARMIT_MCP_TIMEOUT_MS
      ? parsePositiveInt(env.SWARMIT_MCP_TIMEOUT_MS, "SWARMIT_MCP_TIMEOUT_MS", 1)
      : 60_000,
    readOnly: false,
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
      case "--swarmit-bin":
        options.swarmitBin = requireValue(arg, i);
        i += 1;
        break;
      case "--master":
        options.master = requireValue(arg, i);
        i += 1;
        break;
      case "--project":
        options.project = requireValue(arg, i);
        i += 1;
        break;
      case "--projects": {
        const list = parseProjectList(requireValue(arg, i));
        options.allowedProjects = [...new Set([...(options.allowedProjects || []), ...list])];
        i += 1;
        break;
      }
      case "--token-file":
        options.tokenFile = requireValue(arg, i);
        i += 1;
        break;
      case "--ca-cert":
        options.caCert = requireValue(arg, i);
        i += 1;
        break;
      case "--response-bytes":
        options.responseBytes = parsePositiveInt(requireValue(arg, i), "--response-bytes", 1024);
        i += 1;
        break;
      case "--download-root":
        options.downloadRoot = requireValue(arg, i);
        i += 1;
        break;
      case "--timeout-ms":
        options.timeoutMs = parsePositiveInt(requireValue(arg, i), "--timeout-ms", 1);
        i += 1;
        break;
      case "--read-only":
        options.readOnly = true;
        break;
      default:
        throw new Error(`Unknown option: ${arg}`);
    }
  }

  if (options.allowedProjects) {
    if (options.project && !options.allowedProjects.includes(options.project)) {
      options.allowedProjects = [options.project, ...options.allowedProjects];
    } else if (!options.project && options.allowedProjects.length === 1) {
      options.project = options.allowedProjects[0];
    }
  }

  return options;
}

async function main() {
  let config;
  try {
    config = parseCliArgs(process.argv.slice(2), process.env);
  } catch (error) {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 2;
    return;
  }

  if (config.help) {
    process.stdout.write(USAGE);
    return;
  }

  const server = createMcpServer({ config });
  const shutdown = () => {
    server.stop();
  };
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);

  try {
    await server.start();
  } finally {
    process.off("SIGTERM", shutdown);
    process.off("SIGINT", shutdown);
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
