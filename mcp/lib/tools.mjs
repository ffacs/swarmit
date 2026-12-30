// Swarmit MCP tool definitions, input validation, and safe `swarmit` CLI execution.
import { spawn } from "node:child_process";
import { lstatSync, realpathSync } from "node:fs";
import path from "node:path";
import { createInterface } from "node:readline";

export class ValidationError extends Error {
  constructor(message) {
    super(message);
    this.name = "ValidationError";
  }
}

export class ConfigError extends Error {
  constructor(message) {
    super(message);
    this.name = "ConfigError";
  }
}

function isPlainObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function assertPlainObject(value, label) {
  if (!isPlainObject(value)) {
    throw new ValidationError(`${label} must be a JSON object`);
  }
  return value;
}

function assertNonBlankString(value, label) {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new ValidationError(`${label} must be a non-blank string`);
  }
  return value;
}

function optionalNonBlankString(value, label) {
  if (value === undefined) return undefined;
  return assertNonBlankString(value, label);
}

function optionalStringArray(value, label) {
  if (value === undefined) return [];
  if (!Array.isArray(value)) {
    throw new ValidationError(`${label} must be an array of strings`);
  }
  return value.map((item, idx) => assertNonBlankString(item, `${label}[${idx}]`));
}

function assertValidJsonString(value, label) {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new ValidationError(`${label} must be a non-empty JSON string`);
  }
  try {
    JSON.parse(value);
  } catch (error) {
    throw new ValidationError(`${label} is not valid JSON: ${error.message}`);
  }
  return value;
}

function normalizeGrant(raw, label) {
  const obj = assertPlainObject(raw, label);
  for (const key of Object.keys(obj)) {
    if (key !== "id" && key !== "access" && key !== "paths") {
      throw new ValidationError(`Unexpected field "${key}" in ${label}`);
    }
  }
  const id = assertNonBlankString(obj.id, `${label}.id`);
  if (obj.access !== "read" && obj.access !== "write") {
    throw new ValidationError(`${label}.access must be "read" or "write"`);
  }
  const grant = { id, access: obj.access };
  if (obj.paths !== undefined) {
    if (!Array.isArray(obj.paths)) {
      throw new ValidationError(`${label}.paths must be an array of strings`);
    }
    grant.paths = obj.paths.map((p, idx) => {
      if (typeof p !== "string") {
        throw new ValidationError(`${label}.paths[${idx}] must be a string`);
      }
      return p;
    });
  }
  return grant;
}

function normalizeScope(value, label) {
  if (value === undefined) return [];
  if (!Array.isArray(value)) {
    throw new ValidationError(`${label} must be an array of grant objects`);
  }
  return value.map((grant, idx) => normalizeGrant(grant, `${label}[${idx}]`));
}

function encodeTaskPayload(args, label) {
  const hasPayload = Object.prototype.hasOwnProperty.call(args, "payload") && args.payload !== undefined;
  const hasPayloadJson =
    Object.prototype.hasOwnProperty.call(args, "payload_json") && args.payload_json !== undefined;
  if (hasPayload === hasPayloadJson) {
    throw new ValidationError(`Provide exactly one of ${label}.payload or ${label}.payload_json`);
  }
  if (hasPayloadJson) {
    return assertValidJsonString(args.payload_json, `${label}.payload_json`);
  }
  const encoded = JSON.stringify(args.payload);
  if (encoded === undefined) {
    throw new ValidationError(`${label}.payload is not JSON-serializable`);
  }
  return encoded;
}

function encodeTaskList(tasks, label = "tasks") {
  const allowed = new Set([
    "id",
    "name",
    "depends_on",
    "payload",
    "payload_json",
    "scope",
    "timeout_ms",
    "priority",
    "tags",
  ]);
  return tasks.map((item, idx) => {
    const entryLabel = `${label}[${idx}]`;
    const obj = assertPlainObject(item, entryLabel);
    for (const key of Object.keys(obj)) {
      if (!allowed.has(key)) {
        throw new ValidationError(`Unexpected field "${key}" in ${entryLabel}`);
      }
    }
    const id = assertNonBlankString(obj.id, `${entryLabel}.id`);
    const parts = [`"id":${JSON.stringify(id)}`];
    if (obj.name !== undefined) {
      parts.push(`"name":${JSON.stringify(assertNonBlankString(obj.name, `${entryLabel}.name`))}`);
    }
    if (obj.depends_on !== undefined) {
      parts.push(`"depends_on":${JSON.stringify(optionalStringArray(obj.depends_on, `${entryLabel}.depends_on`))}`);
    }
    parts.push(`"payload":${encodeTaskPayload(obj, entryLabel)}`);
    if (obj.scope !== undefined) {
      parts.push(`"scope":${JSON.stringify(normalizeScope(obj.scope, `${entryLabel}.scope`))}`);
    }
    if (obj.timeout_ms !== undefined) {
      if (
        typeof obj.timeout_ms !== "number" ||
        !Number.isSafeInteger(obj.timeout_ms) ||
        obj.timeout_ms < 1
      ) {
        throw new ValidationError(`${entryLabel}.timeout_ms must be a positive safe integer`);
      }
      parts.push(`"timeout_ms":${obj.timeout_ms}`);
    }
    if (obj.priority !== undefined) {
      if (
        typeof obj.priority !== "number" ||
        !Number.isSafeInteger(obj.priority) ||
        obj.priority < -2147483648 ||
        obj.priority > 2147483647
      ) {
        throw new ValidationError(`${entryLabel}.priority must be a 32-bit signed integer`);
      }
      parts.push(`"priority":${obj.priority}`);
    }
    if (obj.tags !== undefined) {
      parts.push(`"tags":${JSON.stringify(optionalStringArray(obj.tags, `${entryLabel}.tags`))}`);
    }
    return `{${parts.join(",")}}`;
  });
}

function encodeBatchDocument(tasks) {
  if (!Array.isArray(tasks) || tasks.length === 0) {
    throw new ValidationError("tasks must be a non-empty array");
  }
  return `{"tasks":[${encodeTaskList(tasks, "tasks").join(",")}]}`;
}

function encodePatchRebuildDocument(args) {
  const parts = [];
  if (args.expected_graph_version !== undefined) {
    if (
      typeof args.expected_graph_version !== "number" ||
      !Number.isSafeInteger(args.expected_graph_version) ||
      args.expected_graph_version < 0
    ) {
      throw new ValidationError("expected_graph_version must be a non-negative safe integer");
    }
    parts.push(`"expected_graph_version":${args.expected_graph_version}`);
  }
  if (args.updates !== undefined) {
    const updatesObj = assertPlainObject(args.updates, "updates");
    const allowedPatch = new Set(["name", "payload", "payload_json", "depends_on", "scope"]);
    const encodedEntries = [];
    for (const [taskKey, rawPatch] of Object.entries(updatesObj)) {
      const label = `updates.${taskKey}`;
      const patch = assertPlainObject(rawPatch, label);
      for (const field of Object.keys(patch)) {
        if (!allowedPatch.has(field)) {
          throw new ValidationError(`Unexpected field "${field}" in ${label}`);
        }
      }
      const patchParts = [];
      if (Object.prototype.hasOwnProperty.call(patch, "name") && patch.name !== undefined) {
        if (patch.name === null) {
          patchParts.push(`"name":null`);
        } else {
          patchParts.push(`"name":${JSON.stringify(assertNonBlankString(patch.name, `${label}.name`))}`);
        }
      }
      const hasPayload = Object.prototype.hasOwnProperty.call(patch, "payload") && patch.payload !== undefined;
      const hasPayloadJson =
        Object.prototype.hasOwnProperty.call(patch, "payload_json") && patch.payload_json !== undefined;
      if (hasPayload && hasPayloadJson) {
        throw new ValidationError(`Provide at most one of ${label}.payload or ${label}.payload_json`);
      }
      if (hasPayload || hasPayloadJson) {
        patchParts.push(`"payload":${encodeTaskPayload(patch, label)}`);
      }
      if (patch.depends_on !== undefined) {
        patchParts.push(`"depends_on":${JSON.stringify(optionalStringArray(patch.depends_on, `${label}.depends_on`))}`);
      }
      if (patch.scope !== undefined) {
        patchParts.push(`"scope":${JSON.stringify(normalizeScope(patch.scope, `${label}.scope`))}`);
      }
      encodedEntries.push(`${JSON.stringify(taskKey)}:{${patchParts.join(",")}}`);
    }
    parts.push(`"updates":{${encodedEntries.join(",")}}`);
  }
  if (args.remove !== undefined) {
    parts.push(`"remove":${JSON.stringify(optionalStringArray(args.remove, "remove"))}`);
  }
  if (args.add !== undefined) {
    if (!Array.isArray(args.add)) {
      throw new ValidationError("add must be an array of task objects");
    }
    parts.push(`"add":[${encodeTaskList(args.add, "add").join(",")}]`);
  }
  return `{${parts.join(",")}}`;
}

function encodeRebuildDocument(args) {
  const hasObj =
    Object.prototype.hasOwnProperty.call(args, "export_document") && args.export_document !== undefined;
  const hasJson =
    Object.prototype.hasOwnProperty.call(args, "export_json") && args.export_json !== undefined;
  if (hasObj === hasJson) {
    throw new ValidationError("Provide exactly one of export_document or export_json");
  }
  if (hasJson) {
    const raw = assertValidJsonString(args.export_json, "export_json");
    const parsed = JSON.parse(raw);
    assertPlainObject(parsed, "export_json");
    return raw;
  }
  assertPlainObject(args.export_document, "export_document");
  return JSON.stringify(args.export_document);
}

// Resolve `outputDir` and, when `downloadRoot` is configured, verify that the
// target and every existing ancestor stay inside `downloadRoot` (including after
// resolving symlinks).
export function resolveDownloadDir(outputDir, downloadRoot) {
  const raw = assertNonBlankString(outputDir, "output_dir");
  if (!downloadRoot) {
    return raw;
  }
  let rootReal;
  try {
    rootReal = realpathSync(downloadRoot);
  } catch (error) {
    throw new ConfigError(`Configured --download-root does not exist or is unreadable: ${error.message}`);
  }
  const candidate = path.isAbsolute(raw) ? path.resolve(raw) : path.resolve(rootReal, raw);
  const relFromRoot = path.relative(rootReal, candidate);
  if (relFromRoot.startsWith("..") || path.isAbsolute(relFromRoot)) {
    throw new ValidationError(`output_dir must stay within the configured download root (${rootReal})`);
  }

  // Walk up to the deepest existing ancestor to ensure no symlink points outside rootReal.
  let probe = candidate;
  const tail = [];
  while (true) {
    try {
      lstatSync(probe);
      break;
    } catch (error) {
      if (error && error.code === "ENOENT") {
        const parent = path.dirname(probe);
        if (parent === probe) break;
        tail.unshift(path.basename(probe));
        probe = parent;
        continue;
      }
      throw new ValidationError(`Cannot inspect output_dir ancestor: ${error.message}`);
    }
  }
  let existingReal;
  try {
    existingReal = realpathSync(probe);
  } catch (error) {
    throw new ValidationError(`output_dir contains an unresolvable symlink or path: ${error.message}`);
  }
  const resolvedTarget = path.resolve(existingReal, ...tail);
  const relReal = path.relative(rootReal, resolvedTarget);
  if (relReal.startsWith("..") || path.isAbsolute(relReal)) {
    throw new ValidationError(`output_dir resolves outside the configured download root (${rootReal})`);
  }
  return resolvedTarget;
}

const GRANT_SCHEMA = {
  type: "object",
  additionalProperties: false,
  required: ["id", "access"],
  properties: {
    id: { type: "string", description: "Shared file or Git repository artifact ID." },
    access: { type: "string", enum: ["read", "write"] },
    paths: {
      type: "array",
      items: { type: "string" },
      description: "Optional case-sensitive path prefixes for Git artifacts; omit or empty for whole artifact (must be empty for file artifacts).",
    },
  },
};

const REQUEST_ID_PROP = {
  type: "string",
  description: "Optional idempotency key. Reuse the same value only to safely replay the exact same request after an uncertain failure.",
};

export const TOOL_DEFINITIONS = [
  {
    name: "swarmit_projects",
    readOnly: true,
    description:
      "List all configured Swarmit projects accessible to the authenticated SSH identity along with the caller's granted roles per project.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_maintenance_trigger",
    readOnly: false,
    description:
      "Trigger an immediate Maintainer review pass for the project without waiting for the configured maintenance_ms timer (requires admin role).",
    annotations: {
      readOnlyHint: false,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_status",
    readOnly: true,
    description:
      "Get live project status from Swarmit: graph version, completion state, pending decisions requiring attention, current tasks, and (unless current_only is true) task history. Pass current_only=true or a prior cursor in since to keep responses compact.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        current_only: {
          type: "boolean",
          description: "When true, omit historical DELETED and REPLACED tasks and return a cursor for incremental polling.",
        },
        since: {
          type: "string",
          description: "Opaque cursor from a previous swarmit_status or swarmit_wait response to fetch only changed tasks.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_wait",
    readOnly: true,
    description:
      "Block until project status changes, specified tasks finish/fail, the project completes, or pending_decisions appear (or until timeout_ms elapses). Prefer this over repeated polling of swarmit_status.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        since_cursor: {
          type: "string",
          description: "Return as soon as the project cursor advances past this value.",
        },
        since_graph_version: {
          type: "integer",
          minimum: 0,
          description: "Return as soon as graph_version exceeds this value.",
        },
        task_ids: {
          type: "array",
          items: { type: "string" },
          description: "Return when all listed tasks reach a terminal state or any listed task becomes FAILED.",
        },
        until_complete: {
          type: "boolean",
          description: "Return when project_complete is true or pending_decisions is non-empty (default when no other condition is provided).",
        },
        current_only: {
          type: "boolean",
          description: "When true, omit historical DELETED and REPLACED tasks from the returned status.",
        },
        timeout_ms: {
          type: "integer",
          minimum: 0,
          maximum: 1800000,
          description: "Maximum wait duration in milliseconds (default 30000, max 1800000; waits above 300000ms automatically chain backend WaitForStatus slices and emit MCP progress notifications).",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_metrics",
    readOnly: true,
    description:
      "Get lifetime project queue wait, execution duration, failure rate, and retry rate metrics.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_activity",
    readOnly: true,
    description:
      "Inspect live Slave connectivity (waiting_connections) and active_leases; pass details=true (admin role) for per-Slave task, heartbeat, and lease expiry details.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        details: {
          type: "boolean",
          description: "When true (admin role), include per-Slave holder, running task, heartbeat, and expiry information.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_artifacts",
    readOnly: true,
    description:
      "List registered file and Git artifacts in the project with their IDs, kinds (\"file\" or \"git\"), and current revisions (without exposing storage URIs). Call this before submitting tasks with scope grants.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_artifact_read",
    readOnly: true,
    description:
      "Read a bounded UTF-8 text preview of a File artifact or a specific relative file path inside a Git artifact directly from Master without needing local shared-storage access (requires admin role).",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["artifact_id"],
      properties: {
        artifact_id: { type: "string", description: "Registered artifact ID." },
        revision: {
          type: "string",
          description: "Optional revision to read (defaults to the artifact's current head).",
        },
        path: {
          type: "string",
          description: "Relative file path inside a Git artifact (omit for File artifacts).",
        },
        max_bytes: {
          type: "integer",
          minimum: 1,
          maximum: 1048576,
          description: "Maximum UTF-8 bytes to return (default 65536, max 1048576).",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_artifact_diff",
    readOnly: true,
    description:
      "Inspect a bounded unified diff and list of changed paths between two revisions of a Git artifact directly from Master (requires admin role).",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["artifact_id"],
      properties: {
        artifact_id: { type: "string", description: "Registered Git artifact ID." },
        base_revision: {
          type: "string",
          description: "Optional base revision (omit to diff from an empty tree).",
        },
        target_revision: {
          type: "string",
          description: "Optional target revision (defaults to the artifact's current head).",
        },
        paths: {
          type: "array",
          items: { type: "string" },
          description: "Optional relative path prefixes to restrict the diff.",
        },
        max_bytes: {
          type: "integer",
          minimum: 1,
          maximum: 1048576,
          description: "Maximum UTF-8 bytes of unified diff text to return (default 131072, max 1048576).",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_artifact_register",
    readOnly: false,
    description:
      "Dynamically register a new File artifact (empty or initialized with UTF-8 content) or an empty Git repository artifact in the running project without restarting the Master (requires admin role).",
    annotations: {
      readOnlyHint: false,
      destructiveHint: false,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["artifact_id", "kind"],
      properties: {
        artifact_id: {
          type: "string",
          description: "Unique artifact ID within the project.",
        },
        kind: {
          type: "string",
          enum: ["file", "git"],
          description: "Artifact kind: 'file' or 'git'.",
        },
        content: {
          type: "string",
          description: "Optional initial UTF-8 text content for a 'file' artifact (omit for empty file or 'git').",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_show",
    readOnly: true,
    description:
      "Inspect a single current or historical task's payload, resource grants, direct prerequisites, status, and node version (requires admin role).",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id"],
      properties: {
        task_id: { type: "string", description: "Task ID to inspect." },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_history",
    readOnly: true,
    description:
      "Inspect all execution attempts for one task, including attempt numbers, holders, outcomes, failure reasons, help requests, and timestamps (requires admin role).",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id"],
      properties: {
        task_id: { type: "string", description: "Task ID to inspect attempt history for." },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_failures",
    readOnly: true,
    description:
      "List all currently failed tasks with their node versions, failure reasons, open help_request questions, attempt counts, and blocked successors (requires admin role).",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_export",
    readOnly: true,
    description:
      "Export a failed task and all of its downstream blocked tasks as one JSON rebuild snapshot (requires admin role). Always call this before editing or rebuilding a failed subgraph.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id"],
      properties: {
        task_id: { type: "string", description: "Failed root task ID to export." },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_result",
    readOnly: true,
    description:
      "Inspect a completed (DONE) task's JSON outputs, delivery ID, published attachment descriptors, integration snapshot, and published artifact revisions (requires admin role). Pass max_output_bytes to truncate very large outputs.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id"],
      properties: {
        task_id: { type: "string", description: "Completed task ID." },
        max_output_bytes: {
          type: "integer",
          minimum: 1,
          description: "Optional cap in bytes; when outputs exceed this size, returns outputs_preview + outputs_truncated=true instead of full outputs.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_results",
    readOnly: true,
    description:
      "Inspect results for multiple completed tasks in one call (requires admin role). Returns per-task {task_id, ok, result | error} entries without aborting the batch if one task is not DONE yet.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_ids"],
      properties: {
        task_ids: {
          type: "array",
          minItems: 1,
          items: { type: "string" },
          description: "List of task IDs to fetch results for.",
        },
        max_output_bytes: {
          type: "integer",
          minimum: 1,
          description: "Optional per-task byte cap for outputs; larger outputs are truncated into outputs_preview.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_read_attachment",
    readOnly: true,
    description:
      "Read a SHA-256-verified UTF-8 text preview of one published attachment from a completed task without writing to disk (requires admin role). Reports encoding=\"binary\" for binary files.",
    annotations: {
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id", "attachment"],
      properties: {
        task_id: { type: "string", description: "Completed task ID." },
        attachment: {
          type: "string",
          description: "Attachment filename or attachment_id from swarmit_task_result.",
        },
        max_bytes: {
          type: "integer",
          minimum: 1,
          maximum: 1048576,
          description: "Maximum UTF-8 bytes to return (default 65536, max 1048576).",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_add",
    readOnly: false,
    description:
      "Add one task to the Swarmit project graph with a JSON payload, optional short public name, direct prerequisite IDs, and artifact grants (requires admin role).",
    annotations: {
      readOnlyHint: false,
      destructiveHint: false,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        name: {
          type: "string",
          description: "Optional short label visible to all project members. Keep free of private instructions.",
        },
        payload: {
          description: "Any JSON value describing the task instructions and input data. Mutually exclusive with payload_json.",
        },
        payload_json: {
          type: "string",
          description: "Exact UTF-8 JSON text for payload (use to preserve integers > 2^53 or exact formatting). Mutually exclusive with payload.",
        },
        depends_on: {
          type: "array",
          items: { type: "string" },
          description: "Direct prerequisite task IDs.",
        },
        scope: {
          type: "array",
          items: GRANT_SCHEMA,
          description: "Shared file or Git repository grants for this task.",
        },
        timeout_ms: {
          type: "integer",
          minimum: 1,
          description: "Optional per-task execution timeout in milliseconds.",
        },
        priority: {
          type: "integer",
          description: "Scheduling priority (higher runs first, default 0).",
        },
        tags: {
          type: "array",
          items: { type: "string" },
          description: "Required Slave capability tags for routing.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_add_batch",
    readOnly: false,
    description:
      "Atomically submit a DAG of tasks in one transaction and receive the graph_version and local-to-permanent ID mapping (requires admin role). Set dry_run=true to validate cycles, prerequisites, and artifact grants without writing tasks.",
    annotations: {
      readOnlyHint: false,
      destructiveHint: false,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["tasks"],
      properties: {
        dry_run: {
          type: "boolean",
          description: "When true, validate the batch DAG against live project status and artifacts without creating any tasks.",
        },
        tasks: {
          type: "array",
          minItems: 1,
          items: {
            type: "object",
            additionalProperties: false,
            required: ["id"],
            properties: {
              id: { type: "string", description: "Unique local ID within this batch." },
              name: {
                type: "string",
                description: "Optional short label visible to all project members.",
              },
              depends_on: {
                type: "array",
                items: { type: "string" },
                description: "Local IDs in this batch or existing active task IDs in the project.",
              },
              payload: {
                description: "Any JSON value for this task. Mutually exclusive with payload_json.",
              },
              payload_json: {
                type: "string",
                description: "Exact JSON string for payload. Mutually exclusive with payload.",
              },
              scope: {
                type: "array",
                items: GRANT_SCHEMA,
              },
              timeout_ms: {
                type: "integer",
                minimum: 1,
                description: "Optional per-task execution timeout in milliseconds.",
              },
              priority: {
                type: "integer",
                description: "Scheduling priority (higher runs first, default 0).",
              },
              tags: {
                type: "array",
                items: { type: "string" },
                description: "Required Slave capability tags for routing.",
              },
            },
          },
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_rebuild",
    readOnly: false,
    description:
      "Atomically replace a failed task and all its downstream tasks from a reviewed export snapshot produced by swarmit_task_export (requires admin role). Set replace_subgraph=true inside the document (with node_versions) to add, remove, or rename tasks in the replacement subgraph.",
    annotations: {
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      properties: {
        export_document: {
          type: "object",
          description: "Edited export JSON object from swarmit_task_export. Keep project_id, root_task_id, graph_version, failure, add_order, delete_order, task_id, status, and node_version intact (or set replace_subgraph=true with node_versions to change the task set).",
        },
        export_json: {
          type: "string",
          description: "Exact JSON text of the edited export document (use to preserve integers > 2^53). Mutually exclusive with export_document.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_patch_rebuild",
    readOnly: false,
    description:
      "Preferred lightweight way to fix and atomically rebuild a failed task and its downstream subgraph (requires admin role): automatically exports the failed subgraph, applies only your targeted updates/removals/additions while preserving untouched tasks verbatim, and submits one atomic RebuildTasks transaction.",
    annotations: {
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["root_task_id"],
      properties: {
        root_task_id: {
          type: "string",
          description: "Failed root task ID to patch and rebuild.",
        },
        expected_graph_version: {
          type: "integer",
          minimum: 0,
          description: "Optional graph_version guard; fails with STALE_GRAPH if the project graph changed.",
        },
        updates: {
          type: "object",
          description: "Map of task ID (or \"root\" alias for root_task_id) to partial field overrides: { name?, payload? | payload_json?, depends_on?, scope? }. Unlisted tasks and fields are preserved verbatim.",
          additionalProperties: {
            type: "object",
            additionalProperties: false,
            properties: {
              name: { type: ["string", "null"] },
              payload: {},
              payload_json: { type: "string" },
              depends_on: { type: "array", items: { type: "string" } },
              scope: { type: "array", items: GRANT_SCHEMA },
            },
          },
        },
        remove: {
          type: "array",
          items: { type: "string" },
          description: "Optional task IDs within the failed subgraph to drop from the replacement.",
        },
        add: {
          type: "array",
          description: "Optional new tasks to include in the replacement subgraph.",
          items: {
            type: "object",
            additionalProperties: false,
            required: ["id"],
            properties: {
              id: { type: "string" },
              name: { type: "string" },
              depends_on: { type: "array", items: { type: "string" } },
              payload: {},
              payload_json: { type: "string" },
              scope: { type: "array", items: GRANT_SCHEMA },
            },
          },
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_delete",
    readOnly: false,
    description:
      "Delete a single PENDING or FAILED leaf task with no active successors (requires admin role). Pass expected_node_version when deleting a FAILED task.",
    annotations: {
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id"],
      properties: {
        task_id: { type: "string", description: "Task ID to delete." },
        expected_node_version: {
          type: "integer",
          minimum: 1,
          description: "Reviewed node_version of the task (required for FAILED tasks).",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_cancel",
    readOnly: false,
    description:
      "Cancel a currently RUNNING task (requires admin role): terminates its active lease so the Slave aborts execution, and marks the task FAILED without automatic retry while keeping downstream tasks intact for patch-rebuild or deletion.",
    annotations: {
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id"],
      properties: {
        task_id: { type: "string", description: "Running task ID to cancel." },
        reason: {
          type: "string",
          description: "Optional non-blank reason recorded on the ended attempt.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_retry",
    readOnly: false,
    description:
      "Retry a FAILED task in-place without rebuilding downstream tasks or changing task IDs (requires admin role). Optionally provide extra_attempts and a hint/answer to a Worker help_request.",
    annotations: {
      readOnlyHint: false,
      destructiveHint: false,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id", "expected_node_version"],
      properties: {
        task_id: { type: "string", description: "Failed task ID to retry in-place." },
        expected_node_version: {
          type: "integer",
          minimum: 1,
          description: "Reviewed node_version of the failed task.",
        },
        extra_attempts: {
          type: "integer",
          minimum: 1,
          description: "Attempts allowed in the reopened retry cycle (defaults to 1).",
        },
        hint: {
          type: "string",
          description: "Optional non-blank human guidance or answer to a Worker help_request.",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_update",
    readOnly: false,
    description:
      "Edit a PENDING task in-place (name, payload/payload_json, scope, or depends_on) without deleting or rebuilding downstream tasks (requires admin role).",
    annotations: {
      readOnlyHint: false,
      destructiveHint: false,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id", "expected_node_version"],
      properties: {
        task_id: { type: "string", description: "Pending task ID to update." },
        expected_node_version: {
          type: "integer",
          minimum: 1,
          description: "Reviewed node_version of the pending task.",
        },
        name: {
          type: ["string", "null"],
          description: "New short public name, or null to clear the name.",
        },
        payload: {
          description: "New JSON payload value. Mutually exclusive with payload_json.",
        },
        payload_json: {
          type: "string",
          description: "New exact UTF-8 JSON payload string. Mutually exclusive with payload.",
        },
        depends_on: {
          type: "array",
          items: { type: "string" },
          description: "Replacement list of direct prerequisite task IDs (pass [] to clear all prerequisites).",
        },
        scope: {
          type: "array",
          items: GRANT_SCHEMA,
          description: "Replacement list of shared artifact grants (pass [] to clear all grants).",
        },
        timeout_ms: {
          type: ["integer", "null"],
          minimum: 1,
          description: "Optional per-task timeout in milliseconds, or null to clear.",
        },
        priority: {
          type: "integer",
          description: "Updated scheduling priority (higher runs first).",
        },
        tags: {
          type: "array",
          items: { type: "string" },
          description: "Replacement list of required capability tags (pass [] to clear).",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
  {
    name: "swarmit_task_download",
    readOnly: false,
    description:
      "Download all published attachments of a completed task into a local directory without overwriting existing files, verifying lengths and SHA-256 digests (requires admin role).",
    annotations: {
      readOnlyHint: false,
      destructiveHint: false,
      idempotentHint: false,
      openWorldHint: false,
    },
    inputSchema: {
      type: "object",
      additionalProperties: false,
      required: ["task_id", "output_dir"],
      properties: {
        task_id: { type: "string", description: "Completed task ID." },
        output_dir: {
          type: "string",
          description: "Destination directory (use a fresh directory per task; existing files are never overwritten).",
        },
        request_id: REQUEST_ID_PROP,
      },
    },
  },
];

export function listTools({ readOnly = false, allowedProjects, defaultProject } = {}) {
  const multiProject = Array.isArray(allowedProjects) && allowedProjects.length > 0;
  return TOOL_DEFINITIONS
    .filter((tool) => !readOnly || tool.readOnly)
    .map(({ readOnly: _readOnly, ...publicDef }) => {
      if (!multiProject) {
        return publicDef;
      }
      const nextSchema = {
        ...publicDef.inputSchema,
        properties: {
          ...publicDef.inputSchema.properties,
          project: {
            type: "string",
            enum: allowedProjects,
            description: defaultProject
              ? `Target Swarmit project ID (defaults to "${defaultProject}").`
              : "Target Swarmit project ID from the configured allowlist.",
          },
        },
      };
      if (!defaultProject) {
        nextSchema.required = [...(publicDef.inputSchema.required ?? []), "project"];
      }
      return {
        ...publicDef,
        inputSchema: nextSchema,
      };
    });
}

function resolveProject(args, config) {
  const multiProject = Array.isArray(config.allowedProjects) && config.allowedProjects.length > 0;
  if (args.project !== undefined) {
    if (!multiProject) {
      throw new ValidationError('Unexpected argument "project" (enable --projects / SWARMIT_PROJECTS to select projects per call)');
    }
    const chosen = assertNonBlankString(args.project, "project");
    if (!config.allowedProjects.includes(chosen)) {
      throw new ValidationError(
        `Project "${chosen}" is not in the configured allowlist (${config.allowedProjects.join(", ")})`,
      );
    }
    return chosen;
  }
  if (config.project && config.project.trim().length > 0) {
    return config.project;
  }
  if (multiProject) {
    throw new ValidationError(
      `Missing required argument "project" (allowed: ${config.allowedProjects.join(", ")})`,
    );
  }
  return undefined; // Use the saved login project.
}

function buildCommonFlags(config, project, requestId) {
  const flags = project ? ["--project", project, "--json"] : ["--json"];
  if (config.master) {
    flags.push("--master", config.master);
  }
  if (config.responseBytes !== undefined) {
    flags.push("--response-bytes", String(config.responseBytes));
  }
  if (requestId !== undefined) {
    flags.push("--request-id", requestId);
  }
  return flags;
}

export function buildCliInvocation(toolName, rawArgs, config) {
  const def = TOOL_DEFINITIONS.find((item) => item.name === toolName);
  if (!def) {
    throw new ValidationError(`Unknown tool: ${toolName}`);
  }
  if (config.readOnly && !def.readOnly) {
    throw new ValidationError(`Tool "${toolName}" is disabled because the server is running in --read-only mode`);
  }
  const args = rawArgs === undefined ? {} : assertPlainObject(rawArgs, "arguments");
  const multiProject = Array.isArray(config.allowedProjects) && config.allowedProjects.length > 0;
  const allowedArgs = new Set(Object.keys(def.inputSchema.properties ?? {}));
  if (multiProject) {
    allowedArgs.add("project");
  }
  for (const key of Object.keys(args)) {
    if (!allowedArgs.has(key)) {
      throw new ValidationError(`Unexpected argument "${key}" for tool "${toolName}"`);
    }
  }
  const project = resolveProject(args, config);
  const requestId = optionalNonBlankString(args.request_id, "request_id");
  const common = buildCommonFlags(config, project, requestId);

  switch (toolName) {
    case "swarmit_projects":
      return { argv: ["project", "list", ...common], stdin: undefined };

    case "swarmit_maintenance_trigger":
      return { argv: ["project", "trigger-maintenance", ...common], stdin: undefined };

    case "swarmit_status": {
      const argv = ["status"];
      if (args.current_only !== undefined) {
        if (typeof args.current_only !== "boolean") {
          throw new ValidationError("current_only must be a boolean");
        }
        if (args.current_only) argv.push("--current-only");
      }
      const since = optionalNonBlankString(args.since, "since");
      if (since !== undefined) {
        argv.push("--since", since);
      }
      argv.push(...common);
      return { argv, stdin: undefined };
    }

    case "swarmit_wait": {
      const argv = ["status", "--wait"];
      const sinceCursor = optionalNonBlankString(args.since_cursor, "since_cursor");
      if (sinceCursor !== undefined) {
        argv.push("--since", sinceCursor);
      }
      if (args.since_graph_version !== undefined) {
        if (
          typeof args.since_graph_version !== "number" ||
          !Number.isSafeInteger(args.since_graph_version) ||
          args.since_graph_version < 0
        ) {
          throw new ValidationError("since_graph_version must be a non-negative safe integer");
        }
        argv.push("--since-graph-version", String(args.since_graph_version));
      }
      for (const id of optionalStringArray(args.task_ids, "task_ids")) {
        argv.push("--task", id);
      }
      if (args.until_complete !== undefined) {
        if (typeof args.until_complete !== "boolean") {
          throw new ValidationError("until_complete must be a boolean");
        }
        if (args.until_complete) argv.push("--until-complete");
      }
      if (args.current_only !== undefined) {
        if (typeof args.current_only !== "boolean") {
          throw new ValidationError("current_only must be a boolean");
        }
        if (args.current_only) argv.push("--current-only");
      }
      let waitTimeoutMs = 30_000;
      if (args.timeout_ms !== undefined) {
        if (
          typeof args.timeout_ms !== "number" ||
          !Number.isSafeInteger(args.timeout_ms) ||
          args.timeout_ms < 0 ||
          args.timeout_ms > 1_800_000
        ) {
          throw new ValidationError("timeout_ms must be an integer between 0 and 1800000");
        }
        waitTimeoutMs = args.timeout_ms;
      }
      const sliceTimeoutMs = Math.min(waitTimeoutMs, 300_000);
      if (args.timeout_ms !== undefined) {
        argv.push("--timeout-ms", String(sliceTimeoutMs));
      }
      argv.push(...common);
      return {
        argv,
        stdin: undefined,
        minTimeoutMs: sliceTimeoutMs + 10_000,
        waitTotalMs: waitTimeoutMs,
      };
    }

    case "swarmit_metrics":
      return { argv: ["status", "--metrics", ...common], stdin: undefined };

    case "swarmit_activity": {
      const argv = ["status", "--activity"];
      if (args.details !== undefined) {
        if (typeof args.details !== "boolean") {
          throw new ValidationError("details must be a boolean");
        }
        if (args.details) argv.push("--details");
      }
      argv.push(...common);
      return { argv, stdin: undefined };
    }

    case "swarmit_artifacts":
      return { argv: ["artifact", "list", ...common], stdin: undefined };

    case "swarmit_artifact_read": {
      const artifactId = assertNonBlankString(args.artifact_id, "artifact_id");
      const argv = ["artifact", "read"];
      const revision = optionalNonBlankString(args.revision, "revision");
      if (revision !== undefined) {
        argv.push("--revision", revision);
      }
      const filePath = optionalNonBlankString(args.path, "path");
      if (filePath !== undefined) {
        argv.push("--path", filePath);
      }
      if (args.max_bytes !== undefined) {
        if (
          typeof args.max_bytes !== "number" ||
          !Number.isSafeInteger(args.max_bytes) ||
          args.max_bytes < 1 ||
          args.max_bytes > 1_048_576
        ) {
          throw new ValidationError("max_bytes must be an integer between 1 and 1048576");
        }
        argv.push("--max-bytes", String(args.max_bytes));
      }
      argv.push(...common, "--", artifactId);
      return { argv, stdin: undefined };
    }

    case "swarmit_artifact_diff": {
      const artifactId = assertNonBlankString(args.artifact_id, "artifact_id");
      const argv = ["artifact", "diff"];
      const base = optionalNonBlankString(args.base_revision, "base_revision");
      if (base !== undefined) {
        argv.push("--base", base);
      }
      const target = optionalNonBlankString(args.target_revision, "target_revision");
      if (target !== undefined) {
        argv.push("--target", target);
      }
      for (const prefix of optionalStringArray(args.paths, "paths")) {
        argv.push("--path", prefix);
      }
      if (args.max_bytes !== undefined) {
        if (
          typeof args.max_bytes !== "number" ||
          !Number.isSafeInteger(args.max_bytes) ||
          args.max_bytes < 1 ||
          args.max_bytes > 1_048_576
        ) {
          throw new ValidationError("max_bytes must be an integer between 1 and 1048576");
        }
        argv.push("--max-bytes", String(args.max_bytes));
      }
      argv.push(...common, "--", artifactId);
      return { argv, stdin: undefined };
    }

    case "swarmit_artifact_register": {
      const artifactId = assertNonBlankString(args.artifact_id, "artifact_id");
      const kind = assertNonBlankString(args.kind, "kind");
      if (kind !== "file" && kind !== "git") {
        throw new ValidationError("kind must be 'file' or 'git'");
      }
      const argv = ["artifact", "register", "--kind", kind];
      let stdin;
      if (args.content !== undefined) {
        if (typeof args.content !== "string") {
          throw new ValidationError("content must be a string");
        }
        if (kind !== "file") {
          throw new ValidationError("content is only supported when kind is 'file'");
        }
        argv.push("--file", "-");
        stdin = args.content;
      }
      argv.push(...common, "--", artifactId);
      return { argv, stdin };
    }

    case "swarmit_task_show": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      return { argv: ["task", "show", ...common, "--", taskId], stdin: undefined };
    }

    case "swarmit_task_history": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      return { argv: ["task", "history", ...common, "--", taskId], stdin: undefined };
    }

    case "swarmit_task_failures":
      return { argv: ["task", "failures", ...common], stdin: undefined };

    case "swarmit_task_export": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      return { argv: ["task", "export", ...common, "--", taskId], stdin: undefined };
    }

    case "swarmit_task_result": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      const argv = ["task", "result"];
      if (args.max_output_bytes !== undefined) {
        if (
          typeof args.max_output_bytes !== "number" ||
          !Number.isSafeInteger(args.max_output_bytes) ||
          args.max_output_bytes < 1
        ) {
          throw new ValidationError("max_output_bytes must be a positive safe integer");
        }
        argv.push("--max-output-bytes", String(args.max_output_bytes));
      }
      argv.push(...common, "--", taskId);
      return { argv, stdin: undefined };
    }

    case "swarmit_task_results": {
      const ids = optionalStringArray(args.task_ids, "task_ids");
      if (ids.length === 0) {
        throw new ValidationError("task_ids must be a non-empty array of strings");
      }
      const argv = ["task", "results"];
      if (args.max_output_bytes !== undefined) {
        if (
          typeof args.max_output_bytes !== "number" ||
          !Number.isSafeInteger(args.max_output_bytes) ||
          args.max_output_bytes < 1
        ) {
          throw new ValidationError("max_output_bytes must be a positive safe integer");
        }
        argv.push("--max-output-bytes", String(args.max_output_bytes));
      }
      argv.push(...common, "--", ...ids);
      return { argv, stdin: undefined };
    }

    case "swarmit_task_read_attachment": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      const attachment = assertNonBlankString(args.attachment, "attachment");
      const argv = ["task", "read-attachment"];
      if (args.max_bytes !== undefined) {
        if (
          typeof args.max_bytes !== "number" ||
          !Number.isSafeInteger(args.max_bytes) ||
          args.max_bytes < 1 ||
          args.max_bytes > 1_048_576
        ) {
          throw new ValidationError("max_bytes must be an integer between 1 and 1048576");
        }
        argv.push("--max-bytes", String(args.max_bytes));
      }
      argv.push(...common, "--", taskId, attachment);
      return { argv, stdin: undefined };
    }

    case "swarmit_task_add": {
      const argv = ["task", "add", "--payload-file", "-"];
      if (args.name !== undefined) {
        argv.push("--name", assertNonBlankString(args.name, "name"));
      }
      for (const dep of optionalStringArray(args.depends_on, "depends_on")) {
        argv.push("--depends-on", dep);
      }
      for (const grant of normalizeScope(args.scope, "scope")) {
        argv.push("--grant", JSON.stringify(grant));
      }
      if (args.timeout_ms !== undefined) {
        if (
          typeof args.timeout_ms !== "number" ||
          !Number.isSafeInteger(args.timeout_ms) ||
          args.timeout_ms < 1
        ) {
          throw new ValidationError("timeout_ms must be a positive safe integer");
        }
        argv.push("--timeout-ms", String(args.timeout_ms));
      }
      if (args.priority !== undefined) {
        if (
          typeof args.priority !== "number" ||
          !Number.isSafeInteger(args.priority) ||
          args.priority < -2147483648 ||
          args.priority > 2147483647
        ) {
          throw new ValidationError("priority must be a 32-bit signed integer");
        }
        argv.push("--priority", String(args.priority));
      }
      for (const tag of optionalStringArray(args.tags, "tags")) {
        argv.push("--tag", tag);
      }
      argv.push(...common);
      const stdin = encodeTaskPayload(args, "arguments");
      return { argv, stdin };
    }

    case "swarmit_task_add_batch": {
      const stdin = encodeBatchDocument(args.tasks);
      const argv = ["task", "add-batch", "--file", "-"];
      if (args.dry_run !== undefined) {
        if (typeof args.dry_run !== "boolean") {
          throw new ValidationError("dry_run must be a boolean");
        }
        if (args.dry_run) argv.push("--dry-run");
      }
      argv.push(...common);
      return { argv, stdin };
    }

    case "swarmit_task_rebuild": {
      const stdin = encodeRebuildDocument(args);
      return { argv: ["task", "rebuild", "--file", "-", ...common], stdin };
    }

    case "swarmit_task_patch_rebuild": {
      const rootId = assertNonBlankString(args.root_task_id, "root_task_id");
      const stdin = encodePatchRebuildDocument(args);
      return { argv: ["task", "patch-rebuild", "--file", "-", ...common, "--", rootId], stdin };
    }

    case "swarmit_task_delete": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      const argv = ["task", "delete"];
      if (args.expected_node_version !== undefined) {
        if (
          typeof args.expected_node_version !== "number" ||
          !Number.isSafeInteger(args.expected_node_version) ||
          args.expected_node_version < 1
        ) {
          throw new ValidationError("expected_node_version must be a positive safe integer");
        }
        argv.push("--expected-node-version", String(args.expected_node_version));
      }
      argv.push(...common, "--", taskId);
      return { argv, stdin: undefined };
    }

    case "swarmit_task_cancel": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      const argv = ["task", "cancel"];
      const reason = optionalNonBlankString(args.reason, "reason");
      if (reason !== undefined) {
        argv.push("--reason", reason);
      }
      argv.push(...common, "--", taskId);
      return { argv, stdin: undefined };
    }

    case "swarmit_task_retry": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      if (
        typeof args.expected_node_version !== "number" ||
        !Number.isSafeInteger(args.expected_node_version) ||
        args.expected_node_version < 1
      ) {
        throw new ValidationError("expected_node_version must be a positive safe integer");
      }
      const argv = [
        "task",
        "retry",
        "--expected-node-version",
        String(args.expected_node_version),
      ];
      if (args.extra_attempts !== undefined) {
        if (
          typeof args.extra_attempts !== "number" ||
          !Number.isSafeInteger(args.extra_attempts) ||
          args.extra_attempts < 1
        ) {
          throw new ValidationError("extra_attempts must be a positive safe integer");
        }
        argv.push("--extra-attempts", String(args.extra_attempts));
      }
      const hint = optionalNonBlankString(args.hint, "hint");
      if (hint !== undefined) {
        argv.push("--hint", hint);
      }
      argv.push(...common, "--", taskId);
      return { argv, stdin: undefined };
    }

    case "swarmit_task_update": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      if (
        typeof args.expected_node_version !== "number" ||
        !Number.isSafeInteger(args.expected_node_version) ||
        args.expected_node_version < 1
      ) {
        throw new ValidationError("expected_node_version must be a positive safe integer");
      }
      const hasName = Object.prototype.hasOwnProperty.call(args, "name") && args.name !== undefined;
      const hasPayload = Object.prototype.hasOwnProperty.call(args, "payload") && args.payload !== undefined;
      const hasPayloadJson =
        Object.prototype.hasOwnProperty.call(args, "payload_json") && args.payload_json !== undefined;
      const hasDependsOn = args.depends_on !== undefined;
      const hasScope = args.scope !== undefined;
      const hasTimeout =
        Object.prototype.hasOwnProperty.call(args, "timeout_ms") && args.timeout_ms !== undefined;
      const hasPriority = args.priority !== undefined;
      const hasTags = args.tags !== undefined;
      if (hasPayload && hasPayloadJson) {
        throw new ValidationError("Provide at most one of payload or payload_json");
      }
      if (
        !hasName &&
        !hasPayload &&
        !hasPayloadJson &&
        !hasDependsOn &&
        !hasScope &&
        !hasTimeout &&
        !hasPriority &&
        !hasTags
      ) {
        throw new ValidationError(
          "Provide at least one field to update (name, payload/payload_json, depends_on, scope, timeout_ms, priority, or tags)",
        );
      }
      const argv = [
        "task",
        "update",
        "--expected-node-version",
        String(args.expected_node_version),
      ];
      if (hasName) {
        if (args.name === null) {
          argv.push("--clear-name");
        } else {
          argv.push("--name", assertNonBlankString(args.name, "name"));
        }
      }
      let stdin;
      if (hasPayload || hasPayloadJson) {
        stdin = encodeTaskPayload(args, "arguments");
        argv.push("--payload-file", "-");
      }
      if (hasDependsOn) {
        const deps = optionalStringArray(args.depends_on, "depends_on");
        if (deps.length === 0) {
          argv.push("--clear-depends-on");
        } else {
          for (const dep of deps) {
            argv.push("--depends-on", dep);
          }
        }
      }
      if (hasScope) {
        const grants = normalizeScope(args.scope, "scope");
        if (grants.length === 0) {
          argv.push("--clear-scope");
        } else {
          for (const grant of grants) {
            argv.push("--grant", JSON.stringify(grant));
          }
        }
      }
      if (hasTimeout) {
        if (args.timeout_ms === null) {
          argv.push("--clear-timeout-ms");
        } else {
          if (
            typeof args.timeout_ms !== "number" ||
            !Number.isSafeInteger(args.timeout_ms) ||
            args.timeout_ms < 1
          ) {
            throw new ValidationError("timeout_ms must be a positive safe integer or null");
          }
          argv.push("--timeout-ms", String(args.timeout_ms));
        }
      }
      if (hasPriority) {
        if (
          typeof args.priority !== "number" ||
          !Number.isSafeInteger(args.priority) ||
          args.priority < -2147483648 ||
          args.priority > 2147483647
        ) {
          throw new ValidationError("priority must be a 32-bit signed integer");
        }
        argv.push("--priority", String(args.priority));
      }
      if (hasTags) {
        const tags = optionalStringArray(args.tags, "tags");
        if (tags.length === 0) {
          argv.push("--clear-tags");
        } else {
          for (const tag of tags) {
            argv.push("--tag", tag);
          }
        }
      }
      argv.push(...common, "--", taskId);
      return { argv, stdin };
    }

    case "swarmit_task_download": {
      const taskId = assertNonBlankString(args.task_id, "task_id");
      const outputDir = resolveDownloadDir(args.output_dir, config.downloadRoot);
      return {
        argv: ["task", "download", "--output", outputDir, ...common, "--", taskId],
        stdin: undefined,
      };
    }

    default:
      throw new ValidationError(`Unhandled tool: ${toolName}`);
  }
}

export function runSwarmitCli({
  bin = "swarmit",
  argv,
  stdin,
  timeoutMs = 60_000,
  graceMs = 2_000,
  signal,
  env = process.env,
}) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new Error("Request cancelled"));
      return;
    }

    const child = spawn(bin, argv, {
      stdio: ["pipe", "pipe", "pipe"],
      shell: false,
      env,
    });

    const stdoutChunks = [];
    const stderrChunks = [];
    let settled = false;
    let timedOut = false;
    let terminating = false;
    let forceTimer = null;

    const cleanup = () => {
      if (timer) clearTimeout(timer);
      if (forceTimer) {
        clearTimeout(forceTimer);
        forceTimer = null;
      }
      if (signal) signal.removeEventListener("abort", onAbort);
    };

    const killChild = () => {
      if (terminating || child.exitCode !== null || child.signalCode !== null) {
        return;
      }
      terminating = true;
      try {
        child.kill("SIGTERM");
      } catch {
        return;
      }
      forceTimer = setTimeout(() => {
        if (child.exitCode === null && child.signalCode === null) {
          try {
            child.kill("SIGKILL");
          } catch {
            // Child exited concurrently.
          }
        }
      }, graceMs);
      forceTimer.unref();
    };

    const onAbort = () => {
      killChild();
      if (!settled) {
        settled = true;
        cleanup();
        reject(new Error("Request cancelled"));
      }
    };

    if (signal) {
      signal.addEventListener("abort", onAbort, { once: true });
    }

    const timer =
      timeoutMs > 0
        ? setTimeout(() => {
          timedOut = true;
          killChild();
        }, timeoutMs)
        : null;

    child.stdout.on("data", (chunk) => stdoutChunks.push(chunk));
    child.stderr.on("data", (chunk) => stderrChunks.push(chunk));
    child.stdin.on("error", () => {
      // Ignore EPIPE when the child exits before draining stdin.
    });

    child.on("error", (error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(new Error(`Failed to start ${bin}: ${error.message}`));
    });

    child.on("close", (code, closeSignal) => {
      if (settled) return;
      settled = true;
      cleanup();
      const stdout = Buffer.concat(stdoutChunks).toString("utf8");
      const stderr = Buffer.concat(stderrChunks).toString("utf8");
      if (timedOut) {
        reject(new Error(`${bin} timed out after ${timeoutMs}ms`));
        return;
      }
      resolve({
        exitCode: code,
        signal: closeSignal,
        stdout,
        stderr,
      });
    });

    if (stdin !== undefined) {
      child.stdin.end(stdin, "utf8");
    } else {
      child.stdin.end();
    }
  });
}

const TRANSPORT_RETRYABLE_CODES = new Set([
  "Unavailable",
  "DeadlineExceeded",
  "Cancelled",
  "Unknown",
  "Aborted",
  "Internal",
  "TIMEOUT",
]);

const OPTIMISTIC_CONFLICT_CODES = new Set([
  "STALE_GRAPH",
  "STALE_NODE",
  "STALE_FAILURE",
  "STALE_ARTIFACT",
]);

const GRPC_STATUS_CODES = new Set([
  "Cancelled",
  "Unknown",
  "InvalidArgument",
  "DeadlineExceeded",
  "NotFound",
  "AlreadyExists",
  "PermissionDenied",
  "ResourceExhausted",
  "FailedPrecondition",
  "Aborted",
  "OutOfRange",
  "Unimplemented",
  "Internal",
  "Unavailable",
  "DataLoss",
  "Unauthenticated",
]);

export function formatCliError({ exitCode, signal, stdout, stderr, requestId }) {
  const stdoutTrimmed = (stdout || "").trim();
  const stderrTrimmed = (stderr || "").trim();

  let parsedStdout = null;
  if (stdoutTrimmed.startsWith("{")) {
    try {
      const obj = JSON.parse(stdoutTrimmed);
      if (isPlainObject(obj)) parsedStdout = obj;
    } catch {
      // Keep raw stdout as message fallback.
    }
  }

  // Prefer structured JSON error emitted directly by `swarmit ... --json`.
  if (stderrTrimmed.startsWith("{")) {
    try {
      const parsedStderr = JSON.parse(stderrTrimmed);
      if (isPlainObject(parsedStderr) && isPlainObject(parsedStderr.error)) {
        const errorObj = { ...parsedStderr.error };
        if (parsedStdout?.task_id !== undefined && errorObj.task_id === undefined) {
          errorObj.task_id = parsedStdout.task_id;
        }
        if (parsedStdout?.refusal !== undefined && errorObj.refusal === undefined) {
          errorObj.refusal = parsedStdout.refusal;
          if (parsedStdout.refusal.code) {
            errorObj.code = parsedStdout.refusal.code;
          }
        }
        if (requestId && !errorObj.request_id) {
          errorObj.request_id = requestId;
        }
        return JSON.stringify({ error: errorObj });
      }
    } catch {
      // Fall back to heuristic text parsing below.
    }
  }

  let extractedRequestId = requestId;
  const reqMatch = stderrTrimmed.match(/request "([^"]+)"/);
  if (reqMatch) {
    extractedRequestId = reqMatch[1];
  }

  let code = parsedStdout?.refusal?.code;
  if (!code && stderrTrimmed.length > 0) {
    const body = stderrTrimmed
      .replace(/^swarmit:\s*/i, "")
      .replace(/^request "[^"]+":\s*/i, "");
    const upperMatch = body.match(/^([A-Z][A-Z0-9_]{2,})\b/);
    if (upperMatch) {
      code = upperMatch[1];
    } else {
      const grpcMatch = body.match(/^([A-Z][a-zA-Z]+)\b/);
      if (grpcMatch && GRPC_STATUS_CODES.has(grpcMatch[1])) {
        code = grpcMatch[1];
      }
    }
  }
  if (!code) {
    code = signal ? `SIGNAL_${signal}` : `EXIT_${exitCode ?? "UNKNOWN"}`;
  }

  const transportRetryable = TRANSPORT_RETRYABLE_CODES.has(code);
  const conflictRetryable = OPTIMISTIC_CONFLICT_CODES.has(code);
  const retryable = transportRetryable || conflictRetryable;
  const replaySameRequestId = transportRetryable;

  const message =
    stderrTrimmed ||
    (parsedStdout ? undefined : stdoutTrimmed) ||
    (signal ? `swarmit terminated by signal ${signal}` : `swarmit exited with exit code ${exitCode}`);

  const errorObj = {
    code,
    retryable,
    replay_same_request_id: replaySameRequestId,
  };
  if (extractedRequestId) {
    errorObj.request_id = extractedRequestId;
  }
  if (message) {
    errorObj.message = message;
  }
  if (parsedStdout?.task_id !== undefined) {
    errorObj.task_id = parsedStdout.task_id;
  }
  if (parsedStdout?.refusal !== undefined) {
    errorObj.refusal = parsedStdout.refusal;
  }

  return JSON.stringify({ error: errorObj });
}

export function createSessionRunner({ bin = "swarmit", env = process.env } = {}) {
  let child = null;
  let rl = null;
  let readyPromise = null;
  let unsupported = false;
  let closed = false;
  let nextId = 1;
  const pending = new Map();

  function failAllPending(error) {
    for (const entry of pending.values()) {
      entry.cleanup();
      entry.reject(error);
    }
    pending.clear();
  }

  function resetProcess() {
    if (rl) {
      rl.close();
      rl = null;
    }
    if (child) {
      const proc = child;
      child = null;
      try {
        proc.stdin.end();
      } catch {
        // Ignore.
      }
      try {
        proc.kill("SIGTERM");
      } catch {
        // Ignore.
      }
    }
    readyPromise = null;
  }

  function ensureStarted() {
    if (closed) {
      return Promise.reject(new Error("Session runner is closed"));
    }
    if (unsupported) {
      return Promise.resolve(false);
    }
    if (readyPromise) {
      return readyPromise;
    }
    readyPromise = new Promise((resolve) => {
      let settled = false;
      const finish = (ok) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (!ok) {
          unsupported = true;
          resetProcess();
        }
        resolve(ok);
      };

      const proc = spawn(bin, ["session"], {
        shell: false,
        env,
        stdio: ["pipe", "pipe", "pipe"],
      });
      child = proc;

      const timer = setTimeout(() => finish(false), 2000);
      timer.unref();

      const lineReader = createInterface({
        input: proc.stdout,
        crlfDelay: Infinity,
        terminal: false,
      });
      rl = lineReader;

      proc.stdin.on("error", () => {});
      proc.stderr.resume();

      proc.on("error", () => {
        finish(false);
        failAllPending(new Error(`Failed to start ${bin}`));
      });

      proc.on("close", () => {
        if (!settled) {
          finish(false);
        } else {
          resetProcess();
          failAllPending(new Error(`${bin} session exited unexpectedly`));
        }
      });

      lineReader.on("line", (line) => {
        let msg;
        try {
          msg = JSON.parse(line);
        } catch {
          if (!settled) finish(false);
          return;
        }
        if (!settled) {
          if (msg && msg.ready === true) {
            finish(true);
          } else {
            finish(false);
          }
          return;
        }
        if (msg && Object.prototype.hasOwnProperty.call(msg, "id") && pending.has(msg.id)) {
          const entry = pending.get(msg.id);
          pending.delete(msg.id);
          entry.cleanup();
          entry.resolve({
            exitCode: typeof msg.exit_code === "number" ? msg.exit_code : 1,
            signal: null,
            stdout: typeof msg.stdout === "string" ? msg.stdout : "",
            stderr: typeof msg.stderr === "string" ? msg.stderr : "",
          });
        }
      });
    });
    return readyPromise;
  }

  async function run({ bin: callBin, argv, stdin, timeoutMs = 60_000, signal, env: callEnv }) {
    if (signal?.aborted) {
      throw new Error("Request cancelled");
    }
    const useSession =
      !closed && !unsupported && (callBin ?? bin) === bin && (await ensureStarted());
    if (!useSession || !child) {
      return runSwarmitCli({
        bin: callBin ?? bin,
        argv,
        stdin,
        timeoutMs,
        signal,
        env: callEnv ?? env,
      });
    }

    const reqId = nextId++;
    return new Promise((resolve, reject) => {
      let timer = null;
      const sendCancel = () => {
        if (child && !child.killed) {
          try {
            child.stdin.write(`${JSON.stringify({ cancel: reqId })}\n`);
          } catch {
            // Ignore.
          }
        }
      };

      const onAbort = () => {
        if (!pending.has(reqId)) return;
        pending.delete(reqId);
        cleanup();
        sendCancel();
        reject(new Error("Request cancelled"));
      };

      const cleanup = () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        if (signal) {
          signal.removeEventListener("abort", onAbort);
        }
      };

      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      if (timeoutMs > 0) {
        timer = setTimeout(() => {
          if (!pending.has(reqId)) return;
          pending.delete(reqId);
          cleanup();
          sendCancel();
          reject(new Error(`${bin} timed out after ${timeoutMs}ms`));
        }, timeoutMs);
      }

      pending.set(reqId, { resolve, reject, cleanup });
      try {
        const frame = { id: reqId, argv };
        if (stdin !== undefined) frame.stdin = stdin;
        child.stdin.write(`${JSON.stringify(frame)}\n`);
      } catch (error) {
        pending.delete(reqId);
        cleanup();
        reject(error);
      }
    });
  }

  run.close = () => {
    closed = true;
    resetProcess();
    failAllPending(new Error("Session runner closed"));
  };
  run.isPersistentActive = () => !unsupported && child !== null;
  return run;
}

export async function callTool(
  toolName,
  rawArgs,
  config,
  { signal, runner = runSwarmitCli, onProgress } = {},
) {
  const invocation = buildCliInvocation(toolName, rawArgs, config);
  const { argv, stdin, minTimeoutMs, waitTotalMs } = invocation;
  const configuredTimeout = config.timeoutMs ?? 60_000;
  const effectiveTimeout =
    minTimeoutMs !== undefined && configuredTimeout > 0
      ? Math.max(configuredTimeout, minTimeoutMs)
      : configuredTimeout;
  const requestedId = isPlainObject(rawArgs) ? rawArgs.request_id : undefined;

  if (toolName === "swarmit_wait" && (waitTotalMs > 300_000 || typeof onProgress === "function")) {
    const startedAt = Date.now();
    const totalMs = waitTotalMs ?? 30_000;
    let remainingMs = totalMs;
    let currentArgs = isPlainObject(rawArgs) ? { ...rawArgs } : {};
    let slice = 0;

    let heartbeat = null;
    if (typeof onProgress === "function") {
      heartbeat = setInterval(() => {
        const elapsed = Date.now() - startedAt;
        onProgress({
          progress: Math.min(elapsed, totalMs),
          total: totalMs,
          message: `Waiting for Swarmit project update (${Math.round(elapsed / 1000)}s elapsed)...`,
        });
      }, 15_000);
      heartbeat.unref();
    }

    try {
      while (true) {
        const sliceMs = Math.min(remainingMs, 300_000);
        const sliceInv = buildCliInvocation(
          toolName,
          { ...currentArgs, timeout_ms: sliceMs },
          config,
        );
        const sliceTimeout =
          sliceInv.minTimeoutMs !== undefined && configuredTimeout > 0
            ? Math.max(configuredTimeout, sliceInv.minTimeoutMs)
            : configuredTimeout;
        const result = await runner({
          bin: config.swarmitBin || "swarmit",
          argv: sliceInv.argv,
          stdin: sliceInv.stdin,
          timeoutMs: sliceTimeout,
          signal,
          env: config.env ?? process.env,
        });
        slice += 1;

        if (result.exitCode !== 0) {
          const errorText = formatCliError({
            exitCode: result.exitCode,
            signal: result.signal,
            stdout: result.stdout,
            stderr: result.stderr,
            requestId: requestedId,
          });
          return {
            isError: true,
            content: [{ type: "text", text: errorText }],
            structuredContent: JSON.parse(errorText),
          };
        }

        const text = result.stdout.trim() || "{}";
        let parsed = null;
        try {
          const candidate = JSON.parse(text);
          if (isPlainObject(candidate)) parsed = candidate;
        } catch {
          // Non-object output.
        }

        const elapsed = Date.now() - startedAt;
        remainingMs = totalMs - elapsed;

        const shouldContinue =
          parsed &&
          parsed.timed_out === true &&
          parsed.changed !== true &&
          remainingMs > 500 &&
          !signal?.aborted;

        if (typeof onProgress === "function") {
          onProgress({
            progress: shouldContinue ? Math.min(elapsed, totalMs) : totalMs,
            total: totalMs,
            message: shouldContinue
              ? `Wait slice ${slice} timed out without changes; continuing...`
              : "Wait condition satisfied",
          });
        }

        if (!shouldContinue) {
          const response = {
            isError: false,
            content: [{ type: "text", text }],
          };
          if (parsed) response.structuredContent = parsed;
          return response;
        }

        if (typeof parsed.cursor === "string" && parsed.cursor.length > 0 && !currentArgs.since_cursor) {
          currentArgs = { ...currentArgs, since_cursor: parsed.cursor };
        }
        // Each chained slice needs a fresh request_id so it doesn't replay the prior wait receipt.
        delete currentArgs.request_id;
      }
    } catch (error) {
      if (signal?.aborted) {
        throw error;
      }
      const isTimeout = /timed out/i.test(error?.message || "");
      if (isTimeout) {
        return {
          isError: true,
          content: [
            {
              type: "text",
              text: JSON.stringify({
                error: {
                  code: "TIMEOUT",
                  retryable: true,
                  replay_same_request_id: true,
                  ...(requestedId ? { request_id: requestedId } : {}),
                  message: error.message,
                },
              }),
            },
          ],
        };
      }
      throw error;
    } finally {
      if (heartbeat) clearInterval(heartbeat);
    }
  }

  let result;
  try {
    result = await runner({
      bin: config.swarmitBin || "swarmit",
      argv,
      stdin,
      timeoutMs: effectiveTimeout,
      signal,
      env: config.env ?? process.env,
    });
  } catch (error) {
    if (signal?.aborted) {
      throw error;
    }
    const isTimeout = /timed out/i.test(error?.message || "");
    if (isTimeout) {
      return {
        isError: true,
        content: [
          {
            type: "text",
            text: JSON.stringify({
              error: {
                code: "TIMEOUT",
                retryable: true,
                replay_same_request_id: true,
                ...(requestedId ? { request_id: requestedId } : {}),
                message: error.message,
              },
            }),
          },
        ],
      };
    }
    throw error;
  }

  const stdoutTrimmed = result.stdout.trim();

  if (result.exitCode === 0) {
    const text = stdoutTrimmed.length > 0 ? stdoutTrimmed : "{}";
    const response = {
      isError: false,
      content: [{ type: "text", text }],
    };
    try {
      const parsed = JSON.parse(text);
      if (isPlainObject(parsed)) {
        response.structuredContent = parsed;
      }
    } catch {
      // Leave structuredContent unset for non-object outputs.
    }
    return response;
  }

  const errorText = formatCliError({
    exitCode: result.exitCode,
    signal: result.signal,
    stdout: result.stdout,
    stderr: result.stderr,
    requestId: requestedId,
  });
  return {
    isError: true,
    content: [{ type: "text", text: errorText }],
    structuredContent: JSON.parse(errorText),
  };
}
