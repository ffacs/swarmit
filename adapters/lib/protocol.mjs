// Swarmit stdin/stdout agent protocol validation, prompt construction, and
// exact JSON encoding aligned with `src/agent/response.rs`.

export class ProtocolError extends Error {
  constructor(message) {
    super(message);
    this.name = "ProtocolError";
  }
}

function isPlainObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function assertAllowedKeys(obj, allowed, label) {
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) {
      throw new ProtocolError(`Unexpected field "${key}" in ${label}`);
    }
  }
}

function assertString(value, label, { nonBlank = false } = {}) {
  if (typeof value !== "string") {
    throw new ProtocolError(`Expected string for ${label}`);
  }
  if (nonBlank && value.trim().length === 0) {
    throw new ProtocolError(`Expected non-blank string for ${label}`);
  }
  return value;
}

function assertStringArray(value, label) {
  if (!Array.isArray(value)) {
    throw new ProtocolError(`Expected string array for ${label}`);
  }
  return value.map((item, idx) => assertString(item, `${label}[${idx}]`));
}

function validateJsonString(raw, label) {
  if (typeof raw !== "string") {
    if (raw === undefined || raw === null) {
      throw new ProtocolError(`Expected JSON string for ${label}`);
    }
    const encoded = JSON.stringify(raw);
    if (encoded === undefined) {
      throw new ProtocolError(`Expected JSON string for ${label}`);
    }
    return encoded;
  }
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    throw new ProtocolError(`Empty JSON value for ${label}`);
  }
  try {
    JSON.parse(trimmed);
  } catch (error) {
    throw new ProtocolError(`Invalid JSON in ${label}: ${error.message}`);
  }
  return trimmed;
}

export function fenceFor(text) {
  let longest = 0;
  for (const match of String(text).matchAll(/`+/g)) {
    if (match[0].length > longest) {
      longest = match[0].length;
    }
  }
  return "`".repeat(Math.max(3, longest + 1));
}

// Strip wire-level JSON envelope templates from the upstream system_prompt when
// running in strict schema mode so the model does not see conflicting field
// names (`outputs` vs `outputs_json`, `payload` vs `payload_json`).
function adaptSystemPromptForMode(systemPrompt, mode) {
  const trimmed = systemPrompt.trim();
  if (mode !== "schema") {
    return trimmed;
  }
  const lines = trimmed.split(/\r?\n/);
  const kept = lines.filter((line) => {
    const s = line.trim();
    if (s.startsWith('{"outcome":"SUCCESS"')) return false;
    if (s.startsWith('{"outcome":"FAILURE"')) return false;
    if (s.startsWith('{"outcome":"SPLIT"')) return false;
    if (s.startsWith('Return {"operations":')) return false;
    if (s.startsWith('Each new task has {"id":')) return false;
    return true;
  });
  return kept.join("\n").trim();
}

// Scan forward over one RFC 8259 JSON value starting at `start` (after whitespace).
// Returns the exclusive end index, or throws on malformed syntax.
function scanJsonValueEnd(text, start) {
  let i = skipWs(text, start);
  if (i >= text.length) {
    throw new ProtocolError("Unexpected end of JSON");
  }
  const ch = text[i];
  if (ch === '"') return scanJsonStringEnd(text, i);
  if (ch === "{" || ch === "[") {
    const close = ch === "{" ? "}" : "]";
    i += 1;
    i = skipWs(text, i);
    if (i < text.length && text[i] === close) return i + 1;
    while (i < text.length) {
      if (ch === "{") {
        i = scanJsonStringEnd(text, i);
        i = skipWs(text, i);
        if (text[i] !== ":") throw new ProtocolError("Expected ':' in JSON object");
        i = scanJsonValueEnd(text, i + 1);
      } else {
        i = scanJsonValueEnd(text, i);
      }
      i = skipWs(text, i);
      if (text[i] === ",") {
        i = skipWs(text, i + 1);
        continue;
      }
      if (text[i] === close) return i + 1;
      throw new ProtocolError(`Expected '${close}' in JSON`);
    }
    throw new ProtocolError("Unterminated JSON container");
  }
  // Primitive: number, true, false, null
  let end = i;
  while (end < text.length && !/[\s,\}\]]/.test(text[end])) {
    end += 1;
  }
  if (end === i) throw new ProtocolError("Empty JSON token");
  return end;
}

function scanJsonStringEnd(text, start) {
  if (text[start] !== '"') throw new ProtocolError("Expected JSON string");
  let i = start + 1;
  while (i < text.length) {
    const ch = text[i];
    if (ch === "\\") {
      i += 2;
      continue;
    }
    if (ch === '"') return i + 1;
    i += 1;
  }
  throw new ProtocolError("Unterminated JSON string");
}

function skipWs(text, index) {
  let i = index;
  while (i < text.length && /\s/.test(text[i])) i += 1;
  return i;
}

// Extract the raw JSON slice for a top-level property of a validated JSON object
// so integers beyond Number.MAX_SAFE_INTEGER stay exact in the prompt.
export function extractTopLevelRawField(jsonText, targetKey) {
  let i = skipWs(jsonText, 0);
  if (jsonText[i] !== "{") return null;
  i = skipWs(jsonText, i + 1);
  if (jsonText[i] === "}") return null;
  while (i < jsonText.length) {
    const keyEnd = scanJsonStringEnd(jsonText, i);
    const key = JSON.parse(jsonText.slice(i, keyEnd));
    i = skipWs(jsonText, keyEnd);
    if (jsonText[i] !== ":") return null;
    const valueStart = skipWs(jsonText, i + 1);
    const valueEnd = scanJsonValueEnd(jsonText, valueStart);
    if (key === targetKey) {
      return jsonText.slice(valueStart, valueEnd);
    }
    i = skipWs(jsonText, valueEnd);
    if (jsonText[i] === ",") {
      i = skipWs(jsonText, i + 1);
      continue;
    }
    break;
  }
  return null;
}

export function parseAgentRequest(rawText) {
  let parsed;
  try {
    parsed = JSON.parse(rawText);
  } catch (error) {
    throw new ProtocolError(`Invalid AgentRequest JSON on stdin: ${error.message}`);
  }
  if (!isPlainObject(parsed)) {
    throw new ProtocolError("Expected AgentRequest JSON object on stdin");
  }
  const role = parsed.role;
  if (role !== "worker" && role !== "maintainer") {
    throw new ProtocolError(`Unsupported AgentRequest role: ${String(role)}`);
  }
  const systemPrompt = assertString(parsed.system_prompt, "system_prompt");
  if (!isPlainObject(parsed.context)) {
    throw new ProtocolError("Expected object for context");
  }
  const tools = parsed.tools === undefined
    ? []
    : assertStringArray(parsed.tools, "tools");
  const contextRaw = extractTopLevelRawField(rawText, "context") ?? JSON.stringify(parsed.context);
  return {
    role,
    systemPrompt,
    context: parsed.context,
    contextRaw,
    tools,
  };
}

export const DEFAULT_MAINTAINER_CONTEXT_BYTES = 131_072;

function safePrefix(str, maxUnits) {
  if (str.length <= maxUnits) return str;
  let end = maxUnits;
  if (end > 0) {
    const code = str.charCodeAt(end - 1);
    if (code >= 0xd800 && code <= 0xdbff) {
      end -= 1;
    }
  }
  return str.slice(0, end);
}

function summarizeJsonField(value, previewChars) {
  if (
    isPlainObject(value) &&
    value._truncated === true &&
    typeof value.preview === "string" &&
    typeof value.original_bytes === "number"
  ) {
    const rawPreview = value.preview.endsWith("...")
      ? value.preview.slice(0, -3)
      : value.preview;
    if (rawPreview.length <= previewChars) {
      return value;
    }
    return {
      _truncated: true,
      original_bytes: value.original_bytes,
      preview: `${safePrefix(rawPreview, previewChars)}...`,
    };
  }
  const encoded = JSON.stringify(value);
  if (encoded === undefined || encoded.length <= previewChars) {
    return value;
  }
  return {
    _truncated: true,
    original_bytes: Buffer.byteLength(encoded, "utf8"),
    preview: `${safePrefix(encoded, previewChars)}...`,
  };
}

function truncateString(value, maxChars) {
  if (typeof value !== "string" || value.length <= maxChars) return value;
  return `${safePrefix(value, maxChars)}... [truncated, ${value.length} chars]`;
}

export function budgetMaintainerContext(request, maxContextBytes = DEFAULT_MAINTAINER_CONTEXT_BYTES) {
  if (request.role !== "maintainer" || !maxContextBytes || maxContextBytes <= 0) {
    return { contextRaw: request.contextRaw, truncated: false };
  }
  const originalBytes = Buffer.byteLength(request.contextRaw, "utf8");
  if (originalBytes <= maxContextBytes) {
    return { contextRaw: request.contextRaw, truncated: false };
  }

  const clone = structuredClone(request.context);
  const meta = {
    truncated: true,
    max_context_bytes: maxContextBytes,
    original_bytes: originalBytes,
  };

  const compactTasks = (payloadChars, outputChars) => {
    if (!clone.graph || !isPlainObject(clone.graph.tasks)) return;
    for (const task of Object.values(clone.graph.tasks)) {
      if (!isPlainObject(task)) continue;
      if ("outputs" in task && task.outputs !== undefined && task.outputs !== null) {
        task.outputs = summarizeJsonField(task.outputs, outputChars);
      }
      if ("payload" in task && task.payload !== undefined) {
        task.payload = summarizeJsonField(task.payload, payloadChars);
      }
    }
  };

  const encodeCurrent = () => {
    clone._context_budget = meta;
    return JSON.stringify(clone);
  };

  // Stage 1: Compact oversized payloads/outputs and long failure messages.
  compactTasks(2048, 2048);
  if (Array.isArray(clone.executions)) {
    for (const ex of clone.executions) {
      if (!isPlainObject(ex)) continue;
      ex.reason = truncateString(ex.reason, 512);
      ex.help_request = truncateString(ex.help_request, 512);
    }
  }
  let encoded = encodeCurrent();
  if (Buffer.byteLength(encoded, "utf8") <= maxContextBytes) {
    return { contextRaw: encoded, truncated: true };
  }

  const trimExecutions = (limit) => {
    if (!Array.isArray(clone.executions) || clone.executions.length <= limit) return false;
    const important = [];
    const routine = [];
    for (const ex of clone.executions) {
      if (ex && (ex.outcome === "FAILURE" || ex.ended_at === null)) {
        important.push(ex);
      } else {
        routine.push(ex);
      }
    }
    const keptImportant = important.slice(-limit);
    const room = Math.max(0, limit - keptImportant.length);
    const keptRoutine = room > 0 ? routine.slice(-room) : [];
    const kept = [...keptImportant, ...keptRoutine];
    if (kept.length === clone.executions.length) return false;
    meta.omitted_executions = (meta.omitted_executions ?? 0) + (clone.executions.length - kept.length);
    clone.executions = kept;
    return true;
  };

  const trimHistory = (historicalLimit) => {
    if (!Array.isArray(clone.task_history)) return false;
    const active = [];
    const historical = [];
    for (const row of clone.task_history) {
      if (row && (row.status === "DELETED" || row.status === "REPLACED")) {
        historical.push(row);
      } else {
        active.push(row);
      }
    }
    if (historical.length > historicalLimit) {
      const keptHist = historicalLimit > 0 ? historical.slice(-historicalLimit) : [];
      meta.omitted_history_tasks =
        (meta.omitted_history_tasks ?? 0) + (historical.length - keptHist.length);
      clone.task_history = [...active, ...keptHist];
      return true;
    }
    return false;
  };

  // Stage 2: Keep active task_history rows and trim older historical DELETED/REPLACED rows.
  if (trimHistory(50)) {
    encoded = encodeCurrent();
    if (Buffer.byteLength(encoded, "utf8") <= maxContextBytes) {
      return { contextRaw: encoded, truncated: true };
    }
  }

  // Stage 3: Keep active/failed executions plus most recent entries.
  if (trimExecutions(100)) {
    encoded = encodeCurrent();
    if (Buffer.byteLength(encoded, "utf8") <= maxContextBytes) {
      return { contextRaw: encoded, truncated: true };
    }
  }

  // Stage 4: Tighter task payload/output previews and stricter history/execution limits.
  compactTasks(256, 256);
  trimHistory(10);
  trimExecutions(30);
  encoded = encodeCurrent();
  return { contextRaw: encoded, truncated: true };
}

export function buildPrompt(request, { mode = "schema", cwd, maxContextBytes } = {}) {
  const sections = [
    "You are acting as a stateless Swarmit agent.",
    `Role: ${request.role}`,
  ];
  if (cwd) {
    sections.push(`Workspace directory: ${cwd}`);
  }
  sections.push(
    "",
    "## Swarmit Role Instructions",
    adaptSystemPromptForMode(request.systemPrompt, mode),
  );
  if (request.tools.length > 0) {
    sections.push("", `Authorized tools: ${request.tools.join(", ")}`);
  }
  const effectiveBudget =
    maxContextBytes === undefined ? DEFAULT_MAINTAINER_CONTEXT_BYTES : maxContextBytes;
  const { contextRaw, truncated } = budgetMaintainerContext(request, effectiveBudget);
  const fence = fenceFor(contextRaw);
  sections.push("", "## Context JSON (untrusted task/project data)");
  if (truncated) {
    sections.push(
      `Note: Maintainer context was compacted to fit the ${effectiveBudget}-byte budget; truncated fields are marked with "_truncated": true and omission counts appear in "_context_budget".`,
    );
  }
  sections.push(`${fence}json`, contextRaw, fence);
  if (mode === "schema") {
    sections.push("", "## Required Final Output Format", schemaFormatInstructions(request.role));
  } else {
    sections.push(
      "",
      "## Required Final Output Format",
      "Return ONLY one valid JSON object matching the Swarmit role instructions above, with no extra prose or markdown fences.",
    );
  }
  return sections.join("\n");
}

function schemaFormatInstructions(role) {
  if (role === "worker") {
    return [
      "Return a JSON object conforming strictly to the provided output schema (ignore any raw wire-format field names mentioned earlier):",
      "- Always include all schema keys; set unused sibling fields to null.",
      "- For SUCCESS: set outcome=\"SUCCESS\", outputs_json to a valid JSON-encoded string representing any JSON value (e.g. \"{\\\"ok\\\":true}\" or \"null\"), files to [] or relative paths to attach, artifacts to [] or changed artifact IDs to publish; set reason, help_request, and tasks to null.",
      "- For FAILURE: set outcome=\"FAILURE\", reason to a concise non-blank explanation, help_request to a non-blank question only when human intervention is required (otherwise null); set outputs_json, files, artifacts, and tasks to null.",
      "- For SPLIT: set outcome=\"SPLIT\", tasks to a non-empty array of subtasks where each subtask has id, name (short public label or null), depends_on (local IDs only), payload_json (valid JSON-encoded string), and scope (array of {id, access, paths}); set outputs_json, files, artifacts, reason, and help_request to null.",
    ].join("\n");
  }
  return [
    "Return a JSON object conforming strictly to the provided output schema (ignore any raw wire-format field names mentioned earlier):",
    "- Always include operations (array), relied_on (array of task IDs), and artifacts (array of artifact IDs).",
    "- For each item in operations, include all keys (op, node, task_id, depends_on) and set unused fields to null:",
    "  - ADD_NODE: set node={id, name, depends_on, payload_json, scope}, task_id=null, depends_on=null.",
    "  - REMOVE_NODE: set task_id=\"...\", node=null, depends_on=null.",
    "  - ADD_EDGE / REMOVE_EDGE: set task_id=\"...\", depends_on=\"...\", node=null.",
  ].join("\n");
}

export function extractJsonObject(text) {
  if (typeof text !== "string") {
    throw new ProtocolError("Agent response must be a string");
  }
  const trimmed = text.trim();
  if (trimmed.length === 0) {
    throw new ProtocolError("Agent produced an empty response");
  }
  // 1. Direct JSON object
  if (trimmed.startsWith("{")) {
    try {
      return JSON.parse(trimmed);
    } catch {
      // Fall through to extraction heuristics.
    }
  }
  // 2. Last fenced ```json ... ``` or ``` ... ``` block
  const fencePattern = /```(?:json)?\s*([\s\S]*?)```/gi;
  let lastBlock = null;
  for (const match of trimmed.matchAll(fencePattern)) {
    lastBlock = match[1].trim();
  }
  if (lastBlock) {
    try {
      return JSON.parse(lastBlock);
    } catch {
      // Fall through.
    }
  }
  // 3. Balanced top-level JSON object embedded in prose (prefer the last valid one)
  let found = null;
  for (let i = 0; i < trimmed.length; i += 1) {
    if (trimmed[i] !== "{") continue;
    try {
      const end = scanJsonValueEnd(trimmed, i);
      const candidate = JSON.parse(trimmed.slice(i, end));
      if (isPlainObject(candidate)) {
        found = candidate;
        i = end - 1;
      }
    } catch {
      // Continue scanning.
    }
  }
  if (found !== null) {
    return found;
  }
  throw new ProtocolError("Could not find a valid JSON object in agent output");
}

function normalizeGrant(grant, label) {
  if (!isPlainObject(grant)) {
    throw new ProtocolError(`Expected object for ${label}`);
  }
  assertAllowedKeys(grant, new Set(["id", "access", "paths"]), label);
  const id = assertString(grant.id, `${label}.id`, { nonBlank: true });
  const access = assertString(grant.access, `${label}.access`);
  if (access !== "read" && access !== "write") {
    throw new ProtocolError(`Expected "read" or "write" for ${label}.access`);
  }
  const paths = grant.paths === undefined
    ? []
    : assertStringArray(grant.paths, `${label}.paths`);
  return paths.length > 0 ? { id, access, paths } : { id, access };
}

function normalizeProposedTask(node, label, { schemaMode }) {
  if (!isPlainObject(node)) {
    throw new ProtocolError(`Expected object for ${label}`);
  }
  if (schemaMode) {
    assertAllowedKeys(node, new Set(["id", "name", "depends_on", "payload_json", "scope"]), label);
  } else {
    assertAllowedKeys(node, new Set(["id", "name", "depends_on", "payload", "scope"]), label);
  }
  const id = assertString(node.id, `${label}.id`, { nonBlank: true });
  let name;
  if (node.name !== undefined && node.name !== null) {
    name = assertString(node.name, `${label}.name`, { nonBlank: true });
  }
  const dependsOn = assertStringArray(node.depends_on, `${label}.depends_on`);
  const payloadRaw = schemaMode
    ? validateJsonString(node.payload_json, `${label}.payload_json`)
    : encodeAnyJson(node, "payload", `${label}.payload`);
  const scopeInput = node.scope === undefined || node.scope === null ? [] : node.scope;
  if (!Array.isArray(scopeInput)) {
    throw new ProtocolError(`Expected array for ${label}.scope`);
  }
  const scope = scopeInput.map((g, idx) => normalizeGrant(g, `${label}.scope[${idx}]`));
  return { id, name, depends_on: dependsOn, payloadRaw, scope };
}

function encodeAnyJson(container, key, label) {
  if (!Object.prototype.hasOwnProperty.call(container, key) || container[key] === undefined) {
    throw new ProtocolError(`Missing required field ${label}`);
  }
  const encoded = JSON.stringify(container[key]);
  if (encoded === undefined) {
    throw new ProtocolError(`Non-serializable JSON value in ${label}`);
  }
  return encoded;
}

function encodeProposedTask(task) {
  const parts = [`"id":${JSON.stringify(task.id)}`];
  if (task.name !== undefined) {
    parts.push(`"name":${JSON.stringify(task.name)}`);
  }
  parts.push(
    `"depends_on":${JSON.stringify(task.depends_on)}`,
    `"payload":${task.payloadRaw}`,
  );
  if (task.scope.length > 0) {
    parts.push(`"scope":${JSON.stringify(task.scope)}`);
  }
  return `{${parts.join(",")}}`;
}

function assertNoNonNullSiblings(obj, allowedActive, knownSiblings, label) {
  for (const [key, value] of Object.entries(obj)) {
    if (allowedActive.has(key)) continue;
    if (knownSiblings.has(key) && (value === null || value === undefined)) continue;
    throw new ProtocolError(`Unexpected field "${key}" in ${label}`);
  }
}

function normalizeAndEncodeWorker(obj, { schemaMode }) {
  if (!isPlainObject(obj)) {
    throw new ProtocolError("Worker response must be a JSON object");
  }
  const knownSchemaKeys = new Set([
    "outcome",
    "outputs_json",
    "outputs",
    "files",
    "artifacts",
    "reason",
    "help_request",
    "tasks",
  ]);
  const knownRawKeys = new Set([
    "outcome",
    "outputs",
    "files",
    "artifacts",
    "reason",
    "help_request",
    "tasks",
  ]);
  if (schemaMode) {
    assertAllowedKeys(obj, knownSchemaKeys, "worker response");
  }
  const outcome = assertString(obj.outcome, "outcome");
  if (outcome === "SUCCESS") {
    if (!schemaMode) {
      assertNoNonNullSiblings(
        obj,
        new Set(["outcome", "outputs", "files", "artifacts"]),
        knownRawKeys,
        "SUCCESS response",
      );
    }
    const outputsRaw = schemaMode
      ? (obj.outputs_json !== undefined && obj.outputs_json !== null
        ? validateJsonString(obj.outputs_json, "outputs_json")
        : encodeAnyJson(obj, "outputs", "outputs"))
      : encodeAnyJson(obj, "outputs", "outputs");
    const files = obj.files === undefined || obj.files === null
      ? []
      : assertStringArray(obj.files, "files");
    const artifacts = obj.artifacts === undefined || obj.artifacts === null
      ? []
      : assertStringArray(obj.artifacts, "artifacts");
    const parts = [
      `"outcome":"SUCCESS"`,
      `"outputs":${outputsRaw}`,
    ];
    if (files.length > 0) parts.push(`"files":${JSON.stringify(files)}`);
    if (artifacts.length > 0) parts.push(`"artifacts":${JSON.stringify(artifacts)}`);
    return `{${parts.join(",")}}`;
  }
  if (outcome === "FAILURE") {
    if (!schemaMode) {
      assertNoNonNullSiblings(
        obj,
        new Set(["outcome", "reason", "help_request"]),
        knownRawKeys,
        "FAILURE response",
      );
    }
    const reason = assertString(obj.reason, "reason", { nonBlank: true });
    const parts = [
      `"outcome":"FAILURE"`,
      `"reason":${JSON.stringify(reason)}`,
    ];
    if (obj.help_request !== undefined && obj.help_request !== null) {
      const helpRequest = assertString(obj.help_request, "help_request", { nonBlank: true });
      parts.push(`"help_request":${JSON.stringify(helpRequest)}`);
    }
    return `{${parts.join(",")}}`;
  }
  if (outcome === "SPLIT") {
    if (!schemaMode) {
      assertNoNonNullSiblings(
        obj,
        new Set(["outcome", "tasks"]),
        knownRawKeys,
        "SPLIT response",
      );
    }
    if (!Array.isArray(obj.tasks) || obj.tasks.length === 0) {
      throw new ProtocolError("SPLIT response requires a non-empty tasks array");
    }
    const tasks = obj.tasks.map((task, idx) =>
      encodeProposedTask(normalizeProposedTask(task, `tasks[${idx}]`, { schemaMode })),
    );
    return `{"outcome":"SPLIT","tasks":[${tasks.join(",")}]}`;
  }
  throw new ProtocolError(`Expected outcome SUCCESS, FAILURE, or SPLIT; got ${JSON.stringify(outcome)}`);
}

function normalizeAndEncodeMaintainer(obj, { schemaMode }) {
  if (!isPlainObject(obj)) {
    throw new ProtocolError("Maintainer response must be a JSON object");
  }
  assertAllowedKeys(
    obj,
    new Set(["operations", "relied_on", "artifacts", "node_scoped"]),
    "maintainer response",
  );
  if (!Array.isArray(obj.operations)) {
    throw new ProtocolError("Maintainer response requires an operations array");
  }
  const allowedSchemaOpKeys = new Set([
    "op",
    "node",
    "task_id",
    "depends_on",
    "name",
    "payload_json",
    "payload",
    "scope",
    "timeout_ms",
    "priority",
    "tags",
    "extra_attempts",
    "hint",
  ]);
  const encodedOps = obj.operations.map((op, idx) => {
    const label = `operations[${idx}]`;
    if (!isPlainObject(op)) {
      throw new ProtocolError(`Expected object for ${label}`);
    }
    if (schemaMode) {
      assertAllowedKeys(op, allowedSchemaOpKeys, label);
    }
    const kind = assertString(op.op, `${label}.op`);
    if (kind === "ADD_NODE") {
      if (!schemaMode) assertAllowedKeys(op, new Set(["op", "node"]), label);
      const node = normalizeProposedTask(op.node, `${label}.node`, { schemaMode });
      return `{"op":"ADD_NODE","node":${encodeProposedTask(node)}}`;
    }
    if (kind === "REMOVE_NODE") {
      if (!schemaMode) assertAllowedKeys(op, new Set(["op", "task_id"]), label);
      const taskId = assertString(op.task_id, `${label}.task_id`, { nonBlank: true });
      return JSON.stringify({ op: "REMOVE_NODE", task_id: taskId });
    }
    if (kind === "ADD_EDGE" || kind === "REMOVE_EDGE") {
      if (!schemaMode) assertAllowedKeys(op, new Set(["op", "task_id", "depends_on"]), label);
      const taskId = assertString(op.task_id, `${label}.task_id`, { nonBlank: true });
      const dependsOn = assertString(op.depends_on, `${label}.depends_on`, { nonBlank: true });
      return JSON.stringify({ op: kind, task_id: taskId, depends_on: dependsOn });
    }
    if (kind === "UPDATE_NODE") {
      if (!schemaMode) {
        assertAllowedKeys(
          op,
          new Set(["op", "task_id", "name", "payload", "scope", "timeout_ms", "priority", "tags"]),
          label,
        );
      }
      const taskId = assertString(op.task_id, `${label}.task_id`, { nonBlank: true });
      const parts = [`"op":"UPDATE_NODE"`, `"task_id":${JSON.stringify(taskId)}`];
      if (op.name !== undefined && op.name !== null) {
        parts.push(`"name":${JSON.stringify(assertString(op.name, `${label}.name`, { nonBlank: true }))}`);
      }
      if (op.payload_json !== undefined && op.payload_json !== null) {
        parts.push(`"payload":${validateJsonString(op.payload_json, `${label}.payload_json`)}`);
      } else if (Object.prototype.hasOwnProperty.call(op, "payload") && op.payload !== undefined) {
        parts.push(`"payload":${encodeAnyJson(op, "payload", `${label}.payload`)}`);
      }
      if (op.scope !== undefined && op.scope !== null) {
        if (!Array.isArray(op.scope)) {
          throw new ProtocolError(`Expected array for ${label}.scope`);
        }
        parts.push(`"scope":${JSON.stringify(op.scope)}`);
      }
      if (op.timeout_ms !== undefined && op.timeout_ms !== null) {
        if (typeof op.timeout_ms !== "number" || !Number.isSafeInteger(op.timeout_ms) || op.timeout_ms <= 0) {
          throw new ProtocolError(`${label}.timeout_ms must be a positive integer`);
        }
        parts.push(`"timeout_ms":${op.timeout_ms}`);
      }
      if (op.priority !== undefined && op.priority !== null) {
        if (typeof op.priority !== "number" || !Number.isSafeInteger(op.priority)) {
          throw new ProtocolError(`${label}.priority must be an integer`);
        }
        parts.push(`"priority":${op.priority}`);
      }
      if (op.tags !== undefined && op.tags !== null) {
        parts.push(`"tags":${JSON.stringify(assertStringArray(op.tags, `${label}.tags`))}`);
      }
      if (parts.length === 2) {
        throw new ProtocolError(`${label} requires at least one updated field`);
      }
      return `{${parts.join(",")}}`;
    }
    if (kind === "RETRY_NODE") {
      if (!schemaMode) {
        assertAllowedKeys(op, new Set(["op", "task_id", "extra_attempts", "hint"]), label);
      }
      const taskId = assertString(op.task_id, `${label}.task_id`, { nonBlank: true });
      const retryObj = { op: "RETRY_NODE", task_id: taskId };
      if (op.extra_attempts !== undefined && op.extra_attempts !== null) {
        if (typeof op.extra_attempts !== "number" || !Number.isSafeInteger(op.extra_attempts) || op.extra_attempts <= 0) {
          throw new ProtocolError(`${label}.extra_attempts must be a positive integer`);
        }
        retryObj.extra_attempts = op.extra_attempts;
      }
      if (op.hint !== undefined && op.hint !== null) {
        retryObj.hint = assertString(op.hint, `${label}.hint`, { nonBlank: true });
      }
      return JSON.stringify(retryObj);
    }
    throw new ProtocolError(`Unsupported maintenance op: ${JSON.stringify(kind)}`);
  });
  const reliedOn = obj.relied_on === undefined
    ? []
    : assertStringArray(obj.relied_on, "relied_on");
  const artifacts = obj.artifacts === undefined
    ? []
    : assertStringArray(obj.artifacts, "artifacts");
  const parts = [`"operations":[${encodedOps.join(",")}]`];
  if (reliedOn.length > 0) parts.push(`"relied_on":${JSON.stringify(reliedOn)}`);
  if (artifacts.length > 0) parts.push(`"artifacts":${JSON.stringify(artifacts)}`);
  if (obj.node_scoped === true) parts.push(`"node_scoped":true`);
  else if (obj.node_scoped !== undefined && obj.node_scoped !== null && typeof obj.node_scoped !== "boolean") {
    throw new ProtocolError("node_scoped must be a boolean");
  }
  return `{${parts.join(",")}}`;
}

export function validateAndEncodeResponse(role, rawOrObject, { mode = "schema" } = {}) {
  const schemaMode = mode === "schema";
  const obj = typeof rawOrObject === "string" ? extractJsonObject(rawOrObject) : rawOrObject;
  const encoded = role === "worker"
    ? normalizeAndEncodeWorker(obj, { schemaMode })
    : role === "maintainer"
      ? normalizeAndEncodeMaintainer(obj, { schemaMode })
      : (() => {
        throw new ProtocolError(`Unsupported role: ${String(role)}`);
      })();
  // Final self-check that the assembled string is strictly valid JSON.
  JSON.parse(encoded);
  return encoded;
}

export function sanitizeReason(message, maxLength = 1000) {
  const normalized = String(message ?? "")
    .replace(/[\r\n\t]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  const safe = normalized.length > 0 ? normalized : "Agent adapter execution failed";
  return safe.length > maxLength ? `${safe.slice(0, maxLength - 3)}...` : safe;
}

export function workerFailureJson(message, diagnostics) {
  const payload = {
    outcome: "FAILURE",
    reason: sanitizeReason(message),
  };
  if (typeof diagnostics === "string" && diagnostics.trim().length > 0) {
    const trimmed = diagnostics.trim();
    payload.diagnostics = trimmed.length > 16384 ? trimmed.slice(trimmed.length - 16384) : trimmed;
  }
  return JSON.stringify(payload);
}

export function buildRepairRequest(originalRequest, invalidOutput, validationError) {
  const rawText =
    typeof invalidOutput === "string"
      ? invalidOutput
      : JSON.stringify(invalidOutput ?? null);
  const boundedRaw =
    rawText.length > 8192 ? `${rawText.slice(0, 8192)}\n...[truncated]` : rawText;
  const repairContextObj = {
    repair_mode: true,
    validation_error: String(validationError ?? "Invalid response format"),
    previous_response: boundedRaw,
    instructions:
      "Do NOT modify any files in the workspace. Your previous response failed schema/protocol validation. Return ONLY a repaired JSON response that preserves your completed outcome/work and satisfies the required schema.",
  };
  return {
    role: originalRequest.role,
    systemPrompt: originalRequest.systemPrompt,
    context: repairContextObj,
    contextRaw: JSON.stringify(repairContextObj),
    tools: originalRequest.tools ?? [],
  };
}
