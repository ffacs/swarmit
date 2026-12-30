// Strict JSON Schemas compatible with OpenAI/Codex `--output-schema`.
// Every object sets `additionalProperties: false` and lists all properties
// in `required`. Dynamic JSON values (`outputs`, `payload`) are transported
// as JSON-encoded strings and unwrapped into exact Swarmit JSON by protocol.mjs.

const GRANT_SCHEMA = {
  type: "object",
  additionalProperties: false,
  properties: {
    id: { type: "string" },
    access: { type: "string", enum: ["read", "write"] },
    paths: {
      type: "array",
      items: { type: "string" },
    },
  },
  required: ["id", "access", "paths"],
};

const PROPOSED_TASK_SCHEMA = {
  type: "object",
  additionalProperties: false,
  properties: {
    id: { type: "string" },
    name: { type: ["string", "null"] },
    depends_on: {
      type: "array",
      items: { type: "string" },
    },
    payload_json: { type: "string" },
    scope: {
      type: "array",
      items: GRANT_SCHEMA,
    },
  },
  required: ["id", "name", "depends_on", "payload_json", "scope"],
};

export const WORKER_SCHEMA = {
  type: "object",
  additionalProperties: false,
  properties: {
    outcome: { type: "string", enum: ["SUCCESS", "FAILURE", "SPLIT"] },
    outputs_json: { type: ["string", "null"] },
    files: {
      type: ["array", "null"],
      items: { type: "string" },
    },
    artifacts: {
      type: ["array", "null"],
      items: { type: "string" },
    },
    reason: { type: ["string", "null"] },
    help_request: { type: ["string", "null"] },
    tasks: {
      type: ["array", "null"],
      items: PROPOSED_TASK_SCHEMA,
    },
  },
  required: [
    "outcome",
    "outputs_json",
    "files",
    "artifacts",
    "reason",
    "help_request",
    "tasks",
  ],
};

export const MAINTAINER_SCHEMA = {
  type: "object",
  additionalProperties: false,
  properties: {
    operations: {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        properties: {
          op: {
            type: "string",
            enum: [
              "ADD_NODE",
              "REMOVE_NODE",
              "ADD_EDGE",
              "REMOVE_EDGE",
              "UPDATE_NODE",
              "RETRY_NODE",
            ],
          },
          node: {
            type: ["object", "null"],
            additionalProperties: false,
            properties: PROPOSED_TASK_SCHEMA.properties,
            required: PROPOSED_TASK_SCHEMA.required,
          },
          task_id: { type: ["string", "null"] },
          depends_on: { type: ["string", "null"] },
          name: { type: ["string", "null"] },
          payload_json: { type: ["string", "null"] },
          scope: {
            type: ["array", "null"],
            items: GRANT_SCHEMA,
          },
          timeout_ms: { type: ["integer", "null"] },
          priority: { type: ["integer", "null"] },
          tags: {
            type: ["array", "null"],
            items: { type: "string" },
          },
          extra_attempts: { type: ["integer", "null"] },
          hint: { type: ["string", "null"] },
        },
        required: [
          "op",
          "node",
          "task_id",
          "depends_on",
          "name",
          "payload_json",
          "scope",
          "timeout_ms",
          "priority",
          "tags",
          "extra_attempts",
          "hint",
        ],
      },
    },
    relied_on: {
      type: "array",
      items: { type: "string" },
    },
    artifacts: {
      type: "array",
      items: { type: "string" },
    },
    node_scoped: {
      type: ["boolean", "null"],
    },
  },
  required: ["operations", "relied_on", "artifacts", "node_scoped"],
};

export function schemaForRole(role) {
  if (role === "worker") return WORKER_SCHEMA;
  if (role === "maintainer") return MAINTAINER_SCHEMA;
  throw new Error(`Unsupported agent role: ${String(role)}`);
}
