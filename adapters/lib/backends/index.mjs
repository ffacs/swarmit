// Backend registry for Swarmit agent adapters.
// Each backend implements:
//   {
//     name: string,
//     outputMode: "schema" | "raw",
//     run(request, options): Promise<string | object>
//   }

import { codexBackend } from "./codex.mjs";

const noopBackend = {
  name: "noop",
  outputMode: "raw",

  async run(request) {
    if (request.role !== "maintainer") {
      throw new Error("The noop backend only supports the maintainer role");
    }
    return { operations: [], relied_on: [], artifacts: [] };
  },
};

function reservedCliBackend(name, cliHint) {
  return {
    name,
    outputMode: "raw",
    async run() {
      throw new Error(
        `Backend "${name}" is reserved but not yet implemented. Add adapters/lib/backends/${name}.mjs wrapping ${cliHint} and register it in adapters/lib/backends/index.mjs.`,
      );
    },
  };
}

const BACKENDS = new Map([
  ["codex", codexBackend],
  ["noop", noopBackend],
  ["claude", reservedCliBackend("claude", "`claude -p`")],
  ["gemini", reservedCliBackend("gemini", "`gemini -p`")],
]);

export function getBackend(name) {
  const backend = BACKENDS.get(name);
  if (!backend) {
    throw new Error(
      `Unknown backend ${JSON.stringify(name)}; available backends: ${listBackends().join(", ")}`,
    );
  }
  return backend;
}

export function listBackends() {
  return [...BACKENDS.keys()];
}
