// Backend registry for Swarmit agent adapters.
// Each backend implements:
//   {
//     name: string,
//     outputMode: "schema" | "raw",
//     run(request, options): Promise<string | object>
//   }

import { claudeBackend } from "./claude.mjs";
import { codexBackend } from "./codex.mjs";
import { geminiBackend } from "./gemini.mjs";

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

const BACKENDS = new Map([
  ["codex", codexBackend],
  ["noop", noopBackend],
  ["claude", claudeBackend],
  ["gemini", geminiBackend],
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
