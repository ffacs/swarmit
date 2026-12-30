# Swarmit AI Agent Adapters

Zero-dependency Node.js (22+) protocol adapters that connect Swarmit's stateless
Worker and Maintainer stdin/stdout JSON contract to local AI coding CLIs.

## How it works

Swarmit launches the configured agent executable once per invocation with:

- `cwd` set to an isolated temporary workspace directory (containing local copies
  of input attachments and permitted artifacts for Workers, or an empty directory
  for Maintainers);
- environment cleared except `PATH` and variables explicitly listed in `env`;
- one `AgentRequest` JSON object on `stdin` (`role`, `system_prompt`, `context`);
- one validated Swarmit response JSON object expected on `stdout`.

`adapters/swarmit-agent.mjs` handles prompt assembly, strict JSON schema
enforcement, response validation (aligned with `src/agent/response.rs`), and
temporary file cleanup outside the attempt workspace.

## Supported backends

| Backend | Roles | Status |
| --- | --- | --- |
| `codex` | `worker`, `maintainer` | Implemented (`codex exec` with `--skip-git-repo-check`, `--ephemeral`, `--output-schema`, `-o`) |
| `claude` | `worker`, `maintainer` | Implemented (`claude -p` with `--output-format json`, `--json-schema`, `--permission-mode`) |
| `gemini` | `worker`, `maintainer` | Implemented (`gemini -p` with `--output-format json`, `--approval-mode`) |
| `noop` | `maintainer` | Implemented (returns `{"operations":[]}` without invoking an AI model) |

## Quick start with Codex

Prerequisites: Node.js 22+, `codex` CLI authenticated in your environment, and
a built `swarmit` binary (`cargo build --locked --bin swarmit`).

### 1. Prepare tokens and access list

Run from the repository root:

```sh
mkdir -p .swarmit/codex
admin=$(./target/debug/swarmit token create --out .swarmit/codex/admin.swarmit-token)
member=$(./target/debug/swarmit token create --out .swarmit/codex/member.swarmit-token)
slave=$(./target/debug/swarmit token create --out .swarmit/codex/slave.swarmit-token)
cat > .swarmit/codex/access.json <<EOF
{
  "principals": [
    {"id":"owner","token_sha256":"$admin","grants":[{"project_id":"demo","role":"admin"}]},
    {"id":"viewer","token_sha256":"$member","grants":[{"project_id":"demo","role":"member"}]},
    {"id":"codex-slave","token_sha256":"$slave","grants":[{"project_id":"demo","role":"slave"}]}
  ]
}
EOF
./target/debug/swarmit check --config adapters/examples/master.json
```

### 2. Start Master and Slave

Terminal 1 (Master with `noop` Maintainer by default):

```sh
./target/debug/swarmit master --config adapters/examples/master.json
```

Terminal 2 (Codex Worker Slave):

```sh
./target/debug/swarmit slave --config adapters/examples/slave.json
```

The [Slave configuration](examples/slave.json) points to the local Master and the
`demo` project's Slave token created in step 1. Token and CA certificate paths
resolve relative to this JSON file.

To enable an AI-driven Maintainer as well, change `maintainer` in
`adapters/examples/master.json` to `"args": ["--backend", "codex"]` and pass the
same `env` allowlist (`HOME`, `CODEX_HOME`, `OPENAI_API_KEY`, proxy variables).
The Maintainer defaults to `--sandbox read-only`.

### 3. Submit a task

```sh
./target/debug/swarmit login --project demo --token-file .swarmit/codex/admin.swarmit-token
./target/debug/swarmit task add --name "Analyze data" \
  --payload '"Summarize the numbers [12, 18, 30] and return mean and total in outputs."'
./target/debug/swarmit status
```

## CLI options

Pass options via `args` in `slave.json` or `master.json`:

- `--backend <codex|claude|gemini|noop>` (default: `codex`)
- `--bin <path>` / `--codex-bin <path>` / `--claude-bin <path>` / `--gemini-bin <path>`: custom executable path
- `--model <model>`: model override (e.g. `gpt-5.4`)
- `--effort <level>`: reasoning effort override (e.g. `medium`, `high`)
- `--sandbox <read-only|workspace-write|danger-full-access>`: defaults to
  `workspace-write` for Workers and `read-only` for Maintainers
- `--profile <name>`: pass a Codex profile (`-p`)
- `--max-context-bytes <n>`: Maintainer context JSON byte budget before progressive compaction (default `131072`; pass `0` to disable)
- `--extra-arg <arg>`: repeatable extra argument forwarded to the backend

### Platform note

On Unix, `adapters/swarmit-agent.mjs` is executable (`chmod +x`), so Swarmit
resolves `"program": "../swarmit-agent.mjs"` to an absolute path at startup.
On Windows (or if invoking via `node` directly), set `"program": "node"` and
pass the absolute path to `adapters/swarmit-agent.mjs` as the first entry in
`"args"`, because Swarmit changes `cwd` to each attempt's scratch directory.

## Adding a new CLI backend (`claude`, `gemini`, etc.)

1. Create `adapters/lib/backends/<name>.mjs` exporting an object:
   ```js
   export const myBackend = {
     name: "claude",
     outputMode: "raw", // or "schema" if enforcing schemas.mjs
     async run(request, options) {
       // Build prompt with buildPrompt(request, { mode: this.outputMode, cwd: options.cwd })
       // Spawn CLI in options.cwd and return the final message string or JSON object.
     },
   };
   ```
2. Register it in `adapters/lib/backends/index.mjs`.
3. Add unit tests in `tests/adapters/`.
