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

### 1. Prepare SSH keys

Run once from the repository root. The local example uses `ssh-keygen` to put
the two public keys in the Master's `authorized_keys` and pin the host fingerprint
in the Slave configuration. Keep each private key on its own machine when
deploying remotely.

```sh
set -eu
umask 077
mkdir -p .swarmit
mkdir .swarmit/codex
cd .swarmit/codex
mkdir state
for key in state/host_ed25519 cli_ed25519 slave_ed25519; do
  ssh-keygen -q -t ed25519 -N '' -f "$key"
done
cat cli_ed25519.pub slave_ed25519.pub > authorized_keys
pin=$(ssh-keygen -lf state/host_ed25519.pub -E sha256 | awk '{print $2}')
sed -e "s|MASTER_FINGERPRINT|$pin|" \
    -e 's|../swarmit-agent.mjs|../../adapters/swarmit-agent.mjs|' \
    ../../adapters/examples/slave.json > slave.json
cd ../..
./target/debug/swarmit check --config adapters/examples/master.json
```

### 2. Start Master and Slave

Terminal 1 (Master with `noop` Maintainer by default):

```sh
./target/debug/swarmit master --config adapters/examples/master.json
```

Terminal 2 (Codex Worker Slave):

```sh
./target/debug/swarmit slave --config .swarmit/codex/slave.json
```

The generated [Slave configuration](examples/slave.json) connects to the local
Master with the separate `slave_ed25519` identity next to the JSON file.

To enable an AI-driven Maintainer as well, change `maintainer` in
`adapters/examples/master.json` to `"args": ["--backend", "codex"]` and pass the
same `env` allowlist (`HOME`, `CODEX_HOME`, `OPENAI_API_KEY`, proxy variables).
The Maintainer defaults to `--sandbox read-only`.

### 3. Submit a task

```sh
./target/debug/swarmit login --master ssh://127.0.0.1:7331 --project demo \
  --identity .swarmit/codex/cli_ed25519 \
  --host-key "$(ssh-keygen -lf .swarmit/codex/state/host_ed25519.pub -E sha256 | awk '{print $2}')"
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
