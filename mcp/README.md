# Swarmit MCP Server

Zero-dependency Node.js (22+) stdio [Model Context Protocol (MCP)](https://modelcontextprotocol.io/)
server that lets an upstream AI agent plan task graphs, monitor progress,
inspect failures, atomically rebuild failed subgraphs, and retrieve completed
outputs and attachments from a Swarmit Master.

## Security model

- **SSH identity.** Run `swarmit login` under the operating system account that
  launches MCP. Each tool uses the CLI's saved SSH identity and pinned host.
  Tool arguments cannot select a private key or a different Master. Set
  `--master` to require a specific saved address and `--project` to pin the
  project. Otherwise a later CLI login also changes the next tool call.
- **No shell execution.** Every tool invokes the `swarmit` binary directly via
  `spawn(..., { shell: false })` with explicit `--` argument separation and
  stdin piping for JSON payloads, batch graphs, and rebuild snapshots.
- **Optional read-only mode (`--read-only`).** Hides and rejects all graph
  mutation and disk-writing tools, leaving only inspection tools.
- **Optional download jail (`--download-root <dir>`).** Confines
  `swarmit_task_download` output directories inside one directory (resolving
  symlinks before handing the path to `swarmit`).

## Exposed tools

### Read-only tools (always available)

| Tool | Swarmit CLI equivalent |
| --- | --- |
| `swarmit_projects` | `swarmit project list --json` |
| `swarmit_status` | `swarmit status [--current-only] [--since <cursor>] --json` |
| `swarmit_wait` | `swarmit status --wait ... --json` |
| `swarmit_metrics` | `swarmit status --metrics --json` |
| `swarmit_activity` | `swarmit status --activity [--details] --json` |
| `swarmit_artifacts` | `swarmit artifact list --json` |
| `swarmit_artifact_read` | `swarmit artifact read <id> [--revision <rev>] [--path <rel>] [--max-bytes <n>] --json` |
| `swarmit_artifact_diff` | `swarmit artifact diff <id> [--base <rev>] [--target <rev>] [--path <prefix>...] --json` |
| `swarmit_task_show` | `swarmit task show <id> --json` |
| `swarmit_task_history` | `swarmit task history <id> --json` |
| `swarmit_task_failures` | `swarmit task failures --json` |
| `swarmit_task_export` | `swarmit task export <id> --json` |
| `swarmit_task_result` | `swarmit task result <id> [--max-output-bytes <n>] --json` |
| `swarmit_task_results` | `swarmit task results <id>... [--max-output-bytes <n>] --json` |
| `swarmit_task_read_attachment` | `swarmit task read-attachment <id> <name-or-id> [--max-bytes <n>] --json` |

### Mutation and download tools (disabled with `--read-only`)

| Tool | Swarmit CLI equivalent |
| --- | --- |
| `swarmit_task_add` | `swarmit task add --payload-file - --json` |
| `swarmit_task_add_batch` | `swarmit task add-batch --file - --json` |
| `swarmit_task_patch_rebuild` | `swarmit task patch-rebuild <id> --file - --json` |
| `swarmit_task_rebuild` | `swarmit task rebuild --file - --json` |
| `swarmit_task_cancel` | `swarmit task cancel <id> [--reason <text>] --json` |
| `swarmit_task_retry` | `swarmit task retry <id> --expected-node-version <n> [--extra-attempts <n>] [--hint <text>] --json` |
| `swarmit_task_update` | `swarmit task update <id> --expected-node-version <n> [...] --json` |
| `swarmit_task_delete` | `swarmit task delete <id> --json` |
| `swarmit_artifact_register` | `swarmit artifact register <id> --kind <file\|git> [--file -] --json` |
| `swarmit_maintenance_trigger` | `swarmit project trigger-maintenance --json` |
| `swarmit_task_download` | `swarmit task download <id> --output <dir> --json` |

For `swarmit_task_add`, `swarmit_task_add_batch`, `swarmit_task_patch_rebuild`,
and `swarmit_task_rebuild`, exact JSON strings (`payload_json` / `export_json`)
are supported alongside parsed JSON objects so integers above `2^53` and exact
JSON formatting are preserved byte-for-byte. Errors are returned as structured
JSON (`error.code`, `error.retryable`, `error.replay_same_request_id`,
`error.request_id`, `error.message`, and optional `error.refusal`).

## Configuration examples

Prerequisites: Node.js 22+ and a built `swarmit` binary
(`cargo build --locked --bin swarmit`).

### Generic JSON MCP client config (Claude Desktop / Claude Code / IDE)

```json
{
  "mcpServers": {
    "swarmit": {
      "command": "node",
      "args": [
        "/ABSOLUTE/PATH/TO/swarmit/mcp/swarmit-mcp.mjs",
        "--download-root",
        "/ABSOLUTE/PATH/TO/downloads"
      ],
      "env": {
        "SWARMIT_BIN": "/ABSOLUTE/PATH/TO/swarmit/target/debug/swarmit",
        "SWARMIT_MASTER": "ssh://127.0.0.1:7331",
        "SWARMIT_PROJECT": "demo"
      }
    }
  }
}
```

### Codex (`~/.codex/config.toml`)

```toml
[mcp_servers.swarmit]
command = "node"
args = [
  "/ABSOLUTE/PATH/TO/swarmit/mcp/swarmit-mcp.mjs",
  "--download-root",
  "/ABSOLUTE/PATH/TO/downloads",
]

[mcp_servers.swarmit.env]
SWARMIT_BIN = "/ABSOLUTE/PATH/TO/swarmit/target/debug/swarmit"
SWARMIT_MASTER = "ssh://127.0.0.1:7331"
SWARMIT_PROJECT = "demo"
```

### Read-only observer mode

Use `--read-only` to limit the tools this MCP server exposes. The underlying
SSH key still has administrative access through the CLI.

```json
{
  "command": "node",
  "args": [
    "/ABSOLUTE/PATH/TO/swarmit/mcp/swarmit-mcp.mjs",
    "--read-only"
  ],
  "env": {
    "SWARMIT_BIN": "/ABSOLUTE/PATH/TO/swarmit/target/debug/swarmit",
    "SWARMIT_PROJECT": "demo"
  }
}
```

## CLI options

Run `node mcp/swarmit-mcp.mjs --help` to see all supported flags and environment
variables:

- `--swarmit-bin <path>` (`SWARMIT_BIN`, default `swarmit`)
- `--master <url>` (`SWARMIT_MASTER`, defaults to the saved CLI Master)
- `--project <id>` (`SWARMIT_PROJECT`)
- `--projects <id1,id2,...>` (`SWARMIT_PROJECTS`, allowlist enabling per-call `project` selection)
- `--response-bytes <n>` (`SWARMIT_RESPONSE_BYTES`)
- `--download-root <dir>` (`SWARMIT_DOWNLOAD_ROOT`)
- `--timeout-ms <ms>` (`SWARMIT_MCP_TIMEOUT_MS`, default `60000`)
- `--no-persistent` (`SWARMIT_MCP_PERSISTENT=0`, disables persistent `swarmit session` SSH+gRPC reuse)
- `--read-only`

## Companion Skill

Pair this MCP server with [skills/swarmit/SKILL.md](../skills/swarmit/SKILL.md)
so your upstream agent follows Swarmit's DAG design, least-privilege artifact
grant, and export-before-rebuild workflow.
