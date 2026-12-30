# Swarmit MCP Server

Zero-dependency Node.js (22+) stdio [Model Context Protocol (MCP)](https://modelcontextprotocol.io/)
server that lets an upstream AI agent plan task graphs, monitor progress,
inspect failures, atomically rebuild failed subgraphs, and retrieve completed
outputs and attachments from a Swarmit Master.

## Security model

- **Credentials stay out of tool arguments.** Master URL, project ID, CA
  certificate, and bearer token file path are bound once at server startup via
  CLI flags or environment variables (`SWARMIT_MASTER`, `SWARMIT_PROJECT`,
  `SWARMIT_TOKEN_FILE`, `SWARMIT_CA_CERT`). The model never sees token contents
  and cannot redirect requests to arbitrary hosts or token files.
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

| Tool | Swarmit CLI equivalent | Role needed |
| --- | --- | --- |
| `swarmit_status` | `swarmit status --json` | member or admin |
| `swarmit_metrics` | `swarmit status --metrics --json` | member or admin |
| `swarmit_task_show` | `swarmit task show <id> --json` | admin |
| `swarmit_task_failures` | `swarmit task failures --json` | admin |
| `swarmit_task_export` | `swarmit task export <id> --json` | admin |
| `swarmit_task_result` | `swarmit task result <id> --json` | admin |

### Mutation and download tools (disabled with `--read-only`)

| Tool | Swarmit CLI equivalent | Role needed |
| --- | --- | --- |
| `swarmit_task_add` | `swarmit task add --payload-file - --json` | admin |
| `swarmit_task_add_batch` | `swarmit task add-batch --file - --json` | admin |
| `swarmit_task_rebuild` | `swarmit task rebuild --file - --json` | admin |
| `swarmit_task_delete` | `swarmit task delete <id> --json` | admin |
| `swarmit_task_download` | `swarmit task download <id> --output <dir> --json` | admin |

For `swarmit_task_add`, `swarmit_task_add_batch`, and `swarmit_task_rebuild`,
exact JSON strings (`payload_json` / `export_json`) are supported alongside
parsed JSON objects so integers above `2^53` and exact JSON formatting are
preserved byte-for-byte.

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
        "SWARMIT_MASTER": "http://127.0.0.1:7331",
        "SWARMIT_PROJECT": "demo",
        "SWARMIT_TOKEN_FILE": "/ABSOLUTE/PATH/TO/admin.swarmit-token"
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
SWARMIT_MASTER = "http://127.0.0.1:7331"
SWARMIT_PROJECT = "demo"
SWARMIT_TOKEN_FILE = "/ABSOLUTE/PATH/TO/admin.swarmit-token"
```

### Read-only observer mode

Pair a member token with `--read-only` to give an agent safe progress visibility
without write access:

```json
{
  "command": "node",
  "args": [
    "/ABSOLUTE/PATH/TO/swarmit/mcp/swarmit-mcp.mjs",
    "--read-only"
  ],
  "env": {
    "SWARMIT_BIN": "/ABSOLUTE/PATH/TO/swarmit/target/debug/swarmit",
    "SWARMIT_PROJECT": "demo",
    "SWARMIT_TOKEN_FILE": "/ABSOLUTE/PATH/TO/member.swarmit-token"
  }
}
```

## CLI options

Run `node mcp/swarmit-mcp.mjs --help` to see all supported flags and environment
variables:

- `--swarmit-bin <path>` (`SWARMIT_BIN`, default `swarmit`)
- `--master <url>` (`SWARMIT_MASTER`, defaults to `swarmit` CLI's `http://127.0.0.1:7331`)
- `--project <id>` (`SWARMIT_PROJECT`)
- `--token-file <path>` (`SWARMIT_TOKEN_FILE`)
- `--ca-cert <path>` (`SWARMIT_CA_CERT`)
- `--response-bytes <n>` (`SWARMIT_RESPONSE_BYTES`)
- `--download-root <dir>` (`SWARMIT_DOWNLOAD_ROOT`)
- `--timeout-ms <ms>` (`SWARMIT_MCP_TIMEOUT_MS`, default `60000`)
- `--read-only`

## Companion Skill

Pair this MCP server with [skills/swarmit/SKILL.md](../skills/swarmit/SKILL.md)
so your upstream agent follows Swarmit's DAG design, least-privilege artifact
grant, and export-before-rebuild workflow.
