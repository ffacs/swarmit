<div align="center">
  <br />
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/wordmark-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/wordmark.svg">
    <img alt="Swarmit" src="assets/wordmark.svg" height="52">
  </picture>

  <p>
    <strong>Coordinate multiple AI agents through durable, SQLite-backed task DAGs.</strong>
  </p>

  <p>
    <a href="https://github.com/ffacs/swarmit/actions/workflows/ci.yml"><img src="https://github.com/ffacs/swarmit/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
    <img src="https://img.shields.io/badge/Rust-2024%20edition-ea580c?logo=rust&logoColor=white" alt="Rust 2024 edition">
    <img src="https://img.shields.io/badge/Storage-SQLite-292524" alt="SQLite">
    <img src="https://img.shields.io/badge/Transport-gRPC%20%2B%20Protobuf-f59e0b" alt="gRPC + Protobuf">
  </p>

  <p>
    <a href="#how-it-works">How It Works</a>
    &nbsp;·&nbsp;
    <a href="#quick-start">Quick Start</a>
    &nbsp;·&nbsp;
    <a href="#architecture">Architecture</a>
    &nbsp;·&nbsp;
    <a href="#development">Development</a>
    &nbsp;·&nbsp;
    <a href="DESIGN.md">Design Guide</a>
  </p>
</div>

---

> [!NOTE]
> Early development. The Rust library supports [task graphs](src/store/tasks.rs), [leases](src/store/leases.rs), [results & dynamic splits](src/store/delivery.rs), and [automatic retries](src/store/failures.rs); the Master, Slave, CLI, and Web UI are evolving rapidly.

## How it works

Agree on a goal with your agent and submit a task graph. Swarmit schedules ready work to parallel Workers, passes verified outputs downstream, and lets Workers dynamically split tasks or pause for human input.

```mermaid
flowchart LR
    P["Prepare responses"] --> C["Count by step"]
    P --> S["Select quotes"]
    C --> W["Write brief"]
    S --> W
```

- **DAG scheduling & dynamic splits** — Dispatch independent branches in parallel; any Worker can [replace its claimed task with a subgraph](DESIGN.md#24-replacing-a-claimed-task-with-a-subgraph).
- **Deterministic handoffs** — Automatically wire prerequisite JSON `outputs`, verified [attachments](DESIGN.md#output-attachments), and pinned shared file/Git revisions into downstream `inputs`.
- **Leases & crash recovery** — Single-transaction `DONE` publication, heartbeat leases, automatic retries, and atomic subgraph rebuilds (`task export` / `task rebuild`).
- **Built-in Web dashboard** — Live dependency graph, history search, Slave lease monitor, and one-click failure context export at `http://127.0.0.1:7330`.

## Quick start

Run the local [survey example](examples/survey.rs) without any AI provider.

**Prerequisites:** Rust (edition 2024), Cargo, native build toolchain, and `protoc` (set `PROTOC` if outside `PATH`).

**1. Start the Master** (generates local tokens in `.swarmit/survey/` via [examples/setup.sh](examples/setup.sh)):

```sh
cargo build --locked --bin swarmit --example survey
sh examples/setup.sh
./target/debug/swarmit master --config examples/master.json
```

**2. Start a Slave** in a second terminal:

```sh
./target/debug/swarmit slave --config examples/slave.json
```

Each Slave reads its own `project`, `token_file` and `worker` from [slave.json](examples/slave.json), independently of the CLI login. Relative paths resolve from the configuration file's directory. For a remote Master, set `master` to its HTTPS URL and `ca_cert` to the PEM file if you use a private CA. See [deployment and access](DESIGN.md#17-deployment-and-access) for connection defaults.

**3. Log in, submit tasks and download results** in a third terminal. A successful login replaces your saved CLI connection.

```sh
export PATH="$PWD/target/debug:$PATH"
swarmit login --project survey --token-file .swarmit/survey/admin.swarmit-token

count=$(swarmit task add --payload '{"action":"count","responses":[["r1","email"],["r1","email"],["r2","email"],["r1","password"]]}')
count_id=${count%% *}
brief=$(swarmit task add --depends-on "$count_id" --payload '{"action":"brief"}')
brief_id=${brief%% *}

swarmit status
swarmit task download "$brief_id" --output ./results && cat ./results/brief.txt
```

Open [http://127.0.0.1:7330](http://127.0.0.1:7330) with project `survey` and `.swarmit/survey/member.swarmit-token` (or `admin.swarmit-token` for execution details).

### CLI login and project selection

The CLI verifies access before saving one connection in `~/.swarmit/config.json` and a private token copy in `~/.swarmit/credentials/`. A failed login leaves your previous connection intact. For a remote Master, use HTTPS and add `--ca-cert <path>` for a private CA.

```sh
swarmit login --master https://swarmit.example.com:7331 --project demo --token-file ./admin.swarmit-token
swarmit status --json
swarmit status --project reports --json  # This command only
swarmit login --project reports          # Save a new default on the same Master
```

`status`, `task` and `artifact list` use the saved login across sessions. To run a command independently, pass `--project` and `--token-file` together, plus `--master` for a remote server. The Rust CLI no longer reads `SWARMIT_*` connection variables. The MCP server retains its own startup settings.

## Architecture

Packaged as a single native `swarmit` binary built on [Rust](https://www.rust-lang.org/), Tokio, Tonic gRPC, and SQLite ([technology stack](DESIGN.md#11-technology-stack)).

| Component | Role |
| --- | --- |
| **Your agent** | Breaks goals into tasks (`task add` / `task add-batch`) and revises failed subgraphs (`task export` / `task rebuild`). |
| **Master** | Owns SQLite state and the in-memory DAG, dispatches ready work, enforces leases, and serves the Web dashboard. |
| **Slave** | Claims assignments over gRPC, prepares scoped file/Git workspaces, transfers attachments, and renews leases. |
| **Worker** | Stateless process that executes a task, splits it into a DAG, or asks for human help on failure. |
| **Maintainer** | Stateless observer that detects missing, duplicate, or obsolete tasks and proposes graph edits. |
| **Web UI** | Read-only live dashboard for progress tracking, DAG inspection, Slave status, and result downloads. |

## Development

```sh
cargo fmt --all -- --check
node --check web/app.mjs
node --test tests/web/*.test.mjs
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

## Documentation

Deep dives live in [DESIGN.md](DESIGN.md):

- [Task lifecycle & execution](DESIGN.md#14-adding-and-executing-tasks) · [Cross-repo software workflow](DESIGN.md#cross-repository-software-development)
- [Atomic graph mutations](DESIGN.md#25-atomic-graph-mutations) · [Optimistic concurrency control](DESIGN.md#26-hybrid-optimistic-concurrency-control)
- [RPC contracts](DESIGN.md#3-rpc-contracts) · [Worker assignments & delivery](DESIGN.md#31-what-a-worker-receives) · [Dynamic splits](DESIGN.md#34-delivering-a-split)
- [Retries, human intervention & crash recovery](DESIGN.md#4-failure-handling-and-recovery) · [Deployment & access](DESIGN.md#17-deployment-and-access)
