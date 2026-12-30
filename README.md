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
- **Built-in Web dashboard** — Live dependency graph, history search, Slave lease monitor, and one-click failure context export through `swarmit web`.

## Quick start

Run the local [survey example](examples/survey.rs) without any AI provider.

**Prerequisites:** Rust (edition 2024), Cargo, native build toolchain, and `protoc` (set `PROTOC` if outside `PATH`).

**1. Start the Master**

The local [setup script](examples/setup.sh) uses OpenSSH’s `ssh-keygen` to create separate host, CLI and Slave keys under `.swarmit/survey/`. It registers only the two client public keys and writes the Slave configuration with the host fingerprint.

```sh
cargo build --locked --bin swarmit --example survey
sh examples/setup.sh
./target/debug/swarmit master --config examples/master.json
```

**2. Start a Slave** in a second terminal.

```sh
./target/debug/swarmit slave --config .swarmit/survey/slave.json
```

Each Slave reads its own [configuration](examples/slave.json). Keep a unique private key for each parallel Slave. Relative paths resolve from the configuration file's directory.

**3. Log in, submit tasks and download results** in a third terminal. A successful login replaces your saved CLI connection.

```sh
export PATH="$PWD/target/debug:$PATH"
swarmit login --master ssh://127.0.0.1:7331 --project survey \
  --identity .swarmit/survey/cli_ed25519 \
  --host-key "$(ssh-keygen -lf .swarmit/survey/state/host_ed25519.pub -E sha256 | awk '{print $2}')"

count=$(swarmit task add --payload '{"action":"count","responses":[["r1","email"],["r1","email"],["r2","email"],["r1","password"]]}')
count_id=${count%% *}
brief=$(swarmit task add --depends-on "$count_id" --payload '{"action":"brief"}')
brief_id=${brief%% *}

swarmit status
swarmit task download "$brief_id" --output ./results && cat ./results/brief.txt
```

Run `swarmit web` and open the printed local URL in your browser or Agent. Keep the command running while using the dashboard. Anyone with access to that local port can act as the logged-in key.

### SSH login and project selection

The Master has one SSH listener, default `127.0.0.1:7331`. For remote access, set `ssh` in [master.json](examples/master.json) to the intended interface (for example `0.0.0.0:7331`). Create the configured `authorized_keys` file before starting the Master. An empty file denies all clients. The Master generates its host key on first startup and logs the public fingerprint.

1. Run `swarmit login --master ssh://swarmit.example.com:7331 --project demo`. The first run generates `~/.swarmit/id_ed25519` and its `.pub` file. You can also pass `--identity` with an existing unencrypted Ed25519 private key.
2. Verify the displayed host fingerprint against the Master log through a trusted channel. For unattended login, pass the verified fingerprint as `--host-key SHA256:...`.
3. If the key is unregistered, add the **public** line from `id_ed25519.pub` to the Master's `authorized_keys`. Reload with `SIGHUP` on Unix or restart the Master. Repeat login.

Every registered key can administer all configured projects and claim work. Keep private keys on their originating machines. To revoke a key, remove its line and reload. See [deployment and access](DESIGN.md#17-deployment-and-access) for the Slave settings.

```sh
swarmit status --json
swarmit status --project reports --json  # Only this command
swarmit login --project reports          # Verify and save a new default
swarmit web                              # Local Web forward, default port 7330
```

The CLI saves one verified Master, host fingerprint, project and identity path in `~/.swarmit/config.json`. A failed login leaves the prior configuration intact. MCP reuses this login. The Rust CLI ignores `SWARMIT_*` connection variables.

**Migration** — Replace legacy access lists, token paths and TLS listener settings with the SSH configuration. Move any old token-based `~/.swarmit/config.json` aside before logging in. Old token files are no longer used.

## Architecture

Packaged as a single native `swarmit` binary built on [Rust](https://www.rust-lang.org/), Tokio, Tonic gRPC, and SQLite ([technology stack](DESIGN.md#11-technology-stack)).

| Component | Role |
| --- | --- |
| **Your agent** | Breaks goals into tasks (`task add` / `task add-batch`) and revises failed subgraphs (`task export` / `task rebuild`). |
| **Master** | Owns SQLite state and the in-memory DAG, dispatches ready work, enforces leases, and serves the Web dashboard. |
| **Slave** | Claims assignments through SSH-protected gRPC, prepares scoped file/Git workspaces, transfers attachments, and renews leases. |
| **Worker** | Stateless process that executes a task, splits it into a DAG, or asks for human help on failure. |
| **Maintainer** | Stateless observer that detects missing, duplicate, or obsolete tasks and proposes graph edits. |
| **Web UI** | Local SSH dashboard for progress tracking, DAG inspection, Slave status, and result downloads. |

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
