<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/wordmark-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/wordmark.svg">
    <img alt="Swarmit" src="assets/wordmark.svg" height="44">
  </picture>
</h1>

Swarmit is a general-purpose framework for coordinating multiple AI agents. You agree on the goal with your own agent, which adds tasks and dependencies to Swarmit. Workers tackle independent tasks in parallel and pass their results to one another.

**Status** — The Rust library supports [task graphs](src/store/tasks.rs), [leases](src/store/leases.rs), [JSON results and splits](src/store/delivery.rs) and [automatic retries](src/store/failures.rs). Run `cargo test` to exercise the SQLite-backed workflow, including [task execution and crash recovery](tests/cli_master.rs). The Master service, Slave, CLI and Web UI are still in development.

## From survey responses to a research brief

Where do people get stuck during signup? You want a short brief showing how many people reported trouble at each step, with quotes you can trace back to the survey.

```text
                    ┌──▶ Count by step ──┐
Prepare responses ──┤                    ├──▶ Write brief
                    └──▶ Select quotes ──┘
```

Two Workers use the same prepared responses. One counts each respondent once per step, even if that person left several comments. The other selects quotes and records their source IDs. Once both finish, the writer uses their results to produce the brief.

## Run a local survey

This two-task example uses a [deterministic Rust program](examples/survey.rs) as the Worker and a Maintainer that proposes no changes. It runs locally without an AI provider. Use a Rust toolchain with edition 2024 support, a native build toolchain, Cargo and `protoc` with proto3 optional fields. If `protoc` is outside your `PATH`, set `PROTOC` to its absolute path.

Run the following commands from the repository root in three POSIX shell terminals. The example uses Cargo's default `target/debug` directory and loopback ports 7330 and 7331.

**1. Start the Master.** Run [setup](examples/setup.sh) once. It creates separate administrator, member and Slave token files and a digest-only access list in `.swarmit/survey/`, then validates the [Master configuration](examples/master.json). It refuses to replace an existing example directory.

```sh
cargo build --locked --bin swarmit --example survey
sh examples/setup.sh
./target/debug/swarmit master --config examples/master.json
```

**2. Start one Slave.** The [Slave configuration](examples/slave.json) points to the example Worker.

```sh
./target/debug/swarmit slave --config examples/slave.json --project survey \
  --token-file .swarmit/survey/slave.swarmit-token
```

**3. Add a count task and a brief that depends on it.** The repeated response from `r1` counts once for email.

```sh
export PATH="$PWD/target/debug:$PATH"
export SWARMIT_PROJECT=survey
export SWARMIT_TOKEN_FILE=.swarmit/survey/admin.swarmit-token
count=$(swarmit task add --payload '{"action":"count","responses":[["r1","email"],["r1","email"],["r2","email"],["r1","password"]]}')
count_id=${count%% *}
brief=$(swarmit task add --depends-on "$count_id" --payload '{"action":"brief"}')
brief_id=${brief%% *}
swarmit status
```

Open [the dashboard](http://127.0.0.1:7330) with project `survey` and the token from `.swarmit/survey/member.swarmit-token`. Use the administrator token to inspect execution details. Once both tasks are done, run these commands in the third terminal.

```sh
swarmit task result "$count_id" --json
swarmit task result "$brief_id" --json
swarmit task download "$brief_id" --output ./results
cat ./results/brief.txt
```

The brief should contain `email: 2` and `password: 1`. Stop the Slave and Master with Ctrl+C. To resume, repeat the two launch commands with the same state directory and token files. Use a new output directory if you download the brief again.

See the [deployment and access guide](DESIGN.md#17-deployment-and-access) for roles, storage, TLS, access reloads and replacing the example processes.

## Confirm the goal with your agent and track progress

Discuss the outcome and constraints with your agent outside Swarmit. For the survey, you might agree on this goal.

> Write a brief on signup difficulties. Count each respondent once per step and include approved quotes with their source IDs.

After you confirm the goal, your agent adds the tasks in dependency order. The CLI needs a project administrator's token file, specified with `SWARMIT_TOKEN_FILE` or `--token-file`. Each `swarmit task add` call returns a `task_id`. Once the agent has saved the counting and quote selection IDs as `count_id` and `pick_id`, it can add the writer with both prerequisites.

```sh
swarmit task add --project survey --json \
  --depends-on "$count_id" --depends-on "$pick_id" \
  --payload '"Write a short brief using the counts and approved quotes. Cite each source ID."'
```

Use `task add --name "Select approved quotes"` or the optional `name` field in a batch to label a task. Names are visible to all project members. Keep them free of private instructions. Unnamed tasks keep their ID as the label.

To submit a whole graph in one transaction, give each task a unique local ID. A prerequisite can be another ID in the same document, including a later entry, or an active task ID in the project. Supply `scope` as an array of grants when needed.

```sh
swarmit task add-batch --project survey --file - --json <<'JSON'
{"tasks":[
  {"id":"brief","name":"Write brief","depends_on":["count"],"payload":{"action":"brief"}},
  {"id":"count","payload":{"action":"count","responses":[["r1","email"]]}}
]}
JSON
```

The receipt contains one `graph_version` and a `mapping` from local IDs to permanent task IDs. A cycle, missing prerequisite or invalid task rejects the entire batch. Save the request ID to replay the same operation after a lost response.

The Master schedules these tasks directly. By default, it serves a read-only dashboard at [http://127.0.0.1:7330](http://127.0.0.1:7330). Enter the project ID (`survey`) and your access token. The dashboard refreshes automatically. Project members can inspect dependencies, see what blocks each task and review the history of deleted and replaced tasks.

Open **依赖图** to follow the arrows from prerequisites to successors. Select a node to highlight its direct connections and inspect the full ID. Zoom between 25% and 200%, or choose **仅看相邻任务** to follow a task through its direct prerequisites and successors. Click the percentage to reset and center the selection. Enter a name or a complete or partial task ID and choose **定位** to find it across current tasks and history. Use **下一项** to cycle through matches across all pages. **历史记录** loads deleted and replaced tasks on demand, up to 50 tasks per page.

The **Slave 状态** row counts idle connections waiting for an assignment and active leases. A lease can stay active through a disconnect. Administrators can expand **查看执行者、当前任务和心跳** for the current holder, task, start time, last successful renewal and lease deadline. An idle Slave sends no extra heartbeat. Administrators can select a current or historical task to see each attempt's executor, times, outcome and any failure or question. Older attempts may have no recorded start time.

You can also run `swarmit status --project survey`. This example summarizes the project when a Worker asks for help, using short names for the task IDs.

```text
survey / Tasks                         1 of 4 done
  prepare    Done
  count      Running
  pick       Needs help                Blocks writer
  writer     Waiting                   Needs count and pick
```

Expand **项目累计运行指标** or run `swarmit status --project survey --metrics --json` for project-wide statistics. Queue time starts when prerequisites are satisfied. Execution time covers a claimed attempt through its outcome. The failure rate includes expired attempts among finished attempts. The retry rate counts second and later attempts among all starts. Each mean includes a sample count, and missing timings are excluded.

You can start a Slave before your agent adds the first task. It opens a [stream to the Master](DESIGN.md#32-claiming-work-and-renewing-a-lease) and waits for an assignment. Even when the project is `COMPLETE`, the Slave stays connected so the Master can dispatch new work as soon as it is ready. Use Ctrl+C to stop the Slave.

Give each concurrent Slave its own identity. A running Slave keeps its instance ID across reconnects. If another instance uses that identity in the same project while a lease is active, it exits with `INSTANCE_CONFLICT`. After a crash, wait for the abandoned lease to expire before restarting that identity. Upgrade both the Master and Slaves for this check.

## How Swarmit coordinates work

- **What can start now?** The task graph tracks dependencies. An agent can replace a large task with smaller ones while independent work continues.
- **Which results should the next agent use?** The Master passes each direct prerequisite's recorded output to the next Worker. The integration snapshot pins versions of shared files and repositories.
- **When is a task done?** The Worker decides when its work is complete and returns `SUCCESS` with its outputs. The Master records the result and marks the task `DONE` in one transaction.

The [same workflow applies to software development](DESIGN.md#cross-repository-software-development). Backend and frontend agents can work in parallel from an API contract. A packaging task then builds a demo from both Git revisions.

## When a Worker needs help

Suppose the survey export leaves out which responses are cleared for quotation. The Worker selecting quotes can [ask for the approved source IDs](DESIGN.md#reporting-a-failure) on its first attempt. The Master releases the lease and lists the task as `FAILED`. Counting can continue while the writer waits.

For temporary errors, the Master retries automatically. If those attempts run out, the task appears on the same list.

Select the failed task to see every task it blocks. Each task appears once with all its prerequisites. In the survey, `pick` directly blocks `writer`. The dashboard lists both `pick` and `count` as prerequisites of `writer`, even if `count` has finished. Any tasks waiting on `writer` would appear in the indirectly blocked group.

Project administrators can also see the failure reason and the Worker's question. Choose **复制问题信息** to copy these details, the failed task's ID, version and prerequisites, and the full list of blocked tasks with their dependencies. Paste them into your conversation with your own agent. For example, you might tell it that only `r42` and `r57` from export `r1` are approved for quotation.

If you agree to [revise the task](DESIGN.md#42-human-intervention), have your agent use a project administrator token to save the failed task and all its downstream tasks **before deleting anything**. This read-only command writes one JSON snapshot. Keep it private because it contains the original instructions, grants and failure details.

```sh
swarmit task export "$pick_id" --project survey --json > rebuild.json
```

The export gives the graph version, root failure and one entry per affected task. Each entry includes `task_id`, `node_version`, `status`, the direct prerequisites in `depends_on`, the original JSON `payload` and resource grants in `scope`. To inspect one task, including a historical task, use `swarmit task show "$pick_id" --project survey --json`.

Edit the reviewed names, payloads, grants or prerequisites in a copy of the export. Keep the project, root, versions, states, task IDs and order intact. To apply the entire revision at once, run

```sh
swarmit task rebuild --project survey --file rebuild.json --json
```

The Master checks the graph version and every affected task before replacing any work. A stale export or invalid edit leaves the graph unchanged. Export again and review the changes if the graph moved. The returned `mapping` links each old ID to its new ID. Internal dependencies use the new IDs, and external prerequisites keep their IDs.

For a manual revision with separate commands, use the saved `delete_order` and pass each reviewed `node_version` to `--expected-node-version`. Stop and recheck the graph if a version or dependency changed. Then follow `add_order`, mapping each old ID to its new ID while retaining prerequisite IDs outside the export. Every delete and add is a separate command.

Only `PENDING` or `FAILED` tasks with no active successors can be deleted. Suppose you reviewed version 3 of `pick`.

1. Your agent uses `swarmit task delete` to remove the waiting `writer` first. It can then delete `pick`, passing the required `--expected-node-version 3` for the failed task.
2. It uses `swarmit task add` to create a new quote selection task that depends on `prepare` and includes the approved IDs. It then recreates `writer` with `count` and the new task ID as prerequisites. It passes the grants still needed from each saved `scope` as separate `--grant` JSON objects.

The Master keeps the deleted tasks in history. When adding each task separately, specify its dependencies explicitly.

Administrators can also inspect failures with `swarmit task failures --project survey`. The CLI connects to `http://127.0.0.1:7331` by default. Set `SWARMIT_MASTER` to the HTTPS URL for a remote Master.

## What a task looks like

Your agent describes the work in [`payload`](DESIGN.md#task-envelope-and-payload), which can be any JSON value. Here's how the Master records a translation task in the graph.

```json
{
  "task_id": "translate",
  "depends_on": [],
  "payload": {
    "text": "Confirm your email",
    "languages": ["fr", "ja"]
  }
}
```

The Master keeps `depends_on` in the graph. By the time a Worker receives an [assignment](DESIGN.md#31-what-a-worker-receives), every prerequisite is `DONE`.

## How results move between tasks

The task author puts instructions and known context in `payload`. The Worker returns its result in `outputs`. The Master collects the outputs of direct prerequisites into the next Worker's `inputs`, keyed by producer task ID. For example, the survey writer might receive these values.

```json
{
  "payload": "Write a short brief on signup difficulties.",
  "inputs": {
    "count": {"respondents_by_step": {"email_verification": 18}},
    "pick": {"quotes": [{"source": "r42", "text": "The verification email never arrived."}]}
  }
}
```

The counting Worker can also [attach a chart](DESIGN.md#output-attachments). Its Slave uploads `counts.svg` to the Master and includes the returned file ID in `attachment_ids` alongside the JSON `outputs`. The Master publishes both together when `count` reaches `DONE`. When the writer's Slave claims the task, it can find the chart in `input_attachments["count"]` and download it from the Master, even on another machine.

The Master [keeps each task's inputs](DESIGN.md#input-lifetime) through execution and retries. Only after the writer reaches `DONE` can the Master release the writer's input references. Other direct successors can still read the original outputs and attachments.

### Retrieve the finished work

In the dashboard, administrators can select a completed task and choose **查看结果与附件**. The page shows the original JSON text and the published artifact revisions. Download individual attachments by name. The file list loads independently, even when the JSON output exceeds the response limit.

Use the administrator's token and the completed task ID to inspect the result and save every published attachment from the CLI.

```sh
swarmit task result "$count_id" --project survey --json
swarmit task download "$count_id" --project survey --output ./results
```

`result` returns the original JSON `outputs`, the delivery ID, the ordered attachment descriptors, the integration snapshot and the revisions this delivery published. Omit `--json` for a readable summary. An existing task without a successful delivery returns `TASK_NOT_DONE`.

`download` reads the attachment list in pages, so you can retrieve files even if the JSON result exceeds the response limit. It creates the directory if needed, verifies each file's length and SHA-256 and refuses to overwrite existing names. Use a fresh directory for each producer if several tasks publish files with the same names. Shared artifact versions are listed separately in `result`.

### Shared files and Git repositories

The Slave gives each Worker private copies of the revisions pinned at claim time. A write-only file starts absent. A Git working directory contains just the files the task can read. The Worker returns the IDs it wants to publish. The Slave stages the actual changes within the permitted paths, and the Master publishes them together at delivery.

Git paths and grants are case-sensitive. For example, a write-only task can add `api/Books.yaml` while an unreadable `api/books.yaml` stays in the commit. Use a case-sensitive scratch volume on every Slave that needs both files. If two readable paths alias on disk, checkout fails before the Worker starts so neither file can overwrite the other.

## A Worker can split a task into a DAG

Suppose the initial plan is `Prepare responses → Produce brief`. The Worker that claims Produce brief can [propose a small DAG](DESIGN.md#34-delivering-a-split) using only the dependencies among its subtasks.

```text
                    ┌──▶ Count by step ──┐
Prepare responses ──┤                    ├──▶ Write brief
                    └──▶ Select quotes ──┘
```

When the Master [replaces the original task](DESIGN.md#24-replacing-a-claimed-task-with-a-subgraph), each entry task inherits the original task's direct prerequisites. Count by step and Select quotes can start immediately because Prepare responses is already `DONE`. Both receive its result in `inputs`, so the splitting Worker can leave that data out of their payloads. Write brief receives only the counts and quotes. The same rule applies if a Worker splits a subtask again.

## Who does what

| Component | Responsibility |
| --- | --- |
| Your agent | Confirms the goal with you, adds tasks and dependencies, and revises unfinished work using `task delete` and `task add` |
| Web UI | Lets project members track tasks and see where help is needed |
| Master | Owns durable state, dispatches ready tasks to waiting Slaves, enforces leases and graph rules, and stores results and attachments |
| Slave | Receives assignments, transfers attachments, prepares the assigned artifacts, starts a fresh Worker and renews its lease |
| Worker | Executes or splits a task and can ask for human help on failure |
| Maintainer | Looks for missing, duplicate or obsolete tasks and proposes dependency changes |

The Worker and Maintainer are stateless. The Master supplies each invocation with the context it needs, so a different machine can take over a retry or pick up a subtask.

## Run the checks

[CI](.github/workflows/ci.yml) uses Rust 1.95.0 with Clippy and rustfmt, Node.js 22 and the build prerequisites above. The Rust suite includes a 10,001-task export, atomic rebuild and restart, plus a dashboard check for incremental responses under a 1 KiB limit.

```sh
cargo fmt --all -- --check
node --check web/app.mjs
node --test tests/web/*.test.mjs
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

## Design guide

The proposed first release packages the Master, Slave and CLI in a single native `swarmit` binary written in [Rust](https://www.rust-lang.org/). The [technology stack](DESIGN.md#11-technology-stack) uses Tokio for asynchronous I/O, gRPC and Protobuf for communication, SQLite for durable state and an in-memory DAG for scheduling.

- See how [your agent adds tasks and Workers execute them](DESIGN.md#14-adding-and-executing-tasks).
- Follow the survey example from [assignment](DESIGN.md#31-what-a-worker-receives) to [result delivery](DESIGN.md#33-delivering-execution-results).
- See how [atomic graph mutations](DESIGN.md#25-atomic-graph-mutations) and [optimistic concurrency control](DESIGN.md#26-hybrid-optimistic-concurrency-control) handle concurrent proposals.
- Explore the [RPC contracts](DESIGN.md#3-rpc-contracts) for project members, administrators and Slaves.
- Follow a failed attempt through [automatic retries, human intervention and restart recovery](DESIGN.md#4-failure-handling-and-recovery).
