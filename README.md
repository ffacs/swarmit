# Swarmit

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

## Confirm the goal with your agent and track progress

Discuss the outcome and constraints with your agent outside Swarmit. For the survey, you might agree on this goal.

> Write a brief on signup difficulties. Count each respondent once per step and include approved quotes with their source IDs.

After you confirm the goal, your agent adds the tasks in dependency order. The CLI needs a project administrator's token file, specified with `SWARMIT_TOKEN_FILE` or `--token-file`. Each `swarmit task add` call returns a `task_id`. Once the agent has saved the counting and quote selection IDs as `count_id` and `pick_id`, it can add the writer with both prerequisites.

```sh
swarmit task add --project survey --json \
  --depends-on "$count_id" --depends-on "$pick_id" \
  --payload '"Write a short brief using the counts and approved quotes. Cite each source ID."'
```

The Master schedules these tasks directly. By default, it serves a read-only dashboard at [http://127.0.0.1:7330](http://127.0.0.1:7330). Enter the project ID (`survey`) and your access token. The dashboard refreshes automatically. Project members can inspect dependencies, see what blocks each task and review the history of deleted and replaced tasks.

You can also run `swarmit status --project survey`. This example summarizes the project when a Worker asks for help, using short names for the task IDs.

```text
survey / Tasks                         1 of 4 done
  prepare    Done
  count      Running
  pick       Needs help                Blocks writer
  writer     Waiting                   Needs count and pick
```

You can start a Slave before your agent adds the first task. It opens a [stream to the Master](DESIGN.md#32-claiming-work-and-renewing-a-lease) and waits for an assignment. Even when the project is `COMPLETE`, the Slave stays connected so the Master can dispatch new work as soon as it is ready. Use Ctrl+C to stop the Slave.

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

If you agree to [revise the task](DESIGN.md#42-human-intervention), have your agent use a project administrator token to inspect each affected task **before deleting anything**. For example, with the task IDs saved in `pick_id` and `writer_id`, it can run these read-only commands.

```sh
swarmit task show "$pick_id" --project survey --json
swarmit task show "$writer_id" --project survey --json
```

Each result includes `task_id`, `node_version`, `status`, the direct prerequisites in `depends_on`, the original JSON `payload` and the resource grants in `scope`. Save these details while the dependency links are still visible. Omit `--json` for a terminal summary.

Only `PENDING` or `FAILED` tasks with no active successors can be deleted. Suppose you reviewed version 3 of `pick`.

1. Your agent uses `swarmit task delete` to remove the waiting `writer` first. It can then delete `pick`, passing the required `--expected-node-version 3` for the failed task.
2. It uses `swarmit task add` to create a new quote selection task that depends on `prepare` and includes the approved IDs. It then recreates `writer` with `count` and the new task ID as prerequisites. It passes the grants still needed from each saved `scope` as separate `--grant` JSON objects.

The Master keeps the deleted tasks in history. Each new task gets its own ID, so your agent must specify its dependencies explicitly.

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

## Design guide

The proposed first release packages the Master, Slave and CLI in a single native `swarmit` binary written in [Rust](https://www.rust-lang.org/). The [technology stack](DESIGN.md#11-technology-stack) uses Tokio for asynchronous I/O, gRPC and Protobuf for communication, SQLite for durable state and an in-memory DAG for scheduling.

- See how [your agent adds tasks and Workers execute them](DESIGN.md#14-adding-and-executing-tasks).
- Follow the survey example from [assignment](DESIGN.md#31-what-a-worker-receives) to [result delivery](DESIGN.md#33-delivering-execution-results).
- See how [atomic graph mutations](DESIGN.md#25-atomic-graph-mutations) and [optimistic concurrency control](DESIGN.md#26-hybrid-optimistic-concurrency-control) handle concurrent proposals.
- Explore the [RPC contracts](DESIGN.md#3-rpc-contracts) for project members, administrators and Slaves.
- Follow a failed attempt through [automatic retries, human intervention and restart recovery](DESIGN.md#4-failure-handling-and-recovery).
