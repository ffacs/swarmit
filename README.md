# Swarmit

Swarmit is a general-purpose framework for coordinating multiple AI agents. Given a goal, agents plan the work, tackle independent tasks in parallel and pass their results to one another.

**Status** — The Rust library supports versioned requirements, [plan adoption](src/store/adoption.rs), [leases](src/store/leases.rs), [JSON results and splits](src/store/delivery.rs) and [administrator retries](src/store/failures.rs). Run `cargo test` to exercise the SQLite-backed workflow, including [the survey example](tests/adoption.rs) and crash recovery. The Master service, Slave, CLI and Web UI are still in development.

## From survey responses to a research brief

Where do people get stuck during signup? You want a short brief showing how many people reported trouble at each step, with quotes you can trace back to the survey.

```text
                    ┌──▶ Count by step ──┐
Prepare responses ──┤                    ├──▶ Write brief
                    └──▶ Select quotes ──┘
```

Two Workers use the same prepared responses. One counts each respondent once per step, even if that person left several comments. The other selects quotes and records their source IDs. Once both finish, the writer uses their results to produce the brief.

## Submit a requirement and track progress

In the proposed [Web UI](DESIGN.md#16-web-ui), open the `survey` project, choose **New requirement** and describe the result you want.

> Write a brief on signup difficulties. Count each respondent once per step and include approved quotes with their source IDs.

You get a requirement ID and version without waiting for the Planner. Open the requirement to follow progress. Here's what you might see after a Worker asks for help.

```text
survey / Requirements                              [New requirement]
R1 · Version 1 · Planned                          [History] [Revise]

Tasks                                  1 of 4 done
  prepare    Done
  count      Running
  pick       Needs help                Blocks writer
  writer     Waiting                   Needs count and pick
```

**Planned** means the Master has accepted the plan. The brief still needs to be written. If the goal changes, **Revise** saves a [new version](DESIGN.md#requirement-versions-and-planning) and keeps earlier work available to the Planner.

## How Swarmit coordinates work

- **What can start now?** The task graph tracks dependencies. An agent can replace a large task with smaller ones while independent work continues.
- **Which results should the next agent use?** The Master passes each direct prerequisite's recorded output to the next Worker. The integration snapshot pins versions of shared files and repositories.
- **When is a task done?** The Worker decides when its work is complete and returns `SUCCESS` with its outputs. The Master records the result and marks the task `DONE` in one transaction.

The [same workflow applies to software development](DESIGN.md#cross-repository-software-development). Backend and frontend agents can work in parallel from an API contract. A packaging task then builds a demo from both Git revisions.

## When a Worker needs help

Suppose the survey export leaves out which responses are cleared for quotation. The Worker selecting quotes can [ask for the approved source IDs](DESIGN.md#reporting-a-failure) on its first attempt. The Master releases the lease and lists the task as `FAILED`. Counting can continue while the writer waits.

For temporary errors, the Master retries automatically. If those attempts run out, the task appears on the same list.

A project administrator can open **Needs attention**, select `pick` and [reply and retry](DESIGN.md#42-human-intervention). The CLI supports the same action. Set `SWARMIT_TOKEN_FILE` to the path of an enrolled administrator's token file or pass `--token-file PATH` to each command. The default Master URL is `http://127.0.0.1:7331`. Set `SWARMIT_MASTER` to the HTTPS URL for a remote Master.

```text
$ swarmit task failures --project survey
pick  version 3  blocks writer
  Which source IDs from export r1 may I quote in the brief?

$ swarmit task retry pick --project survey --expected-node-version 3 \
    --guidance "For export r1, quote only r42 and r57."
pick  version 4  PENDING
```

The version ties the answer to the failure the administrator reviewed. A fresh Worker receives the guidance alongside the original task and inputs. The writer gets the selected quotes only after the Worker delivers them successfully.

## What a task looks like

The Planner and Worker decide how to describe the work in [`payload`](DESIGN.md#task-envelope-and-payload), which can be any JSON value. Here's how the Master records a translation task in the graph.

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
| Web UI | Lets project members submit and revise requirements, track tasks and see where help is needed |
| Master | Owns durable state, schedules ready tasks, enforces leases and graph rules, and stores results and attachments |
| Slave | Claims work, transfers attachments, prepares the assigned artifacts, starts a fresh Worker and renews its lease |
| Planner | Turns a new or revised requirement into tasks and dependencies |
| Worker | Executes or splits a task and can ask for human help on failure |
| Maintainer | Looks for missing, duplicate or obsolete tasks and proposes dependency changes |

The three agent roles are stateless. The Master supplies each invocation with the context it needs, so a different machine can take over a retry or pick up a subtask.

## Design guide

The proposed first release packages the Master, Slave and CLI in a single native `swarmit` binary written in [Rust](https://www.rust-lang.org/). The [technology stack](DESIGN.md#11-technology-stack) uses Tokio for asynchronous I/O, gRPC and Protobuf for communication, SQLite for durable state and an in-memory DAG for scheduling.

- See how [requirement changes](DESIGN.md#requirement-versions-and-planning) affect planning and ongoing work.
- Follow the survey example from [assignment](DESIGN.md#31-what-a-worker-receives) to [result delivery](DESIGN.md#33-delivering-execution-results).
- See how [atomic graph mutations](DESIGN.md#25-atomic-graph-mutations) and [optimistic concurrency control](DESIGN.md#26-hybrid-optimistic-concurrency-control) handle concurrent proposals.
- Explore the [RPC contracts](DESIGN.md#3-rpc-contracts) for project members, administrators and Slaves.
- Follow a failed attempt through [automatic retries, human intervention and restart recovery](DESIGN.md#4-failure-handling-and-recovery).
