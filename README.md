# Swarmit

Swarmit is a general-purpose framework for coordinating multiple AI agents. Given a goal, agents plan the work, tackle independent tasks in parallel and pass their results to one another.

**Status** — Swarmit is in the design stage. This repository contains the [system design](DESIGN.md) and [first-release scenarios](DESIGN.md#5-first-release-scenarios). There is no runnable release yet.

## From survey responses to a research brief

Where do people get stuck during signup? You want a short brief showing how many people reported trouble at each step, with quotes you can trace back to the survey.

```text
                    ┌──▶ Count by step ──┐
Prepare responses ──┤                    ├──▶ Write brief
                    └──▶ Select quotes ──┘
```

Two Workers use the same prepared responses. One counts each respondent once per step, even if that person left several comments. The other selects quotes and records their source IDs. Once both finish, the writer uses their results to produce the brief.

## How Swarmit coordinates work

- **What can start now?** The task graph tracks dependencies. An agent can replace a large task with smaller ones while independent work continues.
- **Which results should the next agent use?** The Master passes each direct prerequisite's recorded output to the next Worker. The integration snapshot pins versions of shared files and repositories.
- **When is a task done?** The Worker decides when its work is complete and returns `SUCCESS` with its outputs. The Master records the result and marks the task `DONE` in one transaction.

The [same workflow applies to software development](DESIGN.md#cross-repository-software-development). Backend and frontend agents can work in parallel from an API contract. A packaging task then builds a demo from both Git revisions.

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

The Master [keeps each task's inputs](DESIGN.md#input-lifetime) through execution and retries. Only after the writer reaches `DONE` can the Master release the writer's input references. Other tasks can still read the original outputs.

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
| Master | Owns durable state, schedules ready tasks, enforces leases and graph rules, and records results |
| Slave | Claims work, prepares the assigned artifacts, starts a fresh Worker and renews its lease |
| Planner | Turns a new or revised requirement into tasks and dependencies |
| Worker | Chooses how to do the work and returns a result, reports a failure or proposes a replacement DAG |
| Maintainer | Looks for missing, duplicate or obsolete tasks and proposes dependency changes |

The three agent roles are stateless. The Master supplies each invocation with the context it needs, so a different machine can take over a retry or pick up a subtask.

## Design guide

The proposed first release uses a single Go binary, gRPC and Protobuf, SQLite for durable state and an in-memory DAG for scheduling.

- See how [requirement changes](DESIGN.md#requirement-versions-and-planning) affect planning and ongoing work.
- Follow the survey example from [assignment](DESIGN.md#31-what-a-worker-receives) to [result delivery](DESIGN.md#33-delivering-execution-results).
- See how [atomic graph mutations](DESIGN.md#25-atomic-graph-mutations) and [optimistic concurrency control](DESIGN.md#26-hybrid-optimistic-concurrency-control) handle concurrent proposals.
- Explore the [RPC contracts](DESIGN.md#3-rpc-contracts) for the four task operations and the separate `RenewLease` call.
- Follow a failed attempt through [retries, lease expiry and restart recovery](DESIGN.md#4-failure-handling-and-recovery).
