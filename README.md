# Swarmit

Swarmit coordinates coding agents across Git repositories. A project's dependency graph determines **what can run next**. Its integration snapshot determines **which commits a Worker should check out**.

**Status** — Swarmit is in the design stage. This repository contains the [system design](DESIGN.md) and [acceptance scenarios](DESIGN.md#5-first-release-acceptance-scenarios). There is no runnable release yet.

## A feature across two repositories

Suppose a library needs title search. Once the API contract is ready, two Workers can implement the backend and frontend in parallel. The end-to-end test needs both repositories at compatible revisions.

```text
                       ┌──▶ Implement search API ──┐
Define API contract ───┤                          ├──▶ Test search end to end
                       └──▶ Build search page ─────┘
```

If the backend finishes first, the frontend Worker can keep working from its original base. The Master verifies the frontend change against the latest accepted backend. Once both pass, the test Worker receives the exact pair of commits that passed together.

## Who does what

| Component | Responsibility |
| --- | --- |
| Master | Owns durable project state, schedules ready tasks, validates graph changes and verifies deliveries |
| Slave | Claims work, prepares checkouts, starts a fresh Worker and renews its lease |
| Planner | Turns a new or revised requirement into tasks and dependencies |
| Worker | Implements the assigned task or splits it into smaller tasks in one atomic operation |
| Maintainer | Reviews the whole graph periodically for duplicates, missing dependencies and gaps in acceptance evidence |

The three agent roles are stateless. The Master supplies each invocation with the context it needs, so a different machine can take over a retry or pick up a subtask.

## Design guide

The proposed first release uses a single Go binary, gRPC and Protobuf, SQLite for durable state, an in-memory DAG for scheduling, and Git for code integration.

- Trace a task back to its [requirements and acceptance evidence](DESIGN.md#12-projects-requirements-and-tasks).
- See how [atomic graph mutations](DESIGN.md#25-atomic-graph-mutations) and [optimistic concurrency control](DESIGN.md#26-hybrid-optimistic-concurrency-control) handle concurrent proposals.
- Explore the [RPC contracts](DESIGN.md#3-rpc-contracts) for the four task operations and the separate `RenewLease` call.
- Follow a failed attempt through [retries, lease expiry and restart recovery](DESIGN.md#4-failure-handling-and-recovery).
