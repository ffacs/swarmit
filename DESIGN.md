# Swarmit system design

> Design draft for the first release

A project can span several Git repositories. One **Master** owns its requirements, development graph and accepted code revisions. The Master is a stateful Go program. It runs three kinds of stateless agents, directly or through a Slave.

- The **Planner** turns a new requirement or a new version of one into an initial set of tasks.
- A **Worker** executes a claimed task or replaces it with a subgraph of smaller tasks.
- The **Maintainer** reviews the whole graph on a schedule and proposes corrections.

## 1. How work moves through the system

```text
User submits a requirement  ──▶ Master ──▶ Planner    ──▶ initial or incremental plan
Maintenance timer fires     ──▶ Master ──▶ Maintainer ──▶ graph changes and coverage gaps

Project administrator ── AddTask / DeleteTask ──────────────────▶ Master
Slave 1..N            ⇄ ClaimTask / RenewLease / DeliverTask ⇄ Master
    └── starts a fresh Worker for each assignment
```

Each project has one writer. The Master supplies the agents' inputs and checks that the facts behind each proposal still hold at commit time. A batch of graph changes takes effect in full or leaves the graph unchanged. Other tasks can be claimed and delivered while agents prepare their proposals.

An idle Slave requests work without choosing a task. It holds at most one active lease per project. It checks out the assigned revisions, starts a Worker, renews the lease and delivers the result. Accepted code advances the project's **integration snapshot**. A successful split changes the **graph version** and leaves the integration snapshot unchanged. Publishing accepted commits to the repositories' default branches is a separate project decision.

### 1.1 Technology stack

| Component | Technology | Responsibility |
| --- | --- | --- |
| Executable and CLI | Go, Cobra | Ship one `swarmit` binary with Master, Slave and administration subcommands |
| Communication | gRPC, Protobuf | Define task specifications, assignments, lease renewals, deliveries and receipts |
| Scheduling | In-memory Go DAG, `ReadyQueue` | Track dependencies and select the next ready task |
| Durable state | SQLite | Store projects, requirement versions, graph state, attempts, leases, receipts and integration snapshots |
| Code | Git | Isolate each attempt and identify exact input and output commits |
| Agent execution | Go `os/exec` | Run local tools such as Codex CLI and Claude Code through the same `Agent` interface |
| Logging | Go `log/slog` | Associate structured logs with a project, task and attempt |

### 1.2 Projects, requirements and tasks

The Master scopes all state by `project_id`.

| Object | Meaning |
| --- | --- |
| Repository | A source of code or documentation with a repository ID and Git URL. The integration snapshot records its latest accepted commit. |
| Requirement | A user outcome with a stable ID, original description, revision history, versioned acceptance criteria and evidence of satisfaction. |
| Task | A graph node that can be executed and verified independently. It specifies inputs, permitted changes and deliverables for one or more repositories. |
| Delivery | A record of an attempt's base commits, results, change summary, checks and verification decision. |

Requirements and tasks have a many-to-many relationship. In the library example, R1 requires title search and R2 requires a message when there are no matches. R1 needs an API, a page and an end-to-end test. The same end-to-end test can also verify R2. Requirements may contain subrequirements. Only task dependencies affect scheduling.

#### Requirement versions and evidence

A change to the description or acceptance criteria creates a new `requirement_version`. The Master retains the old version and its evidence. Each required criterion has an ID within its version. For example, `R1@2/match` identifies the matching criterion of R1 version 2. The Master records the link from each criterion to the tasks responsible for it and to their accepted deliveries.

| State of a requirement version | Meaning |
| --- | --- |
| `PENDING_PLAN` | The Master has scheduled planning, including a retry after backoff |
| `PLANNING` | A Planner invocation is in progress |
| `PLAN_FAILED` | Automatic planning has stopped. The administrator can explicitly retry this version. |
| `ACTIVE` | A plan has been accepted, but required evidence is missing or a coverage gap remains open |
| `SATISFIED` | The Master has verified evidence for every required criterion of this version, with no open coverage gaps |

The Master recomputes satisfaction when a delivery, graph change or maintenance decision affects coverage. It stores the updated links, evidence and decision in the same transaction as the change. A declaration of coverage never counts as a passed check. Deleting the last task responsible for an unmet criterion leaves a gap. An empty set of remaining tasks cannot prove satisfaction. An open question for the user also prevents satisfaction until resolved.

When R1 changes from v1 to v2, the Planner works from the changes and existing results. Work in progress keeps its lease and original specification. Its delivery can still provide evidence for R1 v1 and any other version it covers, such as R2 v1. To reuse an earlier result for R1 v2, the plan must arrange verification against the v2 criteria. A verification-only task can do this without modifying code. Only current requirement versions count toward project completion.

### 1.3 Stateless agent calls

Each invocation receives its role, system prompt, context and available tools. A process may keep temporary context while it runs. The Master must be able to reconstruct the next invocation from durable records and Git commits. All roles can use the same implementation.

| Role | Inputs | Output for the Master |
| --- | --- | --- |
| Planner | Current requirement version, changes since the preceding version, existing tasks, dependencies, evidence and relevant repository revisions | A complete plan for this version, including task specifications, criterion assignments, repository scopes and direct prerequisites |
| Worker | Assignment from the Slave, fixed base commits, upstream results and the previous failure reason | Work products, a failure report or a complete replacement subgraph |
| Maintainer | The project's full graph, requirement history, repository material, execution state and deliveries | Coverage gaps, duplicate or obsolete tasks, proposed adjustments and the records each decision relies on |

The caller starts the process and collects the role-specific `AgentResult`.

```go
type Agent interface {
    Execute(ctx context.Context, request AgentRequest) (*AgentResult, error)
}

type AgentRequest struct {
    Role         string
    SystemPrompt string
    Context      string
    Tools        []string
}
```

### 1.4 Planning and execution

1. On submission, the Master persists the requirement and its history. It schedules the new version for planning as soon as the goal is clear. An empty project can be planned before any Slave connects.
2. The Planner returns all tasks and dependencies in one proposal. For a revised requirement, it plans the work and checks still needed. It can depend on existing tasks. It cannot split them. The Master applies the `AddTask` validation rules, checks coverage and commits the complete batch with its requirement links and planning result. Each version can have at most one accepted plan. Only then can newly ready tasks be claimed. Administrators may also add tasks manually.
3. The Slave starts a Worker after claiming a task. The Worker inspects the specification and code, then executes or splits the task. Any idle Slave can claim a resulting subtask. Its Worker can split it again.

**Planning failures.** The Master persists the planning state, failure counts, last error and next retry time per requirement version. Process errors, timeouts and invalid plans such as cyclic graphs share one budget of three attempts, including the first. A failed attempt records the reason for the next invocation without publishing any part of the plan.

Optimistic concurrency conflicts use a separate counter. The Master refreshes the input and retries after backoff. Three consecutive conflicts or exhaustion of the execution and validation budget move that version to `PLAN_FAILED`. A non-conflict result resets only the consecutive conflict count. If a newer requirement version supersedes the input, discard the old proposal and schedule only the current version. Already accepted plans are reused.

The administrator can explicitly restart planning for a failed current version through the Master's administration interface. This resets both counters and returns the version to `PENDING_PLAN` while preserving its failure history. Restarting the Master alone never resets a budget.

### 1.5 Periodic maintenance

**Only the maintenance timer starts the Maintainer.** Project creation, requirement edits, claims, deliveries and an empty queue do not trigger it. Each run examines the whole project across repositories.

- Find missing, duplicate and obsolete tasks.
- Find missing prerequisites, unnecessary dependencies and successors blocked by failed tasks.
- Compare each acceptance criterion with actual delivery evidence and identify gaps.

The Maintainer reports its findings and proposed node and edge changes, then exits. It leaves initial planning to the Planner and task decomposition to the Worker holding the lease. Only the Master changes the graph or a requirement's satisfaction. A confirmed gap can move a satisfied version back to `ACTIVE`. The Master refers incompatible requirements to the user for a decision.

The Master submits each maintenance proposal as one batch. If the graph version or a decision prerequisite has changed, it discards the whole proposal and waits for the next maintenance period. Ready work remains claimable throughout the review.

## 2. The development graph

The development graph is a directed acyclic graph (DAG). Each node represents one independently verifiable task. An edge `A → B` means B must wait for A to pass verification. Independent tasks can run in parallel.

The `library` project has two repositories, `backend` and `frontend`. The Planner maps R1 and R2 to four tasks. A defines the API contract and B implements it in the backend. C reads the contract and builds the frontend. D checks out both repositories to test search results and the empty state.

```text
                       ┌──▶ B  Implement search ──┐
A  Define the API ─────┤                          ├──▶ D  Test end to end
                       └──▶ C  Build the page ────┘
```

An **integration snapshot** maps each repository to an accepted Git commit. S0 through S3 identify snapshots. A1, B1 and C1 stand for commit IDs.

| Event | Master action | Snapshot (backend, frontend) |
| --- | --- | --- |
| Start | Only A is ready | S0 = (B0, F0) |
| A passes | Two Slaves claim B and C from S1 | S1 = (A1, F0) |
| B passes first | C keeps running and D waits for C | S2 = (B1, F0) |
| C passes | Integrate the frontend change on S2, retain B1 and release D | S3 = (B1, C1) |
| D is claimed | The Slave checks out B1 and C1 together | S3 = (B1, C1) |

The graph determines **when** D can start. The snapshot determines **which code** D sees. Marking B and C complete alone would not put both results in D's working directories.

### 2.1 Adding tasks, changing dependencies and deleting tasks

- **Add a task.** Supply a complete specification and the IDs of direct prerequisites. The Master checks that referenced repositories, requirement versions and prerequisites belong to the same project. A deleted or replaced node cannot be used as a prerequisite. `AddTask` refers to existing nodes. A planning batch may also refer to nodes created in that batch.
- **Change dependencies.** The Maintainer may propose adding or removing incoming edges only for a `PENDING` target, even if it has successors. Preserve the target's ID, specification and unrelated edges. Section 2.4 defines the separate rewiring rules for splits.
- **Delete a task.** Only a `PENDING` or `FAILED` leaf can be deleted. Keep the record for history and remove it from scheduling. If active successors exist, reject the deletion and return their IDs. Never silently drop their prerequisites or count deletion as successful verification.
- **Resolve races.** Adding a successor to A and deleting A are serialized. If addition wins, deletion reports the dependency conflict. If deletion wins, addition reports a missing prerequisite. Claims and deletions use the same serialization rule.

A task with `depends_on = []` is a root. Multiple roots are allowed and enter the queue immediately. In the example A is a root. B becomes ready after A passes and keeps its dependency on A.

An administrator who wants to remove C before B and C are assigned must first delete D, which depends on C. If the project still needs an end-to-end test, the administrator can recreate it with the revised scope and requirement links.

Suppose D depends only on B and the Maintainer finds it also needs C. Adding `C → D` preserves D and its successors. If C is unfinished, D leaves the ready queue. If D has already been claimed, the whole maintenance batch is rejected and D's assignment remains intact.

### 2.2 Task states

| State | Meaning | Next action |
| --- | --- | --- |
| `PENDING` | Waiting for prerequisites or assignment | Claim to enter `RUNNING`, or delete an eligible leaf |
| `RUNNING` | A Slave holds the current lease | Submit work for `VERIFYING`, split into `REPLACED`, or evaluate retry eligibility on failure or expiry |
| `VERIFYING` | The Master has accepted responsibility for checking the delivery | Pass to `DONE` or evaluate retry eligibility |
| `DONE` | The result passed verification against the integrated code | Satisfy this prerequisite for successors |
| `FAILED` | The retry budget is exhausted | Block successors until resolved. Eligible leaves can be deleted. |
| `REPLACED` | A subgraph has replaced the task | Keep its history and mapping. Never reschedule it or count it as a pass. |
| `DELETED` | The task was logically deleted | Keep its history outside scheduling |

A task can be claimed exactly when it is `PENDING` and every direct prerequisite is `DONE`. A root meets the dependency condition automatically.

### 2.3 In-memory DAG and SQLite persistence

The Master reconstructs a project's graph from two SQLite tables filtered by `project_id`.

| Table | Contents | Example |
| --- | --- | --- |
| `tasks` | Task ID, creation order, specification, state, node version and references to attempts | D is the search end-to-end test in `PENDING` |
| `dependencies` | One row per direct dependency, unique on `(task_id, depends_on)` within a project | `(D, B)` and `(D, C)` mean D depends on B and C |

The Master indexes nodes by task ID in memory. Each node holds its task data, direct prerequisites (`Dependencies`), direct successors (`Dependents`) and the number of direct prerequisites that have not reached `DONE` (`Remaining`).

Each project has a `ReadyQueue` ordered by task creation order. It contains exactly one entry for each node satisfying `status == PENDING && Remaining == 0`. Reading the head takes O(1) time. A claim needs neither a graph scan nor a series of dependency queries.

| Event | In-memory update after SQLite commits |
| --- | --- |
| Task added or dependencies changed | Update both edge indexes from the final batch, recompute affected counts, enqueue newly ready tasks and remove those no longer ready |
| Successful claim | Dequeue the head and mark the node `RUNNING` |
| Delivery received | Mark the node `VERIFYING` and keep successors waiting |
| Verification passed | Only on the first transition to `DONE`, decrement each direct successor's `Remaining` and enqueue newly ready successors |
| Subgraph replacement | Remove the original node and edges, index the replacement, recompute counts for new nodes and former direct successors, then update the queue |
| Execution failure, expiry or failed verification | Requeue retryable tasks as `PENDING` in original creation order. Mark exhausted tasks `FAILED`. |
| Deletion | Remove the leaf from the queue and graph and remove backlinks from its prerequisites |

Initially D has `Remaining = 2`. After B passes, the count falls to 1. It stays at 1 when C submits its delivery and reaches 0 only after C passes.

The Master serializes state changes per project. **Commit SQLite first, then publish the in-memory state.** Finish updating the graph, indexes and queue before serving another claim or graph read. A rollback leaves memory unchanged. Both `Remaining` and `ReadyQueue` can be rebuilt from committed nodes and edges.

### 2.4 Replacing a claimed task with a subgraph

A Worker may split its current task into independently claimable tasks. Successful replacement ends the original lease and permanently removes the original task from scheduling. If the pieces need integration or joint verification, the Worker includes an explicit task for that work.

Suppose A has passed and C is still running. The Worker holding B divides the search API into X for title matching, Y for constructing normal and empty responses from X's results, and Z for rejecting missing or blank queries.

| Task | Direct prerequisites before | Direct prerequisites after |
| --- | --- | --- |
| B, search API | A | Retired with a replacement record |
| X, title matching | — | A |
| Y, response construction | — | X |
| Z, query validation | — | A |
| C, search page | A | A |
| D, end-to-end test | B, C | Y, Z, C |

An **entry** has no internal prerequisite. An **exit** has no internal successor. Z is both.

1. Connect every direct prerequisite of the original node to every entry. Add `A → X` and `A → Z`.
2. Preserve internal edges such as `X → Y`. Connect every exit to every current direct successor. Add `Y → D` and `Z → D`.
3. Remove the original node and its incident edges. Preserve all other edges, including `C → D`. Entries become roots if there were no prerequisites. Exits become leaves if there were no successors.

X and Z are immediately ready. Y waits for X. D's `Remaining` changes from 2 to 3. Only after Y, Z and C pass can D enter the queue. The Master builds D's `inputs` from those three accepted deliveries.

### 2.5 Atomic graph mutations

The Master represents a plan, a maintenance proposal or a Worker split as one internal `GraphMutation`. Individual administrator additions and deletions follow the same commit path.

```go
type GraphMutation struct {
    ProjectID            string
    BaseVersion          uint64
    ExpectedNodes        map[string]uint64
    ExpectedRequirements map[string]uint64
    ExpectedRepositories map[string]string
    Operations           []Operation
}
```

| Field | Meaning |
| --- | --- |
| `ProjectID` | The single project affected by the batch |
| `BaseVersion` | Graph version when the Master prepared the context. Only maintenance requires a global match. |
| `ExpectedNodes` | Node versions for the targets and the other tasks the decision depends on |
| `ExpectedRequirements` | Requirement versions used to make the decision |
| `ExpectedRepositories` | Repository ID to exact Git commit ID for repository inputs used in planning or maintenance |
| `Operations` | Ordered `AddNode`, `RemoveNode`, `AddEdge`, `RemoveEdge` or `ReplaceNode` operations |

The Master takes a consistent view of the graph, requirements and integration snapshot when preparing an invocation. It retains those original versions and binds execution preconditions to the invocation or lease. Agent inference, Git operations and tests run outside write transactions and do not hold the project write lock.

1. **Check for a replay first.** In the serialized project writer, open a short SQLite transaction. Check the request receipt from Section 3 or the adoption record for an internal proposal. Resolve a replay before testing current versions.
2. **Validate the whole batch.** Check versions, permissions, task states and any required lease. Simulate the operations against the current graph, resolving within-batch references. Check dependency validity, coverage and absence of cycles in the final graph. A business rejection can commit only its receipt. No partial graph becomes visible.
3. **Commit once.** Persist nodes, edges, requirement links, coverage, versions and the adoption record or receipt together. For a split, also end the lease and store the replacement mapping. On a transaction failure roll everything back. After commit, publish the complete in-memory update from Section 2.3 before acknowledging success.

### 2.6 Hybrid optimistic concurrency control

The Master stores three kinds of version counters in SQLite. The integration snapshot separately records the accepted Git commit for each repository.

| Version | Increment rule |
| --- | --- |
| `graph_version` | Increment the current value once per committed batch that actually adds or removes nodes or edges. Rollbacks, replays, claims, renewals and ordinary deliveries leave it unchanged. |
| `requirement_version` | Increment when the requirement or its acceptance criteria change. Bind the plan and evidence to the specific version. |
| `node_version` | Increment on changes to the specification, state or direct prerequisite set. Adding only `C → D` increments D's version and leaves C's unchanged. Extending a lease alone changes neither. |

The Master checks each applicable precondition in the transaction that writes the result.

| Operation | Preconditions | On conflict |
| --- | --- | --- |
| Maintainer proposal | `graph_version == BaseVersion`, all decision inputs still match and the targets still allow the operations | Discard the batch and reconsider at the next scheduled run |
| Planner proposal | The requirement version is current and unplanned. Referenced tasks still exist with matching versions. Relevant repository commits still match. | Reuse an accepted plan if present. Otherwise follow the planning retry rules in Section 1.4. |
| Worker split | The original node still has its post-claim version and is `RUNNING` under the caller's current, unexpired lease. Rewire its current neighbors inside the transaction. | Return `LEASE_LOST` for an invalid lease. Reject a stale node or invalid rewiring without changing the graph. |
| Ordinary Worker delivery | Check the live lease, task state and assigned code bases at receipt. Verify against the latest integration snapshot under Section 3.3. | Reject stale leases. Apply normal retry rules to integration failures. |

**Repository checks.** The Master binds the commits of the repositories supplied as decision inputs, including read-only contracts. It compares those IDs with the current snapshot in SQLite. A change anywhere in a bound repository invalidates the proposal, even if it only changed an unrelated file. Other repositories can advance independently. For example, if the backend parameter changes from `q` to `title` while the Planner reads the old contract, the Master rejects the old plan even if no referenced task changed.

**Node checks.** The Maintainer identifies the tasks it relied on, including ones it proposes keeping. If it would delete B as a duplicate of A, the Master checks both versions. A transition of A to `FAILED` invalidates the whole batch even if B and the graph version are unchanged. Unrelated execution state changes do not invalidate the proposal.

The first release uses one node counter. Even a normal claim of a referenced prerequisite changes `PENDING` to `RUNNING` and forces a fresh plan. A renewal does not. This conservative rule avoids maintaining separate definition and execution counters.

Suppose the Maintainer and Planner start at graph version V100. A Worker splits a task on an unrelated branch, producing V101. The maintenance proposal expires. If the Planner's requirement, task and repository inputs still match, its batch can commit and advance V101 to V102. Conversely, even at V100, the Maintainer cannot add a prerequisite to D after D has been claimed.

## 3. RPC contracts

The service exposes **four task RPCs and one lease RPC**. All five are unary gRPC calls. The Protobuf service outline below omits message definitions.

```protobuf
service MasterService {
  rpc AddTask(AddTaskRequest) returns (AddTaskResponse);
  rpc DeleteTask(DeleteTaskRequest) returns (DeleteTaskResponse);
  rpc ClaimTask(ClaimTaskRequest) returns (ClaimTaskResponse);
  rpc DeliverTask(DeliverTaskRequest) returns (DeliverTaskResponse);
  rpc RenewLease(RenewLeaseRequest) returns (RenewLeaseResponse);
}
```

Every request carries `project_id` and `request_id`. The Master derives the caller from the authenticated connection. Project administrators add and delete tasks. Enrolled Slaves claim work, renew their own leases and deliver their results. The Master handles Planner and Maintainer proposals internally.

| Method | Additional request fields | Successful response |
| --- | --- | --- |
| `AddTask` | `spec` including requirement references and acceptance criteria, `depends_on` | New `task_id` and state |
| `DeleteTask` | `task_id` | `task_id` and `DELETED` |
| `ClaimTask` | No task ID required | Assignment and lease, or a reason why no task is available |
| `DeliverTask` | `task_id`, `lease_id`, `outcome` and work products, failure details or a replacement subgraph | Receipt and status, plus the ID mapping for a successful split |
| `RenewLease` | `task_id`, `lease_id` | Current `lease_id` and updated `expires_at` |

### Request identity and replay

Use one `request_id` per logical call. Resend the same payload and ID after a timeout. Use a new ID for each new poll, heartbeat or corrected proposal. The Master looks up `(project_id, caller_id, method, request_id)` and compares the request content before evaluating current task state. Different content under the same key returns `REQUEST_CONFLICT` and preserves the original receipt.

SQLite stores the request fingerprint and result before the Master replies. A state change and its receipt commit together. A deterministic business rejection commits its receipt without applying the rejected operation. A transient system error before commit leaves no final receipt. If the commit outcome is uncertain, retry with the same ID so the Master can look it up.

| Original result | Replay behavior |
| --- | --- |
| Task created or deleted, split accepted, or deterministic business rejection | Return the recorded result, including any original IDs or rejection reason, even if the graph has since changed |
| `WAIT`, `BLOCKED` or `COMPLETE` | Return the recorded response. A fresh poll needs a new ID. |
| New or reused assignment, or successful renewal | If that lease is still current and live, return the same binding and current expiry without extending it. Otherwise return `LEASE_LOST`. Never allocate a new lease on replay. |
| Accepted work delivery | Return the original `delivery_id` and the latest status of that delivery, even though its lease has ended |

A rejected deletion illustrates why the receipt matters. If D prevented removal of A, retrying the same request after D is gone still returns the original conflict. The administrator uses a new request ID to ask for a fresh decision.

### 3.1 What a Worker receives

An assignment has two parts.

- **Task specification.** The Planner, a splitting Worker or an administrator supplies the objective, requirement references, per-repository scope, exclusions, acceptance criteria, verification commands and deliverables. The Master applies the same completeness checks to initial tasks and subtasks and reports missing fields.
- **Attempt context.** The Master pins the current integration snapshot, supplies each relevant repository URL and base commit, and adds the lease and previous failure reason. It builds `inputs` from the change summaries and file paths in direct prerequisites' accepted deliveries. Retries preserve the original goal and acceptance criteria.

The `requirements` array pairs each requirement ID with its version. Each entry in `acceptance` has a stable ID unique within the task, a testable condition and a `covers` list. In an initial plan, an `AddTask` request or a returned assignment, `covers` names the original versioned requirement criteria. The Master checks these references against the declared versions. An initial plan must account for every required criterion of the version being planned. Section 3.4 describes how a Worker maps new criteria to the task it is splitting.

This single-repository assignment for B uses commit A1 of `backend` from snapshot S1.

```json
{
  "status": "ASSIGNED",
  "project_id": "library",
  "task_id": "B",
  "lease_id": "B-1",
  "expires_at": "2026-12-29T10:05:00Z",
  "repository": "https://git.example.org/team/library-backend.git",
  "base_revision": "A1",
  "spec": {
    "title": "Implement the book search API",
    "goal": "Implement GET /books?q=term per api/books.yaml using substring matching on titles.",
    "requirements": [{"id": "R1", "version": 1}],
    "scope": ["backend/books/", "backend/tests/test_books.py"],
    "non_goals": ["Do not change the API contract or the frontend."],
    "acceptance": [
      {
        "id": "AC1",
        "text": "Given only Sea Breeze and Mountain Path, a query for Sea returns only Sea Breeze.",
        "covers": ["R1@1/match"]
      },
      {
        "id": "AC2",
        "text": "A query with no matches returns HTTP 200 and an empty array.",
        "covers": ["R1@1/empty"]
      },
      {
        "id": "AC3",
        "text": "A missing or whitespace-only q returns HTTP 400.",
        "covers": ["R1@1/invalid"]
      }
    ],
    "checks": ["python -m pytest backend/tests/test_books.py"],
    "deliverables": ["Git commits for the implementation and tests", "Change summary", "Test results"]
  },
  "inputs": [
    {
      "task_id": "A",
      "summary": "Search returns an array of objects with id and title fields.",
      "path": "api/books.yaml"
    }
  ],
  "last_failure": null
}
```

For a multi-repository task, the Master takes all base commits from the same snapshot and identifies the repository for each path. C reads the backend contract but can change only the frontend.

| Repository | Base in S1 | Scope |
| --- | --- | --- |
| `backend` | A1 | Read-only access to `api/books.yaml` |
| `frontend` | F0 | Edit the search page and its tests |

The Slave prepares a separate working directory for each repository, checks out the pinned commits and gives a fresh Worker the assignment and upstream material. If the existing contract conflicts with the acceptance criteria, the Worker preserves the contract and reports the specific conflict as a failed attempt.

### 3.2 Claiming work and renewing a lease

The Master serializes `ClaimTask` for each project under Section 2.3.

1. Resolve replays, then reclaim expired leases. If this Slave already holds a valid lease in this project, persist the new request ID's binding to that lease before returning the original assignment and current expiry. This does not extend the lease or start another attempt.
2. Inspect the head of `ReadyQueue` without removing it. Pin the repository bases from the current snapshot. If the queue is empty, use the table below.
3. Generate a unique `lease_id`. In one SQLite transaction, set the task to `RUNNING` and bind its post-transition node version to the lease. Save the holder, expiry, bases, complete assignment and request receipt.
4. After commit, dequeue the node, update memory and return the assignment. If the transaction fails, leave the node at the head. Execution, uploads and tests occur outside the transaction.

For a fresh claim, return the first matching result in this order. An empty queue never triggers maintenance. A future periodic maintenance run alone does not count as scheduled progress.

| Result | Condition | Slave action |
| --- | --- | --- |
| `ASSIGNED` | The Slave holds a valid assignment or a ready task can be leased | Run the assigned task under that lease |
| `WAIT` | Execution, verification, planning or maintenance is active, or automatic work such as a planning retry is scheduled | Wait `retry_after_ms` and poll with a new ID |
| `COMPLETE` | Every current task is `DONE` and every current requirement version is `SATISFIED`. Exclude `DELETED` and `REPLACED` history. | End this work cycle |
| `BLOCKED` | All remaining cases, including exhausted attempts, `PLAN_FAILED`, a pending user decision or an unmet criterion with no work left to cover it | Report the reason and relevant task or requirement IDs. After intervention, poll with a new ID. |

#### RenewLease

The Slave calls `RenewLease` while it is responsible for an active attempt. A five-minute lease renewed once per minute is one example. A brief disconnect leaves the lease intact until its deadline. After reconnecting, the same Slave can renew directly with its task and lease IDs.

Renewal, expiry reclamation and delivery share the project writer. After checking for a replay, the Master verifies the caller, `RUNNING` state, current lease ID and `now < expires_at` in a SQLite transaction using the Master's clock. It sets the deadline to the later of the current expiry and `now + lease_duration`. It commits the deadline and receipt, updates memory, then replies. The graph version, node version and attempt count stay unchanged.

At or after the deadline, an old lease cannot be renewed. A late renewal or replay of a claim for an expired assignment returns `LEASE_LOST`. The Slave stops that attempt and uses a new request ID to claim again. Replaying a successful renewal never extends the deadline a second time.

### 3.3 Delivering execution results

The Slave pushes changes to a separate branch per repository and attempt. It supplies the base and result commits for each changed repository. Unchanged repositories retain their latest accepted commits during integration. This is B's single-repository submission.

```json
{
  "project_id": "library",
  "request_id": "deliver-B-1",
  "task_id": "B",
  "lease_id": "B-1",
  "outcome": "SUCCESS",
  "base_revision": "A1",
  "result_revision": "B1",
  "summary": "Implemented substring search and tests for no matches and invalid queries.",
  "checks": [
    {"command": "python -m pytest backend/tests/test_books.py", "exit_code": 0}
  ]
}
```

Delivery has two phases.

1. **Receipt.** The Master checks the caller, task, active lease and assigned bases, verifies that the result commits are readable and pins them durably. In the transaction it rechecks the lease, records the delivery and receipt, moves the task to `VERIFYING` and ends the lease. It returns `{"delivery_id":"d-B-1","status":"VERIFYING"}`. The Slave can claim again immediately.
2. **Verification.** The Master serializes integrations per project. It checks the base and allowed paths in each repository, applies changes to the latest snapshot and verifies the combined result in isolation. It retains the latest commits in untouched repositories. After all checks pass, it durably saves the candidate commits first. One SQLite transaction then publishes the complete snapshot, marks the task `DONE` and records the verification receipt and version-specific evidence. Failure in any repository leaves the whole snapshot unchanged.

A replay returns the original delivery ID and the attempt's latest status. A passing receipt identifies the accepted project snapshot as `integrated_revision`. A failed receipt includes the reason and whether a retry was scheduled. One delivery creates at most one record. The Slave never renews a lease during verification.

If the Worker cannot finish, the Slave submits `outcome=FAILURE` with a `reason` and available test results. The Master records the failure, ends the attempt and applies the retry rules without integrating code.

### 3.4 Delivering a split

The Slave sends one `DeliverTask` request with `outcome=SPLIT`, the original task ID, its lease and the entire proposed subgraph. Each child has a temporary ID unique within the request, a complete specification including requirement versions, and a list of internal prerequisite IDs. The Master uses the version bound to the lease to build a `ReplaceNode` operation. The Slave never needs the global graph version or a sequence of `AddTask` and `DeleteTask` calls.

1. **Check execution rights.** Handle replays first. A new request must come from the holder of the current unexpired lease on a `RUNNING` task. Only one of a split, success or failure can end the attempt.
2. **Check the proposal.** Reject an empty graph, duplicate temporary IDs, external dependency references and changes beyond the original repositories or write scope. Apply the coverage rules below.
3. **Replace atomically.** Recheck the original node version and lease in the transaction. Assign permanent IDs, rewire against the current predecessors and successors under Section 2.4 and validate the final DAG. Mark the original `REPLACED` and end its lease. Commit the new nodes, edges, coverage links, old-to-new mapping, versions and receipt together. Publish memory, then return `REPLACED` and the temporary-to-permanent ID mapping. The Slave can claim again immediately.

**Coverage rules.** Each child uses only requirement versions from its parent. Together the children must include all of them. In a split proposal, each child criterion's `covers` list refers to acceptance IDs in the immediate parent's fixed specification. The union must equal the full set of parent acceptance IDs. Each child must carry the requirement versions associated with the criteria it takes on. Unknown IDs, missing criteria and mismatched requirement versions reject the entire batch.

For B, X can cover `AC1`, Y can cover `AC2` and Z can cover `AC3`. For a task shared by R1 and R2, omitting a required R2 criterion invalidates the split even if all R1 criteria are covered. The Master stores the parent-to-child links and resolves them back to the original versioned criteria for the next assignment. This also works if X is split again.

A split passes only a **declaration check**. It creates no verification evidence and never advances the integration snapshot. When multiple children contribute to a criterion, all required contributions must pass. A removed contribution leaves a gap until its responsibility is reassigned and verified. Children cannot depend on changes left in the original Worker's working directory.

A rejected proposal or transaction rollback leaves the graph and queue intact. While the lease is valid, the Slave may submit a corrected proposal with a new request ID. If the original commit succeeded but its response was lost, resending that request returns the same ID mapping.

## 4. Failure handling and recovery

### 4.1 Retrying work and rejecting stale attempts

Suppose Slave 1 claims B under lease `B-1` and disconnects. After expiry, Slave 2 claims B under `B-2`. Even if Slave 1 reconnects and submits first, the Master returns `LEASE_LOST` and accepts only the current attempt. Separate branches isolate the old work from Slave 2's checkout and the integration snapshot.

On execution failure, lease expiry, merge conflict or failed verification, the Master records the reason. If attempts remain, the node returns to `PENDING`. The next attempt starts from the latest integration snapshot and receives `last_failure`. Once the budget is exhausted, the task enters `FAILED`. For example, a project may allow three attempts per task. RPC replays never consume another attempt. Planning uses its own budgets from Section 1.4.

The four task RPCs provide no edit or reset operation. To correct a bad specification, the administrator can delete affected unfinished tasks from the leaves inward and recreate them in dependency order with their requirement links. For work already accepted, add a corrective task and retain the original delivery history.

### 4.2 Master restart

Before accepting new claims, the Master restores the project from SQLite and the Git commits referenced by committed records.

1. Load repositories, integration snapshot, requirement history, planning state, criterion links, evidence and adopted proposals. Restore all three counters, attempts, leases, replacement mappings, delivery records and request receipts. Build both graph indexes, excluding `DELETED` and `REPLACED` nodes and their historical edges.
2. Retain valid `RUNNING` leases using the **last committed expiry**. Process expired leases under the retry rules and persist those decisions.
3. Recompute each node's `Remaining` from prerequisite states. Insert each eligible node into `ReadyQueue` once in original creation order.
4. Resume `VERIFYING` work, restore the maintenance timer and schedule unfinished planning with the saved retry budgets. An interrupted `PLANNING` invocation without an adopted result can be scheduled again. Keep `PLAN_FAILED` stopped. Make these decisions visible to the empty-queue check before opening claims.

| Interruption point | Recovery action |
| --- | --- |
| Maintenance proposal has not committed | Keep the graph unchanged. Reassess at the next scheduled run. |
| Planning batch has not committed | No partial nodes or edges are visible. Resume only eligible current versions. |
| Planning or maintenance committed before the memory update | Rebuild from the complete graph and adoption records. Do not apply the proposal twice. |
| Claim committed but the response was lost | Replay the live assignment. Return `LEASE_LOST` if the original lease has ended. |
| Renewal committed before the reply | Use the new deadline. A replay cannot extend it again. |
| Split interrupted before commit | Preserve the original node, edges and lease deadline. No partial subgraph survives. |
| Split committed before the memory update or reply | Rebuild the replacement graph and queue. Replay the saved ID mapping. |
| Delivery received and verification unfinished | Resume from `VERIFYING` without requiring the Slave to execute again. |
| Candidate commits saved before the snapshot transaction committed | Reintegrate and verify against the latest committed snapshot. |
| Snapshot and `DONE` committed but the response was lost | Return the existing delivery receipt without reintegrating. |

No agent session needs to survive a restart. Restored work must still pass the version and operation checks in Section 2.6.

## 5. First-release acceptance scenarios

### 5.1 Planning, maintenance and concurrency

| Scenario | Expected result |
| --- | --- |
| First clear requirement arrives on an empty graph | Start the Planner immediately. Return `WAIT` during planning without waiting for maintenance. |
| Several requirement edits, deliveries and empty polls occur between maintenance runs | None starts the Maintainer. The timer starts one whole-graph review when due. |
| Planner proposes two independent roots | Both enter the queue and two Slaves can claim them in parallel. |
| Maintainer adds unfinished C as a prerequisite of ready D, which has successors | Preserve D's ID and successors. Remove D from the queue until C passes, then enqueue it once. |
| D is claimed after maintenance reads the graph, with the same graph version | D's state and node version invalidate the entire proposal. Preserve the assignment and lease. |
| Maintainer keeps A and removes duplicate B, but A becomes `FAILED` | Reject the batch even if the graph and B's version are unchanged. Keep B. |
| One edge in a maintenance batch is valid and the other creates a cycle | Write neither edge. Preserve graph and node versions, counts and queue. |
| An unrelated branch splits first | Reject stale global maintenance. Allow the Planner to commit if its inputs match, incrementing the current graph version once. |
| A requirement changes or a referenced task is replaced during planning | Discard the stale proposal and plan using the current context. |
| A referenced task is claimed during planning | Its node version invalidates the old proposal. Renewal alone does not invalidate it. |
| Backend contract changes from `q` to `title` during planning or a review using that contract | Reject the stale batch even if the referenced tasks are unchanged. A change only in an unreferenced repository does not trigger this check. |
| A claim races a planning transaction, or the Master exits before commit | No new task is claimable before commit. Rollback leaves no nodes or edges. Success publishes the entire graph change with one increment. |
| Restart after a plan commits but before memory publication | Restore the full batch. Replaying it creates no extra tasks or version increment. |
| Two planning failures, a restart and a third invalid or failed invocation | Preserve the budget, record `PLAN_FAILED` and publish no partial graph. A further restart does not retry automatically. |
| Three consecutive planning conflicts | Back off and refresh between attempts. Stop in `PLAN_FAILED` on the third conflict. Explicit retry reopens only the failed current version. |
| A shared R1 v1 and R2 v1 task passes after R1 changes to v2 | Retain evidence for both original versions. Plan the R1 delta and require verification against v2 before marking it satisfied. |

### 5.2 Splits, delivery and integration

| Scenario | Expected result |
| --- | --- |
| A fresh Worker splits a task covering R1 and R2 using only the assignment | Preserve both versioned links. Reject an omitted criterion, foreign criterion or substituted requirement version atomically. |
| A split declares full coverage but a required child fails verification | The split provides no evidence. The affected criterion remains unmet. |
| B's lease is renewed and a new successor E is added while B runs | B's version is unchanged by renewal. All exits of the replacement connect to E, preserving E's other prerequisites. |
| B splits as in Section 2.4 while C runs | X and Z are ready, Y waits for X, D waits for Y, Z and C. B leaves scheduling and the code snapshot is unchanged. |
| X is split again | Rewire X's prerequisites and successors to the new entries and exits. Retain coverage links. Neither B nor X participates in scheduling or completion. |
| Subgraph contains a cycle or unknown reference | Reject the whole replacement and preserve the graph and valid lease. |
| Split and code delivery race | Only the first successful commit can end the attempt. The old lease cannot change the task afterward. |
| Master restarts after replacement and the Slave repeats the split | Return identical task IDs. Create no duplicate tasks, queue entries or graph increment. |
| A task changes two repositories and one fails verification | Neither snapshot entry changes. Successors keep waiting. |
| B and C run in parallel, B passes first and C fails against the latest backend | C retries with B1 and the failure reason. D remains unavailable until C passes. |
| A stale delivery arrives during a newer attempt | Reject it without changing the new lease or the integration snapshot. |
| Master restarts after receipt and the Slave repeats delivery | Recover the same delivery ID and latest status. Advance the snapshot at most once. |
| Restart after B passes while C runs, then replay B's delivery | D's restored count stays at 1. When C passes, enqueue D exactly once. |

### 5.3 Claims, leases and replay

| Scenario | Expected result |
| --- | --- |
| Two Slaves race for a single ready task | One receives a valid lease. The other receives `WAIT`. |
| Retry the same `AddTask` after a timeout, then repeat a claim | Create one task and return the same attempt's assignment on replay. |
| Deletion of A races creation of a task depending on A | At most one succeeds. No dangling dependency remains. |
| Claim transaction rolls back | The head remains `PENDING` and can be claimed next. |
| SQLite commits a claim and the Master exits before dequeue | Restore the live `RUNNING` task without putting it back in the queue. |
| A prerequisite exhausts its retries and all other work stops | Return `BLOCKED` with the failed task ID and reason. |
| Delete the last pending leaf for an unmet requirement, then restart | With no work scheduled, return `BLOCKED` before and after restart. A fresh claim after adding a ready replacement returns `ASSIGNED`. |
| A planning retry is scheduled, then the failed version exhausts its budget | Return `WAIT` during backoff and `BLOCKED` with the planning reason when no automatic work remains. |
| All current tasks pass and all current versions have complete evidence | Return `COMPLETE` without waiting for the next maintenance period. |
| Renew several times and restart after the initial deadline but before the last committed deadline | Preserve the original lease. A rolled-back renewal produces no success receipt or extended deadline. |
| A heartbeat races expiry reclamation | Serialize both operations. At the deadline or later, an expired lease cannot be revived. |
| A renewal reply is lost and the same heartbeat is retried | Return the live deadline without another extension or version increment. |
| A new claim ID reuses an active lease, the response is lost and the request is replayed after restart | Return the original assignment while live. After expiry return `LEASE_LOST` even with another task ready. |
| Retry a rejected deletion after its blocking successor is removed | Return the recorded refusal. Only a new request ID can obtain a new decision. |
| Retry a `WAIT` response after work becomes ready | Replay `WAIT`. A fresh poll can claim the work. |
| Reuse a request ID with different content, or retry after a transient failure before commit | Reject changed content under a recorded key with `REQUEST_CONFLICT`. An uncommitted request can be retried unchanged. |
