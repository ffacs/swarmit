# Swarmit system design

> Design draft for the first release

Swarmit is a general-purpose framework for coordinating AI agents around a shared goal. The Master manages scheduling and durable state. Each Worker decides how to carry out its task and when the work is complete.

One **Master** owns each project's requirements, task graph and recorded results. The Master is a stateful Go program. It runs three kinds of stateless agents, directly or through a Slave.

- The **Planner** turns a new requirement or a new version of one into an initial set of tasks.
- A **Worker** executes a claimed task or replaces it with a subgraph of smaller tasks.
- The **Maintainer** reviews the whole graph on a schedule and proposes corrections.

## 1. How work moves through the system

```text
User submits a requirement  ──▶ Master ──▶ Planner    ──▶ initial or incremental plan
Maintenance timer fires     ──▶ Master ──▶ Maintainer ──▶ proposed graph changes

Project administrator ── AddTask / DeleteTask ──────────────────▶ Master
Slave 1..N            ⇄ ClaimTask / RenewLease / DeliverTask ⇄ Master
    └── starts a fresh Worker for each assignment
```

Each project has one writer. The Master supplies the agents' inputs and checks that the facts behind each proposal still hold at commit time. A batch of graph changes takes effect in full or leaves the graph unchanged. Other tasks can be claimed and delivered while agents prepare their proposals.

An idle Slave requests work without choosing a task. It holds at most one active lease per project. It prepares the assigned artifacts, starts a Worker, renews the lease and delivers the result. The Master records the result and makes newly ready tasks available.

**The Worker owns task completion.** It returns `SUCCESS` with its outputs, reports `FAILURE` with a reason, or proposes a `SPLIT`. The Master validates the request format, caller, lease, permissions and versions. Committing a valid `SUCCESS` stores the outputs and moves the task directly from `RUNNING` to `DONE`.

The **task graph** determines what can run next and routes each node's committed `outputs` to its direct successors as `inputs`. The **integration snapshot** records the published revisions of shared artifacts. A task can pass JSON results to its successors without changing any shared artifact.

### 1.1 Technology stack

| Component | Technology | Responsibility |
| --- | --- | --- |
| Executable and CLI | Go, Cobra | Ship one `swarmit` binary with Master, Slave and administration subcommands |
| Communication | gRPC, Protobuf | Define typed RPCs and carry arbitrary JSON payloads, inputs and outputs |
| Scheduling | In-memory Go DAG, `ReadyQueue` | Track dependencies and select the next ready task |
| Durable state | SQLite | Store projects, requirement versions, graph state, attempts, leases, input references, deliveries, receipts and integration snapshots |
| Shared artifacts | Versioned files or Git commits | Isolate attempts and preserve the exact inputs and outputs of each delivery |
| Agent execution | Go `os/exec` | Run local agent processes through the same `Agent` interface |
| Logging | Go `log/slog` | Associate structured logs with a project, task and attempt |

### 1.2 Projects, requirements and tasks

The Master scopes all state by `project_id`.

| Object | Meaning |
| --- | --- |
| Requirement | A user goal with a stable ID, revision history and a planning state for each version. |
| Task | A graph node with a unique ID, direct prerequisites and a project-defined JSON payload. It can be claimed and executed independently. |
| Artifact | A named, versioned input or output shared across tasks, such as a survey dataset, a report or a Git repository. |
| Delivery | A record of an attempt's outcome, including any JSON outputs, artifact revisions or failure reason. |

An integration snapshot maps artifact IDs to published revisions. A project can start with source material or an empty snapshot. New revisions become visible when the delivery commits. The Master pins revisions for each attempt so any machine can retrieve the assigned material.

#### Task envelope and payload

The **envelope** contains the fields Swarmit uses to coordinate work. The **payload** describes the work itself. A Planner, a splitting Worker or an administrator supplies the following fields when creating a task.

| Field | Meaning |
| --- | --- |
| `depends_on` | Direct prerequisite IDs. A split proposal lists only local IDs. The Master adds the original task's direct prerequisites to each entry when it commits the split. |
| `payload` | Any single JSON value describing the work and its context. The Worker interprets it according to the project. |
| `scope` (optional) | Allowed reads and writes on shared artifacts. Omission grants no artifact access. |

The Master assigns `task_id` and manages state, versions and leases. It validates the envelope and JSON syntax. A string, an array, an object, a number, a boolean or explicit `null` is valid. A missing payload or malformed JSON fails validation. The framework requires no fields inside the payload. Even names such as `depends_on`, `scope` and `status` inside it have no effect on scheduling, permissions or task state.

#### Passing results between tasks

| Field | Supplied by | Meaning |
| --- | --- | --- |
| `payload` | Task author at creation | Instructions and known context, unchanged across attempts |
| `inputs` | Master at claim | Map from each direct prerequisite's permanent task ID to its committed `outputs`. A root receives `{}`. |
| `outputs` | Worker on successful delivery | One project-defined JSON value. The value becomes visible to successors at commit. |

In `A → C ← B`, the Master sets `C.inputs["A"] = A.outputs` and `C.inputs["B"] = B.outputs`. Keeping the two values separate preserves their source even if both contain a field named `count`. The Master forwards only direct results. A Worker that needs to pass a value further includes it in its own outputs.

Small results such as translations can travel entirely as JSON. For large files or repositories, use `artifacts` for versioned storage and refer to the artifact by name in `outputs`. The consumer's own `scope` controls access. The Master pins the permitted revisions at claim time.

#### Requirement versions and planning

Editing a requirement creates a new `requirement_version`. The Master records the plan associated with each version so it can avoid duplicate planning and trace how tasks entered the graph.

| Planning state | Meaning |
| --- | --- |
| `PENDING_PLAN` | The Master has scheduled planning, including a retry after backoff |
| `PLANNING` | A Planner invocation is in progress |
| `PLAN_FAILED` | Automatic planning has stopped. The administrator can explicitly retry this version. |
| `PLANNED` | The Master committed the plan for this version |

For example, a user first requests a count of respondents per signup step and later asks for a brief with quotes. The Planner can reuse the counting task, add quote selection and make the writer depend on both. A running task keeps its lease and original payload. Its outputs become available to the writer when it reaches `DONE`.


### 1.3 Stateless agent calls

Each invocation receives its role, system prompt, context and available tools. A process may keep temporary context while it runs. The Master must be able to reconstruct the next invocation from durable records and pinned artifact revisions. All roles can use the same implementation.

| Role | Inputs | Output for the Master |
| --- | --- | --- |
| Planner | Current requirement version, changes since the preceding version, existing tasks, dependencies, outputs and relevant artifact revisions | A plan with task payloads, dependencies and any artifact permissions needed |
| Worker | Task payload, upstream inputs, permitted artifact revisions and any previous failure reason | JSON outputs and any artifact changes, a failure reason or a complete replacement subgraph |
| Maintainer | The project's full graph, requirement history, relevant artifacts, execution state and deliveries | Proposed task and dependency changes and the records each decision relies on |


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
2. The Planner returns all tasks and dependencies in one proposal. For a revised requirement, it plans only the remaining work. It can depend on existing tasks but cannot split them. The Master applies the `AddTask` validation rules and commits the batch and `PLANNED` state together. Each requirement version can have at most one committed plan. Only then can newly ready tasks be claimed. Administrators may also add tasks manually.
3. The Slave starts a Worker after claiming a task. The Worker reads the payload, inputs and any permitted artifacts, then executes or splits the task. Any idle Slave can claim a ready subtask. Its Worker can split it again.

**Planning failures.** The Master persists the planning state, failure counts, last error and next retry time per requirement version. Process errors, timeouts and invalid plans such as cyclic graphs share one budget of three attempts, including the first. A failed attempt records the reason for the next invocation without publishing any part of the plan.

Optimistic concurrency conflicts use a separate counter. The Master refreshes the input and retries after backoff. Three consecutive conflicts or exhaustion of the execution and validation budget move that version to `PLAN_FAILED`. A non-conflict result resets only the consecutive conflict count. If a newer requirement version supersedes the input, discard the old proposal and schedule only the current version. Already accepted plans are reused.

The administrator can explicitly restart planning for a failed current version through the Master's administration interface. This resets both counters and returns the version to `PENDING_PLAN` while preserving its failure history. Restarting the Master alone never resets a budget.

### 1.5 Periodic maintenance

**Only the maintenance timer starts the Maintainer.** Project creation, requirement edits, claims, deliveries and an empty queue do not trigger it. Each run examines the whole project.

The Maintainer looks for missing, duplicate or obsolete tasks, unnecessary or missing dependencies and successors blocked by failures. It proposes changes to nodes and edges, then exits. Initial planning belongs to the Planner and decomposition to the Worker holding the lease. The Master refers incompatible requirements to the user for a decision.


The Master submits each maintenance proposal as one batch. If the graph version or a decision prerequisite has changed, it discards the whole proposal and waits for the next maintenance period. Ready work remains claimable throughout the review.

## 2. The task graph

The task graph is a directed acyclic graph (DAG). An edge `A → B` makes B wait until A reaches `DONE`. B receives A's recorded outputs when claimed. Independent tasks can run in parallel.

### Survey brief

The `survey` project starts with a raw export of signup feedback. Two Workers use the prepared responses to produce a counts table and a set of quotes in parallel.

| Task | Direct prerequisites | What the assigned Worker does |
| --- | --- | --- |
| Prepare responses | None | Preserve each response's source ID, respondent ID, signup step and original wording |
| Count by step | Prepare responses | Count each respondent once per signup step |
| Select quotes | Prepare responses | Select verbatim quotes with source IDs |
| Write brief | Count by step, Select quotes | Write a brief using the counts and cited quotes |

If the counts arrive first, quote selection can continue using its own input references. Once both tasks reach `DONE`, the writer receives both results in `inputs`. The survey workflow finishes when the writer's successful delivery commits.


### Cross-repository software development

The `library` project has two Git repositories, `backend` and `frontend`. A defines the API contract for title search and B implements it in the backend. C reads the contract and builds the frontend. D packages the two revisions into a runnable demo.

```text
                       ┌──▶ B  Implement search ──┐
A  Define the API ─────┤                          ├──▶ D  Package the demo
                       └──▶ C  Build the page ────┘
```

Here each artifact is a repository. S0 through S3 identify snapshots. A1, B1 and C1 stand for commit IDs.

| Event | Master action | Snapshot (backend, frontend) |
| --- | --- | --- |
| Start | Only A is ready | S0 = (B0, F0) |
| A finishes | Two Slaves claim B and C from S1 | S1 = (A1, F0) |
| B finishes first | C keeps running and D waits for C | S2 = (B1, F0) |
| C finishes | Publish the changed frontend revision, retain B1 and release D | S3 = (B1, C1) |
| D is claimed | The Slave checks out B1 and C1 together | S3 = (B1, C1) |

The graph determines **when** D can start. The snapshot determines **which revisions** D sees. The following examples use A through D to illustrate graph changes.

### 2.1 Adding tasks, changing dependencies and deleting tasks

- **Add a task.** Supply `depends_on` and `payload`, plus `scope` if the task needs shared artifacts. The Master checks that referenced artifacts and prerequisites belong to the same project. A deleted or replaced node cannot be used as a prerequisite. `AddTask` refers to existing nodes. A planning batch may also refer to nodes created in that batch.
- **Change dependencies.** The Maintainer may propose adding or removing incoming edges only for a `PENDING` target, even if it has successors. Preserve the target's ID, payload, scope and unrelated edges. Section 2.4 defines the separate rewiring rules for splits.
- **Delete a task.** Only a `PENDING` or `FAILED` leaf can be deleted. Keep the record for history and remove it from scheduling. If active successors exist, reject the deletion and return their IDs. Never silently drop their prerequisites or count deletion as successful execution.
- **Resolve races.** Adding a successor to A and deleting A are serialized. If addition wins, deletion reports the dependency conflict. If deletion wins, addition reports a missing prerequisite. Claims and deletions use the same serialization rule.

A task with no prerequisites in the committed graph is a root. Multiple roots are allowed and enter the queue immediately. In the example A is a root. B becomes ready after A reaches `DONE` and keeps its dependency on A.

An administrator who wants to remove C before B and C are assigned must first delete D, which depends on C. If the project still needs a demo package, the administrator can recreate it with the revised scope and dependencies.

Suppose D depends only on B and the Maintainer finds it also needs C. Adding `C → D` preserves D and its successors. If C is unfinished, D leaves the ready queue. If D has already been claimed, the whole maintenance batch is rejected and D's assignment remains intact.

### 2.2 Task states

| State | Meaning | Next action |
| --- | --- | --- |
| `PENDING` | Waiting for prerequisites or assignment | Claim to enter `RUNNING`, or delete an eligible leaf |
| `RUNNING` | A Slave holds the current lease | Commit `SUCCESS` to reach `DONE`, split into `REPLACED`, or evaluate retry eligibility on failure or expiry |
| `DONE` | The Worker's successful delivery and outputs are durable | Release this task's input references and satisfy this prerequisite for successors |
| `FAILED` | The retry budget is exhausted | Block successors until resolved. Eligible leaves can be deleted. |
| `REPLACED` | A subgraph has replaced the task | Keep its history and mapping. Never reschedule it or count it as a successful delivery. |
| `DELETED` | The task was logically deleted | Keep its history outside scheduling |

A task can be claimed exactly when it is `PENDING` and every direct prerequisite is `DONE`. A root meets the dependency condition automatically.

### 2.3 In-memory DAG and SQLite persistence

The Master reconstructs a project's graph from two SQLite tables filtered by `project_id`.

| Table | Contents | Example |
| --- | --- | --- |
| `tasks` | Task ID, creation order, payload bytes, scope, state, node version and references to attempts | D is the demo packaging task in `PENDING` |
| `dependencies` | One row per direct dependency, unique on `(task_id, depends_on)` within a project | `(D, B)` and `(D, C)` mean D depends on B and C |

The Master indexes nodes by task ID in memory. Each node holds its task data, direct prerequisites (`Dependencies`), direct successors (`Dependents`) and the number of direct prerequisites that have not reached `DONE` (`Remaining`).

Each project has a `ReadyQueue` ordered by task creation order. It contains exactly one entry for each node satisfying `status == PENDING && Remaining == 0`. Reading the head takes O(1) time. A claim needs neither a graph scan nor a series of dependency queries.

| Event | In-memory update after SQLite commits |
| --- | --- |
| Task added or dependencies changed | Update both edge indexes from the final batch, recompute affected counts, enqueue newly ready tasks and remove those no longer ready |
| Successful claim | Dequeue the head and mark the node `RUNNING` |
| Successful delivery committed | Only on the first transition to `DONE`, decrement each direct successor's `Remaining` and enqueue newly ready successors |
| Subgraph replacement | Replace the original node, index internal and inherited edges in both directions, recompute counts for new nodes and former direct successors, then update the queue |
| Execution failure, expiry or artifact conflict | Requeue retryable tasks as `PENDING` in original creation order. Mark exhausted tasks `FAILED`. |
| Deletion | Remove the leaf from the queue and graph and remove backlinks from its prerequisites |

Initially D has `Remaining = 2`. Committing B's success reduces the count to 1. Committing C's success reduces it to 0. Replaying either delivery leaves the count unchanged.

The Master serializes state changes per project. **Commit SQLite first, then publish the in-memory state.** Finish updating the graph, indexes and queue before serving another claim or graph read. A rollback leaves memory unchanged. Both `Remaining` and `ReadyQueue` can be rebuilt from committed nodes and edges.

#### Input lifetime

**A task keeps its inputs until its successful delivery commits.** Suppose A feeds both C and D. The Master stores A's committed `outputs` once. C and D each hold a reference to that delivery. Finishing C releases only C's reference. D can still run or retry, even after a restart.

At claim time the Master stores a reference to the committed delivery under `(project_id, consumer_task_id, producer_task_id)` in SQLite. It expands these references into JSON for the Worker. Retries reuse them. If maintenance changes a pending task's dependencies, the next assignment includes only current prerequisites. The Master retains earlier references until the consumer finishes.

| Consumer event | What happens to its input references |
| --- | --- |
| Claim, renewal or uncommitted `SUCCESS` | Keep them through execution and until the delivery transaction commits. |
| Failure, expiry, retry or restart | Keep them. Exhausting the retry budget does not establish completion. |
| `SUCCESS` committed | Commit the consumer's outputs, `DONE` and receipt together. Only after commit may the Master release its bindings and discard cached input values. |
| Split accepted | Each entry binds its own references at claim. Release the parent's separate references only once every child is `DONE` or its replacement has finished successfully. The parent remains `REPLACED`. |
| Logical deletion | Retain the unfinished task's references. Deleting a replacement branch also leaves the parent's references in place. |

Cleanup is idempotent. The Master can repeat it after a crash. It never removes dependency edges, delivery history or shared artifacts. A later task can still depend on a completed producer and read its committed outputs.

### 2.4 Replacing a claimed task with a subgraph

A Worker may split its current task into independently claimable tasks. Successful replacement ends the original lease and permanently removes the original task from scheduling. If the branches need to produce one combined result, the Worker includes a task that combines them.

**Each entry inherits all direct prerequisites of the task being split.** An entry has no prerequisites within the proposed subgraph. An exit has no successors within it. The Worker describes only the internal edges. The Master connects every original prerequisite to every entry and every exit to every current direct successor. Other children keep only their internal prerequisites.

All inherited prerequisites are already `DONE`, so every entry has `Remaining = 0`. At claim time, each entry gets its own [input references](#input-lifetime) to the same committed outputs the parent received, keyed by the original producers' IDs. If the parent was a root, its entries are roots and receive `{}`. Each split uses the current graph edges, including in nested splits. References retained from earlier attempts do not create dependencies.

Suppose A is `DONE` and C is still running. The Worker holding B divides the search API into X for title matching, Y for constructing normal and empty responses from X's results, and Z for rejecting missing or blank queries.

| Task | Direct prerequisites before | Direct prerequisites after |
| --- | --- | --- |
| B, search API | A | Retired with a replacement record |
| X, title matching | — | A |
| Y, response construction | — | X |
| Z, query validation | — | A |
| C, search page | A | A |
| D, demo packaging | B, C | Y, Z, C |

X and Z are entries. Y and Z are exits. The Master applies the following changes atomically.

1. Record B's direct prerequisites and successors, then retire B and remove `A → B` and `B → D`. Keep unrelated edges, including `A → C` and `C → D`.
2. Insert X, Y and Z with the internal edge `X → Y`. Add `A → X` and `A → Z`. X and Z enter the ready queue immediately. Y waits for X.
3. Add `Y → D` and `Z → D`. If B had no successors, the exits would be leaves.

For example, if A returns `{"contract":"api/books.yaml"}`, X and Z each receive that value in `inputs["A"]`. Their scopes must still permit reading the contract. Y receives only X's outputs and the pinned backend revision includes X's published implementation.

D's `Remaining` changes from 2 to 3. Only after Y, Z and C reach `DONE` can D enter the queue. D keeps its original payload, receives the outputs of its three current prerequisites and runs against the published backend and frontend revisions.

### 2.5 Atomic graph mutations

The Master represents a plan, a maintenance proposal or a Worker split as one internal `GraphMutation`. Individual administrator additions and deletions follow the same commit path.

```go
type GraphMutation struct {
    ProjectID            string
    BaseVersion          uint64
    ExpectedNodes        map[string]uint64
    ExpectedRequirements map[string]uint64
    ExpectedArtifacts    map[string]*string
    Operations           []Operation
}
```

| Field | Meaning |
| --- | --- |
| `ProjectID` | The single project affected by the batch |
| `BaseVersion` | Graph version when the Master prepared the context. Only maintenance requires a global match. |
| `ExpectedNodes` | Node versions for the targets and the other tasks the decision depends on |
| `ExpectedRequirements` | Requirement versions used to make the decision |
| `ExpectedArtifacts` | Artifact ID to the revision used in planning or maintenance. A `nil` value requires that the artifact still have no published revision. Omitted IDs are unconstrained. |
| `Operations` | Ordered `AddNode`, `RemoveNode`, `AddEdge`, `RemoveEdge` or `ReplaceNode` operations |

The Master takes a consistent view of the graph, requirements and integration snapshot when preparing an invocation. It retains those original versions and binds execution preconditions to the invocation or lease. Agent execution and artifact transfers run outside write transactions and do not hold the project write lock.

1. **Check for a replay first.** In the serialized project writer, open a short SQLite transaction. Check the request receipt from Section 3 or the adoption record for an internal proposal. Resolve a replay before testing current versions.
2. **Validate the whole batch.** Check versions, permissions, task states and any required lease. Simulate the operations against the current graph, resolving within-batch references. Check that every dependency resolves and the final graph is acyclic. A business rejection can commit only its receipt. No partial graph becomes visible.
3. **Commit once.** Persist nodes, edges, plan history, versions and the adoption record or receipt together. For a split, also end the lease and store the replacement mapping. On a transaction failure roll everything back. After commit, publish the complete in-memory update from Section 2.3 before acknowledging success.

### 2.6 Hybrid optimistic concurrency control

The Master stores three kinds of version counters in SQLite. The integration snapshot separately records the published revision of each artifact.

| Version | Increment rule |
| --- | --- |
| `graph_version` | Increment the current value once per committed batch that actually adds or removes nodes or edges. Rollbacks, replays, claims, renewals and ordinary deliveries leave it unchanged. |
| `requirement_version` | Increment when the user edits the requirement. Bind each plan to the version it was prepared for. |
| `node_version` | Increment on changes to task state or the direct prerequisite set. Adding only `C → D` increments D's version and leaves C's unchanged. Extending a lease alone changes neither. A task's payload and scope are fixed at creation. |

The Master checks each applicable precondition in the transaction that writes the result.

| Operation | Preconditions | On conflict |
| --- | --- | --- |
| Maintainer proposal | `graph_version == BaseVersion`, all decision inputs still match and the targets still allow the operations | Discard the batch and reconsider at the next scheduled run |
| Planner proposal | The requirement version is current and unplanned. Referenced tasks still exist with matching versions. Relevant artifact revisions still match. | Reuse an accepted plan if present. Otherwise follow the planning retry rules in Section 1.4. |
| Worker split | The original node still has its post-claim version and is `RUNNING` under the caller's current, unexpired lease. Read its direct prerequisites and current direct successors inside the transaction. | Return `LEASE_LOST` for an invalid lease. Reject a stale node or invalid rewiring without changing the graph. |
| Ordinary Worker delivery | Check the live lease, task state, assigned snapshot and bases of changed artifacts in the delivery transaction. | Reject stale leases. Apply normal retry rules to conflicting writes. |

**Artifact checks.** The Master compares the revisions used to make a decision, including read-only inputs, with the current snapshot in SQLite. If the Planner used the survey responses, replacing them invalidates its proposal. An unrelated artifact can advance independently. The check applies to the whole artifact. For Git, any newly published commit in a referenced repository invalidates the proposal, even if it changes an unrelated file.

**Node checks.** The Maintainer identifies the tasks it relied on, including ones it proposes keeping. If it would delete B as a duplicate of A, the Master checks both versions. A transition of A to `FAILED` invalidates the whole batch even if B and the graph version are unchanged. Unrelated execution state changes do not invalidate the proposal.

The first release uses one node counter. Even a normal claim of a referenced prerequisite changes `PENDING` to `RUNNING` and forces a fresh plan. A renewal does not. This conservative rule avoids maintaining separate definition and execution counters.

Suppose the Maintainer and Planner start at graph version V100. A Worker splits a task on an unrelated branch, producing V101. The maintenance proposal expires. If the Planner's requirement, task and artifact inputs still match, its batch can commit and advance V101 to V102. Conversely, even at V100, the Maintainer cannot add a prerequisite to D after D has been claimed.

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
| `AddTask` | `depends_on`, `payload` and optional `scope` | New `task_id` and state |
| `DeleteTask` | `task_id` | `task_id` and `DELETED` |
| `ClaimTask` | No task ID required | Assignment with `payload`, `inputs` and lease, or a reason why no task is available |
| `DeliverTask` | `task_id`, `lease_id`, `outcome` and either `outputs` with any artifact changes, failure details or a replacement subgraph | Receipt and status, plus the ID mapping for a successful split |
| `RenewLease` | `task_id`, `lease_id` | Current `lease_id` and updated `expires_at` |

For example, a project that accepts plain-language instructions can submit this complete `AddTask` request.

```json
{
  "project_id": "translation",
  "request_id": "add-1",
  "depends_on": [],
  "payload": "Translate 'Confirm your email' into French and Japanese."
}
```

The examples show logical JSON. Protobuf carries `payload` and `outputs` as bytes containing one UTF-8 JSON value each. `inputs` uses a `map<string, bytes>` whose values are the exact committed output bytes. SQLite stores each value without re-encoding it, preserving large integers and distinguishing explicit `null` from an absent field.

### Request identity and replay

Use one `request_id` per logical call. Resend the same request and ID after a timeout. Use a new ID for each new poll, heartbeat or corrected proposal. The Master looks up `(project_id, caller_id, method, request_id)` and compares the request content before evaluating current task state. The fingerprint includes the exact bytes of the submitted outputs and all payloads, including those of proposed children. Different content under the same key returns `REQUEST_CONFLICT` and preserves the original receipt.

SQLite stores the request fingerprint and result before the Master replies. A state change and its receipt commit together. A deterministic business rejection commits its receipt without applying the rejected operation. A transient system error before commit leaves no final receipt. If the commit outcome is uncertain, retry with the same ID so the Master can look it up.

| Original result | Replay behavior |
| --- | --- |
| Task created or deleted, split accepted, or deterministic business rejection | Return the recorded result, including any original IDs or rejection reason, even if the graph has since changed |
| `WAIT`, `BLOCKED` or `COMPLETE` | Return the recorded response. A fresh poll needs a new ID. |
| New or reused assignment, or successful renewal | If that lease is still current and live, return the same binding and current expiry without extending it. Otherwise return `LEASE_LOST`. Never allocate a new lease on replay. |
| Successful delivery | Return the original `delivery_id`, `DONE` and any recorded snapshot ID, even though its lease has ended |

A rejected deletion illustrates why the receipt matters. If D prevented removal of A, retrying the same request after D is gone still returns the original conflict. The administrator uses a new request ID to ask for a fresh decision.

### 3.1 What a Worker receives

**Every direct prerequisite is already `DONE` when the Master assigns a task.** The Master keeps `depends_on` in the [task graph](#2-the-task-graph) and omits it from the assignment. The Worker can start without querying the graph or waiting for other Workers.

The Slave manages the lease returned by `ClaimTask`. It gives the Worker the original `payload`, the `inputs` assembled from committed upstream outputs, applicable scope, pinned artifacts and any previous failure reason.

The Master passes `payload` through unchanged. It builds `inputs` separately using [the task's input references](#input-lifetime). Each claim pins the permitted `artifacts` from the current snapshot. A name or URI in a JSON value grants no additional access.

In this `ClaimTask` response, `prepare` is the permanent ID of the task that prepared the responses. Its outputs describe the dataset. The Master pins revision `r1` for this attempt. The `null` base for `counts` means that the table has no published revision in snapshot S1.

```json
{
  "status": "ASSIGNED",
  "project_id": "survey",
  "task_id": "count",
  "payload": {
    "source": "responses",
    "grouping_rule": "Count each respondent once per signup step.",
    "group_by": "signup_step",
    "count_distinct": "respondent_id",
    "save_as": "counts"
  },
  "inputs": {
    "prepare": {
      "dataset": "responses",
      "row_description": "Each row describes one reported difficulty. Respondent IDs can repeat."
    }
  },
  "scope": [
    {"id": "responses", "access": "read"},
    {"id": "counts", "access": "write"}
  ],
  "lease_id": "count-1",
  "expires_at": "2026-12-29T10:05:00Z",
  "snapshot_id": "S1",
  "artifacts": [
    {"id": "responses", "base_revision": "r1", "uri": "file:///shared/survey/responses/r1.csv"},
    {"id": "counts", "base_revision": null}
  ],
  "last_failure": null
}
```

The survey project defines the fields inside `payload`. The Slave makes the pinned artifacts available to a fresh Worker and isolates its writes from other attempts.

**Git example.** For the library project, artifact locations are repository URLs and base revisions are commits from the same snapshot. A scope can restrict access to paths within a repository. Task C reads the backend contract but can change only the frontend.

| Repository | Base in S1 | Scope |
| --- | --- | --- |
| `backend` | A1 | Read-only access to `api/books.yaml` |
| `frontend` | F0 | Edit the search page and its tests |

The Slave checks out each commit in a separate working directory. Task B starts from A1 and implements `GET /books?q=term`. Its Worker can run the backend tests during execution and fix issues before returning `SUCCESS`. If the Worker cannot complete the task within its scope, it returns `FAILURE` with a reason.

### 3.2 Claiming work and renewing a lease

The Master serializes `ClaimTask` for each project under Section 2.3.

1. Resolve replays, then reclaim expired leases. If this Slave already holds a valid lease in this project, persist the new request ID's binding to that lease before returning the original assignment and current expiry. This does not extend the lease or start another attempt.
2. Inspect the head of `ReadyQueue` without removing it. Identify the committed deliveries of its direct prerequisites and pin the permitted artifact revisions from the current snapshot. If the queue is empty, use the table below.
3. Generate a unique `lease_id`. In one SQLite transaction, set the task to `RUNNING` and bind its post-transition node version to the lease. Save the holder, expiry, bases, assignment and request receipt. Store inputs as delivery references so saved assignments and receipts do not duplicate the input data.
4. After commit, dequeue the node, update memory and return the assignment. If the transaction fails, leave the node at the head. Execution and uploads occur outside the transaction.

For a fresh claim, return the first matching result in this order. An empty queue never triggers maintenance. A future periodic maintenance run alone does not count as scheduled progress.

| Result | Condition | Slave action |
| --- | --- | --- |
| `ASSIGNED` | The Slave holds a valid assignment or a ready task can be leased | Run the assigned task under that lease |
| `WAIT` | Execution, planning or maintenance is active, or automatic work such as a planning retry is scheduled | Wait `retry_after_ms` and poll with a new ID |
| `COMPLETE` | Every current requirement version is `PLANNED`, every current task is `DONE` and no user decision is pending. Exclude `DELETED` and `REPLACED` history. | End this work cycle |
| `BLOCKED` | All remaining cases, including exhausted task retries, `PLAN_FAILED` or a pending user decision | Report the reason and relevant task or requirement IDs. After intervention, poll with a new ID. |

#### RenewLease

The Slave calls `RenewLease` while it is responsible for an active attempt. A five-minute lease renewed once per minute is one example. A brief disconnect leaves the lease intact until its deadline. After reconnecting, the same Slave can renew directly with its task and lease IDs.

Renewal, expiry reclamation and delivery share the project writer. After checking for a replay, the Master verifies the caller, `RUNNING` state, current lease ID and `now < expires_at` in a SQLite transaction using the Master's clock. It sets the deadline to the later of the current expiry and `now + lease_duration`. It commits the deadline and receipt, updates memory, then replies. The graph version, node version and attempt count stay unchanged.

At or after the deadline, an old lease cannot be renewed. A late renewal or replay of a claim for an expired assignment returns `LEASE_LOST`. The Slave stops that attempt and uses a new request ID to claim again. Replaying a successful renewal never extends the deadline a second time.

### 3.3 Delivering execution results

On `SUCCESS` the Slave submits the Worker's JSON `outputs`. A task can return a JSON result without changing the snapshot. For a shared file or Git change, the Slave stages an immutable revision and lists it under `artifacts`. This example returns a count directly and also saves a CSV for the project. Only `SUCCESS` carries `outputs`. A `FAILURE` or `SPLIT` publishes no result.

```json
{
  "project_id": "survey",
  "request_id": "deliver-count-1",
  "task_id": "count",
  "lease_id": "count-1",
  "outcome": "SUCCESS",
  "snapshot_id": "S1",
  "outputs": {
    "respondents_by_step": {"email_verification": 18}
  },
  "artifacts": [
    {"id": "counts", "base_revision": null, "result_revision": "c1", "uri": "file:///shared/survey/counts/c1.csv"}
  ]
}
```

#### Committing a result

1. **Prepare the delivery.** The Slave stages any immutable revisions and renews its lease until delivery commits. The Master looks up replays before checking that the referenced revisions are available. Artifact transfers run outside the project write transaction.
2. **Commit once.** In a short transaction, recheck for a replay and validate the caller, task, live lease, JSON syntax, scope, assigned snapshot and artifact write bases. Store the outputs, any artifact updates, `DONE` and the receipt together. End the lease in the same transaction. A rollback leaves the task and inputs intact.
3. **Publish.** Update the ready queue, allow [input cleanup](#input-lifetime) and reply with `{"delivery_id":"d-count-1","status":"DONE","integrated_revision":"S2"}`. A replay of the same request returns the recorded receipt without a second state change. Here `S2` identifies the snapshot that includes the new counts table.

**Artifact conflicts.** Each changed artifact must still have its assigned base. A conflict ends the attempt under the retry rules without publishing any of its outputs or revisions. Unchanged artifacts keep their latest published revisions. Record the revisions the Worker actually read. In the library example, B publishes the backend and C publishes the frontend. D packages the resulting pair. Publishing Git commits to default branches remains a separate project decision.

On `FAILURE`, the Slave supplies a reason. The Master records the failure, ends the attempt and applies the retry rules. Earlier deliveries remain `DONE`.

### 3.4 Delivering a split

The Worker can return an entire local DAG in `tasks`. Each child has a temporary `id` unique within the proposal, a `depends_on` list of local IDs, its own `payload` and optional `scope`. The Slave sends the proposal and the current lease in one `DeliverTask` request. The Master uses the version bound to the lease to build a single `ReplaceNode` operation.

#### Two parallel tasks and a join

Consider an alternative plan for the survey, `prepare → produce-brief`. The scope of `produce-brief` permits reading `responses` and writing `brief`.

The Worker sets `depends_on: []` for both entries because each can start independently within the subgraph. The Master supplies the dataset description through the inherited dependency on `prepare`.

```json
{
  "project_id": "survey",
  "request_id": "split-brief-1",
  "task_id": "produce-brief",
  "lease_id": "brief-1",
  "outcome": "SPLIT",
  "tasks": [
    {
      "id": "tally",
      "depends_on": [],
      "payload": "Use the dataset in the inputs. Return distinct respondent counts per signup step under respondents_by_step.",
      "scope": [{"id": "responses", "access": "read"}]
    },
    {
      "id": "select",
      "depends_on": [],
      "payload": "Use the dataset in the inputs. Return verbatim quotes under quotes, each with its source ID and text.",
      "scope": [{"id": "responses", "access": "read"}]
    },
    {
      "id": "write",
      "depends_on": ["tally", "select"],
      "payload": {
        "instruction": "Use respondents_by_step and quotes from the inputs. Write a signup brief covering each step and cite the source of each quote.",
        "save_as": "brief"
      },
      "scope": [{"id": "brief", "access": "write"}]
    }
  ]
}
```

The Master maps local IDs to permanent IDs regardless of array order and leaves the payloads unchanged. With the following mapping, the committed graph gives each task these inputs at claim time.

| Local ID | Permanent ID | Committed `depends_on` | Source of `inputs` |
| --- | --- | --- | --- |
| `tally` | `count` | `["prepare"]` | `prepare.outputs` |
| `select` | `pick` | `["prepare"]` | `prepare.outputs` |
| `write` | `writer` | `["count", "pick"]` | `count.outputs` and `pick.outputs` |

Both entries receive the [same dataset description](#31-what-a-worker-receives) that `produce-brief` received. Once both producers reach `DONE`, the writer receives only their results.

```json
{
  "count": {"respondents_by_step": {"email_verification": 18}},
  "pick": {"quotes": [{"source": "r42", "text": "The verification email never arrived."}]}
}
```

When the writer reaches `DONE`, the brief is the final result. The Master can now release the writer's two input references. All replacement tasks are now `DONE`, so the Master can also release the original `produce-brief` task's inputs.

If `count` splits again, its entries inherit `prepare` and its exits feed `writer`. The writer receives the actual exits' outputs, keyed by permanent ID, alongside the result from `pick`. A split that needs to preserve a single combined result should include an explicit final task to produce it.

#### Validating and committing the proposal

1. **Check execution rights.** Handle replays first. A new request must come from the holder of the current unexpired lease on a `RUNNING` task. Only one of a split, success or failure can end the attempt.
2. **Check the proposal.** Require a valid JSON payload for every child. Resolve the Worker's declared dependencies within the proposed subgraph and identify its entries and exits. Reject an empty graph, duplicate temporary IDs, unknown or external dependency references, cycles and any expansion of the parent's read or write scope.
3. **Replace atomically.** Recheck the original node version and lease in the transaction. Assign permanent IDs. Connect the original prerequisites to the entries and the exits to the current successors as described in [Section 2.4](#24-replacing-a-claimed-task-with-a-subgraph). Validate the final DAG. Mark the original `REPLACED` and end its lease. Commit the new nodes and their payloads, edges, replacement mapping, versions and receipt together. Publish memory, then return `REPLACED` and the temporary-to-permanent ID mapping. The Slave can claim again immediately.

A split publishes the replacement graph and leaves the integration snapshot unchanged. Children cannot rely on unpublished work from the original attempt.

A rejected proposal or transaction rollback leaves the graph and queue intact. While the lease is valid, the Slave may submit a corrected proposal with a new request ID. If the original commit succeeded but its response was lost, resending that request returns the same ID mapping.

## 4. Failure handling and recovery

### 4.1 Retrying work and rejecting stale attempts

Suppose Slave 1 claims B under lease `B-1` and disconnects. After expiry, Slave 2 claims B under `B-2`. Even if Slave 1 reconnects and submits first, the Master returns `LEASE_LOST` and accepts only the current attempt. Each attempt stages its outputs separately, so stale work cannot overwrite the new attempt's results or the integration snapshot.

On execution failure, lease expiry, or conflicting artifact writes, the Master records the reason. If attempts remain, the node returns to `PENDING`. The next attempt receives the original payload, the same committed inputs for unchanged dependencies, the latest permitted artifact revisions and `last_failure`. Once the budget is exhausted, the task enters `FAILED` and retains its input references. For example, a project may allow three attempts per task. RPC replays never consume another attempt. Planning uses its own budgets from Section 1.4.

The four task RPCs provide no edit or reset operation. To correct a bad payload, the administrator can delete affected unfinished tasks from the leaves inward and recreate them in dependency order. For a completed task, add a corrective task and retain the original delivery history.

### 4.2 Master restart

Before accepting new claims, the Master restores the project from SQLite and the artifact revisions referenced by committed records.

1. Load artifact references, integration snapshot, requirement history, planning state and adopted proposals. Restore all three counters, attempts, leases, replacement mappings, delivery records, input references and request receipts. Build both graph indexes, excluding `DELETED` and `REPLACED` nodes and their historical edges.
2. Retain valid `RUNNING` leases using the **last committed expiry**. Process expired leases under the retry rules and persist those decisions.
3. Recompute each node's `Remaining` from prerequisite states. Insert each eligible node into `ReadyQueue` once in original creation order.
4. Resume eligible input cleanup, restore the maintenance timer and schedule unfinished planning with the saved retry budgets. An interrupted `PLANNING` invocation without an adopted result can be scheduled again. Keep `PLAN_FAILED` stopped. Make these decisions visible to the empty-queue check before opening claims.

| Interruption point | Recovery action |
| --- | --- |
| Maintenance proposal has not committed | Keep the graph unchanged. Reassess at the next scheduled run. |
| Planning batch has not committed | No partial nodes or edges are visible. Resume only eligible current versions. |
| Planning or maintenance committed before the memory update | Rebuild from the complete graph and adoption records. Do not apply the proposal twice. |
| Claim committed but the response was lost | Replay the live assignment. Return `LEASE_LOST` if the original lease has ended. |
| Renewal committed before the reply | Use the new deadline. A replay cannot extend it again. |
| Split interrupted before commit | Preserve the original node, edges and lease deadline. No partial subgraph survives. |
| Split committed before the memory update or reply | Restore the stored child payloads, rebuild the graph and queue from committed edges and replay the saved ID mapping. |
| Delivery interrupted before commit | Keep the inputs and the last committed lease deadline. Retry the same request while the lease is live. Apply expiry rules otherwise. |
| Artifact revisions staged before the delivery transaction committed | Unpublished revisions stay outside the snapshot. A retry rechecks the current lease and write bases. |
| Outputs and `DONE` committed before cleanup or reply | Resume any eligible input cleanup. Return the existing receipt without publishing outputs or releasing successors a second time. |

No agent session needs to survive a restart. Restored work must still pass the version and operation checks in Section 2.6.

## 5. First-release scenarios

### Task payloads

| Scenario | Expected result |
| --- | --- |
| Submit tasks with an object, array, string, number, boolean or explicit `null` payload | Accept each JSON shape under the same envelope. A missing or malformed payload creates no task. |
| A pending task's payload contains `"status":"DONE"`, `"depends_on":[]` or `scope` | Keep the data unchanged. Only the envelope controls dependencies and permissions. Only a committed `SUCCESS` completes the task. |
| A Worker returns `SUCCESS` with just JSON outputs and no artifacts | Store the outputs, mark the task `DONE` and release eligible successors. The artifact snapshot stays unchanged. |
| A Worker splits a text instruction into tasks with different JSON structures | Commit the split if the graph, lease and scope are valid. One malformed child rejects the entire split. |
| Restart and retry a task whose payload contains the integer `9007199254740993` | Preserve the original bytes and exact value while issuing a new lease. |
| Resend `AddTask` with the same request ID and different payload bytes | Return `REQUEST_CONFLICT` and preserve the original task and receipt. |

### Input retention and result delivery

| Scenario | Expected result |
| --- | --- |
| A and B each return a field called `count` and C depends on both | C receives both values under their producer IDs. C's payload is unchanged. |
| C's `SUCCESS` transaction rolls back, then the Master restarts | Retain C's inputs. A retry uses the same committed upstream outputs. No successor sees the uncommitted result. |
| C and D consume A's output. C reaches `DONE` while D is running | Release only C's references. D can still read A's output and retry. A new successor of A can also read it. |
| The Master crashes just before or after committing C's `DONE` | Before commit, retain C's inputs and restore the prior lease state. After commit, allow cleanup and preserve C's published outputs for its successors. Repeating cleanup is harmless. |
| C splits, one branch finishes and another splits again | Keep C's inputs while any replacement work is unfinished or failed. Release them once all nested branches reach `DONE`. C remains `REPLACED`. |

### Survey brief without Git

| Scenario | Expected result |
| --- | --- |
| Count by step and Select quotes start from the same prepared responses and finish in either order | Release Write brief only after both reach `DONE`. Its `inputs` contain both recorded results. |
| A counting Worker encounters 21 comments from 18 respondents | The Worker returns the distinct count in `outputs`. The Master stores the reported value. |
| Two tasks each propose the first version of the same CSV file | Publish at most one creation. Retry the conflicting task with the published base. |
| The writer reports `SUCCESS` after both branches finish | Commit the brief, release the writer's input references and return `COMPLETE` on the next fresh claim if no work remains. |
| The writer reports `FAILURE` | Retain its inputs, apply retry rules to the writer and leave the completed branches alone. |

### 5.1 Planning, maintenance and concurrency

| Scenario | Expected result |
| --- | --- |
| First clear requirement arrives on an empty graph | Start the Planner immediately. Return `WAIT` during planning without waiting for maintenance. |
| Several requirement edits, deliveries and empty polls occur between maintenance runs | None starts the Maintainer. The timer starts one whole-graph review when due. |
| Planner proposes two independent roots | Both enter the queue and two Slaves can claim them in parallel. |
| Maintainer adds unfinished C as a prerequisite of ready D, which has successors | Preserve D's ID and successors. Remove D from the queue until C reaches `DONE`, then enqueue it once. |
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
| An existing task finishes after the requirement changes | Keep its result. The Planner can reuse it in the revised plan. The new version remains unplanned until that plan commits. |

### 5.2 Splits, delivery and integration

| Scenario | Expected result |
| --- | --- |
| A Worker returns a split with only local IDs, payloads and dependencies | Commit the local DAG when the lease and graph are valid. Preserve each child's payload. |
| B's lease is renewed and a new successor E is added while B runs | B's version is unchanged by renewal. All exits of the replacement connect to E, preserving E's other prerequisites. |
| B splits as in Section 2.4 while C runs | X and Z both depend on A, are immediately ready and receive A's outputs at claim. A still precedes C. Y waits for X. D waits for Y, Z and C. The snapshot stays unchanged. |
| T depends on P and Q and splits into two entries and a join | Each entry receives both P and Q's outputs under their permanent IDs. Completing one entry releases only its own references. The join receives only the two entries' outputs. |
| A root task splits | Its entries remain roots and receive empty `inputs`. |
| The survey Worker submits the local DAG from Section 3.4 with the writer listed first | Both producers inherit `prepare`. Keep the writer blocked until both deliveries commit. Release it once with both outputs in `inputs` and its original payload. |
| A child depends on a sibling that returns inline JSON without creating a file | Supply the sibling's committed `outputs` under its permanent task ID in `inputs`. No artifact access is needed. |
| Y splits after X finishes | Each new entry depends only on X and receives X's outputs. D waits for the new exits, Z and C. |
| The Master restarts after B splits and X later retries | Restore `A → X` and `A → Z`. Reuse X's exact payload and A's committed outputs. Pin the latest permitted artifact revisions for the new attempt. |
| Subgraph contains a cycle, unknown reference or explicit external dependency, even one on a parent's prerequisite | Reject the whole replacement and preserve the graph and valid lease. |
| Split and result delivery race | Only the first successful commit can end the attempt. The old lease cannot change the task afterward. |
| Master restarts after replacement and the Slave repeats the split | Return identical task IDs. Create no duplicate tasks, queue entries or graph increment. |
| A delivery changes two repositories and one write base is stale | Publish neither revision. Keep successors waiting and retry with fresh bases. |
| B finishes first while C writes only the frontend | Retain B1 when C publishes the frontend. D packages both revisions together. |
| A stale delivery arrives during a newer attempt | Reject it without changing the new lease or the integration snapshot. |
| Master restarts after a delivery commits and the Slave repeats delivery | Recover the same delivery ID and `DONE` status. Advance the snapshot at most once. |
| Restart after B finishes while C runs, then replay B's delivery | D's restored count stays at 1. When C finishes, enqueue D exactly once. |

### 5.3 Claims, leases and replay

| Scenario | Expected result |
| --- | --- |
| Preparation reports `SUCCESS` but its transaction has not committed when a Slave polls | Keep the count task unavailable until preparation reaches `DONE`. Its assignment then includes the preparation result in `inputs`, pins the responses and preserves the original payload. |
| Two Slaves race for a single ready task | One receives a valid lease. The other receives `WAIT`. |
| Retry the same `AddTask` after a timeout, then repeat a claim | Create one task and return the same attempt's assignment on replay. |
| Deletion of A races creation of a task depending on A | At most one succeeds. No dangling dependency remains. |
| Claim transaction rolls back | The head remains `PENDING` and can be claimed next. |
| SQLite commits a claim and the Master exits before dequeue | Restore the live `RUNNING` task without putting it back in the queue. |
| A prerequisite exhausts its retries and all other work stops | Return `BLOCKED` with the failed task ID and reason. |
| An administrator deletes the last pending leaf and the Master restarts | Keep the deleted node in history. Return `COMPLETE` if all remaining tasks are `DONE`, all current versions are `PLANNED` and no other work or user decision is pending. |
| A planning retry is scheduled, then the failed version exhausts its budget | Return `WAIT` during backoff and `BLOCKED` with the planning reason when no automatic work remains. |
| All current tasks are `DONE`, all current versions are `PLANNED` and no user decision is pending | Return `COMPLETE` without waiting for the next maintenance period. |
| Renew several times and restart after the initial deadline but before the last committed deadline | Preserve the original lease. A rolled-back renewal produces no success receipt or extended deadline. |
| A heartbeat races expiry reclamation | Serialize both operations. At the deadline or later, an expired lease cannot be revived. |
| A renewal reply is lost and the same heartbeat is retried | Return the live deadline without another extension or version increment. |
| A new claim ID reuses an active lease, the response is lost and the request is replayed after restart | Return the original assignment while live. After expiry return `LEASE_LOST` even with another task ready. |
| Retry a rejected deletion after its blocking successor is removed | Return the recorded refusal. Only a new request ID can obtain a new decision. |
| Retry a `WAIT` response after work becomes ready | Replay `WAIT`. A fresh poll can claim the work. |
| Reuse a request ID with different content, or retry after a transient failure before commit | Reject changed content under a recorded key with `REQUEST_CONFLICT`. An uncommitted request can be retried unchanged. |
