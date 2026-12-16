# 0001 — Agent Coordination Model

- **Status:** Accepted (D1–D5). Implemented for v0.1 except where [0002](0002-v0.1-scope.md) says otherwise.
- **Date:** 2026-12-16 (proposed and accepted)
- **Decision owner:** project owner

## 1. Summary

This document defines how ORBIT lets several agents work at once without duplicating tasks or corrupting shared resources. It rests on five decisions:

| # | Question | Decision |
|---|---|---|
| D1 | Who owns a task? | Workers claim tasks under a time-limited lease |
| D2 | How are shared resources protected? | Tasks declare resources; locks are acquired all at once |
| D3 | How does interrupted work resume? | A journal of completed steps |
| D4 | What if a side effect may or may not have happened? | Retry only when safe; otherwise ask a human |
| D5 | Where does coordination state live? | PostgreSQL, as the single source of truth |

The central idea: **agents are not trusted to coordinate themselves.** An agent can be slow, crash or ignore instructions, so the runtime enforces the rules at the point where tools are called.

## 2. Scope

**In scope:** task ownership, dependencies, resource conflicts, failure and recovery, on a single machine with multiple worker processes.

**Out of scope:** distributed execution, agent prompting, planning how to split a goal into tasks, sandbox technology, and detecting that two differently worded tasks mean the same thing.

**Assumptions**

- A step (a model or tool call) takes seconds to minutes, so a few milliseconds of coordination overhead is acceptable.
- Model output is not deterministic: running the same step twice can give different results.
- Every effect on a shared resource goes through ORBIT's Tool Runtime. If an agent can bypass it, none of the guarantees below hold.

## 3. Terms

- **Task:** a unit of work with an owner, dependencies and declared resources.
- **Attempt:** one execution of a task. A task may need several.
- **Worker:** the process that runs an agent for an attempt.
- **Step:** one model call or tool call within an attempt.
- **Lease:** ownership that expires unless renewed.
- **Fencing token:** a number that increases with every attempt, used to reject stale owners.

## 4. Guarantees

1. At most one attempt of a task is *current* at any time.
2. A tool call from a non-current attempt is rejected before it starts.
3. Two running tasks never hold conflicting locks.
4. A step recorded as complete is not executed again.
5. A task is never silently lost: it finishes, is retried, or is visibly waiting for someone.

**Not guaranteed:** exactly-once effects on external systems. A crash between performing an effect and recording it leaves the outcome unknown. D4 covers this.

## 5. Decisions

### D1. Task ownership

| Option | Advantages | Disadvantages |
|---|---|---|
| A. Orchestrator pushes tasks to agents | Global view; smart placement | Must track worker health and capacity; a lost message can strand a task |
| **B. Workers claim tasks under a lease** | Simple; natural load balancing; dead owners expire | Recovery waits for expiry; needs fencing |
| C. Agents negotiate among themselves | Flexible | Not deterministic; hard to test; depends on model behaviour |

**Decision: B.** The orchestrator still decides *what* exists and which agents are eligible; workers only decide *when* to take it.

A lease alone is not enough. A paused worker can wake up after its lease expired and continue as if it were the owner. Each claim therefore increments the fencing token, and the Tool Runtime checks token and lease before every call.

To limit duplicates, task creation accepts an optional `dedup_key`, unique among unfinished tasks.

### D2. Shared resources

| Option | Advantages | Disadvantages |
|---|---|---|
| **A. Locks declared before starting** | Conflicts prevented; no deadlocks; easy to explain | Less parallelism; resources must be known in advance |
| B. Optimistic: detect conflicts on write | High parallelism | Wastes expensive model work; needs versioned resources |
| C. Isolated copies, merged afterwards | Very parallel; suits code | Merging is hard; not every resource can be copied |

**Decision: A first**, with C as a likely later addition for Git repositories.

Rules:

- Locks are `shared` (read) or `exclusive` (write).
- Keys are hierarchical, such as `repo:orbit/src/api`. A lock on a parent conflicts with locks on its children. Keys are compared as plain text: whoever creates them must always spell the same resource in the same way, including upper and lower case.
- A task gets all its locks or none, in the same transaction as the claim. It keeps them until it finishes, also while it waits to be retried: if others changed its resources in between, its journal would no longer be true.
- Using an undeclared resource is rejected by the Tool Runtime.
- A running task may request more locks, but never waits while holding others. If the request fails, the task stops at a step boundary, releases everything and is queued again with the larger set.

That last rule prevents deadlock, but has a cost: other tasks may see partially finished work. Option C would remove this limitation.

**Starvation:** a task needing many resources could be overtaken forever by smaller ones. After a configurable wait, it reserves its resources, and later conflicting tasks cannot start ahead of it. The wait starts when a worker tries to take the task and finds its resources in use, so a task for an agent type that nobody runs never reserves anything. Older reservations go first, so two tasks can never block each other.

### D3. Recovery

| Option | Advantages | Disadvantages |
|---|---|---|
| A. Restart the task from zero | Trivial | Repeats cost and side effects |
| **B. Journal of completed steps** | Saves work; also gives an audit trail | Agent state must be serializable |
| C. Deterministic replay (Temporal style) | Powerful and proven | Constrains how agents are written; larger effort or a heavy dependency |

**Decision: B.** Each step is recorded as `started` before execution and `completed`, with its result, afterwards. A new attempt loads the completed steps and continues from there.

### D4. Unknown outcomes

If a worker dies during a step, the journal says `started` and nothing more. Each tool declares how to handle that:

| Tool class | Example | Action |
|---|---|---|
| `read_only` | Read a file | Retry |
| `idempotent` | Write a full file; API call with an idempotency key | Retry with the same key |
| `unsafe` | Send an email | Move the task to `needs_review` |

A tool can also report a failure whose effects are known. That is a normal result, which the agent sees; any other error or a timeout leaves the outcome unknown.

Tools that do not declare a class are treated as `unsafe`. While a task is in `needs_review` it keeps its locks, because the resource may be in an inconsistent state.

**Trade-off:** this prefers stopping over guessing. Badly classified tools will generate unnecessary reviews.

### D5. Coordination state

| Option | Advantages | Disadvantages |
|---|---|---|
| A. In memory | Fast, simple | Lost on crash |
| B. SQLite | No server to install | One writer at a time; migration needed later |
| **C. PostgreSQL** | Transactions across tasks, locks and journal; already in the proposed stack | Requires a running server |
| D. Redis or a message broker | Fast queues | A second source of truth to keep consistent |

**Decision: C.** A claim must change task, lease and locks atomically, and one database makes that straightforward. SQLite is the serious alternative if installation simplicity matters most.

## 6. Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> ready: dependencies succeeded
    ready --> running: claimed with locks
    running --> succeeded
    running --> waiting: needs subtasks
    waiting --> ready: subtasks finished
    running --> ready: retry or more locks needed
    running --> needs_review: unknown outcome
    needs_review --> ready: human resolves
    needs_review --> failed: human rejects
    running --> failed: permanent error or no attempts left
    succeeded --> [*]
    failed --> [*]
```

- `cancelled` is also a final state, reachable from any unfinished state. Cancelling a running task revokes its lease, but cannot undo a call already in progress; an unresolved `unsafe` or `idempotent` step goes to `needs_review` first.
- A `waiting` parent releases its locks, so that its subtasks can use them.
- Dependencies must form a graph without cycles. A task can only depend on tasks that already exist, and dependencies cannot be added later, so cycles are impossible.
- If a dependency fails or is cancelled, its dependents are cancelled with that reason.
- A `ready` task blocked by a lock exposes which task holds it.

## 7. Mechanism

**Claim**, in one short transaction:

1. Take a global scheduler lock (PostgreSQL advisory lock).
2. Pick the next eligible `ready` task by reservation, priority and age.
3. Check its locks for conflicts. If there are any, try the next task.
4. Insert the locks, increment the fencing token, set the lease and mark it `running`.

Creating and finishing tasks take the same lock, because they also change which tasks are ready. Heartbeats do not.

Serializing is deliberate: it makes correctness easy to reason about. Claims should be rare compared with step duration; if benchmarks show otherwise, this is the first thing to optimize.

**Tool call:**

1. In one transaction, verify token, lease, permission and locks, then record `started`.
2. Execute, with a timeout shorter than the remaining lease.
3. Record `completed` only if the token is still current.

**Heartbeat:** workers renew the lease periodically. Initial values to validate: 60 s lease, 15 s heartbeat. Calls longer than the lease need it extended first. Expiry always uses the database clock.

**Reaper:** a periodic job finds expired leases and applies D4: queue again, send to review, or fail if no attempts remain. If the last attempt left an `idempotent` step unresolved, the task goes to review instead of failing, because its resources may be inconsistent. Retries use exponential backoff.

**Remaining gap:** a timeout on our side does not prove that an external call stopped. A late effect is still possible, so the Tool Runtime runs blocking tools in their own process and kills it on timeout or if the worker dies, and remote calls with no confirmed result count as unknown outcomes.

### Data sketch

| Table | Main fields |
|---|---|
| `tasks` | id, parent_id, state, priority, dedup_key, fencing_token, lease_owner, lease_expires_at, attempts, max_attempts |
| `task_dependencies` | task_id, depends_on_id |
| `task_resources` | task_id, resource_key, mode (declared) |
| `resource_locks` | task_id, resource_key, mode (currently held) |
| `steps` | task_id, sequence, fencing_token, tool, idempotency_key, status, result |
| `events` | id, task_id, type, payload, created_at (append-only history) |

## 8. Failure scenarios

| Scenario | Result |
|---|---|
| Worker crashes between steps | Lease expires; new attempt continues from the journal |
| Worker crashes during an `unsafe` call | `needs_review`, locks kept |
| Worker pauses, then wakes up after expiry | Its token is stale; calls and results are rejected |
| Two workers claim the same task | Claims are serialized; one wins |
| Two tasks write the same file | The second stays `ready` until the lock is released |
| Database unavailable | No new tool calls start; work resumes when it returns |
| Task fails every time | `failed` after `max_attempts` |

## 9. Validation

The model is ready to build on once automated tests show that:

- Many concurrent workers never produce two current attempts or conflicting locks (randomized tests).
- Killing a worker at every point of the tool-call sequence preserves the guarantees in section 4.
- A stale worker cannot start a call or record a result.
- A task needing many resources eventually runs under constant load.

## 10. Approval and open questions

The project owner approved D1–D5 on 2026-12-16. This includes requiring PostgreSQL (D5) and stopping in `needs_review` when an outcome is unknown (D4).

Still open:

- **First use case:** if the first agents mainly edit code, isolated Git copies (D2, option C) should come earlier. Until this is decided, they remain a possible later addition.
