# Roadmap

Where ORBIT is and what comes next. Update this file whenever a milestone ends or a decision changes.

**Last updated:** 2026-12-16

## Current state

The six milestones of v0.1 are implemented and merged into `main` (pull requests #1 to #6). **v0.1.0 has not been released.**

What works is described in the [README](../README.md), and how to use it in the [getting started guide](getting-started.md). The approved designs are [0001](design/0001-coordination-model.md) and [0002](design/0002-v0.1-scope.md).

## To finish v0.1

1. **Cover a gap in the lock tests.** Six bugs were introduced on purpose, one at a time, in a copy of the code. `tests/test_locks.py` and `tests/test_locks_random.py` caught five. They did not notice when reservations stopped going first in the `ORDER BY` of `TaskStore.claim`. The code is correct, but nothing protects that line. It needs a test where a task with a reservation and a newer one with higher priority, which do not conflict, are both free to start: the reservation must be claimed first. Then check that the test fails without that line.
2. **Release `v0.1.0`** on GitHub: version number, tag and release notes. It needs the project owner's approval.

## Proposed for v0.2

Not approved yet. The scope needs its own design document, as with v0.1.

1. Agents that use real AI models. This is the first goal, as agreed in 0002.
2. Recording model usage and cost.
3. Subtasks, and requesting more resources in the middle of a task (designed in 0001, left out of v0.1).
4. Isolated Git copies, if the first agents mainly edit code.

## Later

- Sandbox for tools. Required before running untrusted agents or using ORBIT in production.
- HTTP API and dashboard.
- OpenTelemetry.
- Rust, gRPC or several machines, only if measurements show the need.

## Open questions for the project owner

- **Will the first agents mainly edit code?** If so, isolated Git copies should come earlier in v0.2.

## Known limitations

- There is no sandbox: ORBIT trusts its agents and tools, including what each tool says it uses.
- Processes started by a tool are not killed with it.
- The task of a dead worker waits until its lease expires: 60 seconds by default, or longer if its last call allows more time.
- A task keeps its resources locked between retries. If no worker runs its agent type any more, they stay locked until someone cancels it.
