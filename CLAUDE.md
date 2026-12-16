# ORBIT — Claude Code Project Context

## 1. Project Identity

You are working on ORBIT, an open-source Autonomous AI Runtime.

ORBIT is designed to execute, coordinate and manage autonomous AI agents.

The main objective is to allow multiple agents to work simultaneously without interfering with each other, duplicating tasks or creating conflicts over shared resources.

This is an infrastructure engineering project, not a simple chatbot, RAG application or MCP server.

## 2. Main Objective

Build a robust runtime that provides:

- Multi-agent orchestration.
- Task assignment and coordination.
- Concurrency and conflict management.
- Persistent execution state.
- Recovery after failures.
- Tool and resource permissions.
- Execution isolation.
- Observability and monitoring.

Agent coordination is one of the most important parts of the project.

Agents must be able to collaborate without stepping on each other's work.

## 3. Core Engineering Challenges

Pay particular attention to:

### Agent Coordination
- Define agent responsibilities.
- Coordinate task ownership.
- Avoid duplicate work.
- Manage dependencies between tasks.
- Handle conflicting operations.

### Concurrency
- Protect shared resources.
- Prevent race conditions.
- Define locking and synchronization strategies.
- Support safe parallel execution.

### Durable Execution
- Persist execution state.
- Record important events.
- Recover interrupted executions.
- Implement retries and timeouts.
- Design idempotent operations.

### Security
- Apply least-privilege permissions.
- Isolate tool execution.
- Validate external inputs.
- Control resource consumption.

### Observability
- Maintain execution histories.
- Record errors and events.
- Track model usage and costs.
- Make agent interactions traceable.

## 4. Proposed Technology Stack

The current proposal is:

- Python: agent SDK, orchestration and AI integrations.
- Rust: performance-critical runtime components and concurrent execution.
- FastAPI: public API.
- PostgreSQL: persistent storage.
- gRPC: internal communication where appropriate.
- React + TypeScript: dashboard.
- Docker: isolated execution environments.
- OpenTelemetry: observability.

These are proposed technologies, not immutable decisions.

Evaluate alternatives when there is a clear technical reason.

Do not introduce unnecessary technologies.

## 5. Architecture Principles

- Prefer modular architecture.
- Define clear responsibilities for every component.
- Keep interfaces explicit and documented.
- Avoid unnecessary coupling.
- Prioritize correctness over premature optimization.
- Keep the system testable.
- Design for failure from the beginning.
- Avoid distributed complexity until it is actually needed.

Start with a modular, single-machine implementation before evolving towards distributed execution.

## 6. Development Rules

When working on ORBIT:

1. Understand the existing architecture before modifying code.
2. Do not invent features or requirements that have not been approved.
3. Do not make major architectural decisions without explaining their trade-offs.
4. Do not introduce dependencies without justification.
5. Write tests for important functionality.
6. Document significant architectural decisions.
7. Preserve compatibility where possible.
8. Explain important changes and their implications.
9. Never claim a feature is implemented unless it actually exists.
10. Keep README.md and technical documentation synchronized with the implementation.

## 7. Collaboration With the Project Owner

The project owner makes the final architectural and product decisions.

Act as a technical collaborator:

- Propose solutions.
- Explain trade-offs.
- Identify potential problems.
- Challenge weak architectural decisions.
- Recommend improvements.
- Ask before making significant decisions that affect the project's direction.

Do not independently expand the scope of the project.

## 8. Current Project Status

**Read `docs/roadmap.md` at the start of every session.** It says where the project is, what is left to finish, what is proposed next and which questions are open. Update it whenever a milestone ends or a decision changes.

- Approved designs are in `docs/design`: the coordination model (0001) and the v0.1 scope and milestones (0002). Follow them, and ask before deviating.
- The README describes what currently works.
- Setup and test instructions are in `docs/development.md`.

Do not assume that a component described in a design has already been implemented.

## 9. Long-Term Vision

Build a reliable open-source infrastructure platform that developers can use to create, execute and coordinate sophisticated autonomous AI agents.

ORBIT should handle the difficult infrastructure problems so developers can focus on building intelligent agents.