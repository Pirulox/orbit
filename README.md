# ORBIT — Autonomous AI Runtime

**ORBIT** is an open-source infrastructure platform designed to execute, coordinate and manage autonomous AI agents reliably.

Its main purpose is to allow multiple AI agents to work simultaneously without interfering with each other, duplicating tasks or accessing resources they are not authorized to use.

ORBIT aims to provide the infrastructure needed to build, orchestrate and supervise complex multi-agent systems.

## 🎯 Project Vision

Build a robust runtime where autonomous agents can collaborate, execute tasks independently and coordinate their actions through a centralized system.

ORBIT should solve some of the main challenges of multi-agent systems:

- **Agent Coordination:** Prevent agents from interfering with each other.
- **Task Management:** Assign, distribute and track tasks between agents.
- **Concurrency Control:** Prevent conflicting operations and simultaneous modifications of shared resources.
- **Execution Management:** Control the lifecycle of agent executions.
- **Persistent State:** Preserve execution state and recover from interruptions.
- **Resource Management:** Control access to tools, resources and execution environments.
- **Observability:** Monitor agent activity, decisions, execution times and resource consumption.

## 🧠 Core Principles

1. Multiple agents must be able to work concurrently and safely.
2. Agents must have clearly defined responsibilities and permissions.
3. Shared resources must be protected against conflicting operations.
4. Every execution must be traceable.
5. Interrupted tasks should be recoverable whenever possible.
6. The system should be modular, extensible and scalable.
7. Reliability and correctness are more important than unnecessary complexity.

## 🏗️ Main Components

- **Orchestrator:** Coordinates agents and manages task execution.
- **Agent Registry:** Registers agents and their configurations.
- **Task Manager:** Assigns, tracks and manages tasks.
- **Execution Runtime:** Executes agent operations.
- **Coordination Engine:** Manages concurrency, shared resources and conflicts.
- **Memory & Persistence:** Stores execution state and relevant information.
- **Tool Runtime:** Manages tools, permissions and isolated execution.
- **Observability:** Tracks executions, events, errors and resource consumption.

## 🛠️ Proposed Technology Stack

The final stack is subject to technical evaluation.

| Component | Proposed technology |
|---|---|
| Agent SDK | Python |
| API | FastAPI |
| Runtime | Rust / Python |
| Database | PostgreSQL |
| Communication | gRPC |
| Frontend | React + TypeScript |
| Infrastructure | Docker |
| Observability | OpenTelemetry |

## 🚀 Development Philosophy

ORBIT will be developed incrementally, prioritizing a reliable execution and coordination engine before introducing more advanced features.

The project should prioritize:

- Clean architecture.
- Modular components.
- Well-defined interfaces.
- Automated testing.
- Technical documentation.
- Reproducible benchmarks.
- Security and reliability.

## 📍 Project Status

**Status:** v0.1 is feature complete and not released yet. It is meant for evaluation, not for production.

What works today, on a single machine:

- Tasks with priorities, dependencies and exclusive or shared resources.
- Several workers running agents written in Python.
- A journal of tool calls, with a list of allowed tools per agent type.
- Recovery when a worker dies: tasks are retried, or wait for a human review when the effect of a call is unknown.
- A command line to run workers, inspect and cancel tasks, and resolve reviews.

There is no integration with AI models, HTTP API, dashboard or sandbox yet.

**Try it:** the [getting started guide](docs/getting-started.md) includes a demo where a worker is killed halfway. To work on ORBIT itself, see the [development guide](docs/development.md) and the [roadmap](docs/roadmap.md).

> **Security warning:** there is no sandbox. ORBIT only checks calls made through its Tool Runtime, and Python code can bypass it. Run only agents and tools that you trust.

No final implementation decisions should be considered approved until they have been explicitly evaluated and documented.

Accepted designs:

- [0001 — Agent Coordination Model](docs/design/0001-coordination-model.md)
- [0002 — Scope of the First Version (v0.1)](docs/design/0002-v0.1-scope.md)

## 🌍 Long-Term Vision

ORBIT aims to become an open-source runtime infrastructure for autonomous AI agents, allowing developers to build complex multi-agent systems without having to implement execution management, coordination, persistence and observability themselves.

## 📄 License

ORBIT is licensed under the [Apache License 2.0](LICENSE).
