"""Random operation sequences, compared with a simple in-memory model."""

import asyncio
import sys
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

import psycopg
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)
from test_locks import conflict

from orbit import TaskStore

HOUR = 1_000_000  # In model ticks: far more than any sequence of operations.

resource_sets = st.dictionaries(
    st.sampled_from(["a", "a/b", "a/b/c", "a/bc", "d", "d/e"]),
    st.sampled_from(["shared", "exclusive"]),
    max_size=3,
)


@dataclass
class ModelTask:
    id: UUID
    number: int
    priority: int
    resources: dict
    state: str = "ready"
    blocked_since: int | None = None


class LockMachine(RuleBasedStateMachine):
    def __init__(self, url):
        super().__init__()
        factory = asyncio.SelectorEventLoop if sys.platform == "win32" else None
        self.runner = asyncio.Runner(loop_factory=factory)
        self.conn = psycopg.connect(url, autocommit=True)
        with self.conn.transaction():
            self.conn.execute("ALTER TABLE events DISABLE TRIGGER USER")
            self.conn.execute("TRUNCATE tasks CASCADE")
            self.conn.execute("ALTER TABLE events ENABLE TRIGGER USER")
        self.context = TaskStore.connect(
            url, lease=timedelta(days=1), reserve_after=timedelta(hours=1)
        )
        self.store = self.runner.run(self.context.__aenter__())
        self.tasks = {}
        self.claims = []
        self.clock = 0

    def teardown(self):
        self.runner.run(self.context.__aexit__(None, None, None))
        self.runner.close()
        self.conn.close()

    def in_state(self, state):
        return [t for t in self.tasks.values() if t.state == state]

    def is_reserved(self, task):
        return task.blocked_since is not None and task.blocked_since <= self.clock - HOUR

    def blockers(self, task):
        def ahead(other):
            return task.blocked_since is None or (
                (other.blocked_since, other.id) < (task.blocked_since, task.id)
            )

        rivals = self.in_state("running") + [
            t
            for t in self.in_state("ready")
            if t is not task and self.is_reserved(t) and ahead(t)
        ]
        return {t.id for t in rivals if conflict(task.resources, t.resources)}

    @rule(resources=resource_sets, priority=st.integers(0, 2))
    def create(self, resources, priority):
        task = self.runner.run(
            self.store.create("x", resources=resources, priority=priority)
        )
        self.tasks[task.id] = ModelTask(task.id, len(self.tasks), priority, resources)

    @rule()
    def claim(self):
        self.clock += 1
        ready = self.in_state("ready")
        for task in [t for t in ready if t.blocked_since is None and self.blockers(t)]:
            task.blocked_since = self.clock
        expected = min(
            (t for t in ready if not self.blockers(t)),
            key=lambda t: (
                (0, t.blocked_since) if self.is_reserved(t) else (1, 0),
                -t.priority,
                t.number,
            ),
            default=None,
        )
        claim = self.runner.run(self.store.claim("w", ["x"]))
        assert (claim and claim.task_id) == (expected and expected.id)
        if claim:
            expected.state, expected.blocked_since = "running", None
            self.claims.append(claim)

    @precondition(lambda self: self.claims)
    @rule(data=st.data(), success=st.booleans())
    def finish(self, data, success):
        index = data.draw(st.integers(0, len(self.claims) - 1))
        claim = self.claims.pop(index)
        self.runner.run(
            self.store.succeed(claim) if success else self.store.fail(claim, "no")
        )
        self.tasks[claim.task_id].state = "finished"

    @rule()
    def two_hours_pass(self):
        self.clock += 2 * HOUR
        self.conn.execute("UPDATE tasks SET blocked_since = blocked_since - interval '2 h'")

    @invariant()
    def locks_match_running_tasks(self):
        held = {}
        for task_id, key, mode in self.conn.execute(
            "SELECT task_id, resource_key, mode FROM resource_locks"
        ):
            held.setdefault(task_id, {})[key] = mode
        running = self.in_state("running")
        assert held == {t.id: t.resources for t in running if t.resources}
        for i, task in enumerate(running):
            assert not any(conflict(task.resources, t.resources) for t in running[:i])

    @invariant()
    def blockers_are_reported(self):
        for task in self.in_state("ready"):
            reported = self.runner.run(self.store.blocked_by(task.id))
            assert set(reported) == self.blockers(task)


def test_random_sequences_match_the_model(database_url):
    run_state_machine_as_test(
        lambda: LockMachine(database_url),
        settings=settings(
            max_examples=60,
            stateful_step_count=30,
            deadline=None,
            suppress_health_check=[HealthCheck.too_slow],
        ),
    )
