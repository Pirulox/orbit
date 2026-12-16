from datetime import timedelta
from uuid import uuid4

import pytest

from orbit import LeaseLostError, NotInReviewError, TaskStore, UnknownTaskError

NO_DELAY = timedelta(0)


def expire(conn):
    conn.execute(
        "UPDATE tasks SET lease_expires_at = now() - interval '1 s'"
        " WHERE state = 'running'"
    )


async def claim(store):
    return await store.claim("w", ["x"])


async def start_call(store, claim, tool_class="unsafe"):
    """Leave a call without a result, as a dead worker would."""
    await store.start_step(
        claim,
        tool="t",
        tool_class=tool_class,
        input={},
        resources={},
        timeout=timedelta(seconds=1),
    )


async def test_only_expired_tasks_are_recovered(conn, database_url):
    async with TaskStore.connect(database_url, retry_delay=NO_DELAY) as store:
        task = await store.create("x")
        first = await claim(store)
        assert await store.recover_expired() == []
        expire(conn)
        assert await store.recover_expired() == [task.id]
        recovered = await store.get(task.id)
        assert (recovered.state, recovered.state_reason) == ("ready", "lease expired")
        second = await claim(store)
        assert (second.attempt, second.fencing_token) == (2, 2)
        with pytest.raises(LeaseLostError):
            await store.succeed(first)


async def test_retries_wait_longer_each_time(conn, database_url):
    async with TaskStore.connect(
        database_url, retry_delay=timedelta(minutes=1)
    ) as store:
        await store.create("x", max_attempts=10)
        delays = []
        for _ in range(5):
            await store.retry(await claim(store), "again")
            assert await claim(store) is None
            [delay] = conn.execute("SELECT available_at - now() FROM tasks").fetchone()
            delays.append(round(delay.total_seconds() / 60))
            conn.execute("UPDATE tasks SET available_at = now()")
        assert delays == [1, 2, 4, 5, 5]


async def test_fails_when_attempts_run_out(conn, database_url):
    async with TaskStore.connect(database_url, retry_delay=NO_DELAY) as store:
        task = await store.create("x", max_attempts=2, resources={"a": "exclusive"})
        dependent = await store.create("y", depends_on=[task.id])
        await store.retry(await claim(store), "one")
        await store.retry(await claim(store), "two")
        failed = await store.get(task.id)
        assert (failed.state, failed.state_reason) == ("failed", "no attempts left: two")
        assert (await store.get(dependent.id)).state == "cancelled"
    assert conn.execute("SELECT count(*) FROM resource_locks").fetchone() == (0,)


async def test_retry_keeps_its_locks(conn, database_url):
    """Nobody else may change the resources between two attempts."""
    async with TaskStore.connect(
        database_url, retry_delay=NO_DELAY, reserve_after=NO_DELAY
    ) as store:
        task = await store.create("x", resources={"a": "exclusive"})
        other = await store.create("y", resources={"a": "exclusive"}, priority=9)
        first = await claim(store)
        assert await store.claim("w", ["y"]) is None  # It now has a reservation.
        await store.retry(first, "again")
        assert await store.claim("w", ["y"]) is None
        assert await store.blocked_by(other.id) == [task.id]
        # The reservation must not block the task that holds the locks.
        assert await store.blocked_by(task.id) == []
        second = await store.claim("w", ["x", "y"])
        assert second.task_id == task.id
        await store.succeed(second)
        assert (await store.claim("w", ["y"])).task_id == other.id


@pytest.mark.parametrize(
    ("tool_class", "max_attempts", "state"),
    [
        ("read_only", 3, "ready"),
        ("idempotent", 3, "ready"),
        ("unsafe", 3, "needs_review"),
        ("read_only", 1, "failed"),
        ("idempotent", 1, "needs_review"),
    ],
)
async def test_interrupted_calls(conn, database_url, tool_class, max_attempts, state):
    async with TaskStore.connect(database_url) as store:
        task = await store.create(
            "x", max_attempts=max_attempts, resources={"a": "exclusive"}
        )
        await start_call(store, await claim(store), tool_class)
        expire(conn)
        await store.recover_expired()
        assert (await store.get(task.id)).state == state
    locks = conn.execute("SELECT count(*) FROM resource_locks").fetchone()[0]
    assert locks == (0 if state == "failed" else 1)


async def in_review(conn, store, **options):
    task = await store.create("x", max_attempts=1, **options)
    await start_call(store, await claim(store))
    expire(conn)
    await store.recover_expired()
    return task


@pytest.mark.parametrize(
    ("decision", "result", "error"),
    [("happened", {"id": 7}, None), ("not_happened", None, "a review found")],
)
async def test_review_continues_the_task(conn, database_url, decision, result, error):
    async with TaskStore.connect(database_url) as store:
        task = await in_review(conn, store)
        resolved = await store.resolve_review(task.id, decision, result=result)
        assert resolved.state == "ready"
        [step] = await store.steps(task.id)
        assert (step.status, step.result) == ("completed", result)
        assert (step.error or "").startswith(error or "")
        # It had no attempts left, but the review grants another.
        await store.succeed(await claim(store))
        with pytest.raises(NotInReviewError):
            await store.resolve_review(task.id, decision)


async def test_review_can_reject_the_task(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        task = await in_review(conn, store, resources={"a": "exclusive"})
        dependent = await store.create("y", depends_on=[task.id])
        failed = await store.resolve_review(task.id, "fail", note="wrong address")
        assert (failed.state, failed.state_reason) == ("failed", "wrong address")
        assert (await store.get(dependent.id)).state == "cancelled"
    assert conn.execute("SELECT count(*) FROM resource_locks").fetchone() == (0,)


async def test_cancel_before_running(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        task = await store.create("x")
        dependent = await store.create("x", depends_on=[task.id])
        assert (await store.cancel(task.id, "not needed")).state == "cancelled"
        assert (await store.get(dependent.id)).state == "cancelled"
        assert await claim(store) is None
        # Cancelling again changes nothing.
        assert (await store.cancel(task.id, "other")).state_reason == "not needed"
        with pytest.raises(UnknownTaskError):
            await store.cancel(uuid4())


async def test_cancel_blocked_task(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        await store.create("x", resources={"a": "exclusive"})
        blocked = await store.create("x", resources={"a": "exclusive"})
        await claim(store)
        assert await claim(store) is None
        assert (await store.cancel(blocked.id)).state == "cancelled"


async def test_cancel_running_task_revokes_the_lease(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        task = await store.create("x", resources={"a": "exclusive"})
        current = await claim(store)
        assert (await store.cancel(task.id)).state == "cancelled"
        with pytest.raises(LeaseLostError):
            await start_call(store, current)
    assert conn.execute("SELECT count(*) FROM resource_locks").fetchone() == (0,)


@pytest.mark.parametrize("decision", ["happened", "not_happened"])
async def test_cancel_during_a_call_needs_review_first(conn, database_url, decision):
    async with TaskStore.connect(database_url) as store:
        task = await store.create("x", resources={"a": "exclusive"})
        current = await claim(store)
        await start_call(store, current)
        assert (await store.cancel(task.id)).state == "needs_review"
        assert (await store.cancel(task.id)).state == "needs_review"
        with pytest.raises(LeaseLostError):
            await store.complete_step(current, 1, result="late")
        assert conn.execute("SELECT count(*) FROM resource_locks").fetchone() == (1,)
        assert (await store.resolve_review(task.id, decision)).state == "cancelled"
    assert conn.execute("SELECT count(*) FROM resource_locks").fetchone() == (0,)
