import asyncio
from collections import Counter
from datetime import timedelta
from uuid import uuid4

import pytest

from orbit import DuplicateTaskError, LeaseLostError, TaskStore, UnknownTaskError


def events(conn, task_id):
    rows = conn.execute(
        "SELECT type FROM events WHERE task_id = %s ORDER BY id", (task_id,)
    )
    return [row[0] for row in rows]


def expire_lease(conn, task_id):
    conn.execute(
        "UPDATE tasks SET lease_expires_at = now() - interval '1 s' WHERE id = %s",
        (task_id,),
    )


async def test_lifecycle(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        task = await store.create("coder", {"file": "a.py"})
        assert (task.state, task.payload) == ("ready", {"file": "a.py"})

        claim = await store.claim("w1", ["coder"])
        assert claim.task_id == task.id
        assert (claim.attempt, claim.fencing_token) == (1, 1)
        assert (await store.get(task.id)).state == "running"

        await store.succeed(claim, {"lines": 3})
        done = await store.get(task.id)
        assert (done.state, done.result) == ("succeeded", {"lines": 3})
        assert done.finished_at is not None
    assert events(conn, task.id) == ["task.created", "task.claimed", "task.succeeded"]


async def test_claims_by_agent_type_priority_and_age(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        old = await store.create("coder")
        new = await store.create("coder")
        urgent = await store.create("coder", priority=5)
        await store.create("reviewer", priority=9)
        order = [(await store.claim("w", ["coder"])).task_id for _ in range(3)]
        assert order == [urgent.id, old.id, new.id]
        assert await store.claim("w", ["coder"]) is None
        assert await store.claim("w", []) is None


async def test_backoff_delays_claim(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        await store.create("coder")
        conn.execute("UPDATE tasks SET available_at = now() + interval '1 hour'")
        assert await store.claim("w", ["coder"]) is None


async def test_dedup_key(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        first = await store.create("coder", dedup_key="k")
        with pytest.raises(DuplicateTaskError) as caught:
            await store.create("coder", dedup_key="k")
        assert caught.value.existing_id == first.id
        await store.succeed(await store.claim("w", ["coder"]))
        assert (await store.create("coder", dedup_key="k")).id != first.id


async def test_unknown_tasks(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        with pytest.raises(UnknownTaskError):
            await store.get(uuid4())
        with pytest.raises(UnknownTaskError):
            await store.create("coder", depends_on=[uuid4()])
    assert conn.execute("SELECT count(*) FROM tasks").fetchone() == (0,)


async def test_waits_for_every_dependency(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        a = await store.create("a")
        b = await store.create("b")
        last = await store.create("c", depends_on=[a.id, b.id])
        assert last.state == "pending"
        await store.succeed(await store.claim("w", ["a"]))
        assert (await store.get(last.id)).state == "pending"
        await store.succeed(await store.claim("w", ["b"]))
        assert (await store.get(last.id)).state == "ready"
        assert (await store.create("d", depends_on=[a.id])).state == "ready"
    assert events(conn, last.id) == ["task.created", "task.ready"]


async def test_failure_cancels_all_dependents(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        root = await store.create("root")
        child = await store.create("x", depends_on=[root.id])
        grandchild = await store.create("x", depends_on=[child.id])
        unrelated = await store.create("x")
        await store.fail(await store.claim("w", ["root"]), "broken")

        failed = await store.get(root.id)
        assert (failed.state, failed.state_reason) == ("failed", "broken")
        for task in (child, grandchild):
            cancelled = await store.get(task.id)
            assert cancelled.state == "cancelled"
            assert str(root.id) in cancelled.state_reason
        assert (await store.get(unrelated.id)).state == "ready"
        # The outcome is the same when the dependent is created afterwards.
        late = await store.create("x", depends_on=[root.id])
        assert late.state == "cancelled"


async def test_expired_claim_is_rejected(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        task = await store.create("coder")
        claim = await store.claim("w", ["coder"])
        expire_lease(conn, task.id)
        for operation in (
            store.heartbeat(claim),
            store.succeed(claim),
            store.fail(claim, "late"),
        ):
            with pytest.raises(LeaseLostError):
                await operation
        assert (await store.get(task.id)).state == "running"


async def test_stale_claim_cannot_affect_the_new_owner(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        task = await store.create("coder")
        stale = await store.claim("w1", ["coder"])
        # What the M5 reaper will do with an expired lease.
        conn.execute(
            "UPDATE tasks SET state = 'ready', lease_owner = NULL, lease_expires_at = NULL"
        )
        current = await store.claim("w2", ["coder"])
        assert current.fencing_token > stale.fencing_token
        for operation in (
            store.heartbeat(stale),
            store.succeed(stale, "stale"),
            store.fail(stale, "stale"),
        ):
            with pytest.raises(LeaseLostError):
                await operation
        await store.succeed(current, "current")
        assert (await store.get(task.id)).result == "current"
        with pytest.raises(LeaseLostError):
            await store.succeed(current, "twice")


async def test_heartbeat_extends_the_lease(conn, database_url):
    async with TaskStore.connect(database_url, lease=timedelta(minutes=5)) as store:
        await store.create("coder")
        claim = await store.claim("w", ["coder"])
        conn.execute("UPDATE tasks SET lease_expires_at = now() + interval '9 s'")
        await store.heartbeat(claim)
    remaining = conn.execute("SELECT lease_expires_at - now() FROM tasks").fetchone()[0]
    assert remaining > timedelta(minutes=4)


async def test_concurrent_workers_never_share_a_task(conn, database_url):
    """16 connections drain a graph of 120 tasks in three dependent layers."""
    async with TaskStore.connect(database_url) as store:
        layer, total = [], 0
        for _ in range(3):
            layer = await _create_layer(store, layer)
            total += len(layer)

    claimed = []

    async def worker(name):
        async with TaskStore.connect(database_url) as store:
            while True:
                claim = await store.claim(name, ["x"])
                if claim is not None:
                    claimed.append(claim.task_id)
                    await asyncio.sleep(0)
                    await store.succeed(claim)
                elif len(claimed) >= total:
                    return
                else:
                    await asyncio.sleep(0.005)

    async with asyncio.timeout(60):
        await asyncio.gather(*(worker(f"w{i}") for i in range(16)))

    assert len(claimed) == total
    assert Counter(claimed).most_common(1)[0][1] == 1
    states = conn.execute("SELECT DISTINCT state, attempts FROM tasks").fetchall()
    assert states == [("succeeded", 1)]


async def _create_layer(store, previous):
    return [
        await store.create("x", depends_on=[t.id for t in previous[i : i + 3]])
        for i in range(40)
    ]


async def test_simultaneous_completions_release_the_dependent(conn, database_url):
    """Each completion must notice the others, or the last task is stranded."""
    async with TaskStore.connect(database_url) as store:
        needed = [(await store.create("x")).id for _ in range(12)]
        last = await store.create("last", depends_on=needed)

    async def complete_one(name):
        async with TaskStore.connect(database_url) as store:
            claim = await store.claim(name, ["x"])
            await barrier.wait()
            await store.succeed(claim)

    barrier = asyncio.Barrier(12)
    async with asyncio.timeout(60):
        await asyncio.gather(*(complete_one(f"w{i}") for i in range(12)))
    async with TaskStore.connect(database_url) as store:
        assert (await store.get(last.id)).state == "ready"


async def test_concurrent_duplicates_create_one_task(conn, database_url):
    async def create():
        async with TaskStore.connect(database_url) as store:
            return await store.create("x", dedup_key="k")

    results = await asyncio.gather(*(create() for _ in range(10)), return_exceptions=True)
    assert sum(isinstance(r, DuplicateTaskError) for r in results) == 9


async def test_one_store_shared_by_coroutines(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        await asyncio.gather(*(store.create("x") for _ in range(20)))
        claims = await asyncio.gather(*(store.claim("w", ["x"]) for _ in range(20)))
        assert len({claim.task_id for claim in claims}) == 20
