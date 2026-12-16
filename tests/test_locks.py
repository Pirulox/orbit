import asyncio
import random
from datetime import timedelta

import psycopg
import pytest

from orbit import TaskStore


def conflict(a, b):
    """Independent restatement of the rule, to check the SQL against."""

    def overlap(x, y):
        x, y = x.split("/"), y.split("/")
        shortest = min(len(x), len(y))
        return x[:shortest] == y[:shortest]

    return any(
        overlap(key_a, key_b) and "exclusive" in (mode_a, mode_b)
        for key_a, mode_a in a.items()
        for key_b, mode_b in b.items()
    )


@pytest.mark.parametrize(
    ("first", "second", "blocked"),
    [
        ({"a": "exclusive"}, {"a": "exclusive"}, True),
        ({"a": "shared"}, {"a": "exclusive"}, True),
        ({"a": "exclusive"}, {"a": "shared"}, True),
        ({"a": "shared"}, {"a": "shared"}, False),
        ({"a": "exclusive"}, {"a/b/c": "shared"}, True),
        ({"a/b/c": "exclusive"}, {"a": "shared"}, True),
        ({"a/b": "exclusive"}, {"a/bc": "exclusive"}, False),
        ({"a_b": "exclusive"}, {"axb/c": "exclusive"}, False),
        ({"a": "exclusive"}, {"A": "exclusive"}, False),
        ({"a": "exclusive", "b": "shared"}, {"c": "exclusive", "b": "exclusive"}, True),
    ],
)
async def test_conflicts(conn, database_url, first, second, blocked):
    assert conflict(first, second) is blocked
    async with TaskStore.connect(database_url) as store:
        one = await store.create("x", resources=first)
        two = await store.create("x", resources=second)
        claim = await store.claim("w", ["x"])
        assert claim.task_id == one.id
        assert await store.blocked_by(two.id) == ([one.id] if blocked else [])
        assert (await store.claim("w", ["x"]) is None) is blocked


@pytest.mark.parametrize("finish", ["succeed", "fail"])
async def test_finishing_releases_locks(conn, database_url, finish):
    async with TaskStore.connect(database_url) as store:
        await store.create("x", resources={"a": "exclusive"})
        second = await store.create("x", resources={"a": "exclusive"})
        claim = await store.claim("w", ["x"])
        assert await store.claim("w", ["x"]) is None
        await (store.succeed(claim) if finish == "succeed" else store.fail(claim, "no"))
        assert (await store.claim("w", ["x"])).task_id == second.id


async def test_blocked_task_holds_nothing(conn, database_url):
    """All or nothing: the free half of its resources stays available."""
    async with TaskStore.connect(database_url) as store:
        await store.create("x", resources={"a": "exclusive"}, priority=3)
        await store.create("x", resources={"a": "exclusive", "b": "exclusive"}, priority=2)
        other = await store.create("x", resources={"b": "exclusive"}, priority=1)
        await store.claim("w", ["x"])
        assert (await store.claim("w", ["x"])).task_id == other.id


async def test_task_holding_locks_goes_before_higher_priority(conn, database_url):
    """A retried task keeps its locks. Free tasks must not overtake it."""
    async with TaskStore.connect(database_url, retry_delay=timedelta(0)) as store:
        task = await store.create("x", resources={"a": "exclusive"}, priority=1)
        await store.retry(await store.claim("w", ["x"]), "again")
        await store.create("x", resources={"b": "exclusive"}, priority=9)
        assert (await store.claim("w", ["x"])).task_id == task.id


@pytest.mark.parametrize("key", ["", "/a", "a/", "a//b", "a/../b", "./a"])
async def test_invalid_keys_are_rejected(conn, database_url, key):
    async with TaskStore.connect(database_url) as store:
        with pytest.raises(ValueError):
            await store.create("x", resources={key: "shared"})
        task = await store.create("x")
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("INSERT INTO task_resources VALUES (%s, %s, 'shared')", (task.id, key))


async def test_invalid_mode_is_rejected(conn, database_url):
    async with TaskStore.connect(database_url) as store:
        with pytest.raises(ValueError):
            await store.create("x", resources={"a": "write"})


async def test_large_task_is_not_starved(conn, database_url):
    """Small tasks always overlap in time, so the large one never finds a gap."""
    async with TaskStore.connect(
        database_url, reserve_after=timedelta(milliseconds=300)
    ) as store:

        async def small(number):
            await store.create("x", resources={f"a/{number}": "exclusive"}, priority=9)

        await small(0)
        running = await store.claim("w", ["x"])
        large = await store.create("x", resources={"a": "exclusive"})
        overtaken = 0
        async with asyncio.timeout(20):
            while True:
                await small(overtaken % 2 + 1)
                following = await store.claim("w", ["x"])
                if following is None:
                    break
                assert following.task_id != large.id
                overtaken += 1
                await store.succeed(running)
                running = following
        assert overtaken > 0
        await store.succeed(running)
        assert (await store.claim("w", ["x"])).task_id == large.id


async def test_unserved_agent_type_reserves_nothing(conn, database_url):
    async with TaskStore.connect(database_url, reserve_after=timedelta(0)) as store:
        await store.create("x", resources={"a": "exclusive"})
        await store.create("nobody", resources={"a": "exclusive"}, priority=9)
        last = await store.create("x", resources={"a": "exclusive"})
        await store.succeed(await store.claim("w", ["x"]))
        assert (await store.claim("w", ["x"])).task_id == last.id


async def test_concurrent_workers_never_hold_conflicting_locks(conn, database_url):
    rng = random.Random(7)
    keys = ["a", "a/b", "a/b/c", "a/d", "e", "e/f", "g"]
    async with TaskStore.connect(database_url) as store:
        declared = {}
        for _ in range(100):
            resources = {
                key: rng.choice(["shared", "exclusive"])
                for key in rng.sample(keys, rng.randint(1, 2))
            }
            declared[(await store.create("x", resources=resources)).id] = resources

    active, done, most_active = {}, 0, 0

    async def worker(name):
        nonlocal done, most_active
        async with TaskStore.connect(
            database_url, reserve_after=timedelta(milliseconds=50)
        ) as store:
            while done < len(declared):
                claim = await store.claim(name, ["x"])
                if claim is None:
                    await asyncio.sleep(0.005)
                    continue
                mine = declared[claim.task_id]
                assert not any(conflict(mine, other) for other in active.values())
                active[claim.task_id] = mine
                most_active = max(most_active, len(active))
                await asyncio.sleep(0.01)
                # Removed before the real release, so overlaps are never false.
                del active[claim.task_id]
                await store.succeed(claim)
                done += 1

    async with asyncio.timeout(60):
        await asyncio.gather(*(worker(f"w{i}") for i in range(12)))
    assert most_active > 1
    assert conn.execute("SELECT count(*) FROM resource_locks").fetchone() == (0,)
