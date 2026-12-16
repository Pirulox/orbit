"""The schema itself must reject states that break the coordination model."""

import pytest
from psycopg import errors


def add_task(conn, dedup_key=None):
    return conn.execute(
        "INSERT INTO tasks (agent_type, dedup_key) VALUES ('test', %s) RETURNING id",
        (dedup_key,),
    ).fetchone()[0]


def declare(conn, task_id, key, mode="exclusive"):
    conn.execute("INSERT INTO task_resources VALUES (%s, %s, %s)", (task_id, key, mode))


def lock(conn, task_id, key, mode="exclusive"):
    conn.execute(
        "INSERT INTO resource_locks (task_id, resource_key, mode) VALUES (%s, %s, %s)",
        (task_id, key, mode),
    )


def test_running_requires_a_lease(conn):
    task_id = add_task(conn)
    with pytest.raises(errors.CheckViolation):
        conn.execute("UPDATE tasks SET state = 'running' WHERE id = %s", (task_id,))
    conn.execute(
        "UPDATE tasks SET state = 'running', lease_owner = 'w', lease_expires_at = now()"
        " WHERE id = %s",
        (task_id,),
    )
    with pytest.raises(errors.CheckViolation):
        conn.execute("UPDATE tasks SET state = 'ready' WHERE id = %s", (task_id,))


def test_dedup_key_is_unique_among_unfinished_tasks(conn):
    first = add_task(conn, "report")
    with pytest.raises(errors.UniqueViolation):
        add_task(conn, "report")
    conn.execute(
        "UPDATE tasks SET state = 'cancelled', finished_at = now() WHERE id = %s",
        (first,),
    )
    add_task(conn, "report")


def test_task_cannot_depend_on_itself(conn):
    task_id = add_task(conn)
    with pytest.raises(errors.CheckViolation):
        conn.execute("INSERT INTO task_dependencies VALUES (%s, %s)", (task_id, task_id))


@pytest.mark.parametrize("key", ["", "/a", "a/", "a//b"])
def test_malformed_resource_keys_are_rejected(conn, key):
    task_id = add_task(conn)
    with pytest.raises(errors.CheckViolation):
        declare(conn, task_id, key)


def test_undeclared_resource_cannot_be_locked(conn):
    with pytest.raises(errors.ForeignKeyViolation):
        lock(conn, add_task(conn), "repo:orbit")


def test_only_one_exclusive_lock_per_key(conn):
    first, second = add_task(conn), add_task(conn)
    for task_id in (first, second):
        declare(conn, task_id, "repo:orbit")
    lock(conn, first, "repo:orbit")
    with pytest.raises(errors.UniqueViolation):
        lock(conn, second, "repo:orbit")


def test_undeclared_tool_class_is_unsafe(conn):
    tool_class = conn.execute(
        "INSERT INTO steps (task_id, sequence, fencing_token, tool, idempotency_key)"
        " VALUES (%s, 1, 1, 'send_email', 'k') RETURNING tool_class",
        (add_task(conn),),
    ).fetchone()[0]
    assert tool_class == "unsafe"


@pytest.mark.parametrize(
    "statement", ["UPDATE events SET type = 'x'", "DELETE FROM events", "TRUNCATE events"]
)
def test_events_are_append_only(conn, statement):
    conn.execute("INSERT INTO events (type) VALUES ('created')")
    with pytest.raises(errors.RaiseException, match="append-only"):
        conn.execute(statement)
