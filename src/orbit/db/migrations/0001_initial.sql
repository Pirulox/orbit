-- Coordination state, as designed in docs/design/0001-coordination-model.md.
-- Subtasks (parent_id and the "waiting" state) are outside the v0.1 scope.

CREATE TABLE tasks (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_type       text NOT NULL CHECK (agent_type <> ''),
    payload          jsonb NOT NULL DEFAULT '{}',
    state            text NOT NULL DEFAULT 'pending' CHECK (state IN (
                         'pending', 'ready', 'running', 'needs_review',
                         'succeeded', 'failed', 'cancelled')),
    state_reason     text,
    result           jsonb,
    priority         integer NOT NULL DEFAULT 0,
    dedup_key        text,
    -- Incremented by every claim; calls carrying an older value are stale.
    fencing_token    bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    lease_owner      text,
    lease_expires_at timestamptz,
    attempts         integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts     integer NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    -- Retry backoff: the task cannot be claimed before this time.
    available_at     timestamptz NOT NULL DEFAULT now(),
    created_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,
    CHECK (attempts <= max_attempts),
    CONSTRAINT tasks_lease_iff_running CHECK (
        (state = 'running') = (lease_owner IS NOT NULL)
        AND (state = 'running') = (lease_expires_at IS NOT NULL)),
    CONSTRAINT tasks_finished_iff_final CHECK (
        (state IN ('succeeded', 'failed', 'cancelled')) = (finished_at IS NOT NULL))
);

CREATE UNIQUE INDEX tasks_unfinished_dedup_key ON tasks (dedup_key)
    WHERE state NOT IN ('succeeded', 'failed', 'cancelled');
CREATE INDEX tasks_claim_order ON tasks (priority DESC, created_at)
    WHERE state = 'ready';
CREATE INDEX tasks_lease_expiry ON tasks (lease_expires_at)
    WHERE state = 'running';

-- Cycles longer than one task are rejected by the code that creates tasks.
CREATE TABLE task_dependencies (
    task_id       uuid NOT NULL REFERENCES tasks,
    depends_on_id uuid NOT NULL REFERENCES tasks,
    PRIMARY KEY (task_id, depends_on_id),
    CHECK (task_id <> depends_on_id)
);

CREATE INDEX task_dependencies_reverse ON task_dependencies (depends_on_id);

-- Resources a task declares. Keys are hierarchical: 'repo:orbit/src/api'.
CREATE TABLE task_resources (
    task_id      uuid NOT NULL REFERENCES tasks,
    resource_key text NOT NULL CHECK (
                     resource_key <> '' AND resource_key !~ '(^/|//|/$)'),
    mode         text NOT NULL CHECK (mode IN ('shared', 'exclusive')),
    PRIMARY KEY (task_id, resource_key)
);

-- Locks currently held. Only declared resources can be locked.
CREATE TABLE resource_locks (
    task_id      uuid NOT NULL,
    resource_key text NOT NULL,
    mode         text NOT NULL CHECK (mode IN ('shared', 'exclusive')),
    acquired_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, resource_key),
    FOREIGN KEY (task_id, resource_key) REFERENCES task_resources
);

-- Last line of defence. Conflicts between parent and child keys, and between
-- shared and exclusive locks, are checked by the claim transaction.
CREATE UNIQUE INDEX resource_locks_one_exclusive ON resource_locks (resource_key)
    WHERE mode = 'exclusive';

-- Journal of model and tool calls.
CREATE TABLE steps (
    task_id         uuid NOT NULL REFERENCES tasks,
    sequence        integer NOT NULL CHECK (sequence > 0),
    fencing_token   bigint NOT NULL,
    tool            text NOT NULL CHECK (tool <> ''),
    tool_class      text NOT NULL DEFAULT 'unsafe' CHECK (
                        tool_class IN ('read_only', 'idempotent', 'unsafe')),
    input           jsonb NOT NULL DEFAULT '{}',
    idempotency_key text NOT NULL UNIQUE,
    status          text NOT NULL DEFAULT 'started' CHECK (
                        status IN ('started', 'completed')),
    result          jsonb,
    started_at      timestamptz NOT NULL DEFAULT now(),
    completed_at    timestamptz,
    PRIMARY KEY (task_id, sequence),
    CHECK ((status = 'completed') = (completed_at IS NOT NULL))
);

CREATE TABLE events (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id    uuid REFERENCES tasks,
    type       text NOT NULL CHECK (type <> ''),
    payload    jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX events_by_task ON events (task_id, id);

CREATE FUNCTION reject_event_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'events is append-only';
END
$$;

CREATE TRIGGER events_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_event_change();
