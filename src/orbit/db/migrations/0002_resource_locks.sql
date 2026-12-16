-- Since when a ready task has been held back by other tasks' resources. After
-- a configurable wait it reserves its own, so it cannot be overtaken forever.
ALTER TABLE tasks ADD COLUMN blocked_since timestamptz;
ALTER TABLE tasks ADD CONSTRAINT tasks_blocked_only_if_ready
    CHECK (blocked_since IS NULL OR state = 'ready');

-- 'a/../b' would be a second name for 'b' and escape its locks.
ALTER TABLE task_resources ADD CONSTRAINT task_resources_no_relative_segments
    CHECK (resource_key !~ '(^|/)\.\.?(/|$)');

-- A key overlaps itself, its ancestors and its descendants.
CREATE FUNCTION resource_keys_overlap(a text, b text) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT a = b OR starts_with(a, b || '/') OR starts_with(b, a || '/')
$$;
