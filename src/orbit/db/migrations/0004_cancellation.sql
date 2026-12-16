-- Set when a task must be cancelled as soon as its review is resolved.
ALTER TABLE tasks ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false;
