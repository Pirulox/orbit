-- A completed step has either a result or a known error.
ALTER TABLE steps ADD COLUMN error text;
ALTER TABLE steps ADD CONSTRAINT steps_error_only_if_completed
    CHECK (error IS NULL OR (status = 'completed' AND result IS NULL));
