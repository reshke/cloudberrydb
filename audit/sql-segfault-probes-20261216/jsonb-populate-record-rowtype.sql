-- A stale named-composite tuple is deformed using the relation's new descriptor.
CREATE TEMP TABLE stale_record(a integer, b integer);
DO $$
DECLARE
    r stale_record%ROWTYPE;
BEGIN
    INSERT INTO stale_record VALUES (1000000000, 42);
    SELECT * INTO r FROM stale_record;
    ALTER TABLE stale_record ALTER COLUMN a TYPE text USING a::text;
    PERFORM jsonb_populate_record(r, '{"b":2}'::jsonb);
END;
$$;
SELECT 42;
