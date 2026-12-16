\set ON_ERROR_STOP on
SET optimizer = off;

CREATE TEMP TABLE src (id int, junk text, b text);
ALTER TABLE src ALTER COLUMN b SET STORAGE EXTERNAL;
INSERT INTO src VALUES (1, 'x', repeat('ffoob', 4000));
ALTER TABLE src DROP COLUMN junk;

CREATE TEMP TABLE snap2 (big text, whole jsonb);
CREATE TEMP TABLE driver (id int PRIMARY KEY, v int NOT NULL DEFAULT 0);
INSERT INTO driver VALUES (1);

CREATE FUNCTION pg_temp.snapshot(p pg_temp.src) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO pg_temp.snap2 (big, whole)
    VALUES (p.b, to_jsonb(p));
END
$$;

CREATE FUNCTION pg_temp.bump() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    r pg_temp.src%ROWTYPE;
BEGIN
    FOR r IN SELECT s.* FROM pg_temp.src AS s LOOP
        PERFORM pg_temp.snapshot(r);
    END LOOP;
    RETURN NULL;
END
$$;

CREATE TRIGGER driver_au
AFTER UPDATE ON driver
FOR EACH ROW EXECUTE FUNCTION pg_temp.bump();

SET plan_cache_mode = force_generic_plan;
UPDATE driver SET v = v + 1 WHERE id = 1;

DO $$
DECLARE
    operation text;
BEGIN
    FOR operation IN
        SELECT ops.operation FROM unnest(ARRAY[
            'SELECT jsonb_typeof(whole) FROM snap2',
            'SELECT whole ? ''b'' FROM snap2',
            'SELECT whole ?| ARRAY[''b''] FROM snap2',
            'SELECT whole @> ''{}''::jsonb FROM snap2',
            'SELECT whole -> ''b'' FROM snap2',
            'SELECT whole #> ''{b}'' FROM snap2',
            'SELECT whole #>> ''{b}'' FROM snap2',
            'SELECT jsonb_array_length(whole) FROM snap2',
            'SELECT jsonb_object_keys(whole) FROM snap2',
            'SELECT jsonb_each(whole) FROM snap2',
            'SELECT jsonb_each_text(whole) FROM snap2',
            'SELECT jsonb_pretty(whole) FROM snap2',
            'SELECT jsonb_strip_nulls(whole) FROM snap2',
            'SELECT jsonb_set(whole, ''{b}'', ''1''::jsonb) FROM snap2',
            'SELECT jsonb_path_query_first(whole, ''$.b'') FROM snap2',
            'SELECT hashjsonb(whole) FROM snap2',
            'SELECT whole = whole FROM snap2',
            'SELECT whole < whole FROM snap2',
            'SELECT whole::text FROM snap2',
            'SELECT jsonb_send(whole) FROM snap2'
        ]) AS ops(operation)
    LOOP
        BEGIN
            EXECUTE operation;
            RAISE NOTICE 'OK: %', operation;
        EXCEPTION WHEN OTHERS THEN
            RAISE NOTICE 'ERROR: % => %', operation, SQLERRM;
        END;
    END LOOP;

    BEGIN
        EXECUTE 'CREATE INDEX snap2_whole_gin ON snap2 USING gin (whole)';
        RAISE NOTICE 'OK: jsonb_ops GIN index';
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'ERROR: jsonb_ops GIN index => %', SQLERRM;
    END;

    BEGIN
        EXECUTE 'CREATE INDEX snap2_whole_path_gin ON snap2 USING gin (whole jsonb_path_ops)';
        RAISE NOTICE 'OK: jsonb_path_ops GIN index';
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'ERROR: jsonb_path_ops GIN index => %', SQLERRM;
    END;
END
$$;

SELECT count(*) FROM snap2;
SELECT 42;
