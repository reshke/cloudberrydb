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

SELECT count(*), max(length(big)), max(length(whole::text)) FROM snap2;
SELECT 42;
