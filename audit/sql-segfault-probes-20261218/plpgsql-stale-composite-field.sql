DROP PROCEDURE IF EXISTS stale_field_probe(refcursor);
DROP TABLE IF EXISTS stale_field_tab;
DROP TYPE IF EXISTS stale_field_t CASCADE;
CREATE TYPE stale_field_t AS (a integer, b integer, c integer);
CREATE TABLE stale_field_tab(id integer, val stale_field_t);
INSERT INTO stale_field_tab VALUES (1, ROW(1,0,0)), (2, ROW(257,0,0));
CREATE PROCEDURE stale_field_probe(cur refcursor)
LANGUAGE plpgsql AS $$
DECLARE
    r record;
BEGIN
    FETCH cur INTO r;
    RAISE NOTICE 'value %', (r.val).a;
    CLOSE cur;
END;
$$;
BEGIN;
DECLARE c CURSOR WITH HOLD FOR SELECT val FROM stale_field_tab ORDER BY id;
COMMIT;
DROP TABLE stale_field_tab;
ALTER TYPE stale_field_t ALTER ATTRIBUTE a TYPE text;
ALTER TYPE stale_field_t DROP ATTRIBUTE b;
ALTER TYPE stale_field_t DROP ATTRIBUTE c;
MOVE FORWARD 1 IN c;
CALL stale_field_probe('c');
SELECT 42;
