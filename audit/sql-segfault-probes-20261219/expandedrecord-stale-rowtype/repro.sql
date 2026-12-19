-- Run as expandedrec_user after setup.sql. The final CALL raises a catchable
-- error after the fix; psql should continue to SELECT 42.
SET search_path = expandedrec, pg_catalog;

CREATE TYPE stale_t AS (a integer, b integer, c integer);
CREATE TABLE stale_table (id integer, val stale_t);
INSERT INTO stale_table VALUES (1, ROW(1, 0, 0)), (2, ROW(257, 0, 0));

CREATE PROCEDURE expandedrecord_probe(cur refcursor)
LANGUAGE plpgsql AS $$
DECLARE
    r record;
    r2 record;
BEGIN
    FETCH cur INTO r;
    r2 := r.val;
    RAISE NOTICE 'value %', r2.a;
    CLOSE cur;
END;
$$;

BEGIN;
DECLARE c CURSOR WITH HOLD FOR
    SELECT id, val FROM stale_table ORDER BY id;
COMMIT;

DROP TABLE stale_table;
ALTER TYPE stale_t ALTER ATTRIBUTE a TYPE text;
ALTER TYPE stale_t DROP ATTRIBUTE b;
ALTER TYPE stale_t DROP ATTRIBUTE c;

MOVE FORWARD 1 IN c;
CALL expandedrecord_probe('c');
SELECT 42;
