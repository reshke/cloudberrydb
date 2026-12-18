CREATE ROLE trremap_user;
GRANT CREATE ON DATABASE postgres TO trremap_user;
SET ROLE trremap_user;
CREATE SCHEMA trremap_stale;
CREATE TYPE trremap_stale.inner_t AS (v integer);
CREATE TABLE trremap_stale.outer_t (nest trremap_stale.inner_t, bad integer, tail_i integer) DISTRIBUTED BY (tail_i);
INSERT INTO trremap_stale.outer_t VALUES (ROW(11)::trremap_stale.inner_t, 1000000000, 7);
CREATE TABLE trremap_stale.dist_t (id integer) DISTRIBUTED BY (id);
INSERT INTO trremap_stale.dist_t VALUES (1), (2);
CREATE PROCEDURE trremap_stale.run(c refcursor)
LANGUAGE plpgsql AS $$
DECLARE
    r record;
    n bigint;
BEGIN
    FETCH c INTO r;
    EXECUTE 'SELECT count(*) FROM trremap_stale.dist_t WHERE $1 IS NOT NULL' INTO n USING r;
    RAISE NOTICE 'dispatch result %', n;
    CLOSE c;
END
$$;
BEGIN;
DECLARE remap_stale_cur CURSOR WITH HOLD FOR
    SELECT x AS rowval FROM trremap_stale.outer_t x ORDER BY tail_i;
COMMIT;
ALTER TABLE trremap_stale.outer_t ALTER COLUMN bad TYPE text USING bad::text;
CALL trremap_stale.run('remap_stale_cur');
SELECT 42;
RESET ROLE;
DROP SCHEMA trremap_stale CASCADE;
REVOKE CREATE ON DATABASE postgres FROM trremap_user;
DROP ROLE trremap_user;
SELECT gp_segment_id, count(*) FROM gp_dist_random('gp_id') GROUP BY 1 ORDER BY 1;
