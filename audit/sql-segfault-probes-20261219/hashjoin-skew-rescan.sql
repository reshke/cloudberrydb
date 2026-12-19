SET work_mem = '512kB';
SET hash_mem_multiplier = 1;
SET enable_hashjoin = on;
SET enable_nestloop = off;
SET enable_mergejoin = off;
SET enable_memoize = off;
SET statement_timeout = '120s';
BEGIN;
CREATE TEMP TABLE hj_probe_outer AS
SELECT g::int AS k,
       (SELECT string_agg(md5((g * 37 + i)::text), '' ORDER BY i)
          FROM generate_series(1, 16) i) AS payload
FROM generate_series(1, 100000) g;
CREATE TEMP TABLE hj_probe_build AS
SELECT CASE WHEN g <= 100 THEN 1 ELSE g END::int AS k,
       md5(g::text)||md5((g+7)::text)||md5((g+11)::text)||md5((g+17)::text) AS payload
FROM generate_series(1, 10000) g;
ALTER TABLE hj_probe_build ALTER COLUMN k SET STATISTICS 1000;
ANALYZE hj_probe_outer;
ANALYZE hj_probe_build;
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF, TIMING OFF)
SELECT count(length(s.payload))
FROM generate_series(1, 5) o(i)
CROSS JOIN LATERAL (
    SELECT b.payload
    FROM (SELECT a.k, a.payload FROM hj_probe_outer a WHERE a.k >= o.i) a
    LEFT JOIN hj_probe_build b
      ON a.k = b.k AND length(a.payload) > 0
    LIMIT 1
) s;
SELECT 42;
ROLLBACK;
