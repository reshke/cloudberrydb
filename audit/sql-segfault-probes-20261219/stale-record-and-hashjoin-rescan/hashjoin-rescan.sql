SET work_mem = '4MB';
SET enable_hashjoin = on;
SET enable_nestloop = off;
SET enable_mergejoin = off;
SET enable_material = off;

CREATE TEMP TABLE hj_probe_a AS
  SELECT CASE WHEN g <= 3000 THEN 1 ELSE g END::int AS k
  FROM generate_series(1, 200000) g;
CREATE TEMP TABLE hj_probe_b AS
  SELECT CASE WHEN g <= 3000 THEN 1 ELSE g END::int AS k
  FROM generate_series(1, 200000) g;
ALTER TABLE hj_probe_a ALTER COLUMN k SET STATISTICS 1000;
ALTER TABLE hj_probe_b ALTER COLUMN k SET STATISTICS 1000;
ANALYZE hj_probe_a;
ANALYZE hj_probe_b;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT count(s.k)
FROM (VALUES (1), (2), (3)) o(k)
CROSS JOIN LATERAL (
  SELECT a.k
  FROM hj_probe_a a JOIN hj_probe_b b ON a.k = b.k
  WHERE o.k > 0
  LIMIT 1
) s;
SELECT 42;
