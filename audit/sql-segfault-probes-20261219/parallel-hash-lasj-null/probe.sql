\pset pager off
DROP TABLE IF EXISTS lasj_probe_a;
DROP TABLE IF EXISTS lasj_probe_b;
SET optimizer = off;
SET max_parallel_workers_per_gather = 2;
SET max_parallel_workers = 4;
SET min_parallel_table_scan_size = 0;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET enable_parallel = on;
SET debug_parallel_query = on;
SET work_mem = '64kB';
SET enable_hashjoin = on;
SET enable_nestloop = off;
SET enable_mergejoin = off;
CREATE TABLE lasj_probe_a (k int, id int) DISTRIBUTED BY (k);
CREATE TABLE lasj_probe_b (k int) DISTRIBUTED BY (k);
INSERT INTO lasj_probe_a SELECT g, g FROM generate_series(1, 100000) AS g;
INSERT INTO lasj_probe_b
SELECT CASE WHEN g = 1 THEN NULL::int ELSE g END
FROM generate_series(1, 100000) AS g;
ANALYZE lasj_probe_a;
ANALYZE lasj_probe_b;
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF)
SELECT count(*)
FROM lasj_probe_a AS a
WHERE a.k NOT IN (SELECT b.k FROM lasj_probe_b AS b);
SELECT 42;
