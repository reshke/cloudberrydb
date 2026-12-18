DROP SCHEMA IF EXISTS parallel_worker_probe_20261218 CASCADE;
CREATE SCHEMA parallel_worker_probe_20261218;
SET search_path = parallel_worker_probe_20261218, pg_catalog;
CREATE TABLE t (i int4, n int8, txt text) DISTRIBUTED BY (i);
INSERT INTO t SELECT g, g::int8 * 17, md5(g::text) FROM generate_series(1, 250000) AS g;
ANALYZE t;
SET optimizer = off;
SET enable_parallel = on;
SET max_parallel_workers_per_gather = 4;
SET max_parallel_workers = 8;
SET min_parallel_table_scan_size = 0;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET debug_parallel_query = on;
SET enable_indexscan = off;
SET enable_bitmapscan = off;
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF)
SELECT i % 97, count(*), sum(n), max(length(txt)) FROM t GROUP BY 1;
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF)
SELECT count(*) FROM t AS a JOIN t AS b ON a.i = b.i WHERE a.i % 19 = 0;
SELECT 42;
RESET search_path;
DROP SCHEMA parallel_worker_probe_20261218 CASCADE;
SELECT 42;
