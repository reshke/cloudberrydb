DROP SCHEMA IF EXISTS parallel_hash_mpp_20261218 CASCADE;
CREATE SCHEMA parallel_hash_mpp_20261218;
SET search_path = parallel_hash_mpp_20261218, pg_catalog;
CREATE TABLE a (k int4, id int4, payload text) DISTRIBUTED BY (k);
CREATE TABLE b (k int4, id int4, payload text) DISTRIBUTED BY (k);
INSERT INTO a SELECT CASE WHEN g % 53 = 0 THEN NULL WHEN g % 10 = 0 THEN 0 ELSE g % 401 END, g, repeat(md5(g::text), (g % 8) + 1) FROM generate_series(1, 10000) AS g;
INSERT INTO b SELECT CASE WHEN g % 47 = 0 THEN NULL WHEN g % 10 = 0 THEN 0 ELSE g % 401 END, g, repeat(md5((g + 17)::text), (g % 7) + 1) FROM generate_series(1, 10000) AS g;
ANALYZE a;
ANALYZE b;
SET optimizer = off;
SET enable_parallel = on;
SET max_parallel_workers_per_gather = 2;
SET max_parallel_workers = 4;
SET min_parallel_table_scan_size = 0;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET debug_parallel_query = on;
SET work_mem = '64kB';
SET enable_hashjoin = on;
SET enable_mergejoin = off;
SET enable_nestloop = off;
SET enable_indexscan = off;
SET enable_bitmapscan = off;
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF)
SELECT count(*) FROM a JOIN b ON a.k = b.k WHERE a.id % 3 = 0;
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF)
SELECT count(*) FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k);
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF)
SELECT count(*) FROM a FULL JOIN b ON a.k = b.k WHERE a.k IS NULL OR b.k IS NULL;
SELECT 42;
RESET search_path;
DROP SCHEMA parallel_hash_mpp_20261218 CASCADE;
SELECT 42;
