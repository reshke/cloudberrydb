\set ON_ERROR_STOP on
SET max_parallel_workers_per_gather = 4;
SET enable_parallel = on;
SET min_parallel_index_scan_size = 0;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SET debug_parallel_query = on;

CREATE TEMP TABLE parallel_sa_probe AS
SELECT g AS id, (g % 4)::int AS k
FROM generate_series(1, 500000) AS g;
CREATE INDEX parallel_sa_probe_k_idx ON parallel_sa_probe (k);
ANALYZE parallel_sa_probe;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT sum(id)
FROM parallel_sa_probe
WHERE k = ANY (ARRAY[0, 1, 2, 3, 0, 1, NULL]::int[]);

SELECT 42;
