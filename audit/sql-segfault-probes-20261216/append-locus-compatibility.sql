BEGIN;
SET LOCAL optimizer = off;
SET LOCAL enable_parallel = on;
SET LOCAL enable_parallel_append = on;
SET LOCAL max_parallel_workers_per_gather = 2;
SET LOCAL parallel_setup_cost = 0;
SET LOCAL parallel_tuple_cost = 0;
CREATE SCHEMA cbprobe_append_locus;
CREATE TABLE cbprobe_append_locus.small (x int) DISTRIBUTED REPLICATED;
CREATE TABLE cbprobe_append_locus.large (x int) WITH (parallel_workers = 2) DISTRIBUTED REPLICATED;
INSERT INTO cbprobe_append_locus.small VALUES (1);
INSERT INTO cbprobe_append_locus.large SELECT generate_series(1, 10000);
ANALYZE cbprobe_append_locus.small;
ANALYZE cbprobe_append_locus.large;
EXPLAIN (COSTS OFF, VERBOSE)
SELECT x FROM cbprobe_append_locus.small
UNION ALL
SELECT x FROM cbprobe_append_locus.large;
ROLLBACK;
