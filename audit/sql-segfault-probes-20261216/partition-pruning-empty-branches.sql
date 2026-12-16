\set ON_ERROR_STOP on
CREATE TEMP TABLE prune_root (a int4, b int4, payload text)
PARTITION BY RANGE (a);

CREATE TEMP TABLE prune_r0 PARTITION OF prune_root
    FOR VALUES FROM (0) TO (100) PARTITION BY LIST (b);
CREATE TEMP TABLE prune_r0_1 PARTITION OF prune_r0 FOR VALUES IN (1, 2);
CREATE TEMP TABLE prune_r0_default PARTITION OF prune_r0 DEFAULT;

CREATE TEMP TABLE prune_r1 PARTITION OF prune_root
    FOR VALUES FROM (100) TO (200) PARTITION BY RANGE (b);
CREATE TEMP TABLE prune_r1_0 PARTITION OF prune_r1 FOR VALUES FROM (0) TO (10);
CREATE TEMP TABLE prune_r1_1 PARTITION OF prune_r1 FOR VALUES FROM (10) TO (20);
CREATE TEMP TABLE prune_r1_default PARTITION OF prune_r1 DEFAULT;

-- This partitioned child intentionally has no leaf partitions.
CREATE TEMP TABLE prune_empty_branch PARTITION OF prune_root
    FOR VALUES FROM (200) TO (300) PARTITION BY LIST (b);
CREATE TEMP TABLE prune_root_default PARTITION OF prune_root DEFAULT;

INSERT INTO prune_root VALUES
    (-1, 1, 'root default'), (0, 1, 'lower edge'), (99, 2, 'upper edge'),
    (50, 9, 'subpartition default'), (100, 0, 'range lower'),
    (150, 15, 'range middle'), (199, 99, 'range default'),
    (300, 1, 'top default'), (NULL, 1, 'null key default');

CREATE INDEX prune_root_a_idx ON prune_root (a);
ANALYZE prune_root;

SET optimizer = off;
SET plan_cache_mode = force_generic_plan;
PREPARE prune_by_a(int4) AS SELECT count(*) FROM prune_root WHERE a = $1;
EXPLAIN (COSTS OFF) EXECUTE prune_by_a(250);
EXECUTE prune_by_a(250);
EXECUTE prune_by_a(50);
EXECUTE prune_by_a(150);
EXECUTE prune_by_a(300);

SET enable_partition_pruning = off;
SELECT count(*) FROM prune_root WHERE a BETWEEN 0 AND 199 AND b = 15;
SET enable_partition_pruning = on;
SELECT count(*) FROM prune_root WHERE a BETWEEN 0 AND 199 AND b = 15;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM prune_root r
JOIN (VALUES (1), (50), (150), (250), (300), (NULL)) AS p(a) USING (a);
SELECT count(*) FROM prune_root r
JOIN (VALUES (1), (50), (150), (250), (300), (NULL)) AS p(a) USING (a);

DELETE FROM prune_root WHERE a >= 200;
UPDATE prune_root SET payload = payload || ' updated' WHERE a IS NULL OR a = 0;
SELECT count(*) FROM prune_root;
SELECT 42;
