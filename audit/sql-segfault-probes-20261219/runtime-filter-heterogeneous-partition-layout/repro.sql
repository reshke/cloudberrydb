CREATE TABLE rf_layout_other (k int) DISTRIBUTED BY (k);
INSERT INTO rf_layout_other SELECT i % 50 FROM generate_series(1, 400) AS g(i);
ANALYZE rf_layout_other;

CREATE TABLE rf_layout_parent (k int, val int)
  DISTRIBUTED BY (k) PARTITION BY RANGE (k);
CREATE TABLE rf_layout_p1 (k int, val int) DISTRIBUTED BY (k);
CREATE TABLE rf_layout_p2 (d int, k int, val int) DISTRIBUTED BY (k);
ALTER TABLE rf_layout_p2 DROP COLUMN d;
ALTER TABLE rf_layout_parent ATTACH PARTITION rf_layout_p1
  FOR VALUES FROM (0) TO (50);
ALTER TABLE rf_layout_parent ATTACH PARTITION rf_layout_p2
  FOR VALUES FROM (50) TO (100);
INSERT INTO rf_layout_parent
  SELECT i % 100, i % 7 FROM generate_series(1, 10000) AS g(i);
ANALYZE rf_layout_parent;

SET optimizer = off;
SET gp_enable_runtime_filter_pushdown = on;
SET enable_hashjoin = on;
SET enable_mergejoin = off;
SET enable_nestloop = off;

-- On the assert build this raises `invalid attribute number 3` on a segment.
EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF)
SELECT count(*)
FROM rf_layout_parent p JOIN rf_layout_other o ON p.val = o.k;

SELECT 42;
