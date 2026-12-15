-- Probe distribution-locus translation when a subquery exposes only its
-- second output column, which is also the underlying table's hash key.
SET optimizer = off;

CREATE SCHEMA cbprobe_20261215_subquery_locus_projection;

CREATE TABLE cbprobe_20261215_subquery_locus_projection.t
(
  a1 integer,
  a2 integer,
  a3 integer,
  a4 integer,
  a5 integer,
  a6 integer,
  a7 integer,
  b integer
) DISTRIBUTED BY (b);

EXPLAIN (COSTS OFF)
SELECT q.y
FROM (
  SELECT a1 AS x, b AS y
  FROM cbprobe_20261215_subquery_locus_projection.t
  LIMIT 1
) AS q;

EXPLAIN (COSTS OFF)
SELECT q.y
FROM (
  SELECT min(a1) AS x, b AS y
  FROM cbprobe_20261215_subquery_locus_projection.t
  GROUP BY b
) AS q;

EXPLAIN (COSTS OFF)
SELECT q.k
FROM (
  SELECT max(a1) AS x1, max(a2) AS x2, max(a3) AS x3,
         max(a4) AS x4, max(a5) AS x5, max(a6) AS x6,
         max(a7) AS x7, b AS k
  FROM cbprobe_20261215_subquery_locus_projection.t
  GROUP BY b
) AS q;

SELECT 42;

DROP SCHEMA cbprobe_20261215_subquery_locus_projection CASCADE;
