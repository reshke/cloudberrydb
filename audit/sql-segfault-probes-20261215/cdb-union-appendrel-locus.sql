-- Exercise appendrel-member subquery locus translation for UNION ALL.
SET optimizer = off;

CREATE SCHEMA cbprobe_20261215_union_appendrel_locus;

CREATE TABLE cbprobe_20261215_union_appendrel_locus.t1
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

CREATE TABLE cbprobe_20261215_union_appendrel_locus.t2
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
SELECT q.k
FROM (
  SELECT a1 AS x1, a2 AS x2, a3 AS x3, a4 AS x4,
         a5 AS x5, a6 AS x6, a7 AS x7, b AS k
  FROM cbprobe_20261215_union_appendrel_locus.t1
  UNION ALL
  SELECT a1 AS x1, a2 AS x2, a3 AS x3, a4 AS x4,
         a5 AS x5, a6 AS x6, a7 AS x7, b AS k
  FROM cbprobe_20261215_union_appendrel_locus.t2
) AS q;

SELECT 42;

DROP SCHEMA cbprobe_20261215_union_appendrel_locus CASCADE;
