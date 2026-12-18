SET statement_timeout = '90s';
DROP SCHEMA IF EXISTS planner_nset2_20261219 CASCADE;
CREATE SCHEMA planner_nset2_20261219;
CREATE VIEW planner_nset2_20261219.v0 AS SELECT 0::int AS a LIMIT 1;
DO $$
DECLARE i int;
BEGIN
  FOR i IN 1..1500 LOOP
    EXECUTE format(
      'CREATE VIEW planner_nset2_20261219.v%s AS '
      'SELECT * FROM planner_nset2_20261219.v%s UNION ALL SELECT %s::int',
      i, i - 1, i);
  END LOOP;
END $$;

SET optimizer = off;

EXPLAIN (COSTS OFF)
SELECT o.x
FROM (VALUES (501)) AS o(x)
CROSS JOIN LATERAL (
  SELECT v.a
  FROM planner_nset2_20261219.v500 AS v
  WHERE v.a = o.x
  GROUP BY v.a
) AS q;

EXPLAIN (COSTS OFF)
SELECT o.x
FROM (VALUES (1001)) AS o(x)
CROSS JOIN LATERAL (
  SELECT v.a
  FROM planner_nset2_20261219.v1000 AS v
  WHERE v.a = o.x
  GROUP BY v.a
) AS q;
