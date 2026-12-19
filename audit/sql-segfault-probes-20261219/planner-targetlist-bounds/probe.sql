DROP TABLE IF EXISTS planner_bounds_a;
CREATE TABLE planner_bounds_a(x int, y int);
INSERT INTO planner_bounds_a SELECT i, i % 3 FROM generate_series(1,20) AS g(i);

-- Hidden GROUP BY columns become resjunk target entries in the set-operation
-- leaves. The outer qual is eligible for subquery pushdown.
EXPLAIN (COSTS OFF)
SELECT * FROM (
    SELECT x FROM planner_bounds_a GROUP BY x, y
    UNION ALL
    SELECT x FROM planner_bounds_a GROUP BY x, y
) AS q
WHERE x > 5;

-- Mix a window output and a grouped set-operation leaf under the same pushdown
-- safety analysis.
EXPLAIN (COSTS OFF)
SELECT * FROM (
    SELECT x, row_number() OVER (PARTITION BY y ORDER BY x) AS rn
    FROM planner_bounds_a
    UNION ALL
    SELECT x, 1 FROM planner_bounds_a GROUP BY x, y
) AS q
WHERE x > 5;

SELECT 42;
DROP TABLE planner_bounds_a;
