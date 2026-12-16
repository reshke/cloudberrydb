\set ON_ERROR_STOP on
SET optimizer = off;

CREATE TEMP TABLE array_agg_array_probe (id int, a int[])
DISTRIBUTED BY (id);

INSERT INTO array_agg_array_probe
SELECT i,
       CASE WHEN i % 2 = 0
            THEN array_fill(i, ARRAY[2, 3], ARRAY[0, 5])
            ELSE array_fill(NULL::int, ARRAY[2, 3], ARRAY[0, 5])
       END
FROM generate_series(1, 4000) AS rows(i);

EXPLAIN (COSTS OFF)
SELECT id % 32, array_agg(a)
FROM array_agg_array_probe
GROUP BY id % 32;

WITH aggregated AS MATERIALIZED (
    SELECT array_agg(a ORDER BY id) AS a
    FROM array_agg_array_probe
)
SELECT array_dims(a),
       array_length(a, 1),
       array_length(a, 2),
       array_length(a, 3),
       array_lower(a, 2),
       array_lower(a, 3),
       cardinality(a),
       a[1][0][5],
       a[2][0][5],
       a[4000][1][7]
FROM aggregated;

SELECT count(*), sum(cardinality(a))
FROM (
    SELECT id % 32 AS g, array_agg(a) AS a
    FROM array_agg_array_probe
    GROUP BY id % 32
) AS grouped;

DO $$
BEGIN
    BEGIN
        PERFORM array_agg(a)
        FROM (VALUES (ARRAY[1, 2]), (ARRAY[[1, 2], [3, 4]])) AS inputs(a);
        RAISE EXCEPTION 'expected dimension mismatch was not rejected';
    EXCEPTION WHEN array_subscript_error THEN
        NULL;
    END;

    BEGIN
        PERFORM array_agg(ARRAY[]::int[]);
        RAISE EXCEPTION 'expected empty-array input was not rejected';
    EXCEPTION WHEN array_subscript_error THEN
        NULL;
    END;
END
$$;

SELECT 42;
