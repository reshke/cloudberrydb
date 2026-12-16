\set ON_ERROR_STOP on
SET optimizer = off;

WITH src(a) AS (
    VALUES (ARRAY[[1, 2], [3, 4]]::int4[]),
           (ARRAY[[5, 6], [7, 8]]::int4[]),
           (array_fill(2, ARRAY[2, 2], ARRAY[0, -3])::int4[]),
           (array_fill(-1, ARRAY[2, 2], ARRAY[-5, 9])::int4[])
)
SELECT sum(a), array_dims(sum(a)) FROM src;

WITH src(a) AS (
    SELECT ARRAY[i::int2, (i % 7)::int2]::int2[]
    FROM generate_series(1, 1000) AS g(i)
)
SELECT sum(a) FROM src;

SELECT int4_matrix_accum(NULL::int8[], ARRAY[1, 2]::int4[]),
       array_dims(int4_matrix_accum(NULL::int8[], ARRAY[1, 2]::int4[]));
SELECT int4_matrix_accum(ARRAY[10, 20]::int8[],
                         array_fill(1, ARRAY[2], ARRAY[0])::int4[]);
SELECT sum(a) FROM (SELECT ARRAY[]::int4[] AS a WHERE false) AS empty_input;

WITH src(labels, attr, value) AS (
    SELECT ARRAY['a', 'b', 'c']::text[],
           (ARRAY['a', 'b', 'c'])[i % 3 + 1],
           (i % 101 - 50)::int4
    FROM generate_series(1, 10000) AS g(i)
)
SELECT pivot_sum(labels, attr, value) FROM src;

SELECT pivot_sum(ARRAY[NULL::text, 'x', 'x'], 'x', 5);
SELECT pivot_sum(ARRAY['x', 'y'], 'missing', 5) IS NULL;
SELECT 42;
