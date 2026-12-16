\set ON_ERROR_STOP on
WITH values AS MATERIALIZED (
    SELECT lpad(i::text, 5, '0') || repeat('x', 2048) AS v
    FROM generate_series(1, 1500) AS rows(i)
), thresholds AS (
    SELECT array_agg(v ORDER BY v) AS a FROM values
)
SELECT array_length(a, 1),
       width_bucket('00001' || repeat('x', 2048), a),
       width_bucket('00750' || repeat('x', 2048), a),
       width_bucket('01500' || repeat('x', 2048), a),
       width_bucket('zzzzz' || repeat('x', 2048), a)
FROM thresholds;

SELECT width_bucket('b', '[0:5]={a,b,b,c,z,zz}'::text[]),
       width_bucket(1.5::numeric,
                    ARRAY[-'Infinity'::numeric, 0, 1, 2, 'Infinity'::numeric, 'NaN'::numeric]),
       width_bucket(1.5::float8,
                    ARRAY['-Infinity'::float8, 0, 1, 2, 'Infinity'::float8, 'NaN'::float8]),
       width_bucket(3, ARRAY[1, 2, 2, 4]);

SELECT width_bucket('anything', ARRAY[]::text[]);

DO $$
BEGIN
    BEGIN
        PERFORM width_bucket('b', ARRAY['a', NULL, 'z']::text[]);
    EXCEPTION WHEN null_value_not_allowed THEN
        NULL;
    END;

    BEGIN
        PERFORM width_bucket('b', ARRAY[['a', 'b'], ['c', 'd']]::text[]);
    EXCEPTION WHEN array_subscript_error THEN
        NULL;
    END;
END
$$;

SELECT 42;
