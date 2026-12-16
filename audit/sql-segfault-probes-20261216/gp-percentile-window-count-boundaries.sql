\set ON_ERROR_STOP on
SET optimizer = off;

WITH t(ord, val, percentile, total_rows, peer_count) AS (
    VALUES (1, interval '1 second', 0.5::float8,
            9223372036854775807::int8, 9223372036854775807::int8),
           (2, interval '2 seconds', 0.5::float8,
            9223372036854775807::int8, 9223372036854775807::int8),
           (3, interval '3 seconds', 0.5::float8,
            9223372036854775807::int8, 1::int8)
)
SELECT ord, gp_percentile_cont(val, percentile, total_rows, peer_count)
           OVER (ORDER BY ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM t;

WITH t(ord, val, percentile, total_rows, peer_count) AS (
    VALUES (1, interval '1 second', 0.5::float8,
            '-9223372036854775808'::int8, '-9223372036854775808'::int8),
           (2, interval '2 seconds', 1.0::float8,
            '-9223372036854775808'::int8, 1::int8)
)
SELECT ord, gp_percentile_cont(val, percentile, total_rows, peer_count)
           OVER (ORDER BY ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM t;

SELECT 42;
