\set ON_ERROR_STOP on
WITH t(ord, val, percentile, total_rows, peer_count) AS (
    VALUES (1, interval '1 second', 0.9::float8, 10::int8, 1::int8),
           (2, interval '2 seconds', 0.25::float8, 4::int8, 1::int8)
)
SELECT ord,
       gp_percentile_cont(val, percentile, total_rows, peer_count)
           OVER (ORDER BY ord ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM t;
SELECT 42;
