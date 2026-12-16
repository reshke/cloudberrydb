\set ON_ERROR_STOP on
CREATE TEMP TABLE range_gist_probe AS
WITH vals AS (
    SELECT i, (i % 2000 - 1000)::int4 AS lo
    FROM generate_series(1, 30000) AS g(i)
), ranges AS (
    SELECT i, lo,
           CASE i % 12
             WHEN 0 THEN 'empty'::int4range
             WHEN 1 THEN int4range(NULL::int4, lo, '()')
             WHEN 2 THEN int4range(lo, NULL::int4, '()')
             WHEN 3 THEN int4range(NULL::int4, NULL::int4, '()')
             WHEN 4 THEN int4range(lo, lo, '[]')
             ELSE int4range(lo, lo + (i % 97),
                            (ARRAY['[)', '(]', '()', '[]'])[i % 4 + 1])
           END AS r
    FROM vals
)
SELECT i, r,
       CASE WHEN i % 13 = 0 THEN '{}'::int4multirange
            ELSE int4multirange(r) +
                 int4multirange(int4range(lo + 120, lo + 130, '[)'))
       END AS mr
FROM ranges;

CREATE INDEX range_gist_probe_r_idx ON range_gist_probe USING gist (r);
CREATE INDEX range_gist_probe_mr_idx ON range_gist_probe USING gist (mr);
ANALYZE range_gist_probe;

SET enable_seqscan = off;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_gist_probe WHERE r && int4range(-10, 10, '[]');
SELECT count(*) FROM range_gist_probe WHERE r && int4range(-10, 10, '[]');
SELECT count(*) FROM range_gist_probe WHERE r @> 0;
SELECT count(*) FROM range_gist_probe WHERE r <@ int4range(-100, 100, '[]');

EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_gist_probe WHERE mr && int4range(-10, 10, '[]');
SELECT count(*) FROM range_gist_probe WHERE mr && int4range(-10, 10, '[]');
SELECT count(*) FROM range_gist_probe WHERE mr @> 0;
SELECT count(*) FROM range_gist_probe WHERE mr <@ int4multirange(int4range(-100, 100, '[]'));

DELETE FROM range_gist_probe WHERE i % 5 = 0;
VACUUM range_gist_probe;
REINDEX INDEX range_gist_probe_r_idx;
REINDEX INDEX range_gist_probe_mr_idx;
SELECT count(*) FROM range_gist_probe WHERE r && int4range(-1000, 1000, '[]');
SELECT 42;
