\set ON_ERROR_STOP on
CREATE TEMP TABLE date_spg AS
WITH v AS (SELECT i, date '2000-01-01' + (i % 1000) AS lo
           FROM generate_series(1, 6000) AS g(i))
SELECT i,
       CASE i % 10
         WHEN 0 THEN 'empty'::daterange
         WHEN 1 THEN daterange(NULL::date, lo, '()')
         WHEN 2 THEN daterange(lo, NULL::date, '()')
         WHEN 3 THEN daterange(NULL::date, NULL::date, '()')
         WHEN 4 THEN daterange('infinity'::date, 'infinity'::date, '[]')
         ELSE daterange(lo, lo + (i % 31), (ARRAY['[)', '(]', '()', '[]'])[i % 4 + 1])
       END AS r
FROM v;
CREATE INDEX date_spg_idx ON date_spg USING spgist (r);

CREATE TEMP TABLE timestamp_spg AS
WITH v AS (SELECT i, timestamp '2000-01-01' + (i % 1000) * interval '1 day' AS lo
           FROM generate_series(1, 6000) AS g(i))
SELECT i,
       CASE i % 10
         WHEN 0 THEN 'empty'::tsrange
         WHEN 1 THEN tsrange(NULL::timestamp, lo, '()')
         WHEN 2 THEN tsrange(lo, NULL::timestamp, '()')
         WHEN 3 THEN tsrange(NULL::timestamp, NULL::timestamp, '()')
         WHEN 4 THEN tsrange('-infinity'::timestamp, 'infinity'::timestamp, '[]')
         ELSE tsrange(lo, lo + (i % 31) * interval '1 hour',
                      (ARRAY['[)', '(]', '()', '[]'])[i % 4 + 1])
       END AS r
FROM v;
CREATE INDEX timestamp_spg_idx ON timestamp_spg USING spgist (r);

CREATE TEMP TABLE numeric_spg AS
WITH v AS (SELECT i, ((i % 2000) - 1000)::numeric / 10 AS lo
           FROM generate_series(1, 6000) AS g(i))
SELECT i,
       CASE i % 10
         WHEN 0 THEN 'empty'::numrange
         WHEN 1 THEN numrange(NULL::numeric, lo, '()')
         WHEN 2 THEN numrange(lo, NULL::numeric, '()')
         WHEN 3 THEN numrange(NULL::numeric, NULL::numeric, '()')
         WHEN 4 THEN numrange('NaN'::numeric, 'NaN'::numeric, '[]')
         WHEN 5 THEN numrange('-Infinity'::numeric, 'Infinity'::numeric, '()')
         ELSE numrange(lo, lo + (i % 31)::numeric,
                       (ARRAY['[)', '(]', '()', '[]'])[i % 4 + 1])
       END AS r
FROM v;
CREATE INDEX numeric_spg_idx ON numeric_spg USING spgist (r);

SET optimizer = off;
SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT count(*) FROM date_spg WHERE r && daterange(date '2001-01-01', date '2001-06-01', '[]');
SELECT count(*) FROM date_spg WHERE r && daterange(date '2001-01-01', date '2001-06-01', '[]');
SELECT count(*) FROM date_spg WHERE r -|- daterange(date '2001-01-01', date '2001-06-01', '[]');
EXPLAIN (COSTS OFF) SELECT count(*) FROM timestamp_spg WHERE r @> timestamp '2001-01-01';
SELECT count(*) FROM timestamp_spg WHERE r @> timestamp '2001-01-01';
SELECT count(*) FROM timestamp_spg WHERE r << tsrange(timestamp '2001-01-01', timestamp '2001-06-01', '[)');
EXPLAIN (COSTS OFF) SELECT count(*) FROM numeric_spg WHERE r && numrange(-10, 10, '[]');
SELECT count(*) FROM numeric_spg WHERE r && numrange(-10, 10, '[]');
SELECT count(*) FROM numeric_spg WHERE r @> 'NaN'::numeric;

DELETE FROM date_spg WHERE i % 9 = 0;
UPDATE timestamp_spg SET r = 'empty'::tsrange WHERE i % 13 = 0;
VACUUM date_spg;
VACUUM timestamp_spg;
VACUUM numeric_spg;
REINDEX INDEX date_spg_idx;
REINDEX INDEX timestamp_spg_idx;
REINDEX INDEX numeric_spg_idx;
SELECT 42;
