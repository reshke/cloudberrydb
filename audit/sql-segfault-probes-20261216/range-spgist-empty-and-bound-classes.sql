\set ON_ERROR_STOP on
CREATE TEMP TABLE range_spgist_probe (id int4, r int4range);

-- Start with a leaf containing duplicate empty values, then make the index
-- route later inserts through the empty and non-empty branches.
INSERT INTO range_spgist_probe
SELECT i, 'empty'::int4range FROM generate_series(1, 15000) AS g(i);
CREATE INDEX range_spgist_probe_idx ON range_spgist_probe USING spgist (r);
INSERT INTO range_spgist_probe
SELECT 15000 + i,
       CASE i % 12
         WHEN 0 THEN 'empty'::int4range
         WHEN 1 THEN int4range(NULL::int4, lo, '()')
         WHEN 2 THEN int4range(lo, NULL::int4, '()')
         WHEN 3 THEN int4range(NULL::int4, NULL::int4, '()')
         WHEN 4 THEN int4range(lo, lo, '[]')
         ELSE int4range(lo, lo + (i % 97),
                        (ARRAY['[)', '(]', '()', '[]'])[i % 4 + 1])
       END
FROM (SELECT i, (i % 2000 - 1000)::int4 AS lo
      FROM generate_series(1, 30000) AS g(i)) AS vals;
ANALYZE range_spgist_probe;

SET optimizer = off;
SET enable_seqscan = off;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_spgist_probe WHERE r && int4range(-10, 10, '[]');
SELECT count(*) FROM range_spgist_probe WHERE r && int4range(-10, 10, '[]');
EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_spgist_probe WHERE r @> 0;
SELECT count(*) FROM range_spgist_probe WHERE r @> 0;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_spgist_probe WHERE r <@ int4range(-100, 100, '[]');
SELECT count(*) FROM range_spgist_probe WHERE r <@ int4range(-100, 100, '[]');
EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_spgist_probe WHERE r -|- int4range(0, 10, '[)');
SELECT count(*) FROM range_spgist_probe WHERE r -|- int4range(0, 10, '[)');
EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_spgist_probe WHERE r << int4range(0, 10, '[)');
SELECT count(*) FROM range_spgist_probe WHERE r << int4range(0, 10, '[)');
EXPLAIN (COSTS OFF)
SELECT count(*) FROM range_spgist_probe WHERE r >> int4range(0, 10, '[)');
SELECT count(*) FROM range_spgist_probe WHERE r >> int4range(0, 10, '[)');

DELETE FROM range_spgist_probe WHERE id % 7 = 0;
UPDATE range_spgist_probe
SET r = int4range(id % 200, id % 200 + 50, '[)')
WHERE id % 11 = 0;
VACUUM range_spgist_probe;
REINDEX INDEX range_spgist_probe_idx;
SELECT count(*) FROM range_spgist_probe WHERE r && int4range(-1000, 1000, '[]');
SELECT 42;
