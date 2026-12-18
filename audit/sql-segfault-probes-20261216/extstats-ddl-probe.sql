CREATE TEMP TABLE extstats_probe (a int, b int, c int, d text, e numeric, f date, g boolean, h float8);
INSERT INTO extstats_probe
SELECT i % 20, i % 20, i % 100, md5((i % 80)::text), (i % 30)::numeric,
       DATE '2020-01-01' + (i % 31), (i % 2 = 0), (i % 17)::float8
FROM generate_series(1, 20000) AS i;
CREATE STATISTICS extstats_probe_all (ndistinct, dependencies, mcv)
ON a, b, c, d, e, f, g, h FROM extstats_probe;
ANALYZE extstats_probe;
EXPLAIN (COSTS OFF) SELECT count(*) FROM extstats_probe
WHERE a = 1 AND b = 1 AND c = 1 AND d = md5('1') AND g;
ALTER TABLE extstats_probe DROP COLUMN c;
EXPLAIN (COSTS OFF) SELECT count(*) FROM extstats_probe
WHERE a = 1 AND b = 1 AND d = md5('1') AND g;
ALTER TABLE extstats_probe ADD COLUMN c int;
EXPLAIN (COSTS OFF) SELECT count(*) FROM extstats_probe
WHERE a = 1 AND b = 1 AND c IS NULL AND d = md5('1') AND g;
ANALYZE extstats_probe;
CREATE STATISTICS extstats_probe_expr (ndistinct, mcv)
ON (lower(d)), (a % 7), h FROM extstats_probe;
ANALYZE extstats_probe;
EXPLAIN (COSTS OFF) SELECT count(*) FROM extstats_probe
WHERE lower(d) = md5('1') AND (a % 7) = 1 AND h = 2;
ALTER TABLE extstats_probe ALTER COLUMN d TYPE varchar USING d::varchar;
EXPLAIN (COSTS OFF) SELECT count(*) FROM extstats_probe
WHERE lower(d) = md5('1') AND (a % 7) = 1 AND h = 2;
ANALYZE extstats_probe;
DROP TABLE extstats_probe;
SELECT 42;
