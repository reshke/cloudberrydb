SET optimizer=off;
SET enable_incremental_sort=on;
SET enable_seqscan=off;
SET enable_hashagg=off;
SET work_mem='64kB';
DROP TABLE IF EXISTS inc_probe;
CREATE TEMP TABLE inc_probe(g int, x int, y text) DISTRIBUTED BY(g);
INSERT INTO inc_probe SELECT CASE WHEN i<100 THEN 1 ELSE i%257 END, (i*7919)%8191, repeat('v', i%256) FROM generate_series(1,60000) i;
CREATE INDEX ON inc_probe(g);
ANALYZE inc_probe;
EXPLAIN (COSTS OFF) SELECT g,x,row_number() OVER (PARTITION BY g ORDER BY x),sum(x) OVER (PARTITION BY g ORDER BY x ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) FROM inc_probe ORDER BY g,x LIMIT 5000;
SELECT count(*) FROM (SELECT g,x,row_number() OVER (PARTITION BY g ORDER BY x),sum(x) OVER (PARTITION BY g ORDER BY x ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) FROM inc_probe ORDER BY g,x LIMIT 5000) q;
DO $f$
DECLARE n int; q text;
BEGIN
FOR n IN 1..40 LOOP
 q := format('SELECT count(*) FROM (SELECT g,x, row_number() OVER (PARTITION BY g ORDER BY x %s), sum(x) OVER (PARTITION BY g ORDER BY x ROWS BETWEEN %s PRECEDING AND CURRENT ROW), lag(y,%s) OVER (PARTITION BY g ORDER BY x) FROM inc_probe ORDER BY g,x LIMIT %s) q', CASE WHEN n%2=0 THEN 'ASC NULLS FIRST' ELSE 'DESC NULLS LAST' END, n%16, n%8, 1000+n*37);
 EXECUTE q;
END LOOP;
END $f$;
SELECT 42;
