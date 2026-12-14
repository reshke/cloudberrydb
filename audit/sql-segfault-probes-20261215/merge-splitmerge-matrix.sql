SET optimizer=off;
SET statement_mem='128MB';
DROP TABLE IF EXISTS mt, ms;
CREATE TEMP TABLE mt(k int, v int, payload text) DISTRIBUTED BY(k);
CREATE TEMP TABLE ms(k int, nk int, v int, act int, payload text) DISTRIBUTED BY(k);
INSERT INTO mt SELECT g, g%97, repeat('t', g%256) FROM generate_series(1,1200) g;
INSERT INTO ms SELECT g, g+4000, g%131, g%4, repeat('s', g%256) FROM generate_series(600,1800) g;
ANALYZE mt; ANALYZE ms;
EXPLAIN (COSTS OFF) MERGE INTO mt t USING ms s ON (t.k=s.k)
 WHEN MATCHED AND s.act=0 THEN UPDATE SET k=s.nk, v=s.v, payload=s.payload
 WHEN MATCHED AND s.act=1 THEN DELETE
 WHEN MATCHED THEN UPDATE SET v=s.v
 WHEN NOT MATCHED THEN INSERT VALUES(s.k,s.v,s.payload);
MERGE INTO mt t USING ms s ON (t.k=s.k)
 WHEN MATCHED AND s.act=0 THEN UPDATE SET k=s.nk, v=s.v, payload=s.payload
 WHEN MATCHED AND s.act=1 THEN DELETE
 WHEN MATCHED THEN UPDATE SET v=s.v
 WHEN NOT MATCHED THEN INSERT VALUES(s.k,s.v,s.payload);
SELECT count(*), min(k), max(k) FROM mt;
DO $f$
DECLARE n int; q text;
BEGIN
FOR n IN 1..16 LOOP
  TRUNCATE mt;
  INSERT INTO mt SELECT g, g%97, repeat('t', (g+n)%256) FROM generate_series(1,1200) g;
  q := format('MERGE INTO mt t USING ms s ON (t.k=s.k) WHEN MATCHED AND s.act=%s THEN UPDATE SET k=s.nk,v=s.v,payload=s.payload WHEN MATCHED AND s.act=%s THEN DELETE WHEN MATCHED THEN UPDATE SET v=s.v WHEN NOT MATCHED THEN INSERT VALUES(s.k,s.v,s.payload)', n%4, (n+1)%4);
  EXECUTE q;
END LOOP;
END $f$;
SELECT count(*), sum(v) FROM mt;
SELECT 42;
