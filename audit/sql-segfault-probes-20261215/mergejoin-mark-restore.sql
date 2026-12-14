SET optimizer=off;
SET enable_hashjoin=off;
SET enable_nestloop=off;
SET enable_mergejoin=on;
SET enable_material=on;
SET work_mem='64kB';
DROP TABLE IF EXISTS sj_outer, sj_inner;
CREATE TEMP TABLE sj_outer (k int, k2 int, v int, payload text) DISTRIBUTED BY (k);
CREATE TEMP TABLE sj_inner (k int, k2 int, v int, payload text) DISTRIBUTED BY (k);
INSERT INTO sj_outer SELECT CASE WHEN g%97=0 THEN NULL ELSE g%101 END, (g/5)%17, g, repeat('o', (g%4)*120) FROM generate_series(1,6000) g;
INSERT INTO sj_inner SELECT CASE WHEN g%89=0 THEN NULL ELSE g%101 END, (g/7)%19, g, repeat('i', (g%4)*120) FROM generate_series(1,7500) g;
EXPLAIN (COSTS OFF) SELECT count(*) FROM sj_outer o JOIN sj_inner i ON o.k=i.k WHERE i.v%11<>0 AND o.v%13<>0;
EXPLAIN (COSTS OFF) SELECT count(*) FROM sj_outer o LEFT JOIN sj_inner i ON o.k=i.k AND i.v%7=0 WHERE o.v%17<>0;
EXPLAIN (COSTS OFF) SELECT count(*) FROM sj_outer o FULL JOIN sj_inner i ON o.k=i.k AND o.k2=i.k2 WHERE coalesce(o.v,i.v)%23<>0;
EXPLAIN (COSTS OFF) SELECT count(*) FROM sj_outer o LEFT JOIN sj_inner i ON o.k=i.k WHERE i.v IS NULL OR (i.v%31=0 AND o.v%29<>0);
EXPLAIN (COSTS OFF) SELECT count(*) FROM sj_outer o WHERE EXISTS (SELECT 1 FROM sj_inner i WHERE i.k=o.k AND i.v%19=0);
DO $f$
DECLARE q text; n int;
BEGIN
  FOR n IN 1..40 LOOP
    q := CASE n%8
      WHEN 0 THEN format('SELECT count(*) FROM sj_outer o JOIN sj_inner i ON o.k=i.k WHERE o.v %% %s <> 0 AND i.v %% %s <> 0', 2+n%31, 3+n%37)
      WHEN 1 THEN format('SELECT count(*) FROM sj_outer o LEFT JOIN sj_inner i ON o.k=i.k AND i.v %% %s = 0 WHERE o.v %% %s <> 0', 2+n%23, 3+n%29)
      WHEN 2 THEN format('SELECT count(*) FROM sj_outer o FULL JOIN sj_inner i ON o.k=i.k AND o.k2=i.k2 WHERE coalesce(o.v,i.v) %% %s <> 0', 2+n%31)
      WHEN 3 THEN format('SELECT count(*) FROM sj_outer o LEFT JOIN sj_inner i ON o.k=i.k WHERE i.k IS NULL AND o.v %% %s <> 0', 2+n%19)
      WHEN 4 THEN format('SELECT count(*) FROM sj_outer o WHERE EXISTS (SELECT 1 FROM sj_inner i WHERE i.k=o.k AND i.v %% %s = 0)', 2+n%37)
      WHEN 5 THEN format('SELECT count(*) FROM sj_outer o WHERE NOT EXISTS (SELECT 1 FROM sj_inner i WHERE i.k=o.k AND i.v %% %s = 0)', 2+n%37)
      WHEN 6 THEN format('SELECT count(*) FROM sj_outer o LEFT JOIN sj_inner i ON o.k=i.k AND o.k2=i.k2 AND i.v %% %s = 0 WHERE i.k IS NULL OR o.v %% %s <> 0', 2+n%17, 2+n%13)
      ELSE format('SELECT count(*) FROM sj_outer o JOIN sj_inner i ON o.k=i.k WHERE (o.v+i.v) %% %s = 0', 2+n%41)
    END;
    EXECUTE q;
  END LOOP;
END $f$;
SELECT 42;
