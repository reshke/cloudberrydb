SET optimizer=off;
SET work_mem='64kB';
DROP TABLE IF EXISTS win_off;
CREATE TEMP TABLE win_off(seq int, k int, off int, val int, txt text) DISTRIBUTED BY(seq);
INSERT INTO win_off
SELECT i, i%67, (i*37)%28, (i*101)%997, repeat('w',i%128)
FROM generate_series(1,12000) i;
ANALYZE win_off;
EXPLAIN (COSTS OFF) SELECT sum(s) FROM (SELECT sum(val) OVER (ORDER BY seq ROWS BETWEEN off PRECEDING AND off FOLLOWING) s FROM win_off) q;
SELECT sum(s) FROM (SELECT sum(val) OVER (ORDER BY seq ROWS BETWEEN off PRECEDING AND off FOLLOWING) s FROM win_off) q;
EXPLAIN (COSTS OFF) SELECT sum(s) FROM (SELECT sum(val) OVER (ORDER BY seq ROWS BETWEEN off PRECEDING AND off FOLLOWING) s FROM win_off) q;
SELECT sum(s) FROM (SELECT sum(val) OVER (ORDER BY seq ROWS BETWEEN off PRECEDING AND off FOLLOWING) s FROM win_off) q;
SELECT sum(s) FROM (SELECT sum(val) OVER (ORDER BY k RANGE BETWEEN off PRECEDING AND off FOLLOWING) s FROM win_off) q;
SELECT sum(s) FROM (SELECT sum(val) OVER (ORDER BY k GROUPS BETWEEN off PRECEDING AND off FOLLOWING) s FROM win_off) q;
SELECT sum(s)+sum(c)+sum(array_length(a,1)) FROM (SELECT sum(val) OVER (ORDER BY seq ROWS BETWEEN off PRECEDING AND CURRENT ROW) s, count(*) OVER (ORDER BY seq ROWS BETWEEN off PRECEDING AND off FOLLOWING) c, array_agg(val) OVER (ORDER BY seq ROWS BETWEEN off PRECEDING AND off FOLLOWING) a FROM win_off) q;
SELECT 42;
