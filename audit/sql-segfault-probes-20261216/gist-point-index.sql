\set ON_ERROR_STOP on
SET optimizer = off;
CREATE TEMP TABLE gist_point_probe(id int, p point);

INSERT INTO gist_point_probe
SELECT i,
       CASE i % 101
           WHEN 0 THEN '(NaN,NaN)'::point
           WHEN 1 THEN '(Infinity,-Infinity)'::point
           WHEN 2 THEN '(1.7976931348623157e308,-1.7976931348623157e308)'::point
           WHEN 3 THEN '(0,0)'::point
           ELSE format('(%s,%s)',
                       ((i * 7919) % 100003) - 50001,
                       ((i * 3571) % 90001) - 45001)::point
       END
FROM generate_series(1, 20000) AS rows(i);

CREATE INDEX gist_point_probe_idx
    ON gist_point_probe USING gist (p point_ops) INCLUDE (id);
VACUUM FREEZE gist_point_probe;
ANALYZE gist_point_probe;
SET enable_seqscan = off;

SELECT count(*) FROM gist_point_probe WHERE p << '(0,0)'::point;
SELECT count(*) FROM gist_point_probe WHERE p <@ '((-100,-100),(100,100))'::box;
SELECT count(*) FROM gist_point_probe WHERE p |>> '(0,0)'::point;
SELECT id FROM gist_point_probe ORDER BY p <-> '(0,0)'::point LIMIT 20;

DELETE FROM gist_point_probe WHERE id % 17 = 0;
UPDATE gist_point_probe SET p = '(0,0)'::point WHERE id % 31 = 0;
VACUUM gist_point_probe;
REINDEX INDEX gist_point_probe_idx;

SELECT count(*) FROM gist_point_probe WHERE p <@ '((-100,-100),(100,100))'::box;
SELECT 42;
