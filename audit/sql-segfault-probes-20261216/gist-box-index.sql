\set ON_ERROR_STOP on
SET optimizer = off;
CREATE TEMP TABLE gist_box_probe(id int, b box);

INSERT INTO gist_box_probe
SELECT i,
       CASE i % 101
           WHEN 0 THEN '((Infinity,Infinity),(Infinity,Infinity))'::box
           WHEN 1 THEN '((NaN,NaN),(NaN,NaN))'::box
           ELSE format('((%s,%s),(%s,%s))',
                       i, i % 23, i + (i % 13), (i % 23) + (i % 17))::box
       END
FROM generate_series(1, 10000) AS rows(i);

CREATE INDEX gist_box_probe_idx ON gist_box_probe USING gist (b);
ANALYZE gist_box_probe;
SET enable_seqscan = off;

SELECT count(*) FROM gist_box_probe WHERE b && '((2,2),(4,4))'::box;
SELECT count(*) FROM gist_box_probe WHERE b @> '(3,3)'::point;
SELECT count(*) FROM gist_box_probe WHERE b <@ '((-1,-1),(10001,10001))'::box;

DELETE FROM gist_box_probe WHERE id % 17 = 0;
VACUUM gist_box_probe;
REINDEX INDEX gist_box_probe_idx;

SELECT count(*) FROM gist_box_probe WHERE b && '((2,2),(4,4))'::box;
SELECT 42;
