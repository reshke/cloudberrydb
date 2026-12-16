\set ON_ERROR_STOP on
SET optimizer = off;
CREATE TEMP TABLE brin_mm_numeric_probe(id int, v numeric);

INSERT INTO brin_mm_numeric_probe
SELECT i,
       CASE i % 101
           WHEN 0 THEN 'NaN'::numeric
           WHEN 1 THEN 'Infinity'::numeric
           WHEN 2 THEN '-Infinity'::numeric
           WHEN 3 THEN '1e300'::numeric
           WHEN 4 THEN '-1e300'::numeric
           WHEN 5 THEN '1e-300'::numeric
           ELSE ((i * 7919) % 100003)::numeric / ((i % 31) + 1)
       END
FROM generate_series(1, 50000) AS rows(i);

CREATE INDEX brin_mm_numeric_probe_idx
    ON brin_mm_numeric_probe USING brin (v numeric_minmax_multi_ops)
    WITH (pages_per_range = 64);
ANALYZE brin_mm_numeric_probe;
SET enable_seqscan = off;

SELECT count(*) FROM brin_mm_numeric_probe WHERE v BETWEEN -100 AND 100;
SELECT count(*) FROM brin_mm_numeric_probe WHERE v = 'NaN'::numeric;

INSERT INTO brin_mm_numeric_probe
SELECT 50000 + i, ((i * 3571) % 200003)::numeric / 7
FROM generate_series(1, 5000) AS rows(i);
SELECT brin_summarize_new_values('brin_mm_numeric_probe_idx');

DELETE FROM brin_mm_numeric_probe WHERE id % 19 = 0;
UPDATE brin_mm_numeric_probe SET v = -v WHERE id % 23 = 0;
VACUUM brin_mm_numeric_probe;
REINDEX INDEX brin_mm_numeric_probe_idx;

SELECT count(*) FROM brin_mm_numeric_probe WHERE v BETWEEN -100 AND 100;
SELECT 42;
