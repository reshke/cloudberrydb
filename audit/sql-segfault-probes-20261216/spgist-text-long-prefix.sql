\set ON_ERROR_STOP on
CREATE SCHEMA spgist_text_probe_20261216;
CREATE TABLE spgist_text_probe_20261216.keys (id int, v text COLLATE "C")
    DISTRIBUTED BY (id);
INSERT INTO spgist_text_probe_20261216.keys
SELECT i,
       CASE i % 4
           WHEN 0 THEN repeat('a', 1500) || lpad(i::text, 8, '0')
           WHEN 1 THEN repeat('a', 512) || chr(97 + i % 26) ||
                        repeat('z', 900) || lpad(i::text, 8, '0')
           WHEN 2 THEN repeat('b', 1200) || lpad(i::text, 8, '0')
           ELSE repeat('c', 32) || md5(i::text) || repeat('d', 1300)
       END
FROM generate_series(1, 20000) AS i;
CREATE INDEX keys_text_spgist
    ON spgist_text_probe_20261216.keys USING spgist (v text_ops);
SET enable_seqscan = off;
SET optimizer = off;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM spgist_text_probe_20261216.keys
WHERE v >= repeat('a', 1500) AND v < repeat('a', 1500) || '00005000';
SELECT count(*) FROM spgist_text_probe_20261216.keys
WHERE v >= repeat('a', 1500) AND v < repeat('a', 1500) || '00005000';
SELECT count(*) FROM spgist_text_probe_20261216.keys
WHERE v >= repeat('b', 1200) AND v < repeat('b', 1200) || '00010000';
DELETE FROM spgist_text_probe_20261216.keys WHERE id % 5 = 0;
VACUUM (ANALYZE) spgist_text_probe_20261216.keys;
REINDEX TABLE spgist_text_probe_20261216.keys;
SELECT 42;
DROP SCHEMA spgist_text_probe_20261216 CASCADE;
