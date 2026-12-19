CREATE TABLE root_hist_probe(a int, b text) PARTITION BY RANGE (a);
CREATE TABLE root_hist_probe_p1 PARTITION OF root_hist_probe
    FOR VALUES FROM (0) TO (100);
CREATE TABLE root_hist_probe_p2 PARTITION OF root_hist_probe
    FOR VALUES FROM (100) TO (200);
INSERT INTO root_hist_probe
SELECT g, CASE WHEN g < 75 THEN 'same' ELSE g::text END
FROM generate_series(0, 149) AS g;
ANALYZE root_hist_probe;
SELECT count(*), count(DISTINCT b) FROM root_hist_probe;
ALTER TABLE root_hist_probe ALTER COLUMN b SET STATISTICS 0;
ANALYZE root_hist_probe;
SELECT 42;
