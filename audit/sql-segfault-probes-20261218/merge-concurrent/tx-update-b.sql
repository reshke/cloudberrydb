MERGE INTO merge_concurrent_probe.target AS t
USING (SELECT g AS id, 100 AS v FROM generate_series(1, 1000) g) AS s
ON t.id = s.id
WHEN MATCHED AND t.v = 0 THEN UPDATE SET v = s.v
WHEN MATCHED THEN UPDATE SET v = t.v + s.v;
SELECT count(*) FILTER (WHERE v = 101) AS epq_updated,
       count(*) FILTER (WHERE v = 100) AS direct_updated,
       count(*) AS total
FROM merge_concurrent_probe.target;
SELECT 42;
