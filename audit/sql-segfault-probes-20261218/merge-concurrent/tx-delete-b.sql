MERGE INTO merge_concurrent_probe.target AS t
USING (SELECT g AS id, 100 AS v FROM generate_series(1, 1000) g) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET v = s.v
WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v);
SELECT count(*) FILTER (WHERE v = 100) AS touched,
       count(*) AS total
FROM merge_concurrent_probe.target;
SELECT 42;
