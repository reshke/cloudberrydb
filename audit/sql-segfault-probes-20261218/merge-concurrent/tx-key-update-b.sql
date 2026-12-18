MERGE INTO merge_concurrent_probe.target AS t
USING (VALUES (1, 100)) AS s(id, v)
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET v = s.v
WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v);
TABLE merge_concurrent_probe.target;
SELECT 42;
