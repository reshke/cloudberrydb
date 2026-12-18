SET statement_timeout = '30s';
WITH RECURSIVE t(id) AS (
  SELECT 1
  UNION ALL
  SELECT CASE WHEN id = 6000 THEN 1 ELSE id + 1 END
  FROM t WHERE id <= 6000
)
SEARCH DEPTH FIRST BY id SET ord
CYCLE id SET is_cycle USING path
SELECT count(*), max(array_length(path, 1)), count(*) FILTER (WHERE is_cycle)
FROM t;
SELECT 42;
