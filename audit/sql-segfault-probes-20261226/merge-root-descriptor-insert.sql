DROP SCHEMA IF EXISTS merge_split_oob CASCADE;
DROP ROLE IF EXISTS merge_split_oob_user;
CREATE ROLE merge_split_oob_user;
CREATE SCHEMA merge_split_oob AUTHORIZATION merge_split_oob_user;
SET ROLE merge_split_oob_user;
SET search_path = merge_split_oob, pg_catalog;
SET optimizer = off;
DO $$
DECLARE
	coldefs text;
	dropped text;
BEGIN
	SELECT string_agg(format('c%s integer', i), ', ' ORDER BY i)
	  INTO coldefs
	  FROM generate_series(1, 1598) AS g(i);
	SELECT string_agg(format('DROP COLUMN c%s', i), ', ' ORDER BY i)
	  INTO dropped
	  FROM generate_series(1, 1598) AS g(i);
	EXECUTE format('CREATE TABLE merge_split_t (dist integer, %s, payload text) DISTRIBUTED BY (dist) PARTITION BY RANGE (dist)', coldefs);
	EXECUTE 'ALTER TABLE merge_split_t ' || dropped;
END;
$$;
CREATE TABLE merge_split_t_p0 (dist integer, payload text) DISTRIBUTED BY (dist);
ALTER TABLE merge_split_t ATTACH PARTITION merge_split_t_p0 FOR VALUES FROM (0) TO (100);
CREATE TABLE merge_split_t_p1 (dist integer, payload text) DISTRIBUTED BY (dist);
ALTER TABLE merge_split_t ATTACH PARTITION merge_split_t_p1 FOR VALUES FROM (100) TO (200);
SELECT a.attnum AS root_payload_attnum, c.relnatts AS child_natts
FROM pg_attribute a, pg_class c
WHERE a.attrelid = 'merge_split_t'::regclass
  AND a.attname = 'payload'
  AND c.oid = 'merge_split_t_p0'::regclass;
INSERT INTO merge_split_t (dist, payload) VALUES (2, 'old');
EXPLAIN (COSTS OFF)
MERGE INTO merge_split_t t
USING (SELECT dist, payload FROM
	   (VALUES (2, 'matched'), (3, 'not matched')) AS v(dist, payload)
	   ORDER BY dist) s
ON t.dist = s.dist
WHEN MATCHED THEN UPDATE SET payload = s.payload
WHEN NOT MATCHED THEN INSERT (dist, payload) VALUES (s.dist, s.payload);
MERGE INTO merge_split_t t
USING (SELECT dist, payload FROM
	   (VALUES (2, 'matched'), (3, 'not matched')) AS v(dist, payload)
	   ORDER BY dist) s
ON t.dist = s.dist
WHEN MATCHED THEN UPDATE SET payload = s.payload
WHEN NOT MATCHED THEN INSERT (dist, payload) VALUES (s.dist, s.payload);
SELECT dist, payload, tableoid::regclass FROM merge_split_t ORDER BY dist;
SELECT 42 AS sentinel;
RESET ROLE;
DROP SCHEMA merge_split_oob CASCADE;
DROP ROLE merge_split_oob_user;
RESET optimizer;
RESET search_path;
