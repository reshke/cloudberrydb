DROP SCHEMA IF EXISTS union_depth_20261219 CASCADE;
CREATE SCHEMA union_depth_20261219;
CREATE TABLE union_depth_20261219.outer_t(x integer);
INSERT INTO union_depth_20261219.outer_t VALUES (1);
DO $$
DECLARE
    i integer;
BEGIN
    EXECUTE 'CREATE VIEW union_depth_20261219.v0 AS SELECT 1::integer AS x';
    FOR i IN 1..1200 LOOP
        EXECUTE format('CREATE VIEW union_depth_20261219.v%s AS SELECT x FROM union_depth_20261219.v%s UNION ALL SELECT 1::integer AS x', i, i - 1);
    END LOOP;
END;
$$;
SET optimizer = off;
EXPLAIN (COSTS OFF, SUMMARY OFF)
SELECT o.x, s.x
FROM union_depth_20261219.outer_t o
CROSS JOIN LATERAL (
    SELECT x FROM union_depth_20261219.v1200 WHERE x = o.x
    UNION ALL
    SELECT -o.x
) s;
SELECT 42;
DROP SCHEMA union_depth_20261219 CASCADE;
