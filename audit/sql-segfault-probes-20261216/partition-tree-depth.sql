CREATE ROLE sqlseg_parttree_20261216;
CREATE SCHEMA sqlseg_parttree_20261216 AUTHORIZATION sqlseg_parttree_20261216;
SET ROLE sqlseg_parttree_20261216;
SET search_path = sqlseg_parttree_20261216, pg_catalog;

CREATE TABLE p0 (k int) PARTITION BY RANGE (k);

DO $$
DECLARE
    i int;
BEGIN
    FOR i IN 1..1000 LOOP
        IF i < 1000 THEN
            EXECUTE format(
                'CREATE TABLE sqlseg_parttree_20261216.p%s PARTITION OF sqlseg_parttree_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                i, i - 1);
        ELSE
            EXECUTE format(
                'CREATE TABLE sqlseg_parttree_20261216.p%s PARTITION OF sqlseg_parttree_20261216.p%s FOR VALUES FROM (0) TO (10)',
                i, i - 1);
        END IF;
    END LOOP;
END
$$;

SELECT count(*) FROM pg_catalog.pg_partition_tree(
    'sqlseg_parttree_20261216.p0'::regclass);
SELECT count(*) FROM pg_catalog.pg_partition_ancestors(
    'sqlseg_parttree_20261216.p1000'::regclass);
SELECT pg_catalog.pg_partition_root(
    'sqlseg_parttree_20261216.p1000'::regclass)
    = 'sqlseg_parttree_20261216.p0'::regclass;
SELECT 42;

RESET ROLE;
DROP SCHEMA sqlseg_parttree_20261216 CASCADE;
DROP ROLE sqlseg_parttree_20261216;
