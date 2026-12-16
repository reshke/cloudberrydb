\set ON_ERROR_STOP on
SET optimizer = on;
CREATE TEMP TABLE p_0 (i int, j int) PARTITION BY RANGE (i);
DO $$
DECLARE
    i int;
BEGIN
    FOR i IN 1..20 LOOP
        IF i < 20 THEN
            EXECUTE format('CREATE TEMP TABLE p_%s PARTITION OF p_%s FOR VALUES FROM (0) TO (1) PARTITION BY RANGE (i)', i, i - 1);
        ELSE
            EXECUTE format('CREATE TEMP TABLE p_%s PARTITION OF p_%s FOR VALUES FROM (0) TO (1)', i, i - 1);
        END IF;
    END LOOP;
END
$$;
CREATE INDEX p_leaf_j_idx ON p_20 (j);
CREATE TEMP TABLE outer_t (j int);
INSERT INTO outer_t VALUES (1), (2);
SET enable_hashjoin = off;
SET enable_nestloop = off;
SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT o.j FROM outer_t o JOIN p_0 p ON p.j = o.j WHERE p.i = 0;
EXPLAIN (COSTS OFF) SELECT o.j FROM outer_t o JOIN p_0 p ON p.j = o.j;
SELECT 42;
