SET optimizer = off;
SET statement_timeout = '120s';

DO $$
DECLARE
    i integer;
BEGIN
    EXECUTE 'CREATE VIEW v0 AS SELECT 1 AS x';
    FOR i IN 1..3000 LOOP
        EXECUTE format('CREATE VIEW v%s AS SELECT x FROM v%s LIMIT 1', i, i - 1);
    END LOOP;
END
$$;

\o /dev/null
EXPLAIN (COSTS OFF, SUMMARY OFF) SELECT * FROM v3000;
\o
SELECT 42;
