CREATE SCHEMA sqlseg_mvjoin_20261216;
CREATE TABLE sqlseg_mvjoin_20261216.t (a integer);
DO $probe$
DECLARE
    depth integer;
    j integer;
    q text;
BEGIN
    FOREACH depth IN ARRAY ARRAY[250, 500, 1000, 1500] LOOP
        q := 'CREATE MATERIALIZED VIEW sqlseg_mvjoin_20261216.mv AS SELECT 1 FROM sqlseg_mvjoin_20261216.t AS r0';
        FOR j IN 1..depth LOOP
            q := q || format(' JOIN sqlseg_mvjoin_20261216.t AS r%s ON true', j);
        END LOOP;
        q := q || ' WITH NO DATA';
        BEGIN
            EXECUTE q;
            RAISE NOTICE 'join depth % created', depth;
            EXECUTE 'DROP MATERIALIZED VIEW sqlseg_mvjoin_20261216.mv';
        EXCEPTION WHEN OTHERS THEN
            RAISE NOTICE 'join depth %: SQLSTATE %, %', depth, SQLSTATE, SQLERRM;
        END;
    END LOOP;
END
$probe$;
DROP SCHEMA sqlseg_mvjoin_20261216 CASCADE;
SELECT 42;
