DO $$
DECLARE
    ty record;
    s text;
    inputs text[] := ARRAY[
        '', '0', '-1', '1', '1,2', '{}', '[]', 'NaN', 'Infinity',
        '18446744073709551616', '-9223372036854775809',
        '03:100:4,5', '1/FFFFFFFF', 'a"b', E'\u2603'
    ];
BEGIN
    FOR ty IN
        SELECT n.nspname, t.typname
        FROM pg_type AS t
        JOIN pg_namespace AS n ON n.oid = t.typnamespace
        WHERE n.nspname = 'pg_catalog'
          AND t.typisdefined
          AND t.typtype IN ('b', 'd', 'r', 'm')
          AND t.typelem = 0
        ORDER BY t.oid
    LOOP
        FOREACH s IN ARRAY inputs LOOP
            BEGIN
                EXECUTE format('SELECT %L::%I.%I', s, ty.nspname, ty.typname);
            EXCEPTION WHEN OTHERS THEN
                NULL;
            END;
        END LOOP;
    END LOOP;
END
$$;

SELECT 42;
