DO $$
DECLARE
    frow record;
    arg_types text[];
    args text;
    call_sql text;
    attempted integer := 0;
    caught_errors integer := 0;
    skipped integer := 0;
    result_record record;
BEGIN
    FOR frow IN
        SELECT p.oid, p.proname, p.pronargs, p.proargtypes, p.proretset
        FROM pg_proc p
        JOIN pg_language l ON l.oid = p.prolang
        WHERE p.pronamespace = 'pg_catalog'::regnamespace
          AND l.lanname IN ('internal', 'c')
          AND NOT p.proisstrict
          AND p.provolatile IN ('i', 's')
          AND p.prokind = 'f'
          AND p.pronargs BETWEEN 1 AND 4
          AND p.proname ~ '^[A-Za-z_][A-Za-z_0-9]*$'
        ORDER BY p.oid
    LOOP
        SELECT array_agg(format_type(arg_oid, NULL) ORDER BY ord)
        INTO arg_types
        FROM unnest(frow.proargtypes::oid[]) WITH ORDINALITY AS u(arg_oid, ord);

        IF arg_types IS NULL OR cardinality(arg_types) <> frow.pronargs THEN
            skipped := skipped + 1;
            CONTINUE;
        END IF;

        SELECT string_agg('NULL::' || arg_type, ',' ORDER BY ord)
        INTO args
        FROM unnest(arg_types) WITH ORDINALITY AS u(arg_type, ord);

        IF frow.proretset THEN
            call_sql := format('SELECT * FROM pg_catalog.%I(%s) LIMIT 1',
                               frow.proname, args);
        ELSE
            call_sql := format('SELECT pg_catalog.%I(%s)', frow.proname, args);
        END IF;

        attempted := attempted + 1;
        BEGIN
            EXECUTE call_sql INTO result_record;
        EXCEPTION WHEN OTHERS THEN
            caught_errors := caught_errors + 1;
        END;
    END LOOP;

    RAISE NOTICE 'nonstrict core calls attempted=%, caught errors=%, skipped=%',
                 attempted, caught_errors, skipped;
END
$$;
SELECT 42;
