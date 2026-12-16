\set ON_ERROR_STOP on
SET client_min_messages = notice;

DO $$
DECLARE
    val numeric;
    fmt text;
    ok_count integer := 0;
    error_count integer := 0;
    vals numeric[] := ARRAY[
        0::numeric,
        1::numeric,
        -1::numeric,
        0.00000000000000000000000000000000000001::numeric,
        99999999999999999999999999999999999999::numeric,
        'NaN'::numeric,
        'Infinity'::numeric,
        '-Infinity'::numeric,
        repeat('9', 4096)::numeric,
        ('0.' || repeat('0', 2048) || '1')::numeric
    ];
    fmts text[] := ARRAY[
        'FM999,999.999',
        'L999G999D000',
        '999RN',
        'FMRN',
        'FM999.9EEEE',
        'PR999D99',
        'S9999',
        '999V999',
        'B9999',
        repeat('9', 4096),
        repeat('0', 4096),
        repeat('L', 256),
        repeat('G', 256),
        repeat('"é"', 256),
        repeat('"\\"', 256),
        repeat('FM', 256),
        repeat('RN', 1024),
        repeat('9D', 512),
        repeat('9G', 512),
        repeat('9S', 512)
    ];
BEGIN
    FOREACH val IN ARRAY vals LOOP
        FOREACH fmt IN ARRAY fmts LOOP
            BEGIN
                PERFORM pg_catalog.to_char(val, fmt);
                ok_count := ok_count + 1;
            EXCEPTION WHEN OTHERS THEN
                error_count := error_count + 1;
            END;
        END LOOP;
    END LOOP;

    RAISE NOTICE 'numeric to_char cases: % successful, % catchable errors',
        ok_count, error_count;
END
$$;

SELECT 42;
