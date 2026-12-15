-- Exercise the SQL-callable datetime and numeric format parsers with
-- deterministic combinations of valid and malformed format tokens.
SET statement_timeout = '300s';
SET client_min_messages = 'ERROR';

DO $f$
DECLARE
    patterns text[] := ARRAY[
        '', 'YYYY', 'YY', 'Y,YYY', 'IYYY-IW-ID', 'MM', 'MON', 'MONTH',
        'DD', 'DDD', 'DAY', 'DY', 'HH24:MI:SS', 'HH12:MI:SS AM',
        'MS', 'US', 'FF1', 'FF6', 'TZH:TZM', 'OF', 'TZ', 'J', 'Q',
        'CC', 'RM', 'WW', 'FX', 'FM', 'FMFMYYYY', 'TH', 'SP',
        'TMMonth', 'SCC', 'SSSSS', 'YYYY-MM-DD"T"HH24:MI:SS.USOF',
        '"', '""', '"""', E'\\', '9', '999999999D999999',
        '999G999G999D99', 'S999999', '999999V999999', 'RN', 'RNTH',
        'L999,999.99', 'EEEE', 'MI'
    ];
    inputs text[] := ARRAY[
        '', '2024-02-29', '2024-02-29 12:34:56.123456+00',
        '0000', '999999999999999999999999999999999999',
        '-999999999999999999999999999999999999', 'not a date',
        'Feb 29 2024', '12:34 PM', '2024-W09-4', '  +00123.4500  ',
        '999,999,999.99', '١٢٣٤٥', 'éèñ', '0000000000000000000000000000000000000000000000000000000000000000'
    ];
    fmt text;
    val text;
    calls bigint := 0;
    i integer;
    n integer := cardinality(patterns);
    m integer := cardinality(inputs);
BEGIN
    FOR i IN 1..5000 LOOP
        fmt := patterns[(i % n) + 1] ||
               patterns[((i * 17 + 3) % n) + 1] ||
               patterns[((i * 31 + 7) % n) + 1];
        val := inputs[((i * 13 + 5) % m) + 1];

        BEGIN
            PERFORM to_timestamp(val, fmt);
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
        calls := calls + 1;

        BEGIN
            PERFORM to_date(val, fmt);
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
        calls := calls + 1;

        BEGIN
            PERFORM to_number(val, fmt);
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
        calls := calls + 1;

        BEGIN
            PERFORM to_char(timestamp '2000-01-01 12:34:56.123456' +
                            (i % 3650) * interval '1 day', fmt);
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
        calls := calls + 1;
    END LOOP;
    RAISE NOTICE 'datetime/number format calls attempted: %', calls;
END
$f$;

SELECT 20000 AS attempted_format_calls;
SELECT 42;
