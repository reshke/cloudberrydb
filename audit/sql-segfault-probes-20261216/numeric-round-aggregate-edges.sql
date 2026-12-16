\set ON_ERROR_STOP on
SET statement_timeout = '300s';
SET client_min_messages = 'ERROR';

DO $probe$
DECLARE
    vals numeric[] := ARRAY[
        '0'::numeric, '-0.0000', '0.5', '-0.5',
        '12345678901234567890.9876543210',
        '1e1000', '1e-1000', 'NaN', 'Infinity', '-Infinity'
    ];
    scales int[] := ARRAY[
        '-2147483648'::int, -131073, -131072, -1000, -4, -1, 0, 1, 4,
        1000, 131071, 131072, 131073, 2147483647
    ];
    v numeric;
    s int;
BEGIN
    FOREACH v IN ARRAY vals LOOP
        FOREACH s IN ARRAY scales LOOP
            BEGIN PERFORM round(v, s); EXCEPTION WHEN OTHERS THEN NULL; END;
            BEGIN PERFORM trunc(v, s); EXCEPTION WHEN OTHERS THEN NULL; END;
        END LOOP;
    END LOOP;
END
$probe$;

WITH nums(v) AS (
    SELECT unnest(ARRAY[
        0::numeric, 0, 0, 1, -1, 1e-1000, 1e1000,
        'NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric
    ])
)
SELECT count(*), avg(v) IS NOT NULL, var_pop(v) IS NOT NULL,
       stddev_pop(v) IS NOT NULL, var_samp(v) IS NOT NULL,
       stddev_samp(v) IS NOT NULL
FROM nums;

WITH nums(v) AS (
    SELECT unnest(ARRAY[
        0::numeric, 0, 0, 1, -1, 1e-1000, 1e1000
    ])
)
SELECT count(*), avg(v) IS NOT NULL, var_pop(v) IS NOT NULL,
       stddev_pop(v) IS NOT NULL, var_samp(v) IS NOT NULL,
       stddev_samp(v) IS NOT NULL
FROM nums;

SELECT 42;
