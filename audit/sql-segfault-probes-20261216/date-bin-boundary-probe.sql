\set ON_ERROR_STOP on
DO $$
DECLARE
    timestamps timestamp[] := ARRAY[
        '-infinity'::timestamp,
        '4713-01-01 BC'::timestamp,
        '2000-01-01 00:00:00'::timestamp,
        '294276-12-31 23:59:59.999999'::timestamp,
        'infinity'::timestamp
    ];
    origins timestamp[] := ARRAY[
        '4713-01-01 BC'::timestamp,
        '2000-01-01 00:00:00'::timestamp,
        '294276-12-31 23:59:59.999999'::timestamp
    ];
    strides interval[] := ARRAY[
        interval '1 microsecond',
        interval '1 day',
        interval '1 month',
        interval '0',
        interval '-1 second',
        interval '2147483647 days',
        interval '-2147483648 days',
        interval '2147483647 days 23:59:59.999999'
    ];
    ts timestamp;
    origin_ts timestamp;
    step interval;
BEGIN
    FOREACH ts IN ARRAY timestamps LOOP
        FOREACH origin_ts IN ARRAY origins LOOP
            FOREACH step IN ARRAY strides LOOP
                BEGIN
                    PERFORM date_bin(step, ts, origin_ts);
                EXCEPTION WHEN OTHERS THEN
                    NULL;
                END;
            END LOOP;
        END LOOP;
    END LOOP;
END
$$;

SET timezone = 'Australia/Sydney';
SELECT date_bin(interval '1 hour', ts, timestamp '2000-01-01')
FROM (VALUES ('2024-10-06 01:59:59+10'::timestamptz),
             ('2024-10-06 03:00:00+11'::timestamptz),
             ('2024-04-07 02:59:59+11'::timestamptz),
             ('2024-04-07 02:00:00+10'::timestamptz)) AS samples(ts);
SELECT 42;
