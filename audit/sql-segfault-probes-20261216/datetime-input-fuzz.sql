-- Exercise SQL text input parsers for date/time/interval types with
-- deterministic malformed and boundary-oriented strings.
SET statement_timeout = '300s';
SET client_min_messages = 'ERROR';

DO $f$
DECLARE
    pieces text[] := ARRAY[
        '', '2024', '02', '29', '99', '0000', '12:34:56.123456789',
        '23:59:60', '+25:61', '-14:00', 'UTC', 'GMT-8',
        'America/New_York', 'January', 'Feb', 'BC', 'AD', 'epoch',
        'infinity', '-infinity', 'now', 'P1Y2M3DT4H5M6S',
        '@ 123 days ago', '1 day 2 hours 3 minutes', '1e1000 seconds',
        '999999999999999999999999999999999999999999999999',
        'éèñ', '---', '::', '///', '++++', '--'
    ];
    separators text[] := ARRAY[' ', 'T', '-', '/', '.', ':', '+', ',', '  '];
    val text;
    calls bigint := 0;
    i integer;
    np integer := cardinality(pieces);
    ns integer := cardinality(separators);
BEGIN
    FOR i IN 1..3000 LOOP
        val := pieces[(i % np) + 1] || separators[(i % ns) + 1] ||
               pieces[((i * 13 + 5) % np) + 1] ||
               separators[((i * 7 + 3) % ns) + 1] ||
               pieces[((i * 19 + 11) % np) + 1];

        BEGIN PERFORM val::date; EXCEPTION WHEN OTHERS THEN NULL; END;
        calls := calls + 1;
        BEGIN PERFORM val::time; EXCEPTION WHEN OTHERS THEN NULL; END;
        calls := calls + 1;
        BEGIN PERFORM val::timetz; EXCEPTION WHEN OTHERS THEN NULL; END;
        calls := calls + 1;
        BEGIN PERFORM val::timestamp; EXCEPTION WHEN OTHERS THEN NULL; END;
        calls := calls + 1;
        BEGIN PERFORM val::timestamptz; EXCEPTION WHEN OTHERS THEN NULL; END;
        calls := calls + 1;
        BEGIN PERFORM val::interval; EXCEPTION WHEN OTHERS THEN NULL; END;
        calls := calls + 1;
    END LOOP;
END
$f$;

SELECT 18000 AS attempted_datetime_input_calls;
SELECT 42;
