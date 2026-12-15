-- Exercise the SQL-callable JSONPath text parser with malformed token
-- combinations and deeply nested parenthesized paths.
SET statement_timeout = '300s';
SET client_min_messages = 'ERROR';

DO $f$
DECLARE
    pieces text[] := ARRAY[
        '$', '$.a', '$[0]', '$..a', '$[*]', '$.a[0 to 2]',
        '?(@ > 1)', '?(@.a == "x")', '?(@.x starts with "A")',
        '?(@ like_regex "x")', 'strict', 'lax', 'last', 'null',
        'true', 'false', '1', '-1', '1.0', 'NaN', '&&', '||',
        '!', '+', '-', '*', '**', '.', '..', '[', ']', '(', ')',
        '"unterminated', '"\\uD800"', 'éèñ', ' ', ':', '?'
    ];
    separators text[] := ARRAY['', ' ', '.', '[', ']', '(', ')', '?', '&&', '||'];
    path_text text;
    nested text;
    calls bigint := 0;
    i integer;
    np integer := cardinality(pieces);
    ns integer := cardinality(separators);
BEGIN
    FOR i IN 1..5000 LOOP
        path_text := pieces[(i % np) + 1] || separators[(i % ns) + 1] ||
                     pieces[((i * 13 + 5) % np) + 1] ||
                     separators[((i * 7 + 3) % ns) + 1] ||
                     pieces[((i * 19 + 11) % np) + 1];
        BEGIN
            PERFORM path_text::jsonpath;
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
        calls := calls + 1;
    END LOOP;

    nested := repeat('(', 3000) || '$' || repeat(')', 3000);
    BEGIN
        PERFORM nested::jsonpath;
    EXCEPTION WHEN OTHERS THEN
        NULL;
    END;
    calls := calls + 1;
    RAISE NOTICE 'JSONPath parser calls attempted: %', calls;
END
$f$;

SELECT 5001 AS attempted_jsonpath_calls;
SELECT 42;
