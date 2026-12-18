SET log_min_messages = panic;
SET log_min_error_statement = panic;
SET client_min_messages = warning;
DO $probe$
DECLARE
    r record;
    i int;
    j int;
    n int;
    val text;
    alphabet text := '0123456789abcdefABCDEF-+.,()[]{}<>/%:;_ ' || chr(39) || '"' || chr(92) || chr(10) || chr(9);
    type_count int := 0;
    attempt_count int := 0;
BEGIN
    FOR r IN
        SELECT typname
        FROM pg_catalog.pg_type
        WHERE typnamespace = 'pg_catalog'::regnamespace
          AND typtype IN ('b', 'r', 'm', 'e')
          AND typinput <> 0
          AND typname NOT IN ('cstring', 'internal', 'opaque')
        ORDER BY oid
    LOOP
        type_count := type_count + 1;
        FOR i IN 1..64 LOOP
            n := (i * 37 + type_count * 13) % 97;
            val := '';
            FOR j IN 1..n LOOP
                val := val || substr(alphabet,
                    ((i * 17 + j * 31 + type_count * 7) % char_length(alphabet)) + 1, 1);
            END LOOP;
            BEGIN
                EXECUTE format('SELECT %L::pg_catalog.%I', val, r.typname);
            EXCEPTION WHEN OTHERS THEN
                NULL;
            END;
            attempt_count := attempt_count + 1;
        END LOOP;
    END LOOP;
END
$probe$;
SELECT count(*) AS type_count, count(*) * 64 AS attempt_count
FROM pg_catalog.pg_type
WHERE typnamespace = 'pg_catalog'::regnamespace
  AND typtype IN ('b', 'r', 'm', 'e')
  AND typinput <> 0
  AND typname NOT IN ('cstring', 'internal', 'opaque');
SELECT 42;
