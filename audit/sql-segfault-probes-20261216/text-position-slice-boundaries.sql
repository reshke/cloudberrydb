\set ON_ERROR_STOP on
SET statement_timeout = '300s';

DO $probe$
DECLARE
    texts text[] := ARRAY['', 'a', 'abc', 'aβγ', repeat('x', 8192)];
    needles text[] := ARRAY['a', 'z', 'abcdefghi', 'β', 'βγδε'];
    positions int[] := ARRAY[
        '-2147483648'::int, -8192, -2, -1, 0, 1, 2, 8192,
        2147483646, 2147483647
    ];
    t text;
    n text;
    pos int;
BEGIN
    FOREACH t IN ARRAY texts LOOP
        FOREACH n IN ARRAY needles LOOP
            PERFORM position(n IN t);
            PERFORM replace(t, n, 'q');
            BEGIN PERFORM split_part(t, n, 1); EXCEPTION WHEN OTHERS THEN NULL; END;

            FOREACH pos IN ARRAY positions LOOP
                BEGIN PERFORM left(t, pos); EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN PERFORM right(t, pos); EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN PERFORM substring(t FROM pos FOR 3); EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN PERFORM overlay(t PLACING 'β' FROM pos FOR 2); EXCEPTION WHEN OTHERS THEN NULL; END;
            END LOOP;
        END LOOP;
    END LOOP;
END
$probe$;

SELECT 42;
