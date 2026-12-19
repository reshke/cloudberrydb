DO $$
DECLARE
    i integer;
    j integer;
    s text;
BEGIN
    FOR i IN 1..10000 LOOP
        CASE i % 10
            WHEN 0 THEN s := '';
            WHEN 1 THEN s := '3:100:4,5,6';
            WHEN 2 THEN s := '3:100:4,4,5,5,99';
            WHEN 3 THEN s := '3:100:6,5';
            WHEN 4 THEN s := '3:100:3';
            WHEN 5 THEN s := '3:100:100';
            WHEN 6 THEN s := '0:100:4';
            WHEN 7 THEN s := '3:2:4';
            WHEN 8 THEN s := repeat('9', (i % 40) + 1) || ':100:4';
            ELSE s := '3:' || ((i % 200) + 3)::text || ':' || md5(i::text);
        END CASE;

        BEGIN
            PERFORM s::pg_snapshot;
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;

    -- Exercise StringInfo growth with a valid ordered transaction list.
    SELECT '3:20004:' || string_agg(g::text, ',' ORDER BY g)
      INTO s
      FROM generate_series(4, 20003) AS g;
    PERFORM s::pg_snapshot;
END
$$;

SELECT 42;
