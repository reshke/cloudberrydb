DO $$
DECLARE
    i integer;
    d integer;
    s text;
BEGIN
    FOR i IN 1..1200 LOOP
        d := i % 700;
        CASE i % 6
            WHEN 0 THEN s := repeat('[', d) || 'null' || repeat(']', d);
            WHEN 1 THEN s := repeat('{"k":', d) || '0' || repeat('}', d);
            WHEN 2 THEN s := '"' || repeat(chr(92), d) || '"';
            WHEN 3 THEN s := '"' || chr(92) || 'u' || repeat('f', d) || '"';
            WHEN 4 THEN s := repeat('9', d) || 'e' || repeat('9', d % 30);
            ELSE s := '{"k":' || repeat(' ', d) || '[1,2,3],"k":' || repeat(' ', d) || 'true}';
        END CASE;
        BEGIN
            PERFORM s::json;
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
        BEGIN
            PERFORM s::jsonb;
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;
END;
$$;
SELECT 42;
