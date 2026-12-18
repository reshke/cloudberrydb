DO $$
DECLARE
    i integer;
    j integer;
    n integer;
    s text;
    alphabet constant text := 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789,:.+-<> _/';
BEGIN
    FOR i IN 1..8192 LOOP
        n := (i * 37) % 192;
        s := '';
        FOR j IN 1..n LOOP
            s := s || substr(alphabet, ((i * 29 + j * 43 + i * j * 7) % length(alphabet)) + 1, 1);
        END LOOP;
        BEGIN
            PERFORM timestamptz '2000-03-26 01:30:00+00' AT TIME ZONE s;
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;
END$$;
SELECT 42;
