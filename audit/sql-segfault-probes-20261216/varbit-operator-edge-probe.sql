\set ON_ERROR_STOP on
DO $$
DECLARE
    n integer;
    m integer;
    b varbit;
    sub varbit;
    shift_by integer;
    start_at integer;
    take_len integer;
    bit_at integer;
BEGIN
    FOR n IN 0..96 LOOP
        b := (repeat('01', n / 2) || CASE WHEN n % 2 = 1 THEN '1' ELSE '' END)::varbit;

        FOREACH shift_by IN ARRAY ARRAY[
            -2147483648, -129, -8, -1, 0, 1, 7, 8, 129, 2147483647
        ] LOOP
            PERFORM bitshiftleft(b, shift_by);
            PERFORM bitshiftright(b, shift_by);
        END LOOP;

        FOREACH start_at IN ARRAY ARRAY[
            -2147483648, -1, 0, 1, n, n + 1, 2147483647
        ] LOOP
            FOREACH take_len IN ARRAY ARRAY[
                -2147483648, -1, 0, 1, n, 2147483647
            ] LOOP
                BEGIN
                    PERFORM substring(b, start_at, take_len);
                EXCEPTION WHEN OTHERS THEN
                    NULL;
                END;

                BEGIN
                    PERFORM overlay(b placing B'101' from start_at for take_len);
                EXCEPTION WHEN OTHERS THEN
                    NULL;
                END;
            END LOOP;
        END LOOP;

        FOREACH bit_at IN ARRAY ARRAY[-2147483648, -1, 0, n - 1, n, 2147483647] LOOP
            BEGIN
                PERFORM get_bit(b, bit_at);
            EXCEPTION WHEN OTHERS THEN
                NULL;
            END;
            BEGIN
                PERFORM set_bit(b, bit_at, 1);
            EXCEPTION WHEN OTHERS THEN
                NULL;
            END;
        END LOOP;

        FOR m IN 0..96 LOOP
            sub := (repeat('10', m / 2) || CASE WHEN m % 2 = 1 THEN '1' ELSE '' END)::varbit;
            PERFORM position(sub IN b);
        END LOOP;
    END LOOP;
END
$$;

SELECT 42;
