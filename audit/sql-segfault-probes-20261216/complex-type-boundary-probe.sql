\set ON_ERROR_STOP 1
SET statement_timeout = '60s';

DO $complex_probe$
DECLARE
    s text;
    chars text := '0123456789.eE+-iNaInfity() ' || chr(9) || chr(10);
    inputs text[] := ARRAY[
        '0', '-0', 'NaN', 'Infinity', '-Infinity', '+Infinity',
        '1e308', '-1e308', '1e-308', '1.7976931348623157e308',
        '-2.147483648e9', '2.147483648e9', '0i', '-0i', '1+2i',
        '1 - 2i', 'NaN + Infinityi', 'Infinity - NaNi',
        '1' || U&'\00A0' || '+2i', '1' || U&'\2009' || '-3i'
    ];
    i int;
    j int;
    n int;
    c complex;
    s2 text;
BEGIN
    FOREACH s IN ARRAY inputs LOOP
        BEGIN
            c := s::complex;
            PERFORM c::text;
        EXCEPTION WHEN OTHERS THEN
            CONTINUE;
        END;
        BEGIN PERFORM re(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM im(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM radians(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM degrees(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM complexabs(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM abs(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM conj(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM hashcomplex(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM +c; EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM -c; EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM complex_trig(re(c), im(c)); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM sqrt(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM cbrt(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM exp(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM ln(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM log(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM acos(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM asin(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM atan(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM cos(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM cot(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM sin(c); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM tan(c); EXCEPTION WHEN OTHERS THEN NULL; END;
    END LOOP;

    PERFORM setseed(0.271828);
    FOR i IN 1..5000 LOOP
        s := '';
        n := 1 + floor(random() * 96)::int;
        FOR j IN 1..n LOOP
            s := s || substr(chars, 1 + floor(random() * length(chars))::int, 1);
        END LOOP;
        BEGIN
            c := s::complex;
            PERFORM c::text;
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;

    FOR s IN SELECT u FROM unnest(inputs) AS u LOOP
        FOR s2 IN SELECT u FROM unnest(inputs) AS u LOOP
            BEGIN
                PERFORM s::complex + s2::complex;
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
            BEGIN
                PERFORM s::complex - s2::complex;
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
            BEGIN
                PERFORM s::complex * s2::complex;
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
            BEGIN
                PERFORM s::complex / s2::complex;
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
            BEGIN
                PERFORM s::complex ^ s2::complex;
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
        END LOOP;
    END LOOP;

    BEGIN
        PERFORM dotproduct(ARRAY[complex(1, 2), complex(3, 4)],
                           ARRAY[complex(5, 6), complex(7, 8)]);
    EXCEPTION WHEN OTHERS THEN NULL;
    END;
    BEGIN
        PERFORM dotproduct('[0:1]={1+2i,3+4i}'::complex[],
                           '[0:1]={5+6i,7+8i}'::complex[]);
    EXCEPTION WHEN OTHERS THEN NULL;
    END;
    BEGIN
        PERFORM dotproduct(ARRAY[]::complex[], ARRAY[]::complex[]);
    EXCEPTION WHEN OTHERS THEN NULL;
    END;
    BEGIN
        PERFORM dotproduct(ARRAY[complex(1, 2), NULL]::complex[],
                           ARRAY[complex(3, 4), complex(5, 6)]);
    EXCEPTION WHEN OTHERS THEN NULL;
    END;
END
$complex_probe$;

SELECT 42;
