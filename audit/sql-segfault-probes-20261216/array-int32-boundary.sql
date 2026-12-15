DO $probe$
DECLARE
    bounds int4[] := ARRAY['-2147483648'::int4, -1, 0, 1, 2147483647];
    dims int4[] := ARRAY[0, 1, 2, 3];
    d int4;
    lb int4;
    lo int4;
    hi int4;
    n int4;
    a int4[];
    b int4[];
    tmp int4[];
    v int4;
    txt text;
BEGIN
    FOREACH d IN ARRAY dims LOOP
        FOREACH lb IN ARRAY bounds LOOP
            BEGIN
                a := array_fill(7, ARRAY[d], ARRAY[lb]);
            EXCEPTION WHEN OTHERS THEN
                CONTINUE;
            END;

            n := array_length(a, 1);
            lo := array_lower(a, 1);
            hi := array_upper(a, 1);
            txt := array_dims(a);

            BEGIN tmp := array_prepend(5, a); EXCEPTION WHEN OTHERS THEN NULL; END;
            BEGIN tmp := array_append(a, 5); EXCEPTION WHEN OTHERS THEN NULL; END;
            BEGIN tmp := a || ARRAY[5]; EXCEPTION WHEN OTHERS THEN NULL; END;

            IF lo IS NOT NULL AND hi IS NOT NULL THEN
                BEGIN v := a[lo]; EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN v := a[hi]; EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN tmp := a[lo:hi]; EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN tmp := a[lo:lo]; EXCEPTION WHEN OTHERS THEN NULL; END;
                IF hi < 2147483647 THEN
                    BEGIN tmp := a[lo:hi + 1]; EXCEPTION WHEN OTHERS THEN NULL; END;
                END IF;
                b := a;
                BEGIN b[lo] := 9; EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN b[hi] := 9; EXCEPTION WHEN OTHERS THEN NULL; END;
                IF hi < 2147483647 THEN
                    BEGIN b[hi + 1] := 9; EXCEPTION WHEN OTHERS THEN NULL; END;
                END IF;
            ELSE
                b := a;
                BEGIN b[lb] := 9; EXCEPTION WHEN OTHERS THEN NULL; END;
                BEGIN tmp := a[lb:lb]; EXCEPTION WHEN OTHERS THEN NULL; END;
            END IF;
        END LOOP;
    END LOOP;
END
$probe$;
SELECT 42;
