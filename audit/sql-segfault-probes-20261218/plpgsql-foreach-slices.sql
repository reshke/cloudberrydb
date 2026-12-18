DO $$
DECLARE
    i integer;
    v integer;
    a integer[];
    slicev integer[];
    total bigint := 0;
BEGIN
    FOREACH v IN ARRAY ARRAY[NULL::integer, 1, 2, 3] LOOP
        total := total + coalesce(v, 0);
    END LOOP;
    FOREACH v IN ARRAY ARRAY[]::integer[] LOOP
        total := total + v;
    END LOOP;
    FOREACH slicev SLICE 1 IN ARRAY '[0:2][5:7]={{1,NULL,3},{4,5,6},{7,8,9}}'::integer[] LOOP
        total := total + coalesce(slicev[5], 0) + coalesce(slicev[6], 0) + coalesce(slicev[7], 0);
    END LOOP;
    FOREACH slicev SLICE 2 IN ARRAY '[2:3][8:9]={{10,11},{12,NULL}}'::integer[] LOOP
        total := total + coalesce(slicev[2][8], 0) + coalesce(slicev[2][9], 0);
    END LOOP;
    FOR i IN 1..500 LOOP
        BEGIN
            FOREACH slicev SLICE 1 IN ARRAY array_fill(i, ARRAY[4, 3], ARRAY[-1, 5]) LOOP
                IF slicev[5] = i AND slicev[6] = i AND slicev[7] = i THEN
                    CONTINUE;
                END IF;
                total := total + slicev[5];
                EXIT WHEN slicev[5] = i;
            END LOOP;
            IF i % 7 = 0 THEN
                RAISE EXCEPTION 'expected cleanup path';
            END IF;
        EXCEPTION WHEN raise_exception THEN
            NULL;
        END;
    END LOOP;
    RAISE NOTICE 'foreach total=%', total;
END;
$$;
SELECT 42;
