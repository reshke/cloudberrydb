\set ON_ERROR_STOP on
SET statement_timeout = '300s';

DO $probe$
DECLARE
    a int[];
    b text[];
    d int[];
    n int;
BEGIN
    FOR a IN
        SELECT x FROM (VALUES
            (ARRAY[]::int[]),
            (ARRAY[NULL::int]),
            (ARRAY[1]),
            (ARRAY[1, NULL, 3, 4]),
            ('[-2147483648:-2147483645]={1,2,3,4}'::int[]),
            ('[-3:0][4:5]={{1,NULL},{3,4},{5,6},{7,8}}'::int[]),
            ('{{{1,NULL},{3,4}},{{5,6},{7,8}},{{9,10},{11,12}}}'::int[])
        ) AS cases(x)
    LOOP
        PERFORM array_shuffle(a);
        FOR n IN 0..COALESCE(array_length(a, 1), 0) LOOP
            PERFORM array_sample(a, n);
        END LOOP;
        BEGIN PERFORM array_sample(a, -1); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM array_sample(a, '-2147483648'::int); EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM array_sample(a, 2147483647); EXCEPTION WHEN OTHERS THEN NULL; END;
    END LOOP;

    b := ARRAY['', 'a', NULL, repeat('x', 2048), repeat('y', 4096)];
    PERFORM array_shuffle(b);
    PERFORM array_sample(b, 3);

    d := array_fill(7, ARRAY[2, 3, 2], ARRAY[-7, 4, 9]);
    PERFORM array_shuffle(d);
    PERFORM array_sample(d, 1);
END
$probe$;

CREATE TEMP TABLE toasted_array_probe (id int, a text[]);
INSERT INTO toasted_array_probe
SELECT 1, array_agg(repeat(md5(g::text), 64) ORDER BY g)
FROM generate_series(1, 128) AS g;
SELECT array_dims(array_shuffle(a)), cardinality(array_sample(a, 17))
FROM toasted_array_probe;
SELECT 42;
