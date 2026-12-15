DO $probe$
DECLARE
    pts int4[] := ARRAY[NULL::int4, '-2147483648'::int4, -1, 0, 1, 2147483647];
    bound_flags text[] := ARRAY['[)', '(]', '()', '[]'];
    ranges int4range[] := '{}'::int4range[];
    lo int4;
    hi int4;
    f text;
    r1 int4range;
    r2 int4range;
    mr1 int4multirange;
    mr2 int4multirange;
    range_result int4range;
    multi_result int4multirange;
    bool_result boolean;
BEGIN
    FOREACH lo IN ARRAY pts LOOP
        FOREACH hi IN ARRAY pts LOOP
            FOREACH f IN ARRAY bound_flags LOOP
                BEGIN
                    ranges := array_append(ranges, int4range(lo, hi, f));
                EXCEPTION WHEN OTHERS THEN
                    NULL;
                END;
            END LOOP;
        END LOOP;
    END LOOP;

    FOREACH r1 IN ARRAY ranges LOOP
        mr1 := int4multirange(r1);
        FOREACH r2 IN ARRAY ranges LOOP
            mr2 := int4multirange(r2);
            range_result := r1 * r2;
            range_result := range_merge(r1, r2);
            bool_result := r1 && r2;
            bool_result := r1 @> r2;
            bool_result := r1 <@ r2;
            bool_result := r1 << r2;
            bool_result := r1 >> r2;
            bool_result := r1 -|- r2;
            bool_result := r1 &< r2;
            bool_result := r1 &> r2;
            multi_result := mr1 + mr2;
            multi_result := mr1 - mr2;
            multi_result := mr1 * mr2;
            bool_result := mr1 && mr2;
            bool_result := mr1 @> mr2;
            bool_result := mr1 <@ mr2;
        END LOOP;
    END LOOP;
END
$probe$;
SELECT 42;
