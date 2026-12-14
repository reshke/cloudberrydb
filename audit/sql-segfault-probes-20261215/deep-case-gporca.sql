SET optimizer=on;
SET max_stack_depth='7MB';
CREATE TABLE public.case_depth_probe(b bool) DISTRIBUTED RANDOMLY;
INSERT INTO public.case_depth_probe VALUES (true), (false);
DO $$
DECLARE
    expr text := 'b';
    i int;
    planline text;
    result bool;
BEGIN
    FOR i IN 1..1500 LOOP
        expr := 'CASE WHEN b THEN ' || expr || ' ELSE false END';
    END LOOP;
    FOR planline IN EXECUTE 'EXPLAIN SELECT ' || expr ||
                                ' FROM public.case_depth_probe' LOOP
        RAISE NOTICE '%', planline;
    END LOOP;
    EXECUTE 'SELECT ' || expr || ' FROM public.case_depth_probe WHERE b' INTO result;
    RAISE NOTICE 'result=%', result;
END
$$;
DROP TABLE public.case_depth_probe;
