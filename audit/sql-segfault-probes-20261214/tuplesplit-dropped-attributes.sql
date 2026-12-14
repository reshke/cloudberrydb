-- Exercise TupleSplit with a short live targetlist and high physical attnums.
DO $setup$
DECLARE
	cols text;
	drops text;
BEGIN
	SELECT string_agg(format('c%s int', n), ',')
	  INTO cols
	  FROM generate_series(1, 1600) AS g(n);
	EXECUTE 'CREATE TABLE public.wide_dqa (' || cols || ') DISTRIBUTED BY (c1)';

	SELECT string_agg(format('DROP COLUMN c%s', n), ',')
	  INTO drops
	  FROM generate_series(2, 1598) AS g(n);
	EXECUTE 'ALTER TABLE public.wide_dqa ' || drops;

	INSERT INTO public.wide_dqa (c1, c1599, c1600)
	VALUES (1, 11, 101), (1, 12, 102), (2, 11, 101), (2, 11, 103);
END
$setup$;

SET optimizer = off;
SET enable_parallel = off;
SET gp_enable_multiphase_agg = on;

EXPLAIN (COSTS OFF, VERBOSE)
SELECT count(DISTINCT c1599) FILTER (WHERE c1599 < 0), count(DISTINCT c1600)
FROM public.wide_dqa GROUP BY 'x'::text;

SELECT count(DISTINCT c1599) FILTER (WHERE c1599 < 0), count(DISTINCT c1600)
FROM public.wide_dqa GROUP BY 'x'::text;
SELECT 42;

DROP TABLE public.wide_dqa;
