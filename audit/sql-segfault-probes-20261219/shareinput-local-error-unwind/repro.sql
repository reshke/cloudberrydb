DO $do$
DECLARE
	i int;
BEGIN
	FOR i IN 1..200 LOOP
		BEGIN
			EXECUTE 'WITH c AS MATERIALIZED (SELECT generate_series(1,1000) AS i) '
				' SELECT sum(1 / (a.i - 500)) FROM c a JOIN c b USING (i)';
		EXCEPTION WHEN division_by_zero THEN
			NULL;
		END;
	END LOOP;
END
$do$;
SELECT 42;
