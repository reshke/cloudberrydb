\set ON_ERROR_STOP on
WITH sample AS MATERIALIZED (
    SELECT i,
           CASE i % 101
               WHEN 0 THEN '-Infinity'::float8
               WHEN 1 THEN 'Infinity'::float8
               WHEN 2 THEN 'NaN'::float8
               WHEN 3 THEN NULL::float8
               ELSE i::float8
           END AS x,
           CASE i % 7
               WHEN 0 THEN 'same'
               WHEN 1 THEN 'z'
               ELSE 'v' || (i % 31)::text
           END AS label
    FROM generate_series(1, 20000) AS rows(i)
)
SELECT array_dims(pdisc), pdisc,
       array_dims(pcont), pcont,
       mode, r, pr, cd
FROM (
    SELECT percentile_disc('[0:1][2:3]={{0,0.5},{1,NULL}}'::float8[])
               WITHIN GROUP (ORDER BY x) AS pdisc,
           percentile_cont('[0:2]={0,0.5,1}'::float8[])
               WITHIN GROUP (ORDER BY x) AS pcont,
           mode() WITHIN GROUP (ORDER BY label) AS mode,
           rank(10000) WITHIN GROUP (ORDER BY i) AS r,
           percent_rank(10000) WITHIN GROUP (ORDER BY i) AS pr,
           cume_dist(10000) WITHIN GROUP (ORDER BY i) AS cd
    FROM sample
) AS result;

SELECT percentile_disc(ARRAY[]::float8[]) WITHIN GROUP (ORDER BY i)
FROM generate_series(1, 10) AS rows(i);

DO $$
BEGIN
    BEGIN
        PERFORM percentile_disc(ARRAY[-1.0, 0.5]::float8[])
                WITHIN GROUP (ORDER BY i)
        FROM generate_series(1, 10) AS rows(i);
    EXCEPTION WHEN numeric_value_out_of_range THEN
        NULL;
    END;

    BEGIN
        PERFORM percentile_cont(ARRAY[0.0, 'NaN'::float8]::float8[])
                WITHIN GROUP (ORDER BY i)
        FROM generate_series(1, 10) AS rows(i);
    EXCEPTION WHEN numeric_value_out_of_range THEN
        NULL;
    END;
END
$$;

SELECT 42;
