\set ON_ERROR_STOP on
SET optimizer = off;
SET statement_mem = '256MB';

DO $$
DECLARE
    i integer;
    columns_sql text;
    values_sql text;
BEGIN
    SELECT string_agg(format('k%s int', n), ', '),
           string_agg('0', ', ')
    INTO columns_sql, values_sql
    FROM generate_series(1, 500) AS g(n);

    EXECUTE format('CREATE TEMP TABLE q_part_0 (%s) PARTITION BY RANGE (k1)',
                   columns_sql);

    FOR i IN 1..499 LOOP
        EXECUTE format(
            'CREATE TEMP TABLE q_part_%s PARTITION OF q_part_%s '
            'FOR VALUES FROM (0) TO (1) PARTITION BY RANGE (k%s)',
            i, i - 1, i + 1);
        EXECUTE format(
            'CREATE TEMP TABLE q_sib_%s PARTITION OF q_part_%s '
            'FOR VALUES FROM (1) TO (2)', i, i - 1);
    END LOOP;
    EXECUTE 'CREATE TEMP TABLE q_part_500 PARTITION OF q_part_499 '
            'FOR VALUES FROM (0) TO (1)';
    EXECUTE 'CREATE TEMP TABLE q_sib_500 PARTITION OF q_part_499 '
            'FOR VALUES FROM (1) TO (2)';
    EXECUTE format('INSERT INTO q_part_0 VALUES (%s)', values_sql);
END
$$;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT k1 FROM q_part_0 LIMIT 1;
SELECT 42;

DO $$
DECLARE i integer;
BEGIN
    FOR i IN REVERSE 500..1 LOOP
        EXECUTE format('DROP TABLE q_sib_%s', i);
        EXECUTE format('DROP TABLE q_part_%s', i);
    END LOOP;
END
$$;
DROP TABLE q_part_0;
