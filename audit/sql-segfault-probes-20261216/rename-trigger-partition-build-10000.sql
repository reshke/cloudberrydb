-- Idempotent chunked continuation after the base schema/table setup.
-- Each DO statement commits separately so a disconnected client can resume.
SET client_min_messages = warning;
SET ROLE sqlseg_rentrig_10000_20261216;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p2000') IS NULL THEN
        FOR i IN 1001..2000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p3000') IS NULL THEN
        FOR i IN 2001..3000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p4000') IS NULL THEN
        FOR i IN 3001..4000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p5000') IS NULL THEN
        FOR i IN 4001..5000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p6000') IS NULL THEN
        FOR i IN 5001..6000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p7000') IS NULL THEN
        FOR i IN 6001..7000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p8000') IS NULL THEN
        FOR i IN 7001..8000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p9000') IS NULL THEN
        FOR i IN 8001..9000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

DO $$
DECLARE i int;
BEGIN
    IF to_regclass('sqlseg_rentrig_10000_20261216.p10000') IS NULL THEN
        FOR i IN 9001..10000 LOOP
            IF i < 10000 THEN
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                    i, i - 1);
            ELSE
                EXECUTE format(
                    'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                    i, i - 1);
            END IF;
        END LOOP;
    END IF;
END
$$;

RESET ROLE;

