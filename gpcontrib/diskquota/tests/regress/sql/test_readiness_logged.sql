-- Exclude earlier runs that used the same database name.
SELECT clock_timestamp() AS test_start \gset
CREATE DATABASE test_readiness_logged;
\c test_readiness_logged

-- Scan the coordinator log once per attempt and count warnings for this database.
CREATE FUNCTION readiness_log_count(test_start timestamptz) RETURNS bigint AS $$
DECLARE
    worker_start text := '[diskquota] start disk quota worker process to monitor database:' || current_database();
    warning_msg text := '[diskquota] diskquota is not ready';
    n bigint;
BEGIN
    FOR attempt IN 1..10 LOOP
        BEGIN
            WITH messages AS MATERIALIZED (
                SELECT logpid, logmessage FROM gp_toolkit.__gp_log_master_ext
                WHERE logtime >= greatest(test_start, pg_postmaster_start_time())
                  AND logmessage IN (worker_start, warning_msg)
            )
            SELECT count(*) INTO n FROM messages
            WHERE logmessage = warning_msg
              AND logpid IN (SELECT logpid FROM messages WHERE logmessage = worker_start);
            -- UNREADY can become visible before the collector writes the warning.
            IF n > 0 OR attempt = 10 THEN
                RETURN n;
            END IF;
        EXCEPTION WHEN bad_copy_file_format THEN
            -- The external table can reach EOF while a CSV record is being written.
            IF attempt = 10 THEN
                RAISE;
            END IF;
        END;
        PERFORM pg_sleep(1);
    END LOOP;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE t (i int) DISTRIBUTED BY (i);

CREATE EXTENSION diskquota;
CREATE EXTENSION diskquota_test;
SELECT diskquota_test.wait('SELECT diskquota_test.check_cur_db_status(''UNREADY'');');

-- logmessage count should be 1
SELECT readiness_log_count(:'test_start') AS count;

\! gpstop -raf > /dev/null
\c
SELECT diskquota_test.wait('SELECT diskquota_test.check_cur_db_status(''UNREADY'');');

-- logmessage count should be 1
SELECT readiness_log_count(:'test_start') AS count;

DROP EXTENSION diskquota;

-- A reused monitoring slot must log the warning again for the new installation.
SELECT clock_timestamp() AS test_start \gset
CREATE EXTENSION diskquota;
SELECT diskquota_test.wait('SELECT diskquota_test.check_cur_db_status(''UNREADY'');');

-- logmessage count should be 1
SELECT readiness_log_count(:'test_start') AS count;

DROP EXTENSION diskquota;

\c contrib_regression
DROP DATABASE test_readiness_logged;
