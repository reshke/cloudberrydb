-- Prerequisites:
--   1. Install pg_trgm as role low in a separate connection (CREATE EXTENSION is trusted).
--   2. Reconnect as low so the backend has not loaded pg_trgm yet.
--   3. For the short run used to capture the crash: OS stack limit 1 MiB and
--      ALTER ROLE low SET max_stack_depth = '100kB'. With the usual 8 MiB
--      stack, increase the series to about 200000.
--
-- Run with psql. The generated command string is one simple-query message.
\set QUIET 1
\o /dev/null
BEGIN;
SELECT string_agg(
         format('SAVEPOINT guc_%s; SET pg_trgm.similarity_threshold = %L;',
                i, CASE WHEN i % 2 = 0 THEN 0.2 ELSE 0.3 END), E'\n')
FROM generate_series(1, 30000) AS i
\gexec
SELECT show_limit();
ROLLBACK;
\o
\set QUIET 0
SELECT 42;
