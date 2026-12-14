\set ON_ERROR_STOP off
SET optimizer=off;
SET statement_timeout='100ms';
COPY (SELECT i, pg_sleep(0.003), repeat('x',2048) FROM generate_series(1,10000) i) TO STDOUT;
COPY (SELECT i, pg_sleep(0.003), repeat('y',2048) FROM generate_series(1,10000) i) TO STDOUT;
COPY (SELECT i, pg_sleep(0.003), repeat('z',2048) FROM generate_series(1,10000) i) TO STDOUT;
SET statement_timeout='0';
SELECT 42;
