-- Isolated one-node worktree backend, port 59701, utility mode.
-- Baseline and setup:
SELECT 42, current_setting('gp_role');
CREATE EXTENSION postgres_fdw;
CREATE TABLE remote_a(a int);
CREATE TABLE remote_b(a int);
INSERT INTO remote_a VALUES (1), (2);
INSERT INTO remote_b VALUES (3), (4);
CREATE SERVER async_srv_a FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host '/tmp/cb-async-append-probe-20261217/sock', port '59701', dbname 'postgres', async_capable 'true');
CREATE SERVER async_srv_b FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host '/tmp/cb-async-append-probe-20261217/sock', port '59701', dbname 'postgres', async_capable 'true');
CREATE USER MAPPING FOR reshke SERVER async_srv_a OPTIONS (user 'reshke');
CREATE USER MAPPING FOR reshke SERVER async_srv_b OPTIONS (user 'reshke');
CREATE FOREIGN TABLE fdw_a(a int) SERVER async_srv_a OPTIONS (schema_name 'public', table_name 'remote_a');
CREATE FOREIGN TABLE fdw_b(a int) SERVER async_srv_b OPTIONS (schema_name 'public', table_name 'remote_b');
EXPLAIN (COSTS OFF) SELECT * FROM fdw_a UNION ALL SELECT * FROM fdw_b;

-- Trigger query (run in a separate psql session after setup):
SET statement_timeout = '10s';
SELECT * FROM fdw_a UNION ALL SELECT * FROM fdw_b;
