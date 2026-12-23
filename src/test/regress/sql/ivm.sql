-- The internal visibility helper is callable by regular users, but must reject
-- calls made without active incremental materialized view maintenance state.
CREATE ROLE ivm_visibility_reader;
SET ROLE ivm_visibility_reader;
SELECT pg_catalog.ivm_visible_in_prestate(0::oid, '(0,1)'::tid, 0::oid, 0::integer);
RESET ROLE;
DROP ROLE ivm_visibility_reader;

DROP TABLE IF EXISTS t0 CASCADE;
DROP TABLE IF EXISTS t1 CASCADE;

-- multi insert in udf function
CREATE TABLE t0 (a int, b int) DISTRIBUTED BY (a);
CREATE TABLE t1 (a int, b int) DISTRIBUTED BY (a);
CREATE INCREMENTAL MATERIALIZED VIEW m AS SELECT t0.a, t0.b FROM t0, t1 WHERE t0.a = t1.b DISTRIBUTED BY (a);
CREATE OR REPLACE FUNCTION insert_t0_and_t1(val integer, v2 integer) RETURNS void AS $$
BEGIN
    INSERT INTO t0 VALUES (val, v2);
    INSERT INTO t1 VALUES (val, v2);
END;
$$ LANGUAGE plpgsql;
select insert_t0_and_t1(1,1);
select insert_t0_and_t1(2,2);
select insert_t0_and_t1(3,3);
select * from m order by 1;

-- use rule to trigger insert
DROP TABLE t0 CASCADE;
DROP TABLE t1 CASCADE;
CREATE TABLE t0 (a int, b int) DISTRIBUTED BY (a);
CREATE TABLE t1 (a int, b int) DISTRIBUTED BY (a);
CREATE INCREMENTAL MATERIALIZED VIEW m AS SELECT t0.a FROM t0, t1 WHERE t0.a = t1.a DISTRIBUTED BY (a);
CREATE RULE insert_t0_and_t1 AS
    ON INSERT TO t0 DO ALSO
    INSERT INTO t1 (a, b) VALUES (NEW.a, NEW.b);
INSERT INTO t0 VALUES (1,1);
INSERT INTO t0 VALUES (2,2);
INSERT INTO t0 VALUES (3,3);
select * from m order by 1;


-- one base table and multi incremental view
DROP TABLE t0 CASCADE;
DROP TABLE t1 CASCADE;

CREATE TABLE t0 (a int) DISTRIBUTED BY (a);
CREATE INCREMENTAL MATERIALIZED VIEW m1 AS SELECT sum(a) FROM t0;
CREATE INCREMENTAL MATERIALIZED VIEW m2 AS SELECT sum(a) FROM t0;
BEGIN;
INSERT INTO t0 VALUES (1), (2);
INSERT INTO t0 VALUES (3);
COMMIT;
SELECT * FROM m1 order by 1;
SELECT * FROM m2 order by 1;
-- abort transaction
BEGIN;
INSERT INTO t0 VALUES (4);
ABORT;
SELECT * FROM m1;
-- subtransaction
BEGIN;
INSERT INTO t0 VALUES (5);
SAVEPOINT p1;
INSERT INTO t0 VALUES (6);
ROLLBACK TO SAVEPOINT p1;
INSERT INTO t0 VALUES (6);
SELECT * FROM m1;
COMMIT;
-- test copy
COPY t0 (a) from stdin;
7
8
9
10
\.
-- test insert batch
INSERT INTO t0 SELECT * FROM generate_series(11, 100000);
SELECT * FROM m1;
SELECT * FROM m2;

-- IVM trigger functions reject calls outside their expected trigger context.
SELECT pg_catalog.ivm_immediate_before() IS NULL;
SELECT pg_catalog.ivm_immediate_maintenance() IS NULL;

-- A user-created trigger must not be able to call the internal IVM triggers
-- with missing IVM arguments.
CREATE TABLE ivm_trigger_guard_test (a int) DISTRIBUTED BY (a);
CREATE TRIGGER ivm_bad_before BEFORE INSERT ON ivm_trigger_guard_test
    FOR EACH ROW EXECUTE FUNCTION pg_catalog.ivm_immediate_before();
INSERT INTO ivm_trigger_guard_test VALUES (1);
DROP TRIGGER ivm_bad_before ON ivm_trigger_guard_test;
CREATE TRIGGER ivm_bad_after AFTER INSERT ON ivm_trigger_guard_test
    FOR EACH ROW EXECUTE FUNCTION pg_catalog.ivm_immediate_maintenance();
INSERT INTO ivm_trigger_guard_test VALUES (2);
DROP TABLE ivm_trigger_guard_test;

-- INSERT .. ON CONFLICT can populate both INSERT and UPDATE transition stores.
CREATE ROLE ivm_upsert_owner;
CREATE SCHEMA ivm_upsert AUTHORIZATION ivm_upsert_owner;
SET ROLE ivm_upsert_owner;
CREATE TABLE ivm_upsert.base (a int PRIMARY KEY, b int) DISTRIBUTED BY (a);
INSERT INTO ivm_upsert.base VALUES (1, 10), (2, 20);
CREATE INCREMENTAL MATERIALIZED VIEW ivm_upsert.mv AS
    SELECT a, b FROM ivm_upsert.base DISTRIBUTED BY (a);
BEGIN;
INSERT INTO ivm_upsert.base VALUES (1, 11), (3, 30)
    ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b;
SELECT * FROM ivm_upsert.mv ORDER BY a;
INSERT INTO ivm_upsert.base VALUES (1, 12), (4, 40)
    ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b;
SELECT * FROM ivm_upsert.mv ORDER BY a;
COMMIT;
RESET ROLE;
DROP MATERIALIZED VIEW ivm_upsert.mv;
DROP TABLE ivm_upsert.base;
DROP SCHEMA ivm_upsert;
DROP ROLE ivm_upsert_owner;

-- cleanup
DROP TABLE t0 CASCADE;
