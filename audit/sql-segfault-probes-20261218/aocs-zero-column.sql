DROP SCHEMA IF EXISTS aocs_zero_probe CASCADE;
CREATE SCHEMA aocs_zero_probe;
SET search_path = aocs_zero_probe, public;
CREATE TABLE t(a int,b text) WITH (appendoptimized=true, orientation=column);
INSERT INTO t VALUES (1,'x'),(2,'y'),(3,'z');
ALTER TABLE t DROP COLUMN a;
ALTER TABLE t DROP COLUMN b;
SELECT count(*) FROM t;
SELECT 42;
