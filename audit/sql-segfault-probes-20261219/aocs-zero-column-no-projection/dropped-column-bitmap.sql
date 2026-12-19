CREATE TABLE ao_drop_probe (x int) WITH (appendoptimized=true, orientation=column);
INSERT INTO ao_drop_probe SELECT g FROM generate_series(1,100) g;
CREATE INDEX ao_drop_probe_const ON ao_drop_probe ((1));
ALTER TABLE ao_drop_probe DROP COLUMN x;
SET enable_seqscan=off;
EXPLAIN (costs off) SELECT count(*) FROM ao_drop_probe;
SELECT count(*) FROM ao_drop_probe;
SELECT 42;
