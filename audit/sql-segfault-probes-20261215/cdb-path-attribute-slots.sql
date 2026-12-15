-- Exercise INSERT and Split UPDATE planning after dropped physical columns.
-- cdbpathlocus_for_insert indexes PathTarget entries by distribution-key
-- attribute number, so dropped columns must retain NULL placeholder slots.
SET optimizer = off;

CREATE SCHEMA cbprobe_20261215_cdb_path_attribute_slots;

CREATE TABLE cbprobe_20261215_cdb_path_attribute_slots.dest
(
  a integer,
  b integer,
  c integer,
  d integer
) DISTRIBUTED BY (d);

ALTER TABLE cbprobe_20261215_cdb_path_attribute_slots.dest
  DROP COLUMN a,
  DROP COLUMN b,
  DROP COLUMN c;

CREATE TABLE cbprobe_20261215_cdb_path_attribute_slots.src
(
  d integer
) DISTRIBUTED RANDOMLY;

EXPLAIN (COSTS OFF)
INSERT INTO cbprobe_20261215_cdb_path_attribute_slots.dest (d)
SELECT d FROM cbprobe_20261215_cdb_path_attribute_slots.src;

EXPLAIN (COSTS OFF)
UPDATE cbprobe_20261215_cdb_path_attribute_slots.dest
SET d = d + 1;

SELECT 42;

DROP SCHEMA cbprobe_20261215_cdb_path_attribute_slots CASCADE;
