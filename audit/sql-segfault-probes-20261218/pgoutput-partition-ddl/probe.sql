DROP PUBLICATION IF EXISTS probe_pgoutput_pub;
DROP SCHEMA IF EXISTS pgoutput_partition_probe CASCADE;
SELECT pg_drop_replication_slot(slot_name)
FROM pg_replication_slots
WHERE slot_name = 'probe_pgoutput_20261218';
CREATE SCHEMA pgoutput_partition_probe;
CREATE TABLE pgoutput_partition_probe.root (tid int, balance float, val text) PARTITION BY LIST (tid);
CREATE TABLE pgoutput_partition_probe.part1 (tid int, balance float, val text);
CREATE TABLE pgoutput_partition_probe.part2 (balance float, tid int, val text);
CREATE TABLE pgoutput_partition_probe.part3 (tid int, balance float, val text);
CREATE TABLE pgoutput_partition_probe.part4 (extraid text, tid int, balance float, val text);
ALTER TABLE pgoutput_partition_probe.part4 DROP COLUMN extraid;
ALTER TABLE pgoutput_partition_probe.root ATTACH PARTITION pgoutput_partition_probe.part1 FOR VALUES IN (1,4);
ALTER TABLE pgoutput_partition_probe.root ATTACH PARTITION pgoutput_partition_probe.part2 FOR VALUES IN (2,5,6);
ALTER TABLE pgoutput_partition_probe.root ATTACH PARTITION pgoutput_partition_probe.part3 FOR VALUES IN (3,8,9);
ALTER TABLE pgoutput_partition_probe.root ATTACH PARTITION pgoutput_partition_probe.part4 DEFAULT;
ALTER TABLE pgoutput_partition_probe.part1 REPLICA IDENTITY FULL;
ALTER TABLE pgoutput_partition_probe.part2 REPLICA IDENTITY FULL;
ALTER TABLE pgoutput_partition_probe.part3 REPLICA IDENTITY FULL;
ALTER TABLE pgoutput_partition_probe.part4 REPLICA IDENTITY FULL;
CREATE PUBLICATION probe_pgoutput_pub FOR TABLE pgoutput_partition_probe.root WITH (publish_via_partition_root = true);
SELECT * FROM pg_create_logical_replication_slot('probe_pgoutput_20261218', 'pgoutput');
INSERT INTO pgoutput_partition_probe.root
SELECT g, g::float8, repeat('x', 5000) FROM generate_series(1,100) g;
SELECT count(*) AS inserted_messages
FROM pg_logical_slot_get_binary_changes('probe_pgoutput_20261218', NULL, NULL,
  'proto_version', '1', 'publication_names', 'probe_pgoutput_pub');
ALTER TABLE pgoutput_partition_probe.root ADD COLUMN extra text DEFAULT 'd';
UPDATE pgoutput_partition_probe.root SET balance = balance + 1 WHERE tid % 2 = 0;
SELECT count(*) AS update_messages
FROM pg_logical_slot_get_binary_changes('probe_pgoutput_20261218', NULL, NULL,
  'proto_version', '1', 'publication_names', 'probe_pgoutput_pub');
ALTER TABLE pgoutput_partition_probe.root DROP COLUMN val;
ALTER TABLE pgoutput_partition_probe.root ADD COLUMN val text;
INSERT INTO pgoutput_partition_probe.root VALUES (101, 1, 'after-ddl', 'new-column');
SELECT count(*) AS post_ddl_messages
FROM pg_logical_slot_get_binary_changes('probe_pgoutput_20261218', NULL, NULL,
  'proto_version', '1', 'publication_names', 'probe_pgoutput_pub');
SELECT 42;
DROP PUBLICATION probe_pgoutput_pub;
DROP SCHEMA pgoutput_partition_probe CASCADE;
SELECT pg_drop_replication_slot('probe_pgoutput_20261218');
