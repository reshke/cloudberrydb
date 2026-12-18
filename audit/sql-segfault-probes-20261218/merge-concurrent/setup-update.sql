DROP SCHEMA IF EXISTS merge_concurrent_probe CASCADE;
CREATE SCHEMA merge_concurrent_probe;
CREATE TABLE merge_concurrent_probe.target (id int PRIMARY KEY, v int NOT NULL);
INSERT INTO merge_concurrent_probe.target SELECT g, 0 FROM generate_series(1, 1000) g;
