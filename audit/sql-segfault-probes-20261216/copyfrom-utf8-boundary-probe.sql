\set ON_ERROR_STOP on
CREATE TEMP TABLE copyfrom_utf8_boundary_probe(v text) DISTRIBUTED RANDOMLY;
\copy copyfrom_utf8_boundary_probe FROM '/tmp/cb-copy-utf8-boundary.csv' WITH (FORMAT csv)
SELECT count(*), sum(octet_length(v)), max(octet_length(v)) FROM copyfrom_utf8_boundary_probe;
SELECT 42;
DROP TABLE copyfrom_utf8_boundary_probe;
