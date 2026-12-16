\set ON_ERROR_STOP on
CREATE TEMP TABLE copyfrom_boundary_probe(v text);
\copy copyfrom_boundary_probe FROM '/tmp/cb-copy-boundary.csv' WITH (FORMAT csv)
SELECT count(*), sum(length(v)), max(length(v)) FROM copyfrom_boundary_probe;
SELECT 42;
