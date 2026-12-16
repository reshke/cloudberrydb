\set ON_ERROR_STOP on
CREATE TEMP TABLE copyfrom_random_ascii_boundary(v text) DISTRIBUTED RANDOMLY;
\copy copyfrom_random_ascii_boundary FROM '/tmp/cb-copy-ascii-boundary.csv' WITH (FORMAT csv)
SELECT count(*), max(octet_length(v)) FROM copyfrom_random_ascii_boundary;
SELECT 42;
