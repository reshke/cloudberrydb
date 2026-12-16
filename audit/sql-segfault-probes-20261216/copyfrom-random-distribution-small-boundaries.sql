\set ON_ERROR_STOP on
SELECT 42 AS before_copy;
CREATE TEMP TABLE copyfrom_random_small_boundary(v text) DISTRIBUTED RANDOMLY;
\copy copyfrom_random_small_boundary FROM '/tmp/cb-copy-ascii-sizes.csv' WITH (FORMAT csv)
SELECT count(*), max(octet_length(v)) FROM copyfrom_random_small_boundary;
SELECT 42 AS after_copy;
