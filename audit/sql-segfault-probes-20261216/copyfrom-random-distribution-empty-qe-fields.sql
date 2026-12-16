\set ON_ERROR_STOP on
CREATE TEMP TABLE copyfrom_random_empty_qe(v text) DISTRIBUTED RANDOMLY;
\copy copyfrom_random_empty_qe FROM '/tmp/cb-copy-minimal.csv' WITH (FORMAT csv)
SELECT 42;
