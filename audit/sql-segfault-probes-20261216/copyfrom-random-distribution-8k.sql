\set ON_ERROR_STOP on
CREATE TEMP TABLE copyfrom_random_8k(v text) DISTRIBUTED RANDOMLY;
\copy copyfrom_random_8k FROM '/tmp/cb-copy-minimal-8k.csv' WITH (FORMAT csv)
SELECT 42;
