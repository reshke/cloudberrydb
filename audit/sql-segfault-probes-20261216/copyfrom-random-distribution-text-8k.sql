\set ON_ERROR_STOP on
SELECT 42 AS before_copy;
CREATE TEMP TABLE copyfrom_random_text_8k(v text) DISTRIBUTED RANDOMLY;
\copy copyfrom_random_text_8k FROM '/tmp/cb-copy-minimal-text-8k.txt' WITH (FORMAT text)
SELECT 42 AS after_copy;
