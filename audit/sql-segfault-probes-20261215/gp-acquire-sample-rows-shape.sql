-- Run as an ordinary owner of schema vuln.
\set ON_ERROR_STOP off
DROP TABLE IF EXISTS vuln.sample_probe;
CREATE TABLE vuln.sample_probe (a int);
INSERT INTO vuln.sample_probe SELECT generate_series(1, 10);

-- Correct record descriptor: two sample rows and one summary row.
SELECT count(*)
FROM pg_catalog.gp_acquire_sample_rows(
       'vuln.sample_probe'::regclass, 2, false)
       AS t(totalrows float8, totaldeadrows float8,
            oversized_cols_length float8[], stadistinct_array float8[], a int);

-- Each incorrect descriptor must raise a catchable type/shape error.
SELECT * FROM pg_catalog.gp_acquire_sample_rows(
       'vuln.sample_probe'::regclass, 2, false) AS t(a int);
SELECT * FROM pg_catalog.gp_acquire_sample_rows(
       'vuln.sample_probe'::regclass, 2, false)
       AS t(totalrows int, totaldeadrows int, oversized_cols_length bytea[],
            stadistinct_array text[], a text);
SELECT * FROM pg_catalog.gp_acquire_sample_rows(
       'vuln.sample_probe'::regclass, 2, false)
       AS t(totalrows float8, totaldeadrows float8, oversized_cols_length float8[],
            stadistinct_array float8[], a int, b int);
SELECT 42;
DROP TABLE vuln.sample_probe;
