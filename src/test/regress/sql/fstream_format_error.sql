-- Exercise the exact FILE_ERROR_SZ boundary when /proc is available.
-- The file is readable at open time but returns EIO on read.
\set ECHO none
SELECT pg_stat_file('/proc/self/mem', true)::text IS NOT NULL AS have_proc_self_mem \gset
\if :have_proc_self_mem
CREATE ROLE fstream_read_error_test;
SELECT 'file://' || '/proc' || repeat('/', 168) || 'self/mem' AS uri \gset
CREATE READABLE EXTERNAL TABLE fstream_read_error_probe (a text)
  LOCATION (:'uri') ON COORDINATOR FORMAT 'text';
GRANT SELECT ON fstream_read_error_probe TO fstream_read_error_test;
SET ROLE fstream_read_error_test;
SELECT count(*) FROM fstream_read_error_probe;
RESET ROLE;
DROP FOREIGN TABLE fstream_read_error_probe;
DROP ROLE fstream_read_error_test;
\else
\echo skipping fstream format_error boundary test: /proc/self/mem is unavailable
\endif
\set ECHO all
