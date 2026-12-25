-- Run role/table setup as a superuser in the disposable test cluster.
CREATE ROLE gpfdist_line_probe CREATEEXTTABLE(protocol='http', type='readable');
GRANT CREATE ON SCHEMA public TO gpfdist_line_probe;

-- Run the following as gpfdist_line_probe (or after SET ROLE).
SET ROLE gpfdist_line_probe;
CREATE READABLE EXTERNAL WEB TABLE line_trunc_probe(payload text)
LOCATION ('http://127.0.0.1:57311/trunc') FORMAT 'text';
SELECT * FROM line_trunc_probe;
RESET ROLE;

-- Verify that the coordinator and segment remain usable after the failed scan.
SELECT count(*) FROM gp_dist_random('pg_class');
