-- Run with psql as an ordinary owner of this table on an affected build.
CREATE TABLE ao_minipage_probe(i int)
  WITH (appendoptimized=true, orientation=column);
CREATE INDEX ao_minipage_probe_i ON ao_minipage_probe(i);
INSERT INTO ao_minipage_probe SELECT generate_series(1, 10000);
INSERT INTO ao_minipage_probe SELECT generate_series(10001, 20000);
SET gp_blockdirectory_minipage_size = 1;

-- Keep each insert a separate command so the block directory is reloaded.
SELECT format(
  'INSERT INTO ao_minipage_probe SELECT generate_series(%s, %s)',
  20000 + g * 10000 + 1,
  20000 + (g + 1) * 10000)
FROM generate_series(1, 79) AS g
\gexec

SELECT count(*) FROM gp_toolkit.__gp_aoblkdir('ao_minipage_probe'::regclass);
