-- Exercise generated extended-MCV data through the public set-returning
-- pg_mcv_list_items() API as a non-superuser and through planner estimates.
SET optimizer = off;
SET work_mem = '4MB';
SET maintenance_work_mem = '256MB';
DROP ROLE IF EXISTS mcvprobe;
CREATE ROLE mcvprobe;
GRANT CREATE ON SCHEMA public TO mcvprobe;
SET ROLE mcvprobe;

CREATE TABLE mcv_probe
(c1 integer, c2 text, c3 numeric, c4 integer[], c5 jsonb, c6 uuid,
 c7 bytea, c8 timestamptz)
DISTRIBUTED BY (c1);
INSERT INTO mcv_probe
SELECT k::integer AS c1,
       CASE WHEN g % 10000 < 5000 THEN repeat('x', 512) || k ELSE 'v' || g END AS c2,
       (k % 97)::numeric AS c3,
       ARRAY[k % 127, (k / 7) % 509]::integer[] AS c4,
       jsonb_build_object('k', k % 31, 'v', 'v' || (k % 101)) AS c5,
       md5((k % 997)::text)::uuid AS c6,
       decode(md5((k % 503)::text), 'hex') AS c7,
       timestamptz '2000-01-01 00:00:00+00' + (k % 4093) * interval '1 second' AS c8
FROM generate_series(1, 250000) AS g
CROSS JOIN LATERAL (SELECT CASE WHEN g % 10000 < 5000 THEN (g % 10000) / 100 ELSE g END AS k) AS q;

CREATE STATISTICS mcv_probe_stats (mcv)
ON c1, c2, c3, c4, c5, c6, c7, c8 FROM mcv_probe;
ALTER STATISTICS mcv_probe_stats SET STATISTICS 5000;
ANALYZE mcv_probe;

SELECT max(cardinality(s.most_common_vals)) AS value_count,
       max(cardinality(s.most_common_val_nulls)) AS null_count,
       max(length(s.most_common_vals[1][2])) AS max_text_value
FROM pg_stats_ext AS s
WHERE s.statistics_name = 'mcv_probe_stats';

RESET ROLE;
SELECT stxdmcv IS NOT NULL AS has_mcv,
       pg_column_size(stxdmcv) AS mcv_bytes
FROM pg_statistic_ext_data AS d
JOIN pg_statistic_ext AS s ON s.oid = d.stxoid
WHERE s.stxname = 'mcv_probe_stats';
SELECT count(*) FROM pg_mcv_list_items(
  (SELECT stxdmcv FROM pg_statistic_ext_data AS d
   JOIN pg_statistic_ext AS s ON s.oid = d.stxoid
   WHERE s.stxname = 'mcv_probe_stats'));
SET ROLE mcvprobe;

DO $f$
DECLARE i integer;
BEGIN
  FOR i IN 1..100 LOOP
    PERFORM cardinality(s.most_common_vals) FROM pg_stats_ext AS s
      WHERE s.statistics_name = 'mcv_probe_stats';
    EXECUTE format('SELECT count(*) FROM mcv_probe WHERE c1 = %s AND c2 = %L AND c3 = %s AND c4 = %L::int[] AND c5 = %L::jsonb AND c6 = %L::uuid',
                   i % 50, repeat('x', 512) || (i % 50),
                   (i % 50) % 97,
                   ARRAY[(i % 50) % 127, ((i % 50) / 7) % 509]::text,
                   format('{"k":%s,"v":"v%s"}', (i % 50) % 31, (i % 50) % 101),
                   md5(((i % 50) % 997)::text));
  END LOOP;
END
$f$;

DROP TABLE mcv_probe;
RESET ROLE;
REVOKE CREATE ON SCHEMA public FROM mcvprobe;
DROP ROLE mcvprobe;
SELECT 42;
