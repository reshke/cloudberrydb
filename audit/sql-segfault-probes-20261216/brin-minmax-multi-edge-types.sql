\set ON_ERROR_STOP on
SET enable_seqscan = off;
SET enable_bitmapscan = on;

CREATE TEMP TABLE brin_multi_edges AS
SELECT g::int AS id,
       CASE g % 7 WHEN 0 THEN 'Infinity'::float8
                  WHEN 1 THEN '-Infinity'::float8
                  WHEN 2 THEN 'NaN'::float8
                  ELSE (g - 1000)::float8 / 3 END AS f8,
       CASE g % 7 WHEN 0 THEN 'Infinity'::float4
                  WHEN 1 THEN '-Infinity'::float4
                  WHEN 2 THEN 'NaN'::float4
                  ELSE (g - 1000)::float4 / 3 END::float4 AS f4,
       CASE g % 11 WHEN 0 THEN 'infinity'::date
                   WHEN 1 THEN '-infinity'::date
                   ELSE date '2000-01-01' + (g - 1000) END AS d,
       CASE g % 11 WHEN 0 THEN 'infinity'::timestamp
                   WHEN 1 THEN '-infinity'::timestamp
                   ELSE timestamp '2000-01-01' + ((g - 1000)::text || ' seconds')::interval END AS ts,
       CASE g % 11 WHEN 0 THEN 'infinity'::timestamptz
                   WHEN 1 THEN '-infinity'::timestamptz
                   ELSE timestamptz '2000-01-01 00:00:00+00' + ((g - 1000)::text || ' seconds')::interval END AS tstz,
       time '00:00:00' + ((g * 7919) % 86400) * interval '1 second' AS t,
       (time '00:00:00' + ((g * 7919) % 86400) * interval '1 second')::timetz AS tz,
       ((g - 1000)::text || ' seconds')::interval AS iv,
       CASE WHEN g % 2 = 0
            THEN ('192.0.2.' || (1 + g % 254))::inet
            ELSE ('2001:db8::' || to_hex(g))::inet END AS ip,
       format('%s:%s:%s:%s:%s:%s', lpad(to_hex((g >> 40) & 255), 2, '0'), lpad(to_hex((g >> 32) & 255), 2, '0'),
              lpad(to_hex((g >> 24) & 255), 2, '0'), lpad(to_hex((g >> 16) & 255), 2, '0'),
              lpad(to_hex((g >> 8) & 255), 2, '0'), lpad(to_hex(g & 255), 2, '0'))::macaddr AS mac,
       format('%s:%s:%s:%s:%s:%s:%s:%s', lpad(to_hex((g >> 56) & 255), 2, '0'), lpad(to_hex((g >> 48) & 255), 2, '0'),
              lpad(to_hex((g >> 40) & 255), 2, '0'), lpad(to_hex((g >> 32) & 255), 2, '0'), lpad(to_hex((g >> 24) & 255), 2, '0'),
              lpad(to_hex((g >> 16) & 255), 2, '0'), lpad(to_hex((g >> 8) & 255), 2, '0'), lpad(to_hex(g & 255), 2, '0'))::macaddr8 AS mac8,
       (substr(md5(g::text), 1, 8) || '-' || substr(md5(g::text), 9, 4) || '-' ||
        substr(md5(g::text), 13, 4) || '-' || substr(md5(g::text), 17, 4) || '-' ||
        substr(md5(g::text), 21, 12))::uuid AS u,
       CASE g % 7 WHEN 0 THEN 'NaN'::numeric
                  WHEN 1 THEN 'Infinity'::numeric
                  WHEN 2 THEN '-Infinity'::numeric
                  ELSE (g - 1000)::numeric / 7 END AS n,
       (g * 100000)::oid AS o,
       (to_hex(g)::text || '/' || to_hex(g * 8)::text)::pg_lsn AS lsn
FROM generate_series(1, 2400) AS g;

CREATE INDEX brin_f8 ON brin_multi_edges USING brin (f8 float8_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_f4 ON brin_multi_edges USING brin (f4 float4_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_d ON brin_multi_edges USING brin (d date_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_ts ON brin_multi_edges USING brin (ts timestamp_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_tstz ON brin_multi_edges USING brin (tstz timestamptz_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_t ON brin_multi_edges USING brin (t time_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_tz ON brin_multi_edges USING brin (tz timetz_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_iv ON brin_multi_edges USING brin (iv interval_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_ip ON brin_multi_edges USING brin (ip inet_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_mac ON brin_multi_edges USING brin (mac macaddr_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_mac8 ON brin_multi_edges USING brin (mac8 macaddr8_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_u ON brin_multi_edges USING brin (u uuid_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_n ON brin_multi_edges USING brin (n numeric_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_o ON brin_multi_edges USING brin (o oid_minmax_multi_ops)
  WITH (pages_per_range=1);
CREATE INDEX brin_lsn ON brin_multi_edges USING brin (lsn pg_lsn_minmax_multi_ops)
  WITH (pages_per_range=1);

DO $$
DECLARE
  c record;
  lo text;
  hi text;
  result_count bigint;
BEGIN
  FOR c IN SELECT unnest(ARRAY['f8','f4','d','ts','tstz','t','tz','iv','ip','mac','mac8','u','n','o','lsn']) AS col LOOP
    EXECUTE format('SELECT %1$I::text FROM brin_multi_edges ORDER BY %1$I ASC LIMIT 1', c.col)
      INTO lo;
    EXECUTE format('SELECT %1$I::text FROM brin_multi_edges ORDER BY %1$I DESC LIMIT 1', c.col)
      INTO hi;
    EXECUTE format('SELECT count(*) FROM brin_multi_edges WHERE %I >= %L::%s',
                   c.col, lo, (SELECT format_type(a.atttypid, a.atttypmod)
                               FROM pg_attribute a
                               WHERE a.attrelid = 'brin_multi_edges'::regclass
                                 AND a.attname = c.col)) INTO result_count;
    RAISE NOTICE 'tested %, min %, max %, qualifying rows %', c.col, lo, hi, result_count;
  END LOOP;
END $$;

VACUUM (ANALYZE) brin_multi_edges;
REINDEX TABLE brin_multi_edges;
SELECT count(*) FROM brin_multi_edges WHERE f8 > '-Infinity'::float8;
SELECT count(*) FROM brin_multi_edges WHERE ip >= '192.0.2.1'::inet;
SELECT count(*) FROM brin_multi_edges WHERE mac8 >= '00:00:00:00:00:00:00:00'::macaddr8;
SELECT 42;
