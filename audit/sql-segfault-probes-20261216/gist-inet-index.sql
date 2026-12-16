\set ON_ERROR_STOP on
SET optimizer = off;
CREATE TEMP TABLE gist_inet_probe(id int, a inet);

INSERT INTO gist_inet_probe
SELECT i,
       CASE i % 101
           WHEN 0 THEN '0.0.0.0/0'::inet
           WHEN 1 THEN '255.255.255.255/32'::inet
           WHEN 2 THEN '::/0'::inet
           WHEN 3 THEN 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/128'::inet
           WHEN 4 THEN '::1/128'::inet
           ELSE CASE WHEN i % 2 = 0
                     THEN set_masklen(('10.' || ((i / 65536) % 256)::text || '.' ||
                                       ((i / 256) % 256)::text || '.' || (i % 256)::text)::inet,
                                      i % 33)
                     ELSE set_masklen(('2001:db8::' || to_hex(i))::inet,
                                      i % 129)
                END
       END
FROM generate_series(1, 30000) AS rows(i);

CREATE INDEX gist_inet_probe_idx
    ON gist_inet_probe USING gist (a inet_ops) INCLUDE (id);
VACUUM FREEZE gist_inet_probe;
ANALYZE gist_inet_probe;
SET enable_seqscan = off;

SELECT count(*) FROM gist_inet_probe WHERE a <<= '192.0.2.0/24'::inet;
SELECT count(*) FROM gist_inet_probe WHERE a && '2001:db8::/32'::inet;
SELECT count(*) FROM gist_inet_probe WHERE a << '10.0.0.0/8'::inet;
SELECT count(*) FROM gist_inet_probe WHERE a >= '2001:db8::/32'::inet;
SELECT id FROM gist_inet_probe WHERE a = '::1/128'::inet;

DELETE FROM gist_inet_probe WHERE id % 17 = 0;
UPDATE gist_inet_probe SET a = set_masklen(a, 0) WHERE id % 31 = 0;
VACUUM gist_inet_probe;
REINDEX INDEX gist_inet_probe_idx;

SELECT count(*) FROM gist_inet_probe WHERE a && '0.0.0.0/0'::inet;
SELECT 42;
