\set ON_ERROR_STOP on
DROP SCHEMA IF EXISTS sql_segfault_aocs_probe CASCADE;
CREATE SCHEMA sql_segfault_aocs_probe;

CREATE TABLE sql_segfault_aocs_probe.t (
    i int4, a text, b int4, c text, d int8, e text, f int4, g text
) WITH (appendonly = true, orientation = column,
        compresstype = zstd, compresslevel = 1)
DISTRIBUTED BY (i);

INSERT INTO sql_segfault_aocs_probe.t
SELECT i, repeat('a', i % 200), i, repeat('c', i % 300),
       i::int8 * 100000, repeat('e', i % 400), i * 3, repeat('g', i % 500)
FROM generate_series(1, 12000) AS g(i);

DELETE FROM sql_segfault_aocs_probe.t WHERE i % 3 = 0;
UPDATE sql_segfault_aocs_probe.t SET b = b + 1, f = f - 1 WHERE i % 5 = 0;

ALTER TABLE sql_segfault_aocs_probe.t DROP COLUMN a;
ALTER TABLE sql_segfault_aocs_probe.t DROP COLUMN c;
ALTER TABLE sql_segfault_aocs_probe.t DROP COLUMN e;
ALTER TABLE sql_segfault_aocs_probe.t ADD COLUMN n1 text;
ALTER TABLE sql_segfault_aocs_probe.t ADD COLUMN n2 int4;

INSERT INTO sql_segfault_aocs_probe.t (i, b, d, f, g, n1, n2)
SELECT i, i + 7, i::int8 * 17, i * 2, repeat('new', i % 100),
       repeat('n', i % 250), i % 97
FROM generate_series(12001, 16000) AS g(i);

UPDATE sql_segfault_aocs_probe.t
SET n1 = coalesce(n1, 'filled'), n2 = coalesce(n2, i)
WHERE i % 7 = 0;
DELETE FROM sql_segfault_aocs_probe.t WHERE i % 11 = 0;

VACUUM FULL sql_segfault_aocs_probe.t;
ANALYZE sql_segfault_aocs_probe.t;
SELECT count(*), sum(i + b + f + n2),
       max(length(g) + length(n1))
FROM sql_segfault_aocs_probe.t;
SELECT 42;

DROP SCHEMA sql_segfault_aocs_probe CASCADE;
