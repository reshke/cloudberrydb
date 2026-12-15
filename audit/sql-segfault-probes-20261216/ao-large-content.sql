\set ON_ERROR_STOP on
CREATE SCHEMA ao_large_20261216;
CREATE TABLE ao_large_20261216.t (
    id integer,
    payload text
) WITH (appendonly=true, orientation=row, compresstype=none)
DISTRIBUTED BY (id);
INSERT INTO ao_large_20261216.t
SELECT n, repeat(chr(65 + n % 26), n)
FROM (VALUES
    (32767), (32768), (32769), (65535), (65536), (65537),
    (1048576), (3000000)
) AS lengths(n);
SELECT id, octet_length(payload), md5(payload)
FROM ao_large_20261216.t ORDER BY id;
SELECT count(*), sum(octet_length(payload)) FROM ao_large_20261216.t;
CREATE TABLE ao_large_20261216.c (
    id integer,
    payload text
) WITH (appendonly=true, orientation=column, compresstype=none)
DISTRIBUTED BY (id);
INSERT INTO ao_large_20261216.c
SELECT n, repeat(chr(65 + n % 26), n)
FROM (VALUES
    (32767), (32768), (32769), (65535), (65536), (65537),
    (1048576), (3000000)
) AS lengths(n);
SELECT id, octet_length(payload), md5(payload)
FROM ao_large_20261216.c ORDER BY id;
SELECT count(*), sum(octet_length(payload)) FROM ao_large_20261216.c;
SELECT 42;
DROP SCHEMA ao_large_20261216 CASCADE;
