\set ON_ERROR_STOP on
CREATE SCHEMA ao_compress_20261216;
CREATE TABLE ao_compress_20261216.row_t (
    id integer,
    payload text
) WITH (appendonly=true, orientation=row, compresstype=zstd, compresslevel=1)
DISTRIBUTED BY (id);
CREATE TABLE ao_compress_20261216.col_t (
    id integer,
    payload text
) WITH (appendonly=true, orientation=column, compresstype=zstd, compresslevel=1)
DISTRIBUTED BY (id);
WITH source AS MATERIALIZED (
    SELECT string_agg(md5(g::text), '' ORDER BY g) AS payload
    FROM generate_series(1, 100000) AS g
), lengths(n) AS (
    VALUES (32767), (32768), (32769), (65535), (65536), (65537),
           (1048576), (3000000)
)
INSERT INTO ao_compress_20261216.row_t
SELECT n, substr(payload, 1, n) FROM source CROSS JOIN lengths;
WITH source AS MATERIALIZED (
    SELECT string_agg(md5(g::text), '' ORDER BY g) AS payload
    FROM generate_series(1, 100000) AS g
), lengths(n) AS (
    VALUES (32767), (32768), (32769), (65535), (65536), (65537),
           (1048576), (3000000)
)
INSERT INTO ao_compress_20261216.col_t
SELECT n, substr(payload, 1, n) FROM source CROSS JOIN lengths;
SELECT id, octet_length(payload), md5(payload)
FROM ao_compress_20261216.row_t ORDER BY id;
SELECT id, octet_length(payload), md5(payload)
FROM ao_compress_20261216.col_t ORDER BY id;
SELECT count(*), sum(octet_length(payload)) FROM ao_compress_20261216.row_t;
SELECT count(*), sum(octet_length(payload)) FROM ao_compress_20261216.col_t;
SELECT 42;
DROP SCHEMA ao_compress_20261216 CASCADE;
