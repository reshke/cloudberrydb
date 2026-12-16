CREATE SCHEMA rowtype_cursor_probe_20261216;
CREATE TYPE rowtype_cursor_probe_20261216.t AS (a int, b int);
BEGIN;
DECLARE rowtype_cursor_probe_20261216_c CURSOR FOR
  SELECT (i, power(2, 30))::rowtype_cursor_probe_20261216.t
  FROM generate_series(1, 10) i;
FETCH rowtype_cursor_probe_20261216_c;
ALTER TYPE rowtype_cursor_probe_20261216.t ALTER ATTRIBUTE b TYPE text;
FETCH rowtype_cursor_probe_20261216_c;
