-- Reproducer for a stale composite datum stored in a holdable cursor.
-- Run as a superuser for setup, then the actual type/table/cursor operations
-- execute as a non-superuser with CREATE on the dedicated schema.
CREATE ROLE codex_stale_guest NOLOGIN;
CREATE SCHEMA codex_stale_repro;
GRANT USAGE, CREATE ON SCHEMA codex_stale_repro TO codex_stale_guest;
SET ROLE codex_stale_guest;

CREATE TYPE codex_stale_repro.t AS (a integer, b integer, c integer);
CREATE TABLE codex_stale_repro.tab (id integer, val codex_stale_repro.t);
INSERT INTO codex_stale_repro.tab VALUES
  (1, ROW(1, 0, 0)),
  (2, ROW(257, 0, 0));

BEGIN;
DECLARE c CURSOR WITH HOLD FOR
  SELECT val FROM codex_stale_repro.tab ORDER BY id;
FETCH 1 FROM c;
COMMIT;

DROP TABLE codex_stale_repro.tab;
ALTER TYPE codex_stale_repro.t ALTER ATTRIBUTE a TYPE text;
ALTER TYPE codex_stale_repro.t DROP ATTRIBUTE b;
ALTER TYPE codex_stale_repro.t DROP ATTRIBUTE c;

-- On the vulnerable build this FETCH terminates the backend with SIGSEGV
-- in detoast_attr -> text_to_cstring -> record_out.
FETCH 1 FROM c;

-- After the server recovers, clean up as a superuser:
-- DROP SCHEMA codex_stale_repro CASCADE;
-- DROP ROLE codex_stale_guest;
