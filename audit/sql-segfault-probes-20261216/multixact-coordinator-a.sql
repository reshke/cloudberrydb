\set ON_ERROR_STOP on
SET ROLE mxprobe_20261216;
BEGIN;
SELECT ctid, xmax FROM public.mx_probe_20261216 WHERE id = 1 FOR KEY SHARE;
SELECT pg_sleep(30);
COMMIT;
