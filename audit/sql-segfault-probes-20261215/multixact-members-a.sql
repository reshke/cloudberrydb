SET ROLE mxprobe;
BEGIN;
SELECT ctid FROM public.mx_probe WHERE id = 1 FOR KEY SHARE;
SELECT pg_sleep(120);
COMMIT;
