-- Execute as segfuzz. This creates a row for concurrent row lockers and
-- checks invalid/out-of-range XIDs through the public members SRF as mxprobe.
DROP TABLE IF EXISTS public.mx_probe;
DROP ROLE IF EXISTS mxprobe;
CREATE ROLE mxprobe;
CREATE TABLE public.mx_probe(id integer PRIMARY KEY) DISTRIBUTED BY (id);
INSERT INTO public.mx_probe VALUES (1);
GRANT SELECT ON public.mx_probe TO mxprobe;
GRANT UPDATE ON public.mx_probe TO mxprobe;

SET ROLE mxprobe;
DO $f$
DECLARE
  mxid xid;
  ok_count integer := 0;
  error_count integer := 0;
BEGIN
  FOREACH mxid IN ARRAY ARRAY[
    '0'::xid, '1'::xid, '2'::xid, '3'::xid,
    '2147483647'::xid, '2147483648'::xid,
    '4294967294'::xid, '4294967295'::xid
  ] LOOP
    BEGIN
      PERFORM 1 FROM pg_catalog.pg_get_multixact_members(mxid);
      ok_count := ok_count + 1;
    EXCEPTION WHEN OTHERS THEN
      error_count := error_count + 1;
    END;
  END LOOP;
  RAISE NOTICE 'boundary candidates: %, catchable errors: %', ok_count, error_count;
END
$f$;
RESET ROLE;
SELECT 42;

-- In a full cluster, run multixact-members-a.sql and
-- multixact-members-b.sql concurrently, then inspect xmax with:
-- SELECT t.xmax, m.xid, m.mode
-- FROM public.mx_probe AS t
-- CROSS JOIN LATERAL pg_catalog.pg_get_multixact_members(t.xmax) AS m;
-- Run the query as SET ROLE mxprobe; it should return both row lockers.
-- After that query, clean up with DROP TABLE public.mx_probe; DROP ROLE mxprobe;
