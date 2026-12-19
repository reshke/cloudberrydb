-- Run on a disposable Cloudberry cluster. Requires superuser to install a
-- test base type with a typanalyze callback that declines analysis.
CREATE TYPE public.false_t;
CREATE FUNCTION public.false_type_in(cstring) RETURNS public.false_t
  AS '$libdir/false_type', 'false_type_in' LANGUAGE C IMMUTABLE STRICT;
CREATE FUNCTION public.false_type_out(public.false_t) RETURNS cstring
  AS '$libdir/false_type', 'false_type_out' LANGUAGE C IMMUTABLE STRICT;
CREATE FUNCTION public.false_type_analyze(internal) RETURNS boolean
  AS '$libdir/false_type', 'false_type_analyze' LANGUAGE C IMMUTABLE STRICT;
CREATE TYPE public.false_t (
  INPUT = public.false_type_in,
  OUTPUT = public.false_type_out,
  INTERNALLENGTH = VARIABLE,
  ALIGNMENT = int4,
  STORAGE = extended,
  ANALYZE = public.false_type_analyze
);

CREATE TABLE public.extstat_null_analyze (id int, v public.false_t);
INSERT INTO public.extstat_null_analyze VALUES (1, 'x'), (2, 'y');
CREATE FUNCTION public.false_type_identity(public.false_t) RETURNS public.false_t
  LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1';
CREATE STATISTICS public.extstat_null_analyze_s
  ON (public.false_type_identity(v)) FROM public.extstat_null_analyze;

-- Before the fix, this SQL statement SIGSEGVs its backend.
ANALYZE public.extstat_null_analyze;
SELECT 42;
