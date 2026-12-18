# Stale composite returned through a set-returning function

## Reproduction

On the current `sql-segfault-search-next-30` build, the SQL in `repro.sql`
caused a SIGSEGV when run by the non-superuser `rowconv_user`. That role owns
the test schema and its objects. The held cursor retains a child-table
composite formed before the inherited parent column changes from `integer` to
`text`. A PL/pgSQL SRF returns that stale composite with `RETURN NEXT`; the
outer query reads the first field as text.

The first SRF result is copied into the tuplestore by
`ExecMakeTableFunctionResult()` without validating it against `tupdesc`. When
the FunctionScan later reads `a`, `textlen()` interprets the stale int4 bytes
as a varlena pointer and crashes in `toast_raw_datum_size()`.

The failing statement is:

```sql
CALL rowconv_run_srf('rowconv_cur');
```

The full server log and verbatim crash record are in `server-log.csv` and
`crash-log-excerpt.csv`. The database recovers after the backend SIGSEGV.

## Fix and verification

ValuePerCall results are validated in `ExecMakeTableFunctionResult()` before
they enter its tuplestore. Materialized SRFs such as PL/pgSQL bypass that
path, so `FunctionScan` now validates each tuple after fetching it from the
tuplestore and before reading attributes. `rowtypes_alter.sql` includes a
regression case.

The rebuilt backend returned `malformed record datum` for both the
non-superuser reproduction and the exact regression SQL block. Each session
then reached `SELECT 42`; the regression sequence also closed the held cursor
and dropped its objects. The patched server log contains no SIGSEGV or PANIC.
Outputs and the post-fix log are saved alongside the original crash evidence.

The `pg_regress` driver could not start because its helper-version check
rejected `gpdiff.pl` before running tests. The SQL block was executed directly
through `psql`; the full regression suite still needs a harness run in a
correctly matched build.

This is another SQL-reachable crash in the stale-row-descriptor family, via a
different consumer from `ExecEvalConvertRowtype()`.
