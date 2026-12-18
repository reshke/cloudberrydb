# Stale child composite crashes during rowtype conversion

## Result

On the current `sql-segfault-search-next-30` build, the SQL in `repro.sql`
caused a backend SIGSEGV when run by the non-superuser `rowconv_user`. The
server log records the failing statement as
`CALL rowconv_copy_cursor('rowconv_cur');`. The stack reaches
`ExecEvalConvertRowtype()` and then crashes in `detoast_attr()` while
flattening the stale child tuple. See `crash-log-excerpt.csv` for the verbatim
server log record and `server-log.csv` for the full disposable-cluster log.

The repro uses a held cursor to keep a composite value formed under the old
row descriptor, then changes the inherited parent descriptor, drops columns,
and casts the fetched child composite to the parent row type before inserting
it. The child has a child-only column, so the cast takes the attribute-map
conversion path.

## Run

Create the role and owned schema as a database administrator, then run the
reproducer as that role:

```sh
psql -d postgres -f setup.sql
psql -d postgres -U rowconv_user -f repro.sql
```

The test was run against a disposable single-node utility-mode instance. The
initial repro was separately run as a superuser and produced the same stack.
This finding is a stale-composite rowtype-conversion crash; it shares the
general stale-row-descriptor setup with the existing `FieldSelect` audit but
crashes through the distinct `ExecEvalConvertRowtype()` call path.

## Fix in this worktree

`ExecEvalConvertRowtype()` now validates the tuple against the input descriptor
before it maps or copies any attributes. `rowtypes_alter.sql` includes a
regression case for the child-to-parent conversion. The patched backend was
rebuilt and the non-superuser repro plus the exact regression SQL block were
run on a disposable utility-mode instance. Both returned the expected
`malformed record datum` error, then reached `SELECT 42` and closed the held
cursor; neither produced a SIGSEGV or PANIC. The outputs and post-fix server
log are preserved here.

The `pg_regress` driver itself could not start: it rejected the installed
`gpdiff.pl` helper as a different build version, before running any test. The
SQL block was therefore executed directly through `psql`; the full regression
suite still needs a harness run in a correctly matched build.
