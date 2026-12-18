# Stale composite crash in distributed parameter remapping

## Impact and reachability

An ordinary database role can crash a Cloudberry segment with SQL. The role
creates a composite type and a distributed table whose row type contains a
composite column. A holdable cursor materializes a value of that row type;
after `ALTER TABLE` changes a later `integer` attribute to `text`, a
PL/pgSQL procedure fetches the old value into a `record` and passes it as an
external parameter to a query over another distributed table.

The coordinator serializes the parameter as `RECORD`. On the segment,
`deserializeExternParams()` calls `TRRemapDatum()`. The remapper sees the
nested composite column and deforms the stale row using the current descriptor
without checking the old tuple's field bounds. The old integer bytes are read
as a text varlena size and `heap_deform_tuple()` reads outside the datum.

The exact SQL is in [`repro.sql`](repro.sql). It creates and uses the schema as
`trremap_user`; only role and database setup require an administrator. The
unpatched assert build reproduced a segment SIGSEGV on both contents. The
client output and verbatim server backtrace are in
[`vulnerable-client-output.txt`](vulnerable-client-output.txt) and
[`vulnerable-server-backtrace.txt`](vulnerable-server-backtrace.txt).

## Fix and verification

`TRRemapTuple()` now calls `record_validate_tuple()` before
`heap_deform_tuple()`. The minimal-tuple variant performs the same validation
before deforming its input. The regression case is in the existing
`rowtypes_alter.sql` test and catches only SQLSTATE `XX001`, so an unguarded
path fails the test.

On the patched two-segment build, the same unprivileged reproduction returned
`malformed record datum`; the session then returned `42`, and a follow-up
distributed query reached both segments. The exact regression SQL block also
returned the expected notice and `42`; outputs and patched segment log entries
are preserved in this directory. The full `pg_regress` driver was not used for
this check; the new SQL block was run directly against the two-segment cluster.

The vulnerable stack maps through `heap_deform_tuple()` to
`TRRemapTuple()` at `tupleremap.c:315`, then through its caller at
`tupleremap.c:319`, `TRRemapDatum()` at `tupleremap.c:282`, and
`deserializeExternParams()`.
