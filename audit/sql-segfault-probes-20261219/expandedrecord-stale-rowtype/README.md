# Related stale composite crash through PL/pgSQL expanded records

## Classification

This is a confirmed SQL-reachable crash path, but it belongs to the existing
stale-rowtype family and is excluded from the count of independent new
findings. A holdable cursor preserves a composite datum formed with an old
descriptor. Assigning that datum to a PL/pgSQL `record` stores it in an expanded
record without validating it against the current descriptor. Reading the
changed field then interprets the old `int4` bytes as a `text` varlena.

## Reproduction

An administrator runs [`setup.sql`](setup.sql) to create a test role and
schema. Run [`repro.sql`](repro.sql) as `expandedrec_user`. It changes the
composite type only after the holdable cursor materializes its value. The role
owns the schema, type, table, and procedure; the test does not need superuser
privileges.

On the unpatched debug/assert backend, the final `CALL` crashed twice with
SIGSEGV in `detoast_attr()` while formatting `r2.a` for `RAISE NOTICE`. The
verbatim server stack is in [`vulnerable-server-backtrace.txt`](vulnerable-server-backtrace.txt).

## Fix and verification

`expanded_record_set_tuple()` now validates a tuple before domain checks or
toast flattening can read it. `deconstruct_expanded_record()` validates again
before deforming a stored tuple, covering records whose descriptor changes
after the tuple was assigned.

The rebuilt debug/assert server returned `ERROR: malformed record datum` at
the assignment to `r2`, then continued to `SELECT 42`. The same check was run
as the unprivileged test role. Output is in
[`patched-output.txt`](patched-output.txt).
