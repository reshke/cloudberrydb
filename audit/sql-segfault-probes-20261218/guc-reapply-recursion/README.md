# Recursive GUC placeholder reapplication

A non-superuser with database `CREATE` can set an unknown custom GUC at many
nested savepoint levels. In a fresh backend, loading the trusted `pg_trgm`
module defines `pg_trgm.similarity_threshold`; `DefineCustomRealVariable()`
then calls `reapply_stacked_values()` for the placeholder's saved GUC stack.
That helper recursively follows `GucStack.prev` without checking stack depth.

The saved psql script reproduces the failure with an isolated 1 MiB OS stack
and `max_stack_depth = '100kB'` for role `low`. The backend terminated with
SIGSEGV in `reapply_stacked_values()`; the postmaster restarted. Both the
libpq-generated SQL batch and the compact psql `\gexec` version reproduced
the same crash. A separate 8 MiB run was interrupted by the postmaster restart
from the 1 MiB run before its outcome was known, so default-stack confirmation
remains outstanding.

After adding `check_stack_depth()` to `reapply_stacked_values()`, the same
30,000-level SQL returned `ERROR: stack depth limit exceeded`; the session
then rolled back and successfully returned `42`. This verifies the guard on
the reduced-stack reproduction. It does not establish whether the unpatched
version crashes with the usual 8 MiB OS stack.

See `crash-log.txt` for both server log lines and `gdb-backtrace.txt` for the
top of the backtrace. `repro.sql` uses psql `\gexec` to send the generated
savepoint/SET sequence as one SQL string. Extension creation must happen in a
different connection so that the test backend has not already loaded
`pg_trgm`.
