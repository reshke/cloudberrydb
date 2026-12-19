# Parallel Hash `NOT IN` NULL short-circuit probe

## Source path

Cloudberry adds the `phs_lasj_has_null` shared flag for parallel `JOIN_LASJ_NOTIN`.
A worker that sees a NULL while building the parallel hash sets the flag, then
other participants may stop building and the outer scan is squelched. The
special path skips flushing hash tuples and has separate cleanup conditions in
`ExecHashTableDetachBatch()` (`src/backend/executor/nodeHash.c`). The existing
audit covered regular parallel hash joins and hashed SubPlans, but not this
parallel LASJ NULL path.

## Result

Ran [`probe.sql`](probe.sql) on a two-primary Cloudberry 3.0.0-devel cluster
built from `sql-segfault-search-next-30` (assert-enabled, PostgreSQL 16.9). The
plan was `Parallel Hash Left Anti Semi (Not-In) Join`; its inner hash scan
processed 2,068 rows before finding the NULL and the outer parallel scan was
never executed. The statement completed, then the same session returned `42`.
The postmaster and segment backends remained available, with no SIGSEGV or
PANIC in the logs. This is a negative probe, not a finding.

## Scope

This confirms the SQL shape reaches the Cloudberry parallel LASJ NULL
short-circuit and returns without crashing in this run. It does not prove that
all worker interleavings or cancellation/error cleanup schedules are safe.
