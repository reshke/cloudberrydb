# SQL crash probes (2026-12-18)

## Stable non-strict built-ins with NULL arguments

Generated 52 scalar calls to non-strict, non-volatile C or internal-language
functions in `pg_catalog`, casting every argument to its declared type and
passing SQL NULL. This focused runtime pass complements the earlier source
review of non-strict functions. Six range-constructor variants returned the
expected error that range flags cannot be NULL; the remaining calls completed.
The final `SELECT 42` succeeded, the normal postmaster remained available, and
the server log showed no backend termination, SIGSEGV, or PANIC. This is a
negative probe, not a finding. See [`nonstrict-probes.sql`](nonstrict-probes.sql)
and [`nonstrict-probes.out`](nonstrict-probes.out).

## Immutable built-in scalar-call sweep

Generated and ran calls to 458 supported scalar functions from
`pg_catalog` implemented in C or the internal language. All selected
signatures were immutable, non-set-returning, and not extension-owned; calls
used small typed values across numeric, text, array, range, date/time, network,
JSON, and geometric families. Some inputs produced ordinary errors (including
unsupported XML in this build and invalid casts for a few system types). The
same psql session completed all 458 calls and `SELECT 42`; there was no lost
connection or observed backend termination. This is a negative probe, not a
finding. The exact call corpus and output are in
[`immutable-calls.sql`](immutable-calls.sql) and
[`immutable-calls.out`](immutable-calls.out).

## Correlated aggregate with a deep strict expression

An earlier single-user-only SIGSEGV candidate used a correlated aggregate with
15,000 nested `+ 1` operators. The single-user backend had
`stack_base_ptr == NULL`, so `check_stack_depth()` was inactive in that mode.
Running the same SQL through a normal postmaster returned the expected
`stack depth limit exceeded`, then completed `SELECT 42` in the same session.
This is a test-harness false positive and is not counted. Reproduction and
normal-postmaster output are in [`cdb-nullrec-15000.sql`](cdb-nullrec-15000.sql)
and [`cdb-nullrec-normal-15000.out`](cdb-nullrec-normal-15000.out).

## Nested `DO INSTEAD` rule rewrite chain

Reviewed the unguarded recursive `RewriteQuery()` path by creating a chain of
1,500 tables whose `ON INSERT DO INSTEAD` rules each inserted into the next
table. In a normal postmaster, the insert reached the last table, the count
was one, and the same session returned `42`. A 6,000-table chain caused the
backend to be terminated by signal 9 during the insert; the postmaster
recovered. The termination cause was not established, and no signal 11 or
backtrace was recorded, so this is an inconclusive resource-limit probe and
not a SIGSEGV finding. SQL and client output are in
[`rule-rewrite-chain/probe-1500.sql`](rule-rewrite-chain/probe-1500.sql),
[`rule-rewrite-chain/probe-1500.out`](rule-rewrite-chain/probe-1500.out),
[`rule-rewrite-chain/probe-6000.sql`](rule-rewrite-chain/probe-6000.sql), and
[`rule-rewrite-chain/probe-6000.out`](rule-rewrite-chain/probe-6000.out).
