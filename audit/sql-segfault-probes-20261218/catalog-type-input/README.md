# Built-in type input fuzz probe

Ran [`probe.sql`](probe.sql) against the current branch's assert build in an
isolated single-node utility backend. It selects built-in `pg_catalog` types
with text input functions (`typtype` base, range, multirange, or enum), then
attempts 64 deterministic strings per type. The strings are 0–96 characters
from digits, letters, punctuation, quotes, backslash, tab, and newline. SQL
input errors are caught per attempt so the next value and type are exercised.

The catalog query selected 440 types, for 28,160 cast attempts. The DO block
completed and the same session returned `SELECT 42`. The SQL client exited
successfully; no SQL-reachable `SIGSEGV` was observed. This is a negative probe
and does not add to the independent crash count. It covers single-node utility
execution; distributed execution was not exercised.

The test postmaster was later found stopped without a corresponding
`PANIC`/`SIGSEGV` entry in its CSV log. The SQL session had already completed
successfully; the probe result does not rely on the postmaster's later state.
