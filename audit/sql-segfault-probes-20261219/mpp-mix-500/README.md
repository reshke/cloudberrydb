# One-segment MPP SQL mix: no SIGSEGV

Ran the 500-case SQL corpus in [`probe.sql`](probe.sql) on an assert-enabled
Cloudberry build with one primary segment. It mixes optimizer on/off runs,
inner/outer/full joins, `LATERAL`, grouping sets, `DISTINCT ON`, window
functions, materialized CTEs, set operations, JSONB aggregates, and ordered-set
aggregates over a 2,000-row distributed table. The statements ran under an
ordinary role using `SET ROLE`; the psql session exited successfully and its
final `SELECT 42` completed.

The coordinator and segment logs contained no SIGSEGV, PANIC, or terminated
backend during the corpus. One lateral query logged Cloudberry's
`DEADLOCK HAZARD: Updating active_motion_id` diagnostic and returned normally;
this is recorded as a path to review, not as a crash finding. The probe does
not cover clusters with multiple primary segments.
