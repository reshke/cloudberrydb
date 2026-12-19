# Runtime-filter partition layout error (not a SIGSEGV finding)

With `gp_enable_runtime_filter_pushdown=on`, a HashJoin over a partitioned
outer input can fail when attached partitions have different physical
attribute positions for the same live column. The repro creates one child
with `(k, val)` and another with a dropped leading column before `(k, val)`;
the planner chooses the partitioned table as the outer HashJoin input. On the
assert build, `EXPLAIN ANALYZE` raises `ERROR: invalid attribute number 3`
from `slot_getsomeattrs_int()` on segment 0. `SELECT 42` succeeds in a fresh
session. This is a functional runtime-filter bug, not a SIGSEGV or memory
safety finding, so it is excluded from the SQL-segfault count.

The probe also exercised runtime filters through nested HashJoin targets,
150 dropped physical columns, and ordinary partition Append scans; those
variants completed and returned `42`.

## Reproduction

Run `repro.sql` on a one-segment cluster as a superuser. The GUC is USERSET;
the SQL operations themselves use ordinary table DDL and DML. The parent
table has about 10,000 rows, versus 400 rows in the other input, to make the
partitioned table the outer side of the HashJoin.
