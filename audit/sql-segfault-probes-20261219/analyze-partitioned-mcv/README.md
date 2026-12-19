# Partitioned ANALYZE MCV probe

Ran [`probe.sql`](probe.sql) on the assert-enabled source build as a local
utility server. Root `ANALYZE` merged leaf statistics for a two-partition
table containing both repeated and distinct values. A second root `ANALYZE`
ran after setting the `b` statistics target to zero.

Observed `count(*) = 150`, `count(DISTINCT b) = 76`, then final `SELECT 42`.
The server stayed healthy. This is negative coverage of the
`aggregate_leaf_partition_MCVs()` / `aggregate_leaf_partition_histograms()`
path in `src/backend/commands/analyzeutils.c`; it is not a new finding.
