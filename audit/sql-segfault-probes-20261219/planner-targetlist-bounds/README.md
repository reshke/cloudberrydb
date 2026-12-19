# Subquery pushdown safety bitmap bounds

Static review checked `set_subquery_pathlist()` and `push_down_restrict()` in
`src/backend/optimizer/path/allpaths.c`. They allocate `unsafeFlags` from the
subquery target-list length, then index it by target entry `resno` and subquery
Var `varattno`. A suspected out-of-bounds case would require an output TLE with
a `resno` greater than the target-list length, or a pushed qual referencing an
output number outside the visible columns.

`probe.sql` creates hidden GROUP BY entries under UNION ALL, which exercises
the component-query datatype and expression checks while the outer qual is
eligible for pushdown. The plan pushed `x > 5` into both leaf scans and returned
normally. A second query combines a window output and grouped leaf; the qual
stayed above the set-operation plan and returned normally. The planner's
visible output positions remained contiguous; the junk entries were appended
after them. This did not reproduce an out-of-bounds access and is not counted.
