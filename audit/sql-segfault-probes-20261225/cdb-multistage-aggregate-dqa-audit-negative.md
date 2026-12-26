# CDB multistage aggregation and DQA planner audit

Baseline: `e31d7e8f5fe` (`sql-segfault-search-next-30-updated-rollup`). No
source changes. This pass focused on Cloudberry multistage aggregate planning,
the multi-DISTINCT aggregate (DQA) tuple-splitting paths, and aggregate state
handoff to final-stage aggregates. It excludes stock `nodeAgg` transition,
combine, spill, and rescan handling.

No SQL-reachable OOB, UAF, or SIGSEGV candidate was established in this pass.
The most suspicious planner accesses are bounded by planner-built structures:

- `fetch_multi_dqas_info()` indexes `PathTarget.sortgrouprefs[dqa_idx]` only
  after finding the same expression in `PathTarget.exprs`. `copy_pathtarget()`
  copies the paired target metadata; when an expression is appended,
  `add_column_to_pathtarget()` appends its sort-group reference as well.
- The paired walk over partial and final `distinctAggrefs` in
  `fetch_multi_dqas_info()` stops at the shorter list. Both lists are produced
  from the same analyzed query's aggregate costs. This can at most omit planner
  bookkeeping if an internal invariant were broken; it does not itself produce
  an invalid list access.
- `fetch_single_dqa_info()` appends an expression when it is absent from the
  input `PathTarget`, then reads the newly appended sort-group-reference slot.
  `add_column_to_pathtarget()` grows both arrays together.
- `get_common_group_tles()` and `get_all_rollup_groupclauses()` use
  `list_nth(rollup->groupClause, colidx)` for indices in `rollup->gsets`.
  Planner code constructs these indices with `remap_to_groupclause_idx()` from
  the same `groupClause`; users cannot supply the internal indices directly.
- DQA split IDs and `AggExprId` target columns are planner-generated. The
  executor checks that `AggExprId` is under a `TupleSplit` parent during
  expression initialization. Partial and final aggregate state transfer uses
  the standard serialized aggregate split path; no user-controlled tuple
  attribute number or raw state pointer was found in the CDB handoff.

Useful focused SQL for a follow-up runtime/ASAN pass:

```sql
CREATE TEMP TABLE cdb_dqa_probe (a int, b int, c int, d int);
INSERT INTO cdb_dqa_probe VALUES (1, 1, 1, 1), (1, 2, 1, 2),
                                  (2, 1, 2, 1), (2, 2, 2, 2);
SET gp_enable_dqa_pruning = on;
SELECT a,
       count(DISTINCT b),
       count(DISTINCT c),
       count(DISTINCT (b, c)),
       count(DISTINCT d) FILTER (WHERE a = 1)
FROM cdb_dqa_probe
GROUP BY a;
```

## Runtime follow-up (2026-12-26)

The focused query above did not choose `TupleSplit`. A canonical two-DQA query
was then run with 200,000 rows and the exact executor node confirmed in
`EXPLAIN`:

```sql
CREATE TEMP TABLE cdb_dqa_probe (a int, b int, c int) DISTRIBUTED BY (a);
INSERT INTO cdb_dqa_probe
SELECT g % 37, g % 997, g % 991 FROM generate_series(1, 200000) AS g;
SET gp_enable_agg_distinct = on;
SET gp_enable_agg_distinct_pruning = on;
SET gp_eager_distinct_dedup = on;
SELECT count(DISTINCT b), count(DISTINCT c) FROM cdb_dqa_probe;
SELECT 42;
```

The server-side variable is named `gp_enable_dqa_pruning` in C, but the SQL
GUC is `gp_enable_agg_distinct_pruning`; the earlier probe's GUC spelling was
incorrect. The plan contained `TupleSplit`, the query returned `(997, 991)`,
and the following sentinel returned `42`. No crash or backend loss occurred.
This validates the exercised DQA path but does not cover every DQA planner
shape or establish an ASAN result. No source was changed.
