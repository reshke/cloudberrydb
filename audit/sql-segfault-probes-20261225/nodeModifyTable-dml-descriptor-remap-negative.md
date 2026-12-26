# `nodeModifyTable.c` DML descriptor remapping: negative

Baseline: `95bc745b0c5` (`sql-segfault-search-next-30-updated-rollup`). No source files changed.

Reviewed `ExecInsert()` / `ExecPrepareTupleRouting()`, `ExecCrossPartitionUpdate()`, partition-specific `ON CONFLICT` state, and SplitMerge's split-update INSERT path. No new ordinary-SQL-reachable OOB/UAF/SIGSEGV candidate was found.

The apparent unchecked copy in `ExecModifyTable()` (`nodeModifyTable.c:4471-4477`) copies the root relation's physical `natts` from the plan slot to a root-relation slot. On the only branch reaching this copy (`CMD_MERGE` with `DML_INSERT`), the SplitMerge plan is built for `hasSplitUpdate`. `create_splitmerge_plan()` prepends exactly `resultDesc->natts` non-junk entries in root physical attribute order (`createplan.c:3705-3753`), inserting a NULL Const for each dropped attribute. It then appends the child plan entries and DMLAction. Thus the source slot descriptor is at least as wide as the copied root prefix, including after a root `DROP COLUMN`. `BuildSplitMergeTuple()` uses the same planner-derived prefix offset and the descriptor width of the actual slots (`nodeSplitMerge.c:101-140, 604-608`). The suspected byte-count/descriptor mismatch is excluded by this planner/executor invariant.

Partition paths reviewed: INSERT routing converts root slots through `ExecGetRootToChildMap()` before the leaf insert (`nodeModifyTable.c:3942-3992`); row movement converts child slots back to root format before re-routing (`nodeModifyTable.c:2172-2186`); partition `ON CONFLICT` constructs leaf-specific existing/projection slots and checks arbiter-list count equality (`execPartition.c:755-809`). These paths did not expose a concrete unchecked descriptor access. `ON CONFLICT DO UPDATE` partition movement is rejected before the row is reinserted (`nodeModifyTable.c:2066-2075`).

Runtime probe on the exact build returned normally. The target had a physically dropped middle column; the MERGE updated its hash distribution key and inserted a non-matching source row:

```sql
CREATE SCHEMA dmlmapprobe_20261225;
SET optimizer = off;
CREATE TABLE dmlmapprobe_20261225.t
  (id int, gone text, k int, v text) DISTRIBUTED BY (k);
ALTER TABLE dmlmapprobe_20261225.t DROP COLUMN gone;
CREATE TABLE dmlmapprobe_20261225.s (id int, k int, v text) DISTRIBUTED BY (id);
INSERT INTO dmlmapprobe_20261225.t VALUES (1, 10, 'old');
INSERT INTO dmlmapprobe_20261225.s VALUES (1, 20, 'moved'), (2, 30, 'inserted');
EXPLAIN (VERBOSE, COSTS OFF)
MERGE INTO dmlmapprobe_20261225.t AS t
USING dmlmapprobe_20261225.s AS s ON (t.id = s.id)
WHEN MATCHED THEN UPDATE SET k = s.k, v = s.v
WHEN NOT MATCHED THEN INSERT (id, k, v) VALUES (s.id, s.k, s.v);
MERGE INTO dmlmapprobe_20261225.t AS t
USING dmlmapprobe_20261225.s AS s ON (t.id = s.id)
WHEN MATCHED THEN UPDATE SET k = s.k, v = s.v
WHEN NOT MATCHED THEN INSERT (id, k, v) VALUES (s.id, s.k, s.v);
SELECT id, k, v FROM dmlmapprobe_20261225.t ORDER BY id;
SELECT 42;
DROP SCHEMA dmlmapprobe_20261225 CASCADE;
SELECT 42;
```

`EXPLAIN` returned a `Merge` over a `Hash Left Join`; execution reported `MERGE 2` and returned `(1,20,'moved')`, `(2,30,'inserted')`. Both post-query and post-cleanup `SELECT 42` succeeded. The cluster reported `3.0.0-devel+dev.9557.g95bc745b0c5`. This is negative evidence, not a counted finding; no crash or backend loss occurred.

## SplitUpdate high-attribute-number follow-up (2026-12-26)

Tested the adjacent `nodeSplitUpdate.c` path with a relation whose distribution
key is physical attribute 1599 and payload is attribute 1600 after dropping
the first 1598 columns. The plan contained `Split Update` and an
`Explicit Redistribute Motion`. The key-changing UPDATE completed (`UPDATE 1`),
returned `(2, 'after')`, and the following sentinel returned `42`. No crash or
backend loss occurred. This excludes the apparent high-attribute-number slot
indexing concern for this exercised SplitUpdate shape; it is not a new finding.
