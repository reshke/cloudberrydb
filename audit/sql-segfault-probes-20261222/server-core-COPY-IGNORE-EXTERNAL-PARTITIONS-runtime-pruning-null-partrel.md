# COPY IGNORE EXTERNAL PARTITIONS: runtime-pruning null `partrel`

Status: confirmed SQL-reachable release SIGSEGVs in runtime pruning and partitionwise aggregation; fix and regression coverage are on branch `sql-segfault-copy-ignore-external-partitions-null-map`.

## Root cause

`inherit.c` omits `RelOptInfo` construction for a foreign partition when `root->glob->skip_foreign_partitions` is set, while its partition index remains in `live_parts` and its `part_rels` slot remains null. Two planner consumers assume each `live_parts` index has a corresponding relation: `make_partitionedrel_pruneinfo()` dereferences `partrel->relid` at `partprune.c:689`, and `create_partitionwise_grouping_paths()` passes `part_rels[i]` to `is_dummy_rel()` at `planner.c:9573`.

The fix removes the skipped foreign partition index from `relinfo->live_parts`, matching the existing behavior for a partition that cannot be opened. The null check in `partprune.c` remains as defense in depth; its map entries are initialized to absent values (`-1` / `InvalidOid`).

## Reproduction

A disposable copied PGDATA was used; no shared cluster was touched. It had a range-partitioned table with two local partitions and a `file_fdw` foreign partition between them:

```sql
CREATE TABLE prune_parent (k date, v int) PARTITION BY RANGE (k);
CREATE TABLE prune_local PARTITION OF prune_parent
  FOR VALUES FROM ('2000-01-01') TO ('2020-01-01');
CREATE FOREIGN TABLE prune_foreign (k date, v int) SERVER file_server
  OPTIONS (filename '/tmp/cb-prune-ignore-foreign-20261222-1240/no-such.csv');
ALTER TABLE prune_parent ATTACH PARTITION prune_foreign
  FOR VALUES FROM ('2020-01-01') TO ('2030-01-01');
CREATE TABLE prune_future PARTITION OF prune_parent
  FOR VALUES FROM ('2030-01-01') TO (MAXVALUE);
CREATE TABLE prune_keys (k date);
INSERT INTO prune_keys VALUES (CURRENT_DATE);

COPY (SELECT * FROM prune_parent
      WHERE k = (SELECT k FROM prune_keys LIMIT 1))
TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;
```

The scalar subquery supplies an execution-time pruning parameter. `IGNORE EXTERNAL PARTITIONS` causes the foreign partition's `part_rels[i]` entry to be null.

The separate partitionwise-aggregate route is:

```sql
SET enable_partitionwise_aggregate = on;
COPY (SELECT k, count(*) FROM prune_parent GROUP BY k)
TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;
```

## Release evidence

Built from the affected HEAD with assertions disabled and debug symbols. The COPY process exited 139 and generated a core. GDB reported:

```text
Program terminated with signal SIGSEGV, Segmentation fault.
#0  0x00007f39704a4bec in pthread_kill () from /lib/x86_64-linux-gnu/libc.so.6
#1  0x00007f397044b27e in raise () from /lib/x86_64-linux-gnu/libc.so.6
#2  0x000055b310d1a0a6 in StandardHandlerForSigillSigsegvSigbus_OnMainThread (processName=<optimized out>, postgres_signal_arg=11) at elog.c:5567
#3  <signal handler called>
#4  make_partitionedrel_pruneinfo (matchedsubplans=<synthetic pointer>, available_relids=<error reading variable: Cannot access memory at address 0x0>, relid_subplan_map=<optimized out>, partrelids=<optimized out>, prunequal=<optimized out>, parentrel=<optimized out>, root=0x55b3115330c0) at partprune.c:689
#5  make_partition_pruneinfo_ext (root=root@entry=0x55b3115330c0, parentrel=parentrel@entry=0x55b31153ca40, subpaths=<optimized out>, prunequal=prunequal@entry=0x55b311549268, available_relids=available_relids@entry=0x0) at partprune.c:332
#6  0x000055b310ac4c3c in make_partition_pruneinfo (root=root@entry=0x55b3115330c0, parentrel=parentrel@entry=0x55b31153ca40, subpaths=<optimized out>, prunequal=prunequal@entry=0x55b311549268) at partprune.c:231
#7  0x000055b310a6e7f4 in create_append_plan (root=root@entry=0x55b3115330c0, best_path=best_path@entry=0x55b311547da8, flags=flags@entry=1) at createplan.c:1536
#8  0x000055b310a6a568 in create_plan_recurse (root=root@entry=0x55b3115330c0, best_path=best_path@entry=0x55b311547da8, flags=flags@entry=1) at createplan.c:486
#9  0x000055b310a6d499 in create_plan (root=root@entry=0x55b3115330c0, best_path=best_path@entry=0x55b311547da8, curSlice=curSlice@entry=0x0) at createplan.c:397
#10 0x000055b310a812f3 in standard_planner (parse=<optimized out>, parse@entry=0x55b31152efb0, query_string=query_string@entry=0x55b3113f0ee8 "COPY (SELECT * FROM prune_parent WHERE k = (SELECT k FROM prune_keys LIMIT 1)) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", cursorOptions=cursorOptions@entry=6144, boundParams=boundParams@entry=0x0, optimizer_options=optimizer_options@entry=0x55b311532d98) at planner.c:643
#11 0x000055b310a81df4 in planner (parse=0x55b31152efb0, query_string=0x55b3113f0ee8 "COPY (SELECT * FROM prune_parent WHERE k = (SELECT k FROM prune_keys LIMIT 1)) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", cursorOptions=6144, boundParams=boundParams@entry=0x0) at planner.c:366
#12 0x000055b310b832c6 in pg_plan_query (querytree=<optimized out>, query_string=<optimized out>, cursorOptions=<optimized out>, boundParams=boundParams@entry=0x0) at postgres.c:1065
#13 0x000055b310850046 in BeginCopy (pstate=0x55b31152de08, rel=rel@entry=0x0, raw_query=0x55b31152e010, queryRelId=0, attnamelist=0x0, options=0x55b3113f20d8, tupDesc=0x0) at copyto.c:1250
#14 0x000055b31085020e in BeginCopyTo (pstate=pstate@entry=0x55b31152de08, rel=rel@entry=0x0, raw_query=raw_query@entry=0x55b31152e010, queryRelId=queryRelId@entry=0, filename=0x0, is_program=false, data_dest_cb=0x0, attnamelist=0x0, options=0x55b3113f20d8) at copyto.c:329
#15 0x000055b310844a3d in DoCopy (pstate=pstate@entry=0x55b31152de08, stmt=stmt@entry=0x55b3113f2120, stmt_location=<optimized out>, stmt_len=120, processed=processed@entry=0x7ffc362c66d0) at copy.c:514
#16 0x000055b310b8c2a0 in standard_ProcessUtility (pstmt=pstmt@entry=0x55b3113f2670, queryString=queryString@entry=0x55b3113f0ee8 "COPY (SELECT * FROM prune_parent WHERE k = (SELECT k FROM prune_keys LIMIT 1)) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", readOnlyTree=<optimized out>, context=context@entry=PROCESS_UTILITY_TOPLEVEL, params=params@entry=0x0, queryEnv=queryEnv@entry=0x0, dest=0x55b31116c880 <debugtupDR>, qc=0x7ffc362c6b10) at utility.c:876
#17 0x000055b310b8cead in ProcessUtility (pstmt=pstmt@entry=0x55b3113f2670, queryString=0x55b3113f0ee8 "COPY (SELECT * FROM prune_parent WHERE k = (SELECT k FROM prune_keys LIMIT 1)) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", readOnlyTree=false, context=context@entry=PROCESS_UTILITY_TOPLEVEL, params=0x0, queryEnv=0x0, dest=0x55b31116c880 <debugtupDR>, qc=0x7ffc362c6b10) at utility.c:604
#18 0x000055b310b8a3d3 in PortalRunUtility (portal=portal@entry=0x55b3113a2df8, pstmt=pstmt@entry=0x55b3113f2670, isTopLevel=isTopLevel@entry=true, setHoldSnapshot=setHoldSnapshot@entry=false, dest=dest@entry=0x55b31116c880 <debugtupDR>, qc=qc@entry=0x7ffc362c6b10) at pquery.c:1381
#19 0x000055b310b8a5d6 in PortalRunMulti (portal=portal@entry=0x55b3113a2df8, pstmt=pstmt@entry=0x55b3113f2670, isTopLevel=isTopLevel@entry=true, setHoldSnapshot=setHoldSnapshot@entry=false, dest=dest@entry=0x55b31116c880 <debugtupDR>, altdest=altdest@entry=0x55b31116c880 <debugtupDR>, qc=0x7ffc362c6b10) at pquery.c:1538
#20 0x000055b310b8ac5b in PortalRun (portal=portal@entry=0x55b3113a2df8, count=count@entry=9223372036854775807, isTopLevel=isTopLevel@entry=true, run_once=run_once@entry=true, dest=dest@entry=0x55b31116c880 <debugtupDR>, altdest=altdest@entry=0x55b31116c880 <debugtupDR>, qc=0x7ffc362c6b10) at pquery.c:1006
#21 0x000055b310b8363a in exec_simple_query (query_string=0x55b3113f0ee8 "COPY (SELECT * FROM prune_parent WHERE k = (SELECT k FROM prune_keys LIMIT 1)) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n") at postgres.c:2013
#22 0x000055b310b88462 in PostgresMain (dbname=<optimized out>, username=username@entry=0x55b3112e0c30 "postgres") at postgres.c:5940
#23 0x000055b310b88c7c in PostgresSingleUserMain (argc=argc@entry=7, argv=argv@entry=0x55b311312830, username=0x55b3112e0c30 "postgres") at postgres.c:5262
#24 0x000055b310690365 in main (argc=7, argv=0x7ffc362c66f8) at main.c:255
```

GDB's `bt full` at frame 4 reported `partrel = 0x0`; `nparts = 3`. The CASSERT build reaches the same code and raises its `partrel != NULL` assertion (SIGABRT), but the SIGSEGV confirmation above is from a CASSERT-disabled backend.

With only the `partprune.c` null check applied, the partitionwise-aggregate query independently crashed in the release build:

```text
Program terminated with signal SIGSEGV, Segmentation fault.
#0  0x00007f0b2c680bec in pthread_kill () from /lib/x86_64-linux-gnu/libc.so.6
#0  0x00007f0b2c680bec in pthread_kill () from /lib/x86_64-linux-gnu/libc.so.6
#1  0x00007f0b2c62727e in raise () from /lib/x86_64-linux-gnu/libc.so.6
#2  0x000055891a6970b6 in StandardHandlerForSigillSigsegvSigbus_OnMainThread (processName=<optimized out>, postgres_signal_arg=11) at elog.c:5567
#3  <signal handler called>
#4  is_dummy_rel (rel=rel@entry=0x0) at joinrels.c:1527
#5  0x000055891a3f9260 in create_partitionwise_grouping_paths (extra=0x7ffde6dd5eb0, patype=<optimized out>, gd=0x0, agg_costs=0x7ffde6dd5e80, partially_grouped_rel=<optimized out>, grouped_rel=0x55891bff08c8, input_rel=0x55891bfe6438, root=0x55891bfefe40) at planner.c:9573
#6  create_ordinary_grouping_paths (root=<optimized out>, input_rel=0x55891bfe6438, grouped_rel=0x55891bff08c8, agg_costs=0x7ffde6dd5e80, gd=0x0, extra=0x7ffde6dd5eb0, partially_grouped_rel_p=0x7ffde6dd5e38) at planner.c:4929
#7  0x000055891a3fc1e5 in create_grouping_paths (gd=0x0, target_parallel_safe=true, target=0x55891bffd0c0, input_rel=0x55891bfe6438, root=0x55891bfefe40) at planner.c:4667
#8  grouping_planner (root=root@entry=0x55891bfefe40, tuple_fraction=<optimized out>, tuple_fraction@entry=0) at planner.c:2177
#9  0x000055891a3fde4b in subquery_planner (glob=glob@entry=0x55891bfe6640, parse=<optimized out>, parse@entry=0x55891bfe5e68, parent_root=parent_root@entry=0x0, hasRecursion=hasRecursion@entry=false, tuple_fraction=tuple_fraction@entry=0, config=<optimized out>) at planner.c:1449
#10 0x000055891a3fe28c in standard_planner (parse=0x55891bfe5e68, parse@entry=0x55891bfe6070, query_string=query_string@entry=0x55891bea8548 "COPY (SELECT k, count(*) FROM prune_parent GROUP BY k) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", cursorOptions=cursorOptions@entry=6144, boundParams=boundParams@entry=0x0, optimizer_options=optimizer_options@entry=0x55891bfe77b8) at planner.c:612
#11 0x000055891a3fedf4 in planner (parse=0x55891bfe6070, query_string=0x55891bea8548 "COPY (SELECT k, count(*) FROM prune_parent GROUP BY k) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", cursorOptions=6144, boundParams=boundParams@entry=0x0) at planner.c:366
#12 0x000055891a5002d6 in pg_plan_query (querytree=<optimized out>, query_string=<optimized out>, cursorOptions=<optimized out>, boundParams=boundParams@entry=0x0) at postgres.c:1065
#13 0x000055891a1cd046 in BeginCopy (pstate=0x55891bfe5168, rel=rel@entry=0x0, raw_query=0x55891bfe5370, queryRelId=0, attnamelist=0x0, options=0x55891bea9468, tupDesc=0x0) at copyto.c:1250
#14 0x000055891a1cd20e in BeginCopyTo (pstate=pstate@entry=0x55891bfe5168, rel=rel@entry=0x0, raw_query=raw_query@entry=0x55891bfe5370, queryRelId=queryRelId@entry=0, filename=0x0, is_program=false, data_dest_cb=0x0, attnamelist=0x0, options=0x55891bea9468) at copyto.c:329
#15 0x000055891a1c1a3d in DoCopy (pstate=pstate@entry=0x55891bfe5168, stmt=stmt@entry=0x55891bea94b0, stmt_location=<optimized out>, stmt_len=96, processed=processed@entry=0x7ffde6dd6650) at copy.c:514
#16 0x000055891a5092b0 in standard_ProcessUtility (pstmt=pstmt@entry=0x55891bea9a00, queryString=queryString@entry=0x55891bea8548 "COPY (SELECT k, count(*) FROM prune_parent GROUP BY k) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", readOnlyTree=<optimized out>, context=context@entry=PROCESS_UTILITY_TOPLEVEL, params=params@entry=0x0, queryEnv=queryEnv@entry=0x0, dest=0x55891aae9880 <debugtupDR>, qc=0x7ffde6dd6a90) at utility.c:876
#17 0x000055891a509ebd in ProcessUtility (pstmt=pstmt@entry=0x55891bea9a00, queryString=0x55891bea8548 "COPY (SELECT k, count(*) FROM prune_parent GROUP BY k) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n", readOnlyTree=false, context=context@entry=PROCESS_UTILITY_TOPLEVEL, params=0x0, queryEnv=0x0, dest=0x55891aae9880 <debugtupDR>, qc=0x7ffde6dd6a90) at utility.c:604
#18 0x000055891a5073e3 in PortalRunUtility (portal=portal@entry=0x55891be32dc8, pstmt=pstmt@entry=0x55891bea9a00, isTopLevel=isTopLevel@entry=true, setHoldSnapshot=setHoldSnapshot@entry=false, dest=dest@entry=0x55891aae9880 <debugtupDR>, qc=qc@entry=0x7ffde6dd6a90) at pquery.c:1381
#19 0x000055891a5075e6 in PortalRunMulti (portal=portal@entry=0x55891be32dc8, isTopLevel=isTopLevel@entry=true, setHoldSnapshot=setHoldSnapshot@entry=false, dest=dest@entry=0x55891aae9880 <debugtupDR>, altdest=altdest@entry=0x55891aae9880 <debugtupDR>, qc=qc@entry=0x7ffde6dd6a90) at pquery.c:1538
#20 0x000055891a507c6b in PortalRun (portal=portal@entry=0x55891be32dc8, count=count@entry=9223372036854775807, isTopLevel=isTopLevel@entry=true, run_once=run_once@entry=true, dest=dest@entry=0x55891aae9880 <debugtupDR>, altdest=altdest@entry=0x55891aae9880 <debugtupDR>, qc=0x7ffde6dd6a90) at pquery.c:1006
#21 0x000055891a50064a in exec_simple_query (query_string=0x55891bea8548 "COPY (SELECT k, count(*) FROM prune_parent GROUP BY k) TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;\n") at postgres.c:2013
#22 0x000055891a505472 in PostgresMain (dbname=<optimized out>, username=username@entry=0x55891bd98420 "postgres") at postgres.c:5940
#23 0x000055891a505c8c in PostgresSingleUserMain (argc=argc@entry=5, argv=argv@entry=0x55891bdca7e0, username=0x55891bd98420 "postgres") at postgres.c:5262
#24 0x000055891a00d365 in main (argc=5, argv=0x55891bdca7e0) at main.c:255
```

## Fix verification and limits

After removing the skipped partition index from `live_parts`, a CASSERT-disabled release backend completed both COPY queries in the disposable single-user database with exit status 0 and no error or signal. Sentinel SELECTs immediately after the pruning and aggregate COPY statements returned `42` and `43`. The standalone backend does not print COPY command tags.

The post-fix commands were:

```sql
COPY (SELECT * FROM prune_parent WHERE k = (SELECT k FROM prune_keys LIMIT 1))
TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;
SELECT 42;
SET enable_partitionwise_aggregate = on;
COPY (SELECT k, count(*) FROM prune_parent GROUP BY k)
TO STDOUT WITH IGNORE EXTERNAL PARTITIONS;
SELECT 43;
```

Added regressions to `src/test/regress/sql/gpcopy.sql` and `expected/gpcopy.out`. They use the existing `sales` table after exchanging an external partition, force the standard planner, and cover scalar-subquery runtime pruning (`COPY 0`) and partitionwise aggregation (`COPY 9`). The full multi-segment regression suite was not run in this disposable single-user environment.
