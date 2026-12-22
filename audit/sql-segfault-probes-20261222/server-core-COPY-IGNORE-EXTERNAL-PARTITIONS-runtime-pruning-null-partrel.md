# COPY IGNORE EXTERNAL PARTITIONS: runtime-pruning null `partrel`

Status: confirmed SQL-reachable release SIGSEGV; minimal fix and regression added on branch `sql-segfault-copy-ignore-external-partitions-null-map`.

## Root cause

`inherit.c` omits `RelOptInfo` construction for a foreign partition when `root->glob->skip_foreign_partitions` is set, while its partition index remains in `live_parts`. `make_partitionedrel_pruneinfo()` iterates that bitmap and dereferenced `partrel->relid` at `partprune.c:689` without a release-build null check. Execution-time pruning from a scalar subquery causes that path while planning a `COPY (SELECT ...) ... IGNORE EXTERNAL PARTITIONS` statement.

The fix skips a null partition relation. Its map entries were initialized to the absent values (`-1` / `InvalidOid`), so the excluded foreign partition is omitted from pruning maps just as it is omitted from the plan.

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

## Fix verification and limits

The patched release backend completed the same COPY in the disposable single-user database (exit status 0, no ERROR or signal). The standalone backend does not print COPY command tags. A later repeat could not launch because this session's synthetic UID 76026 has no passwd/NSS entry; the earlier successful post-fix run is retained in `/tmp/cb-prune-ignore-foreign-20261222-1240/fixed-repro.log`.

Added a regression to `src/test/regress/sql/gpcopy.sql` and `expected/gpcopy.out`. It uses that test's existing `sales` table after exchanging an external partition, chooses that partition through a scalar-subquery pruning parameter, forces the standard planner, and expects `COPY 0` with `IGNORE EXTERNAL PARTITIONS`. The full multi-segment regression suite was not run in this disposable single-user environment.
