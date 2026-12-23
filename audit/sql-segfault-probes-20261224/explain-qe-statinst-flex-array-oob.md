# EXPLAIN ANALYZE worker-statistics array mismatch

## Status

The SQL reproducer caused an assertion failure and a backend SIGABRT on an assert-enabled MPP build. The release-build source path contains an out-of-bounds `StatInst` array read when the assertion is compiled out. A release-build SIGSEGV has **not** been obtained, so the assert stack below is not evidence of a release SIGSEGV.

## Environment

- Cloudberry 16.9 `dev.9490`, build `gb79d42ea191`; assert checks enabled.
- Existing disposable test cluster at the time of this run: coordinator port 62000, QE contents 0 and 1.
- Log: `/tmp/cb-snapshot-gpdemo-run4-20261223-76026/datadirs/qddir/demoDataDir-1/log/gpdb-2026-12-24_000000.csv`.
- The failing QD backend was PID 4098438. The log records termination by signal 6 for the exact EXPLAIN statement.

## SQL setup and reproducer

```sql
CREATE SCHEMA explain_statinst_run6;
CREATE TABLE explain_statinst_run6.pidpart(k int NOT NULL)
  DISTRIBUTED BY (k) PARTITION BY RANGE (k);
CREATE TABLE explain_statinst_run6.pidp0 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (0) TO (1);
CREATE TABLE explain_statinst_run6.pidp1 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (1) TO (2);
CREATE TABLE explain_statinst_run6.pidp2 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (2) TO (3);
CREATE TABLE explain_statinst_run6.pidp3 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (3) TO (4);
CREATE TABLE explain_statinst_run6.pidp4 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (4) TO (5);
CREATE TABLE explain_statinst_run6.pidp5 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (5) TO (6);
CREATE TABLE explain_statinst_run6.pidp6 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (6) TO (7);
CREATE TABLE explain_statinst_run6.pidp7 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (7) TO (8);
CREATE TABLE explain_statinst_run6.pidp8 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (8) TO (9);
CREATE TABLE explain_statinst_run6.pidp9 PARTITION OF explain_statinst_run6.pidpart FOR VALUES FROM (9) TO (10);
INSERT INTO explain_statinst_run6.pidpart SELECT i FROM generate_series(0,9) i;
ANALYZE explain_statinst_run6.pidpart;

SET optimizer=off;
SET plan_cache_mode=force_generic_plan;
CREATE OR REPLACE FUNCTION explain_statinst_run6.prune_limit(integer)
RETURNS int STABLE LANGUAGE plpgsql AS $$
DECLARE s int := gp_execution_segment();
BEGIN
  IF s < 0 THEN RETURN 10; ELSIF s = 0 THEN RETURN 5; ELSE RETURN 0; END IF;
END $$;
PREPARE pidprune(integer) AS
  SELECT * FROM explain_statinst_run6.pidpart
  WHERE k < explain_statinst_run6.prune_limit($1);
EXPLAIN (VERBOSE, COSTS OFF) EXECUTE pidprune(1);
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF, SUMMARY OFF) EXECUTE pidprune(1);
```

The generic prepared plan retains the parameterized pruning expression until execution. The PL/pgSQL function returns 10 on the QD, 5 on QE content 0, and 0 on QE content 1.

## Plan-state counts and failure point

The QD retains an Append and its ten child scans: `nInst = 11`. QE content 0 retains the Append and five scans: `nInst = 6`. QE content 1 retains only the Append: `nInst = 1`. Thus the receiver's current minimum `ctx.nStatInst` is 1.

On the QD, the Append is visited at `iStatInst = 0`. The first child scan is visited at `iStatInst = 1`. The current receiver indexes every QE message as `&rsh->inst[ctx->iStatInst]`; for QE content 1 this attempts element 1 even though that message contains exactly one `StatInst` (element 0). The message-length check validates one entry and does not provide a second entry.

The `Assert(instr && ctx->iStatInst < ctx->nStatInst)` currently stops this in assert builds. In a release build the assertion is removed and the array indexing remains, so this is a SQL-reachable out-of-bounds read. Since serialized extra text may follow the flexible array in the message buffer, the invalid access is not guaranteed to fault immediately; no release SIGSEGV is claimed here.

## Verbatim assert-build stack

The log reports:

```text
FATAL: Unexpected internal error (assert.c:46)
DETAIL: ("instr && ctx->iStatInst < ctx->nStatInst", File: "explain_gp.c", Line: 999)
Stack trace:
1    0x55af1ff331f2 postgres errstart + 0x292
2    0x55af1f7c69f1 postgres ExceptionalCondition + 0x7f
3    0x55af1fa246d3 postgres <symbol not found> + 0x1fa246d3
4    0x55af1fa2569c postgres <symbol not found> + 0x1fa2569c
5    0x55af1fad3f8d postgres <symbol not found> + 0x1fad3f8d
6    0x55af1fad552e postgres planstate_walk_node + 0x5e
7    0x55af1fa251c8 postgres cdbexplain_recvExecStats + 0xe8
8    0x55af1fa256d3 postgres <symbol not found> + 0x1fa256d3
9    0x55af1fad54eb postgres planstate_walk_node + 0x1b
10   0x55af1fa251c8 postgres cdbexplain_recvExecStats + 0xe8
11   0x55af1fa32292 postgres ExplainPrintPlan + 0x222
12   0x55af1fa330d9 postgres ExplainOnePlan + 0x2d9
13   0x55af1fa54a81 postgres ExplainExecuteQuery + 0x1c1
14   0x55af1fa33e5a postgres ExplainQuery + 0x32a
15   0x55af1fd9633f postgres standard_ProcessUtility + 0x65f
16   0x55af1fd96c15 postgres ProcessUtility + 0x185
17   0x55af1fd93d03 postgres <symbol not found> + 0x1fd93d03
18   0x55af1fd94558 postgres <symbol not found> + 0x1fd94558
19   0x55af1fd948ed postgres PortalRun + 0x34d
20   0x55af1fd8cd90 postgres exec_simple_query + 0x730
21   0x55af1fd91c52 postgres PostgresMain + 0x2402
22   0x55af1fcc7c4b postgres <symbol not found> + 0x1fcc7c4b
23   0x55af1fcc8ccf postgres PostmasterMain + 0xfbf
24   0x55af1f80fcb8 postgres main + 0x5d8
25   0x7f59919f11ca libc.so.6 <symbol not found> + 0x919f11ca
26   0x7f59919f128b libc.so.6 __libc_start_main + 0x8b
27   0x55af1f815095 postgres _start + 0x25
```

The postmaster log immediately following the stack says: `server process (PID 4098438) was terminated by signal 6: Aborted` and records the failing EXPLAIN statement.

## Non-assert attempt

A separate test cluster was created under `/tmp/explain-statinst-nonassert` using the existing `--disable-cassert` install, with ports 63100, 63102, and 63103. The initial host check failed SSH host-key verification; retrying with the install's local-only `lalshell` got through data-directory initialization. The final normal-mode `gpstart` failed with `Error: unable to import module: No module named 'pgdb'`. Directly starting its processes did not complete bootstrap: `gp_id.numsegments` remained `-1`, and `gp_dist_random('gp_id')` ran only on the QD. The temporary server processes were stopped. No release EXPLAIN was run and no system-catalog bootstrap change was retained.

## Local fix under review

The working diff adds `Plan.plan_node_id` to each `CdbExplain_StatInst` and matches each QD PlanState to each QE's entry by `(segindex, plan_node_id)`. A hash index avoids rescanning every variable-length message for every node. Pruned nodes absent on a QE are omitted from that node's aggregates; Hash, IncrementalSort, WAL usage, and extra-text paths all skip missing IDs. The regression case in `src/test/regress/sql/gp_explain.sql` exercises worker-local pruning under a generic prepared plan. The C object compile succeeded; the regression was not run because no complete MPP test cluster was available.
