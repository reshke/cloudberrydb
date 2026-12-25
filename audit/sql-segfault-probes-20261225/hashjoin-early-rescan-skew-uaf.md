# Multi-batch hash join rescan dereferences freed skew state

Confirmed 2026-12-25 on the rollup source. This is a core executor memory-safety bug reachable from ordinary SQL.

## Reproducer

The following setup and query caused the unpatched backend to panic with SIGSEGV:

```sql
SET work_mem = '16MB';
SET max_parallel_workers_per_gather = 0;
SET enable_mergejoin = off;
SET enable_material = off;

CREATE TABLE hj_rescan_inner(k integer, payload text);
INSERT INTO hj_rescan_inner
SELECT CASE WHEN g % 100 = 0 THEN 1 ELSE g + 1 END, repeat('x', 1000)
FROM generate_series(1, 20000) AS g;
ALTER TABLE hj_rescan_inner ALTER COLUMN k SET STATISTICS 1000;
ANALYZE hj_rescan_inner;

CREATE TABLE hj_rescan_a(k integer);
INSERT INTO hj_rescan_a SELECT 1 FROM generate_series(1, 6000000);
ANALYZE hj_rescan_a;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT d.k
FROM (VALUES (1), (1)) AS d(k)
WHERE EXISTS (
    SELECT 1
    FROM hj_rescan_a AS a
    JOIN hj_rescan_inner AS b
      ON a.k = b.k AND a.k + length(b.payload) = 1001
    WHERE a.k + d.k = 2
);
```

The plan is a `Nested Loop Semi Join` with a multi-batch `Hash Join` as its inner plan. The semi join stops after one match for the first outer row, then rescans the hash join for the second outer row before batch 0 has been saved.

## Verbatim crash log

```text
2026-12-25 09:22:47.327239 MSK,,,p2133157,th123456,,,2026-12-25 09:22:47 MSK,0,,cmd7,seg-1,,,,,"PANIC","XX000","Unexpected internal error: Segment process received signal SIGSEGV",,,,,,,0,,,"1    0x558faf7bc960 postgres gp_backtrace + 0x50
2    0x558faf7bcc35 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x175
3    0x7f25ec848330 libc.so.6 <symbol not found> + 0xec848330
4    0x558faf380d01 postgres ExecHashGetSkewBucket + 0x41
5    0x558faf386975 postgres <symbol not found> + 0xaf386975
6    0x558faf35da42 postgres <symbol not found> + 0xaf35da42
7    0x558faf39ad59 postgres <symbol not found> + 0xaf39ad59
8    0x558faf35da42 postgres <symbol not found> + 0xaf35da42
9    0x558faf352c3a postgres <symbol not found> + 0xaf352c3a
10   0x558faf3535a4 postgres standard_ExecutorRun + 0x254
11   0x558faf353d35 postgres ExecutorRun + 0xf5
12   0x558faf2bcdd8 postgres ExplainOnePlan + 0x1b8
13   0x558faf2bd407 postgres <symbol not found> + 0xaf2bd407
14   0x558faf2bdc7a postgres ExplainQuery + 0x32a
15   0x558faf6201af postgres standard_ProcessUtility + 0x65f
16   0x558faf620a85 postgres ProcessUtility + 0x185
17   0x558faf61db73 postgres <symbol not found> + 0xaf61db73
18   0x558faf61e3c8 postgres <symbol not found> + 0xaf61e3c8
19   0x558faf61e75d postgres PortalRun + 0x34d
20   0x558faf616c00 postgres exec_simple_query + 0x730
21   0x558faf61bac2 postgres PostgresMain + 0x2402
22   0x558faf551a8b postgres <symbol not found> + 0xaf551a8b
23   0x558faf552b0f postgres PostmasterMain + 0xfbf
24   0x558faf0999b8 postgres main + 0x5d8
25   0x7f25ec82d1ca libc.so.6 <symbol not found> + 0xec82d1ca
26   0x7f25ec82d28b libc.so.6 __libc_start_main + 0x8b
27   0x558faf09ed95 postgres _start + 0x25
"
2026-12-25 09:22:47.327326 MSK,,,p2121927,th-374957696,,,,0,,,seg-1,,,,,"LOG","00000","server process (PID 2133157) was terminated by signal 11: Segmentation fault","Failed process was running: EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT d.k
FROM (VALUES (1), (1)) AS d(k)
WHERE EXISTS (
    SELECT 1
    FROM public.hj_rescan_a AS a
    JOIN public.hj_rescan_inner AS b
      ON a.k = b.k AND a.k + length(b.payload) = 1001
    WHERE a.k + d.k = 2
);",,,,,,0,,"postmaster.c",4278,
```

The crash is in `ExecHashGetSkewBucket()` after the rescan resets `batchCxt`. `skewEnabled` remains true while `skewBucket` points into freed memory. The PANIC terminated the other active server processes and initiated recovery.

## Fix and verification

`ExecReScanHashJoin()` now rebuilds a multi-batch hash table if batch 0 has not yet been written to a workfile. `ExecHashTableReset()` also clears skew state before resetting `batchCxt`, so reset cannot leave dangling skew pointers.

On the patched debug build, the simpler reproducer with `work_mem = '2MB'`, `gp_hashjoin_tuples_per_bucket = 1`, two `hjr_outer` rows, 300,000 `hjr_a` rows, and 100,000 `hjr_b` rows completed with `Hash Batches: 4`, two hash-join loops, and `count(*) = 2`; a following `SELECT 42` succeeded.
