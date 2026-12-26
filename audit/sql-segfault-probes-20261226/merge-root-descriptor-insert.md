# SQL crash in SplitMerge partition INSERT projection

## Finding

`ExecInitSplitMerge()` built `CMD_INSERT` action projections into the target
partition's `ri_newTupleSlot`. The MERGE action target list uses attribute
numbers from the root relation, while an attached partition can have a much
shorter physical tuple descriptor after the root's columns have been dropped.
The projection therefore writes a root attribute number into a child-sized
virtual slot. In the reproducer, the root `payload` column has attribute number
1600, but the child descriptor has only two attributes.

An authenticated SQL role that can create and modify tables can create this
shape and execute the MERGE. This is a SQL-reachable backend crash and an
availability issue; this finding does not establish a privilege escalation.

The fix creates a virtual INSERT projection slot with the root relation's
tuple descriptor and uses it for each `CMD_INSERT` action. The existing
partition insertion path then maps the projected tuple to the leaf relation.

## Reproducer

Run [`merge-root-descriptor-insert.sql`](merge-root-descriptor-insert.sql) as a
database superuser. The script creates a non-superuser owner for the objects,
constructs the dropped-column root and two attached partitions, then executes a
MERGE with one matched UPDATE and one not-matched INSERT. Its EXPLAIN output
contains `Split Merge`.

The relevant descriptor sizes reported by the script are:

```text
 root_payload_attnum | child_natts
---------------------+------------
                1600 |          2
```

## Baseline crash

The SQL was run against a baseline Cloudberry build at
`95bc745b0c5` before applying the SplitMerge change. Segment 0 logged:

```text
PANIC XX000 Unexpected internal error: Segment process received signal SIGSEGV

1    0x557167ffb107 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x177
2    0x7f20d6d42330 libc.so.6 <symbol not found> + 0xd6d42330
3    0x557167be8857 postgres <symbol not found> + 0x67be8857
4    0x557167c87498 postgres planstate_tree_walker_impl + 0x68
5    0x557167be886f postgres <symbol not found> + 0x67be886f
6    0x557167c87498 postgres planstate_tree_walker_impl + 0x68
7    0x557167be886f postgres <symbol not found> + 0x67be886f
8    0x557167c87498 postgres planstate_tree_walker_impl + 0x68
9    0x557167be9ed2 postgres ExecShutdownNode + 0x32
10   0x557167bdeae7 postgres <symbol not found> + 0x67bdeae7
11   0x557167bdf984 postgres standard_ExecutorRun + 0x744
12   0x557167bdfb55 postgres ExecutorRun + 0xf5
13   0x557167e6f3c8 postgres <symbol not found> + 0x67e6f3c8
14   0x557167e7037d postgres <symbol not found> + 0x67e7037d
15   0x557167e7099b postgres PortalRun + 0x19b
16   0x557167e6a76b postgres <symbol not found> + 0x67e6a76b
17   0x557167e6e0d0 postgres PostgresMain + 0x1f60
18   0x557167db9cb4 postgres <symbol not found> + 0x67db9cb4
19   0x557167dbaf1a postgres PostmasterMain + 0xf8a
20   0x557167977298 postgres main + 0x5d8
21   0x7f20d6d271ca libc.so.6 <symbol not found> + 0xd6d271ca
22   0x7f20d6d2728b libc.so.6 __libc_start_main + 0x8b
23   0x55716797a645 postgres _start + 0x25
```

The corresponding postmaster log line was:

```text
server process (PID 2279403) was terminated by signal 11: Segmentation fault
Failed process was running: MERGE INTO merge_split_t t
USING (SELECT dist, payload FROM
       (VALUES (2, 'matched'), (3, 'not matched')) AS v(dist, payload)
       ORDER BY dist) s
ON t.dist = s.dist
WHEN MATCHED THEN UPDATE SET payload = s.payload
WHEN NOT MATCHED THEN INSERT (dist, payload) VALUES (s.dist, s.payload);
```

The original CSV log is at
`/tmp/cb-splitmerge-data-20261226/dbfast1/demoDataDir0/log/gpdb-2026-12-26_231944.csv`.

## Verification after the fix

The same SQL completed on the disposable cluster whose segment processes were
running `/tmp/cb-splitmerge-fixed-install-20261226/bin/postgres`, built from
the patched worktree. The MERGE returned `MERGE 2`; the rows were `matched` and
`not matched` in `merge_split_t_p0`, and the following sentinel query returned
`42`. The checked-in `merge.sql` case ran through the same query path and its
new output matched `expected/merge.out` in the direct `pg_regress` run.

The full existing `merge` regression output did not compare cleanly in this
disposable GPDemo environment because it emits additional resource-queue,
distribution-policy, optimizer, and missing-statistics messages throughout
unrelated existing cases. The generic `make installcheck` path also encountered
an installed `pageinspect.so`/backend symbol mismatch before running the test.
These harness issues did not affect the reproducer's successful execution.

A second high-attribute-number probe exercised the `hasSplitUpdate` path on
the same root/partition descriptor shape. It changed a matched row's
distribution key from 2 to 102, moving it from `t_p0` to `t_p1`, while also
inserting a non-matched row at key 3. The plan contained `Split Merge`, the
statement returned `MERGE 3`, both rows were readable from the expected leaf
partitions, and a following `SELECT 42` succeeded.
