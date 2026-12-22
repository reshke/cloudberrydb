# SQL-reachable crash while copying column ACLs to a partition

Date: 2026-12-22  
Worktree: `sql-segfault-search-next-30`

## Finding

An ordinary table owner can crash the backend by creating a partition for a
partitioned table that has a dropped column before a live column with a column
ACL. The parent keeps physical attribute numbers after `ALTER TABLE DROP
COLUMN`, while `MergeAttributes()` omits dropped attributes when constructing
the new child. `CopyRelationAcls()` looked up each ACL-bearing parent column in
the child by the parent's `attnum`, got `NULL` for the shifted child column,
and passed that tuple to `SysCacheGetAttr()`. The call dereferenced a null heap
tuple and raised SIGSEGV.

The role used for the crash was `regex_hunt_20261222`, with `rolsuper = false`;
it owned the schema and table and ran the `CREATE TABLE ... PARTITION OF`.
This is reachable by a non-superuser table owner.

## Reproducer

Run the setup as a superuser in a fresh database. The remaining statements run
after `SET ROLE` as the non-superuser owner:

```sql
CREATE ROLE regex_hunt_20261222 NOSUPERUSER;
CREATE SCHEMA acl_hunt_20261222 AUTHORIZATION regex_hunt_20261222;

SET ROLE regex_hunt_20261222;
SET search_path = acl_hunt_20261222;
CREATE TABLE acl_parent_20261222 (a int, b int, c int) PARTITION BY RANGE (b);
GRANT SELECT (c) ON acl_parent_20261222 TO PUBLIC;
ALTER TABLE acl_parent_20261222 DROP COLUMN a;
CREATE TABLE acl_child_20261222 PARTITION OF acl_parent_20261222
    FOR VALUES FROM (0) TO (10);
SELECT 42;
```

Before the fix, the backend crashed during `CREATE TABLE ... PARTITION OF`;
the following `SELECT 42` did not execute. The exact baseline SQL and GDB log
are preserved in [`acl-copy-dropped-column-partition`](acl-copy-dropped-column-partition/).

## Crash evidence

Verbatim GDB excerpt from the failing statement:

```text
Program received signal SIGSEGV, Segmentation fault.
heap_getattr (isnull=0x7fffffffcb67, tupleDesc=0x55555ca22908, attnum=23, tup=0x0) at ../../../../src/include/access/htup_details.h:832
832			if (attnum > (int) HeapTupleHeaderGetNatts(tup->t_data))

Thread 1 (Thread 0x7ffff400b980 (LWP 892067) "postgres"):
#0  heap_getattr (isnull=0x7fffffffcb67, tupleDesc=0x55555ca22908, attnum=23, tup=0x0) at ../../../../src/include/access/htup_details.h:832
#1  SysCacheGetAttr (cacheId=cacheId@entry=7, tup=tup@entry=0x0, attributeNumber=attributeNumber@entry=23, isNull=isNull@entry=0x7fffffffcb67) at syscache.c:1372
#2  0x0000555555bd91d1 in CopyRelationAcls (srcId=srcId@entry=13142, destId=destId@entry=13145) at aclchk.c:5261
#3  0x0000555555cf1811 in DefineRelation (...) at tablecmds.c:1530
#4  0x000055555600cf44 in ProcessUtilitySlow (...) at utility.c:1528
```

The full unmodified GDB output, including the failing SQL text and locals, is
[`baseline-gdb.log`](acl-copy-dropped-column-partition/baseline-gdb.log).

## Fix and verification

`CopyRelationAcls()` now skips dropped source attributes, finds each live
destination attribute by name, checks that the lookup succeeded, and records
the column ACL dependency using the destination attribute number. This both
prevents the null dereference and copies an ACL to the correct child column.

`make -C src/backend -j4` completed successfully. The fixed path was run in a
fresh isolated database with a non-superuser table owner. The child was
created, `has_column_privilege(..., 'b', 'SELECT')` returned `false`, the same
check for `c` returned `true`, and the follow-up `SELECT 42` returned 42. The
standalone backend output is saved as
[`fixed-runtime.out`](acl-copy-dropped-column-partition/fixed-runtime.out).

The partition regression SQL and expected output were added. The full
`pg_regress` test could not run here: this build sets `NO_TEMP_INSTALL=yes`,
and its runner attempted to connect through `/var/run/postgresql/.s.PGSQL.5432`,
where socket access is denied by the sandbox (`Operation not permitted`). No
shared PGDATA was used or modified.
