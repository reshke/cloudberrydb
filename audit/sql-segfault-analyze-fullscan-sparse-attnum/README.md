# ANALYZE FULLSCAN selected-column out-of-bounds access

## Finding

`acquire_hll_by_query()` allocates `vals` using the number of selected
statistics columns (`nattrs`), but indexes it using `VacAttrStats.tupattnum`,
the physical attribute number in the relation. With a one-column selection of
column `b` or `c`, the array is too small. In builds with assertions this
terminates the backend in the `tupattnum <= nattrs` assertion. In builds
without assertions the subsequent write and read use an out-of-bounds `Datum`
slot. The path is available to an ordinary table owner through
`ANALYZE FULLSCAN` on a partition leaf.

## SQL reproducer

The following ran as a non-superuser role with a temporary partitioned table:

```sql
BEGIN;
CREATE ROLE sqlseg_attnum_tmp;
SET ROLE sqlseg_attnum_tmp;
CREATE TEMP TABLE sqlseg_parent (a int, b int) PARTITION BY RANGE (a);
CREATE TEMP TABLE sqlseg_leaf PARTITION OF sqlseg_parent
  FOR VALUES FROM (0) TO (10);
INSERT INTO sqlseg_leaf VALUES (1, 2);
ANALYZE FULLSCAN sqlseg_leaf (b);
SELECT 42;
ROLLBACK;
```

The pre-fix assert-enabled server aborted at `ANALYZE FULLSCAN`:

```text
FATAL:  Unexpected internal error (assert.c:46)
DETAIL:  ("tupattnum >= 1 && tupattnum <= nattrs", File: "analyze.c", Line: 2342)
server process was terminated by signal 6: Aborted
```

The recorded stack began:

```text
1    postgres errstart
2    postgres ExceptionalCondition
3    postgres <symbol not found> + 0xc983392e
4    postgres analyze_rel + 0x404
5    postgres vacuum + 0x586
6    postgres ExecVacuum + 0x460
```

## Fix and verification

The allocation and assertion now use the relation's physical attribute count.
The regression suite adds a one-column FULLSCAN of non-leading column `c` on a
partition leaf. The same SQL pattern passed on a backend built with the fix,
and the follow-up `SELECT 42` succeeded. The full MPP regression harness could
not start its temporary instance in this environment because standalone
Cloudberry requires a configured dbid; the backend build and focused SQL check
were completed separately.

No release-build SIGSEGV was observed. Classification is a confirmed
SQL-reachable out-of-bounds `Datum` access and assert-build backend abort.
