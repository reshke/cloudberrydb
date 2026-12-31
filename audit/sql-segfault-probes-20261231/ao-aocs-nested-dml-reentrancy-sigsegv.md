# AO/AOCS nested DML reentrancy SIGSEGV

Status: confirmed SQL-reachable crash; fix is in the current rollup worktree, not yet committed.

## Reproduction

A caller with permission to create a table and trigger can reproduce this with either table access method. The trigger inserts a second row into its own table while the first insert is running.

AO row table:

```sql
CREATE TABLE ao_reentrant_probe(i int)
  WITH (appendonly=true, orientation=row);
CREATE FUNCTION ao_reentrant_probe_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.i = 1 THEN
    INSERT INTO ao_reentrant_probe VALUES (2);
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER ao_reentrant_probe_trg BEFORE INSERT ON ao_reentrant_probe
FOR EACH ROW EXECUTE FUNCTION ao_reentrant_probe_fn();
INSERT INTO ao_reentrant_probe VALUES (1);
```

AOCS column table, with the same trigger body:

```sql
CREATE TABLE aocs_reentrant_probe(i int)
  WITH (appendonly=true, orientation=column);
CREATE FUNCTION aocs_reentrant_probe_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.i = 1 THEN
    INSERT INTO aocs_reentrant_probe VALUES (2);
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER aocs_reentrant_probe_trg BEFORE INSERT ON aocs_reentrant_probe
FOR EACH ROW EXECUTE FUNCTION aocs_reentrant_probe_fn();
INSERT INTO aocs_reentrant_probe VALUES (1);
```

## Baseline result

Both statements terminated the backend with signal 11. The baseline binary was `PostgreSQL 16.9 (Apache Cloudberry 3.0.0-devel+dev.9573.gf15d57f4dff build dev)`. The two handler source files matched the vulnerable versions in that binary.

AO row:

```text
PANIC XX000 Unexpected internal error: Segment process received signal SIGSEGV
1    0x564894d53cf2 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x1c2
2    0x564894b1388f postgres <symbol not found> + 0x94b1388f
3    0x7fbee7144330 libc.so.6 <symbol not found> + 0xe7144330
4    0x5648944aa263 postgres <symbol not found> + 0x944aa263
5    0x5648947c0650 postgres <symbol not found> + 0x947c0650
6    0x5648947bb63e postgres <symbol not found> + 0x947bb63e
7    0x5648947b9021 postgres <symbol not found> + 0x947b9021
8    0x564894772544 postgres <symbol not found> + 0x94772544
9    0x5648947717ce postgres <symbol not found> + 0x947717ce
10   0x564894769222 postgres <symbol not found> + 0x94769222
11   0x564894763d52 postgres <symbol not found> + 0x94763d52
12   0x56489476397c postgres standard_ExecutorRun + 0x40c
13   0x5648947634e4 postgres ExecutorRun + 0xd4
14   0x564894b1bff0 postgres <symbol not found> + 0x94b1bff0
15   0x564894b1ac88 postgres <symbol not found> + 0x94b1ac88
16   0x564894b1a28d postgres PortalRun + 0x2dd
17   0x564894b0f06b postgres exec_simple_query + 0x87b
18   0x564894b12677 postgres PostgresMain + 0xe47
server process (PID 2048761) was terminated by signal 11: Segmentation fault
Failed process was running: INSERT INTO ao_reentrant_probe VALUES (1);
```

AOCS column (frame 4 differs):

```text
PANIC XX000 Unexpected internal error: Segment process received signal SIGSEGV
1    0x564894d53cf2 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x1c2
2    0x564894b1388f postgres <symbol not found> + 0x94b1388f
3    0x7fbee7144330 libc.so.6 <symbol not found> + 0xe7144330
4    0x5648944c9a63 postgres <symbol not found> + 0x944c9a63
5    0x5648947c0650 postgres <symbol not found> + 0x947c0650
6    0x5648947bb63e postgres <symbol not found> + 0x947bb63e
7    0x5648947b9021 postgres <symbol not found> + 0x947b9021
8    0x564894772544 postgres <symbol not found> + 0x94772544
9    0x5648947717ce postgres <symbol not found> + 0x947717ce
10   0x564894769222 postgres <symbol not found> + 0x94769222
11   0x564894763d52 postgres <symbol not found> + 0x94763d52
12   0x56489476397c postgres standard_ExecutorRun + 0x40c
13   0x5648947634e4 postgres ExecutorRun + 0xd4
14   0x564894b1bff0 postgres <symbol not found> + 0x94b1bff0
15   0x564894b1ac88 postgres <symbol not found> + 0x94b1ac88
16   0x564894b1a28d postgres PortalRun + 0x2dd
17   0x564894b0f06b postgres exec_simple_query + 0x87b
18   0x564894b12677 postgres PostgresMain + 0xe47
server process (PID 2050073) was terminated by signal 11: Segmentation fault
Failed process was running: INSERT INTO aocs_reentrant_probe VALUES (1);
```

## Cause and fix

The AO row and AOCS handlers keep per-relation DML state in backend-local hash tables. Nested DML calls initialized the same relation state again, and the inner finish removed that shared entry while the outer executor still needed it. The outer insert then dereferenced invalid state.

The fix records the `CurrentMemoryContext` that owns each relation's state. Nested SPI DML shares the entry, and its finish leaves the outer query's state alone; only the finish running in the owner context closes descriptors and removes the entry.

A first depth-counter implementation was insufficient: if a nested INSERT raised a CHECK violation caught by the trigger, its `dml_finish` did not run. That left the depth high, emitted `Snapshot reference leak` warnings, and lost the first outer row after a later insert. The context-owner implementation avoids depending on a nested finish callback that error unwinding can skip.

## Verification

The patched utility server completed both AO row and AOCS column variants under `ao_dml_probe_user` (`rolsuper = false`), granted only `CREATE` on schema `public`. In each case `SELECT i ... ORDER BY i` returned:

```text
 i
---
 1
 2
(2 rows)
```

Also tested a trigger that catches a nested `CHECK (i <> 2)` violation, followed by another top-level insert. Both AO and AOCS returned rows 1 and 3, with no snapshot warning; `SELECT 42` succeeded. The existing regression files now cover both the successful nested insert and this caught-error case.

The new SQL cases are in the existing `appendonly_sample` and `aocs_sample` singlenode regression files. `make -C src/backend -j8` and the regression-driver build completed successfully. `pg_regress` did not complete: its binary first rejected the generated GPTest version mismatch (`9573` versus `9590`); after temporarily aligning that generated helper, the runner classified this utility database as a normal cluster and failed to find content 0's primary hostname. The direct SQL reproduction was executed against the patched binary as the non-superuser described above.
