# IVM UPSERT transition-store collision and owner leak

## Reproducer

On the non-assert build at source `f67fe052431e81a382f07f97ef7f3c689348222d`, an ordinary role owned the base table and incremental materialized view. Initial state:

```sql
CREATE TABLE public.cb_ivm_release_probe_base (id int PRIMARY KEY, v int);
INSERT INTO public.cb_ivm_release_probe_base VALUES (1, 10), (2, 20);
CREATE INCREMENTAL MATERIALIZED VIEW public.cb_ivm_release_probe_mv AS
    SELECT id, v FROM public.cb_ivm_release_probe_base;
```

The logged SQL that failed was:

```sql
SET ROLE cb_ivm_release_probe_role;
INSERT INTO public.cb_ivm_release_probe_base VALUES (1,11),(3,30)
    ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v;
```

This multirow UPSERT populates both INSERT and UPDATE transition stores. Before the fix, `SetTransitionTableName()` assigned both new stores `__ivm_new_16385_2`. IVM registered both as ENRs under the same name. The first executor cleanup reported an unowned TupleDesc; transaction abort then tried to delete the same shared BufFile twice and the backend received SIGSEGV.

## Verbatim release-build evidence

First failure:

```text
ERROR XX000: tupdesc reference 0x7ff9a1c64b00 is not owned by resource owner IVM Writer Session (resowner.c:1297)
Stack trace:
1    0x556e2bb6f6aa postgres errstart + 0x2e5
2    0x556e2bb6f744 postgres errstart_cold + 0xd
3    0x556e2bbaa53c postgres ResourceOwnerForgetTupleDesc + 0x36
4    0x556e2b549551 postgres DecrTupleDescRefCount + 0x1a
5    0x556e2b7cb297 postgres ExecResetTupleTable + 0x36
6    0x556e2b7bf8f8 postgres standard_ExecutorEnd + 0x285
7    0x556e2b7bfb96 postgres ExecutorEnd + 0x23
8    0x556e2ba102e1 postgres <symbol not found> + 0x2ba102e1
9    0x556e2ba1136f postgres <symbol not found> + 0x2ba1136f
10   0x556e2ba11718 postgres PortalRun + 0x1a2
11   0x556e2ba0a639 postgres exec_simple_query + 0x41b
12   0x556e2ba0d09b postgres PostgresMain + 0xd65
13   0x556e2b96daab postgres <symbol not found> + 0x2b96daab
14   0x556e2b96f73f postgres PostmasterMain + 0x16ea
15   0x556e2b83cfe9 postgres main + 0x61a
16   0x7ff9af8961ca libc.so.6 <symbol not found> + 0xaf8961ca
17   0x7ff9af89628b libc.so.6 __libc_start_main + 0x8b
18   0x556e2b533315 postgres _start + 0x25
```

Abort cleanup failure:

```text
ERROR XX000: could not delete unknown BufFile "__ivm_new_16385_2" (buffile.c:553)
Stack trace:
1    0x556e2bb6f6aa postgres errstart + 0x2e5
2    0x556e2bb6f744 postgres errstart_cold + 0xd
3    0x556e2b9d14b6 postgres BufFileDeleteFileSet + 0x165
4    0x556e2bbc89cd postgres tuplestore_end + 0x153
5    0x556e2b77ca16 postgres AfterTriggerEndXact + 0xe3
6    0x556e2b5db756 postgres <symbol not found> + 0x2b5db756
7    0x556e2b5dc2b1 postgres AbortCurrentTransaction + 0xc9
8    0x556e2ba0c647 postgres PostgresMain + 0x311
9    0x556e2b96daab postgres <symbol not found> + 0x2b96daab
10   0x556e2b96f73f postgres PostmasterMain + 0x16ea
11   0x556e2b83cfe9 postgres main + 0x61a
12   0x7ff9af8961ca libc.so.6 <symbol not found> + 0xaf8961ca
13   0x7ff9af89628b libc.so.6 __libc_start_main + 0x8b
14   0x556e2b533315 postgres _start + 0x25
```

The same backend then logged:

```text
PANIC XX000: Unexpected internal error: Segment process received signal SIGSEGV
LOG: server process (PID 4033292) was terminated by signal 11: Segmentation fault
Failed process was running: SET ROLE cb_ivm_release_probe_role; INSERT INTO public.cb_ivm_release_base VALUES (1,11),(3,30) ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v;
```

## Fix and regression coverage

The fix gives each INSERT/UPDATE/DELETE transition store its own shared ENR name. It also restores `CurrentResourceOwner` and `CurrentMemoryContext` on the early return taken while a later AFTER trigger still has to collect its transition table. Without restoring them, the INSERT portion of an UPSERT leaves `IVM Writer Session` installed as the current owner when UPDATE's AFTER trigger runs; the top-level executor then releases a TupleDesc reference under the wrong owner.

`src/test/regress/sql/ivm.sql` now runs two multirow UPSERTs by a non-superuser table/view owner, inside one transaction, and checks the materialized view contents after each statement.

## Verification status

- Non-assert backend build with the patch completed successfully using `make -C src/backend -j6 postgres` in `/tmp/cb-sql-segfault-rollup-work` (configured `--disable-cassert --enable-debug`). The patched `matview.c` and `trigger.c` were copied from this issue branch before the build.
- Runtime regression remains unverified. Starting a postmaster is blocked in this sandbox: bind of both `127.0.0.1` and `/tmp/.s.PGSQL.*` fails with `Operation not permitted`, including an escalated start attempt. A single-user backend does not execute this IVM trigger path and is not counted as a pass.
