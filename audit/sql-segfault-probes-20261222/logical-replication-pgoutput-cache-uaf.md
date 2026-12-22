# pgoutput relation-cache UAF after caught row-filter error

Base: `fcd0da1c43838b2163948447f1202eefa1f6fd2a`.

## Finding and SQL reachability

A caller with `LOGIN REPLICATION` and database `CREATE` privilege can own a table, create a publication with a row filter, create a `pgoutput` logical slot, and cause the filter to raise a catchable SQL error while peeking changes. Repeating the peek in the same backend after catching the error caused an ASan heap-use-after-free on the vulnerable baseline.

The runtime check used a role `logical_probe_runtime` with `LOGIN REPLICATION` and `CREATE` on database `postgres`. After `SET ROLE logical_probe_runtime`, the role created the schema, table, publication, slot, and inserted the failing row. The relation was OID 21157 and `pg_relation_is_publishable()` returned true.

Exact SQL sequence:

```sql
CREATE ROLE logical_probe_runtime LOGIN REPLICATION;
GRANT CREATE ON DATABASE postgres TO logical_probe_runtime;
SET ROLE logical_probe_runtime;
CREATE SCHEMA logical_probe_runtime;
CREATE TABLE logical_probe_runtime.t(a integer);
CREATE PUBLICATION logical_probe_runtime_pub
  FOR TABLE logical_probe_runtime.t WHERE ((1 / (a - 1)) > 0);
SELECT pg_create_logical_replication_slot('logical_probe_runtime_slot', 'pgoutput');
INSERT INTO logical_probe_runtime.t VALUES (1);
DO $$BEGIN
  BEGIN
    PERFORM 1 FROM pg_logical_slot_peek_binary_changes(
      'logical_probe_runtime_slot', NULL, NULL,
      'proto_version', '1', 'publication_names', 'logical_probe_runtime_pub');
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
  BEGIN
    PERFORM 1 FROM pg_logical_slot_peek_binary_changes(
      'logical_probe_runtime_slot', NULL, NULL,
      'proto_version', '1', 'publication_names', 'logical_probe_runtime_pub');
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
END$$;
```

The role/table/publication/slot setup succeeded after `SET ROLE`; the failure was not dependent on superuser-only decoding. The initial single-user smoke test returned zero changes because that mode allocated test relation OIDs below `FirstNormalObjectId`, which pgoutput intentionally filters. Consuming enough OIDs before creating the test table made it publishable and enabled the runtime check.

## ASan evidence

Build: exact fcd Cloudberry ASan build, `-O1 -g -fsanitize=address`, with assertions disabled. The baseline process aborted on the second peek with `heap-use-after-free`; the complete ASan report is in [logical-replication-pgoutput-cache-uaf.asan.txt](logical-replication-pgoutput-cache-uaf.asan.txt). The commit message preserves the original ASan output verbatim.

Key path: the read occurs while formatting the second `division by zero` error (`_SPI_error_callback`); the free occurs at `get_rel_sync_entry()` deleting `entry->entry_cxt` (`pgoutput.c:2116`). The read path continues through `pgoutput_row_filter_exec_expr()` (`pgoutput.c:852`) and `pgoutput_row_filter()` (`pgoutput.c:1306`).

## Fix

On the error path in `pg_logical_slot_get_changes_guts()`, preserve the decoding-context pointer across `PG_TRY`/`longjmp`, restore the caller's resource owner, free the decoding context (which invokes pgoutput shutdown and clears its static relation cache), and release the replication slot before rethrowing.

A regression case was added to `src/test/subscription/t/028_row_filter.pl`: it catches the row-filter error twice in one `DO`, checks the backend continues to `SELECT 42`, then drops the slot.

## Verification

The SQL path was also checked in a CASSERT-disabled Cloudberry 16.9 build
(`--disable-cassert`, `-O1 -g`) without ASan. In an isolated single-user
PGDATA, the setup and slot creation ran as the superuser, then decoding ran as
`logical_probe_runtime2` after `SET ROLE`; that role had only `LOGIN
REPLICATION` and database `CREATE`. The retry `DO` was submitted as one SQL
line because the single-user frontend reads one command per line.

With only `src/backend/replication/logical/logicalfuncs.c` replaced by the
version from the parent of this fix commit, the same retry terminated the
Cloudberry backend with SIGSEGV (exit status 139). After restoring the patched
file and relinking the same release-type backend, the retry completed and the
following `SELECT 42` returned 42 (exit status 0). The exact SQL is the
reproducer above; no GDB backtrace was captured for this release run. The ASan
baseline report remains the memory-access trace.

- Vulnerable ASan baseline: exact ordinary-role SQL above produced the ASan UAF.
- Patched ASan build: same scenario completed both caught errors, returned `42`, and successfully dropped the slot; no ASan report.
- Backend rebuild passed.
- `perl -Isrc/test/perl -c src/test/subscription/t/028_row_filter.pl` passed.
- `git diff --check` passed.
- TAP attempt could not initialize its Cloudberry cluster: `initdb` post-bootstrap SQL failed because `gp_segment_configuration` was absent. The failure occurs before any test subtest runs; the isolated single-user ASan SQL regression itself passed.
