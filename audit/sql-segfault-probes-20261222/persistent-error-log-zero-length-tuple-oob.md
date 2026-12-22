# SQL-reachable zero-length tuple OOB in persistent error-log reader

**Result: confirmed memory-safety violation from a non-superuser SQL role.** The reproducer reaches an out-of-bounds tuple-header write and subsequent invalid tuple-header access. It returns an ERROR and leaves the backend usable; this test did not produce SIGSEGV.

## Reachability

`gp_read_persistent_error_log(text)` is declared `EXECUTE ON SEGMENTS` and has default PUBLIC execute privileges (`src/include/catalog/pg_proc.dat:12484-12491`). If the supplied relation name resolves to a real relation, `RetrievePersistentErrorLogFromRangeVar()` checks SELECT on that relation and then builds the persistent-log path from the relation's catalog name (`src/backend/cdb/cdbsreh.c:735-752`). A directory-table owner has SELECT on its own relation.

`CREATE DIRECTORY TABLE ... WITH LOCATION` requires ordinary relation-creation rights. For the default tablespace, `CreateDirectoryTable()` prefixes the caller's location with `base/` and passes it to `UFileEnsurePath()` (`src/backend/commands/dirtablecmds.c:127-162`). `localEnsurePath()` calls `pg_mkdir_p()` without rejecting `..` components (`src/backend/storage/file/ufile.c:322-335`). Since backends run with the data directory as CWD, location `../errlogpersistent/<db_oid>_<namespace_oid>_` creates the directory that the log reader's path traversal needs.

Creating the relation itself with a slash-containing quoted name makes the subsequent error-log lookup resolve the relation and pass its SELECT check. A name such as `/../../../../../../../../dev/zero` then redirects the reader to `/dev/zero`.

## SQL reproducer

For a cluster where the current database OID is 5 and `public` has namespace OID 2200 (both queried from the catalogs in the test), a superuser can prepare an ordinary role as follows:

```sql
CREATE ROLE srehprobe LOGIN;
GRANT CREATE ON DATABASE postgres TO srehprobe;
GRANT CREATE ON SCHEMA public TO srehprobe;
```

Then run as `srehprobe`:

```sql
CREATE DIRECTORY TABLE public."/../../../../../../../../dev/zero"
  WITH LOCATION '../errlogpersistent/5_2200_';

SELECT 1
FROM gp_read_persistent_error_log(
       'public."/../../../../../../../../dev/zero"')
LIMIT 1;

SELECT 42;
```

The role does not need superuser or special function privileges. In a disposable segment PGDATA copy, runtime verification showed `current_user = srehprobe_1222`, `rolsuper = false`, and `has_function_privilege(..., 'EXECUTE') = true`. The CREATE DIRECTORY TABLE statement created `PGDATA/errlogpersistent/5_2200_`. The read then reached `/dev/zero`, where `t_len` and the CRC are both zero, and returned:

```text
ERROR: type with OID 2139062143 does not exist
```

The following `SELECT 42` succeeded.

## Memory-safety path

`ErrorLogRead()` accepts the zero length, allocates only `HEAPTUPLESIZE + 0`, and sets `tuple->t_data` to the end of that allocation (`src/backend/cdb/cdbsreh.c:530-540`). The zero-length payload read succeeds because `fread(..., 0)` returns zero. The zero CRC matches the CRC of an empty payload. `ReadValidErrorLogDatum()` then calls `HeapTupleHeaderSetTypMod()` and returns the tuple (`src/backend/cdb/cdbsreh.c:614-624`), writing through a tuple-header pointer outside the requested allocation. The executor subsequently interprets bytes beyond that allocation as a tuple header, producing the invalid type OID above.

## Fix and validation

`ErrorLogRead()` now rejects tuple lengths smaller than `HeapTupleHeaderData`
and lengths that would make `HEAPTUPLESIZE + t_len` exceed `MaxAllocSize`,
before allocating or setting `t_data`. The reject path logs the invalid length
and returns EOF to the SRF.

The focused repro was rerun on a disposable copy using the patched branch
backend as an ordinary SQL role. `gp_read_persistent_error_log()` returned an
empty set, logged `invalid tuple length 0 in error log`, and the following
`SELECT 42` succeeded. The changed backend and `cdbsreh.o` built successfully.
A regression case was added to `src/test/regress/sql/db_size_functions.sql`.
`make -C src/test/regress check TESTS=db_size_functions` stopped before running
tests because the local `pg_regress` and `gpdiff.pl` build versions differ.

## Scope and limitation

This verifies SQL reachability and malformed-tuple memory access for an unprivileged role. The vulnerable behavior was an ERROR rather than a process crash, so this is a memory-safety finding but not a confirmed SQL-reachable segfault.

The OOB in `ErrorLogRead()` is the same code site already described as conditional in `cdb-sql-entrypoints-negative-review.md`. The new evidence here is the SQL reachability through directory-table path creation; this is not an independent root cause and should not be counted as one of the 30 distinct new issues.
