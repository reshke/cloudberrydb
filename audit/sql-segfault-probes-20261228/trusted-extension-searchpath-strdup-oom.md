# Trusted CREATE EXTENSION dereferences a failed search_path strdup

## Status

Confirmed SQL-reachable coordinator SIGSEGV with a one-shot allocator fault
injection. An ordinary login role with `CREATE` privilege on its database
installed a trusted extension, then crashed the coordinator while installing a
second trusted extension when `strdup()` of the current search path returned
NULL. The failure was injected; natural memory exhaustion was not required or
tested.

The active rollup fix removes the unnecessary libc `strdup()` and uses the
stable GUC value directly; `SplitGUCList()` still receives its own `pstrdup()`
copy, whose allocation failure follows PostgreSQL's normal `ERROR` path.

## Reachability and cause

`src/backend/commands/extension.c` enters the affected block when
`Gp_role == GP_ROLE_DISPATCH`. `extension_is_trusted()` permits a non-superuser
with database `CREATE` privilege to install an extension whose control file
sets `trusted = true`. In that path, the old code called
`strdup(GetConfigOption("search_path", false, true))` and passed its unchecked
result to `pstrdup()`. With `strdup()` returning NULL, `pstrdup()` dereferenced
NULL.

Runtime used the isolated three-primary fixture at port 62000. The SQL session
showed `gp_role = dispatch` and `search_path = "$user", public`. The effective
user `cbextoom_1228` was `NOSUPERUSER`, had `CREATE` on its database, and
successfully installed trusted `btree_gin` before the crash attempt.

## SQL reproducer

Setup as a superuser in the test cluster:

```sql
CREATE ROLE cbextoom_1228 LOGIN NOSUPERUSER;
CREATE DATABASE cbextoom_1228;
GRANT CREATE ON DATABASE cbextoom_1228 TO cbextoom_1228;
```

Then, as `cbextoom_1228` in that database, with a one-shot preload shim armed
to return NULL only for `strdup("\"$user\", public")`:

```sql
CREATE EXTENSION btree_gin;
CREATE EXTENSION citext;
```

The first trusted extension creation completed. The second query crashed the
coordinator at the unchecked search-path copy.

## Runtime log and stack

The coordinator log recorded:

```text
forced strdup(search_path) failure
PANIC: Unexpected internal error: Master process received signal SIGSEGV
1 StandardHandlerForSigillSigsegvSigbus_OnMainThread
2 <symbol not found>
3 libc.so.6
4 pstrdup
5 <symbol not found>
6 <symbol not found>
7 CreateExtension
8 <symbol not found>
9 standard_ProcessUtility
10 ProcessUtility
11 <symbol not found>
12 <symbol not found>
13 PortalRun
14 exec_simple_query
15 PostgresMain
server process ... was terminated by signal 11: Segmentation fault
Failed process was running: CREATE EXTENSION citext;
```

## Fix verification

After the fix, the backend was rebuilt and the same SQL was run with the
`strdup("\"$user\", public")` fault marker armed. `CREATE EXTENSION citext`
completed, followed by `SELECT 42`; the coordinator log contained no injected
failure record. `git diff --check` passed.
