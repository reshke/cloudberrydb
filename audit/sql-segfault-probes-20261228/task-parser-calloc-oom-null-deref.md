# CREATE TASK schedule parser dereferences a failed calloc — SQL SIGSEGV with allocation fault injection

## Status

An ordinary login role with `CREATE` privilege on the database can reach the
unchecked allocation through `CREATE TASK`. A one-shot allocator fault
injection for `calloc(56, 1)` caused a real backend `SIGSEGV` in
`parse_cron_entry()`. The schedule itself is valid. The failure was injected;
this pass did not reproduce it from naturally exhausted memory. The active
rollup now converts allocation failure to SQLSTATE `53200` in both cron and
interval schedule allocation paths.

## Root cause and reachability

`src/backend/task/entry.c:75` initializes `entry *e` with
`calloc(sizeof(entry), sizeof(char))`. The current binary confirms
`sizeof(entry) == 56`. There is no NULL check before schedule parsing. A valid
schedule such as `'* * * * *'` proceeds to dereference `e->flags` at the
`MIN_STAR` handling (or to pass `e->minute` into `get_list()` for a numeric
schedule).

The SQL route is `CREATE TASK` → `DefineTask()` → `ScheduleCronJob()` →
`ParseSchedule()` → `parse_cron_entry()`. Runtime verification used
`cbprobe`, with `rolsuper = false`, `rolcanlogin = true`, and `CREATE` granted
on the database. A normal `CREATE TASK` by that role succeeded and inserted a
row in `pg_task`.

## SQL reproducer

Run the setup as a superuser in a test database, then execute the final
`CREATE TASK` with the allocation-failure shim enabled:

```sql
CREATE ROLE cbprobe LOGIN NOSUPERUSER;
GRANT CREATE ON DATABASE postgres TO cbprobe;
SET ROLE cbprobe;
SELECT current_user;
CREATE TASK task_probe_oom_crash SCHEDULE '* * * * *' AS 'SELECT 1';
```

The tested backend printed `current_user = cbprobe`, then the injected
`calloc(56, 1)` failure, and exited with status 139.

## Runtime backtrace

The core file from the test single-user backend showed:

```text
#0  pthread_kill
#1  raise
#2  StandardHandlerForSigillSigsegvSigbus_OnMainThread
#3  CdbProgramErrorHandler
#4  <signal handler called>
#5  parse_cron_entry
#6  ParseSchedule
#7  ScheduleCronJob
#8  DefineTask
#9  ProcessUtilitySlow
#10 standard_ProcessUtility
#11 ProcessUtility
#12 PortalRunUtility
#13 PortalRunMulti
#14 PortalRun
#15 exec_simple_query
```

Fault injection returned NULL once for the exact `calloc(56, 1)` call from
`parse_cron_entry()`. Before the fix, the normal source path did not check this
allocation before use.

## Fix verification

`parse_cron_entry()` and the interval branch in `ParseSchedule()` now check
their `calloc()` result and raise `ERRCODE_OUT_OF_MEMORY` before dereferencing
it. Rebuilt with `make -C src/backend -j4 postgres`. On the rebuilt binary,
the same SQL by `cbprobe` with the exact `calloc(56, 1)` failure returned:

```text
ERROR 53200: out of memory
Failed on request of size 56.
```

The single-user backend remained alive and accepted the follow-up `SELECT 42`.
