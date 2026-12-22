# SQL-reachable bitset overrun in special TASK schedules

## Finding

`CREATE TASK` reaches `parse_cron_entry()` as a normal database user with
`CREATE` privilege. Both the special-schedule branches and `get_list()` passed
the bit count as an inclusive last-bit index. For example,
`HOUR_COUNT` is 24 and `e->hour` is a three-byte bit array for bits 0 through
23, but the old `@hourly` call passed 24. The macro then writes
`e->hour[_bit_byte(24)]`, one byte beyond the `hour` field and into the
following `dom` field. The `@yearly`, `@monthly`, `@daily`/`@midnight`, and
`@hourly` paths also passed `DOW_COUNT` (8) to the one-byte `dow` field,
writing into `flags`. In ordinary cron schedules, `get_list()` passed
`high-low+1` to `bit_nclear()`. For the 0-based weekday bitset this writes into
`flags` and can clear `DOM_STAR` before the schedule is stored.

This is a SQL-reachable out-of-bounds field write. No SIGSEGV or security
impact beyond the invalid write has been demonstrated, so it is recorded as a
memory-safety bug and is not counted as a confirmed SQL-reachable segfault.

## Reproducer

The regression path exercises it as an ordinary role with database `CREATE`:

```sql
CREATE ROLE task_create_test;
GRANT CREATE ON DATABASE regression TO task_create_test;
SET ROLE task_create_test;
CREATE TASK task_hourly_schedule SCHEDULE '@hourly' AS 'SELECT 1';
CREATE TASK task_weekly_schedule SCHEDULE '0 0 * * 1' AS 'SELECT 1';
DROP TASK task_hourly_schedule;
RESET ROLE;
```

The source path is `ScheduleCronJob()` → `ParseSchedule()` →
`parse_cron_entry()` in `src/backend/task/job_metadata.c` and
`src/backend/task/entry.c`.

## Fix

Full-range `bit_nset()` calls in the special-schedule branches now pass
`*_COUNT - 1`, and `get_list()` passes `high - low` to `bit_nclear()`, matching
the macros' inclusive stop arguments. Regression cases create and drop `@hourly`
and weekday tasks as the non-superuser test role.

## Validation

- `make -C src/backend -j4 postgres` completed successfully.
- `git diff --check` passed.
- The regression test has not run. `pg_regress` first had a stale helper-version
  mismatch; after regenerating the local build metadata and rebuilding the
  driver, `make -C src/test/regress check TESTS=task` stopped before the test
  because it connected to `/var/run/postgresql/.s.PGSQL.5432` and the `reshke`
  role does not exist there. The separate `/tmp` lab also has a pre-existing
  shared-memory key (`57356`) that is not visible in this sandbox's `ipcs`
  output.
