# SQL-reachable bitset overrun in special TASK schedules

## Finding

`CREATE TASK ... SCHEDULE '@hourly'` reaches `parse_cron_entry()` as a normal
database user with `CREATE` privilege. The special-schedule branches passed the
bit count as `bit_nset()`'s inclusive last-bit index. For example,
`HOUR_COUNT` is 24 and `e->hour` is a three-byte bit array for bits 0 through
23, but the old `@hourly` call passed 24. The macro then writes
`e->hour[_bit_byte(24)]`, one byte beyond the `hour` field and into the
following `dom` field. The `@yearly`, `@monthly`, `@daily`/`@midnight`, and
`@hourly` paths also passed `DOW_COUNT` (8) to the one-byte `dow` field,
writing into `flags`.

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
DROP TASK task_hourly_schedule;
RESET ROLE;
```

The source path is `ScheduleCronJob()` → `ParseSchedule()` →
`parse_cron_entry()` in `src/backend/task/job_metadata.c` and
`src/backend/task/entry.c`.

## Fix

All full-range `bit_nset()` calls in the special-schedule branches now pass
`*_COUNT - 1`, matching the macro's inclusive stop argument. A regression case
creates and drops an `@hourly` task as the non-superuser test role.

## Validation

- `make -C src/backend -j4 postgres` completed successfully.
- `git diff --check` passed.
- Runtime SQL execution was attempted against the disposable `/tmp` lab, but
  startup was blocked by a pre-existing shared-memory key (`57356`) that is
  not visible in this sandbox's `ipcs` output. The regression test has not
  been run in `pg_regress`.
