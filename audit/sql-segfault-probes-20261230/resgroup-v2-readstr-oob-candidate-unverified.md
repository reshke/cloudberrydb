# Resource-group cgroup-v2 string overread — source issue fixed, runtime unavailable

Source review found two unterminated-string reads in the cgroup-v2 CPU status
path. `readStr()` reads into a 1024-byte automatic array, ignores
`readData()`'s byte count, and passes that array to `strlcpy()` without adding
a terminator. Also, `getcpuusage_v2()` copies the matched digits into a
128-byte `result` array without terminating it before calling `atoll()`. The
first call can scan uninitialized stack bytes and past the local array; the
second can scan past `result` while looking for NUL.

The entry point is non-strict and has no explicit ACL in `pg_proc.dat`:

```sql
SELECT *
FROM pg_catalog.pg_resgroup_get_status(NULL::oid)
  AS s(groupid oid, num_running int, num_queueing int,
       num_queued bigint, num_executed bigint,
       total_queue_duration interval, cpu_usage json, memory_usage json);
```

The function has no explicit `proacl` entry in `pg_proc.dat`, so its default
EXECUTE grant is PUBLIC. When resource groups are active, it enumerates groups
and calls the configured cgroup CPU reader. This establishes a SQL-reachable
source path on Linux cgroup-v2 deployments, but not a repeatable SIGSEGV.

## Fix and validation

`readStr()` now reserves one byte and terminates the bytes returned by
`readData()`. `getcpuusage_v2()` now checks the regex result, bounds the digit
length, and terminates `result` before `atoll()`.

The changed objects compiled successfully with:

```text
make -C src/backend/utils/resgroup cgroup.o cgroup-ops-linux-v2.o
```

The available host is cgroup v1 and the disposable cluster is stopped, so the
SQL path could not be exercised here. This is recorded as a source-confirmed
memory-safety defect with a fix, but it is not counted as a confirmed
SQL-reachable SIGSEGV finding.

## Runtime check on 2026-12-30

On the earlier two-primary MPP cluster, `SHOW gp_resource_manager` returned
`queue`. `SELECT * FROM pg_catalog.pg_resgroup_get_status(NULL::oid)` returned
zero rows, and the following `SELECT 42` succeeded. This did not enter the
cgroup-v2 `getcpuusage_v2()` path.
