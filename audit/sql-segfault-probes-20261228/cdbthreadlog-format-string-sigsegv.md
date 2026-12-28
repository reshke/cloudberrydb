# Interconnect thread logger format-string SIGSEGV

## Finding

`write_log()` builds `logprefix` by concatenating `MyProcPort->user_name`,
`MyProcPort->database_name`, and the literal `fmt`, then passes that complete
string as the format argument to `vfprintf()` (`src/backend/cdb/cdbthreadlog.c:146-198`).
Database and role identifiers may contain `%`. A percent conversion in the
database name therefore consumes the varargs belonging to the later log
message. In the reproducer, `%s` consumes the integer `read_count` argument
from the interconnect receive log and makes `vfprintf()` dereference it as a
pointer.

Startup processing truncates names at `NAMEDATALEN`, but keeps a short `%s`
identifier unchanged (`src/backend/postmaster/postmaster.c:2751-2758`).
`rxThreadFunc()` logs each incoming packet at DEBUG5
(`contrib/interconnect/udp/ic_udpifc.c:7441-7442`).

## SQL reproduction

The logger path requires text logging. In the test cluster, `gp_log_format`
was changed with `gpconfig -c gp_log_format -v text` and the cluster was
restarted. `logging_collector` remained on. The login used below was the
cluster owner because `log_min_messages` is SUSET.

```sql
CREATE DATABASE "fmtcrash_20261228_%s";
\connect "fmtcrash_20261228_%s"
SET log_min_messages = debug5;
SELECT * FROM gp_dist_random('gp_id') LIMIT 1;
```

The final statement terminated the coordinator backend with SIGSEGV. The
same query with `gp_log_format=csv` returned one row and a following
`SELECT 42` succeeded. The cluster setting was restored to CSV, the temporary
database was dropped, and the cluster was stopped after the probe.

## Verbatim server log

```text
2026-12-28 06:56:47.988    MSK [1420307] LOG:  server process (PID 1431262) was terminated by signal 11: Segmentation fault
2026-12-28 06:56:47.988    MSK [1420307]         DETAIL:  Failed process was running: SET log_min_messages=debug5; SELECT * FROM gp_dist_random('gp_id') LIMIT 1;
```

## Verbatim GDB backtrace

```text
Thread 2 "postgres" received signal SIGSEGV, Segmentation fault.
[Switching to Thread 0x7fe9a91a36c0 (LWP 1465343)]
0x00007fe9b7764c5c in ?? () from /lib/x86_64-linux-gnu/libc.so.6
#0  0x00007fe9b7764c5c in ?? () from /lib/x86_64-linux-gnu/libc.so.6
#1  0x0000561a0bdc39b3 in dopr.constprop ()
#2  0x0000561a0bdc4d01 in pg_vfprintf ()
#3  0x0000561a0ba51f31 in write_log ()
#4  0x00007fe9b42ce196 in rxThreadFunc ()
   from /tmp/cb-sql-segfault-updated-install/lib/postgresql/interconnect.so
#5  0x00007fe9b7665b64 in ?? () from /lib/x86_64-linux-gnu/libc.so.6
#6  0x00007fe9b76f2e8c in ?? () from /lib/x86_64-linux-gnu/libc.so.6
```

The tested backend SHA-256 was
`dca978c8fea18360262f5fcbdbd42ddf3de9afbdc9a40dd80b1ab2df9fe2cf98`.
The crash is confirmed, but the reproduced trigger requires administrator
configuration: text logging plus DEBUG5 server logging.

## Fix and post-fix verification

`write_log()` now writes the prefix with `fputs()` and formats only the
constant call-site `fmt` with the original `va_list`. The Windows service path
formats the message separately and appends the prefix as data. This prevents
database or role names from being interpreted as conversion directives.

The changed `cdbthreadlog.c` object and backend linked successfully. With the
rebuilt backend, text logging, and `log_min_messages=debug5`, the same database
name and `gp_dist_random('gp_id')` query returned one row; a subsequent
`SELECT 42` succeeded. The text log preserved the identifier literally as
`fmtcrash_20261228_%s_patched` and logged `received inbound len 176` normally.
The temporary database was dropped. This run used the local 3-primary cluster
and verifies the exact crash path after the fix.
