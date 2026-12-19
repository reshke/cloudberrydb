# Known upstream duplicate: extended statistics and a declined analyzer

## Classification

This confirmed crash is excluded from the new-finding count. PostgreSQL fixed
the same `lookup_var_attr_stats()` NULL dereference in commit
[`04745ba9c72ee99bc284f9d690fb3c631f7574f5`](https://git.postgresql.org/pg/commitdiff/04745ba9c72ee99bc284f9d690fb3c631f7574f5)
on 2026-03-02. PostgreSQL later fixed related unchecked `examine_expression()`
results in `make_build_data()` and `build_expr_data()` in
[`8b517a30c832d2614d00e1dbe53fe06216adf548`](https://git.postgresql.org/pg/commitdiff/8b517a30c832d2614d00e1dbe53fe06216adf548),
reported as [BUG #19763](https://www.postgresql.org/message-id/19763-14da3f96c02f07e8%40postgresql.org).

Cloudberry's copy of this code still reproduced the first upstream issue. This
branch now handles declined analyzers in `lookup_var_attr_stats()`,
`make_build_data()`, and `build_expr_data()`, corresponding to both upstream
fixes.

## Result

Confirmed SQL-reachable SIGSEGV in the core extended-statistics path. A test
base type whose `typanalyze` callback returns `false` makes
`examine_attribute()` return `NULL`. `lookup_var_attr_stats()` used that value
without checking it before assigning `tupDesc`. `ANALYZE` crashed the backend;
the postmaster terminated other server processes and performed crash recovery.

The repro needs a superuser-installed C base type (`CREATE TYPE` for a base
type is superuser-only). This is a server crash bug, not an unprivileged SQL
privilege-escalation claim. It models a valid type analyzer declining to
provide statistics.

## Reproduction

Build and install the helper shared library:

```sh
gcc -fPIC -shared -I/path/to/cloudberry/src/include false_type.c \\
  -o /path/to/cloudberry/lib/postgresql/false_type.so
```

Run `repro.sql` as a superuser. On the unpatched server,
`ANALYZE public.extstat_null_analyze` terminates its backend with SIGSEGV.
The report was reproduced twice against the unpatched build.

## Source path

`examine_attribute()` explicitly returns `NULL` when the type's `typanalyze`
callback returns false (`src/backend/statistics/extended_stats.c`, lines
609–620 before this fix). In `lookup_var_attr_stats()`, the expression branch
then dereferenced that pointer at the assignment to `stats[i]->tupDesc` (line
793 before this fix). The crash stack reports the return site in
`BuildRelationExtStatistics`; resolving the caller's return address with
`addr2line` maps the faulting frame to `lookup_var_attr_stats:793`.

The fix checks each `examine_attribute()` / `examine_expression()` result,
frees the corresponding temporary array, and uses the existing warning-and-
skip behavior in `BuildRelationExtStatistics()`.

## Verbatim server trace before the fix

```text
PANIC: Unexpected internal error: Segment process received signal SIGSEGV
1    0x55fdccde7010 postgres gp_backtrace + 0x50
2    0x55fdccde72e5 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x175
3    0x7fa8bd8ef330 libc.so.6 <symbol not found> + 0xbd8ef330
4    0x55fdcc64c258 postgres <symbol not found> + 0xcc64c258
5    0x55fdccbe46be postgres BuildRelationExtStatistics + 0x20e
6    0x55fdcc8b0559 postgres <symbol not found> + 0xcc8b0559
7    0x55fdcc8b36e4 postgres analyze_rel + 0x404
8    0x55fdcc954a16 postgres vacuum + 0x586
9    0x55fdcc955910 postgres ExecVacuum + 0x460
10   0x55fdccc4aa35 postgres standard_ProcessUtility + 0x645
11   0x55fdccc4b325 postgres ProcessUtility + 0x185
12   0x55fdccc48413 postgres <symbol not found> + 0xccc48413
13   0x55fdccc48686 postgres <symbol not found> + 0xccc48686
14   0x55fdccc48e53 postgres PortalRun + 0x1a3
15   0x55fdccc414b0 postgres exec_simple_query + 0x730
16   0x55fdccc46372 postgres PostgresMain + 0x2402
17   0x55fdccb7c43b postgres <symbol not found> + 0xccb7c43b
18   0x55fdccb7d4bf postgres PostmasterMain + 0xfbf
19   0x55fdcc6c8b68 postgres main + 0x5d8
20   0x7fa8bd8d41ca libc.so.6 <symbol not found> + 0xbd8d41ca
21   0x7fa8bd8d428b libc.so.6 __libc_start_main + 0x8b
22   0x55fdcc6cdf45 postgres _start + 0x25
```

The server log also recorded:

```text
server process (PID 2571161) was terminated by signal 11: Segmentation fault
Failed process was running: ANALYZE public.extstat_null_analyze
```

## Verification after the fix

Rebuilt and installed the debug/assert backend and exercised three analyzer
decline points on a disposable cluster: `lookup_var_attr_stats()` with an
always-false callback, then `make_build_data()` and `build_expr_data()` with a
callback configured to decline on successive calls. Each `ANALYZE` returned
with the existing warning that the statistics object could not be computed;
the same connection accepted `SELECT 42` after every run.
