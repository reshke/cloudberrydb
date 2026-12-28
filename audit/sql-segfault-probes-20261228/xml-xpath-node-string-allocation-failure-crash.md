# XML XPath node string allocation failure — SQL-reachable crash

## Source path

`src/backend/utils/adt/xml.c:4208` stores the result of
`xmlXPathCastNodeToString(cur)` without checking it for NULL, then passes it
to `escape_xml()` at line 4212. `escape_xml()` dereferences its argument in
the loop condition at line 2695. A NULL return therefore gives a direct
SIGSEGV.

The SQL path is `xpath_internal()` → `xml_xpathobjtoxmlarray()` →
`xml_xmlnodetoxmltype()`. A text node selected by `xpath('/x/text()', ...)`
uses the unchecked cast. `xmltable` node-set columns also call
`xml_xmlnodetoxmltype()`.

Under ordinary memory pressure, the unchecked conversion can also leave
`xmlerrcxt->err_occurred` set. `xpath_internal()` then takes its normal cleanup
path and calls `pg_xml_done(xmlerrcxt, false)` at line 4513. Its assertion at
line 1283 aborts when an XML error is still pending. The natural failure below
reached that assertion; a deterministic test-only NULL return reached the
direct `escape_xml()` SIGSEGV.

## SQL and runtime

Runtime: Cloudberry `3.0.0-devel+dev.9557.g95bc745b0c5`, built with
`USE_LIBXML`. The existing XML depth probe records that `xml.c` and
`pg_proc.dat` are identical between that tested revision and rollup HEAD
`f15d57f4dffd3ff12288bcc6e9a9e2cf20a40bc9`.

The disposable utility database used a 4,194,311-byte XML value. Provisioning
and query:

```sql
-- DBA setup in the disposable test database.
CREATE ROLE xmlhunt_oom_20261228 NOSUPERUSER NOLOGIN;
CREATE TABLE xml_oom_input_random(x xml);
INSERT INTO xml_oom_input_random
SELECT ('<x>' || string_agg(md5(g::text), '') || '</x>')::xml
FROM generate_series(1, 131072) AS g;
GRANT SELECT ON xml_oom_input_random TO xmlhunt_oom_20261228;

-- Run as the effective non-superuser role.
SET ROLE xmlhunt_oom_20261228;
SELECT xpath('/x/text()', x) FROM xml_oom_input_random;
```

The SQL completed normally without the memory limit (`xpath(...) IS NOT NULL`
returned true). `xmlhunt_oom_20261228` is `NOSUPERUSER`; the successful
`SET ROLE` followed by the SELECT establishes that the built-in function is
callable by this role.

## Natural allocation-pressure crash

The backend was started in single-user mode with no allocator interposer. Its
`VmSize` was 378,384 KiB. `RLIMIT_AS` was set on that process alone to 402,960
KiB (24 MiB headroom), then the role and SQL above were run. The backend
terminated with SIGABRT (exit 134) at the `pg_xml_done()` assertion:
`Unexpected internal error ("!errcxt->err_occurred || isError", File:
"xml.c", Line: 1283)`. This
preload was present only to supply the sandbox process's missing passwd/NSS
entry; it does not wrap allocation functions.

The server's captured stack was:

```text
1    postgres errstart + 0x292
2    postgres ExceptionalCondition + 0x7f
3    postgres pg_xml_done + 0xb0                 xml.c:1272 (assert at 1283)
4    postgres xpath_internal                     xml.c:4514 (addr2line)
5    postgres xpath + 0x62                       xml.c:4536 (addr2line)
6    postgres ExecInterpExpr                     execExprInterp.c:771 (addr2line)
7    postgres ExecScan + 0x4ca
8    postgres ExecProcNodeGPDB                   execProcnode.c:672 (addr2line)
9    postgres ExecProcNode                       executor.h:305 (addr2line)
10   postgres standard_ExecutorRun + 0x254
```

After the backend stopped, a fresh single-user invocation recovered the
database and `SELECT 42` returned 42.

## Direct NULL-return reproduction

A test-only `LD_PRELOAD` interposer forced
`xmlXPathCastNodeToString()` to return NULL. With the same XML node selected
under `SET ROLE xmlhunt_oom_20261228`,
`SELECT xpath('/x/text()', '<x>hello</x>'::xml);` terminated with SIGSEGV and
exit 139. Without the interposer it returned `{hello}`.

`gdb` could not trace the inferior because ptrace is denied in this sandbox.
Core-dump collection was rejected by the automatic review because the
filesystem had about 2.3 GB free and the proposed run could create a large
core. The natural OOM run's built-in stack above was captured without either
mechanism.

## Disposition

This is one confirmed SQL-reachable backend crash under allocation pressure:
natural OOM produced SIGABRT at the unchecked XML error-state cleanup, and a
NULL cast return produced SIGSEGV at `escape_xml()`. The natural OOM run did
not produce SIGSEGV, so this is counted as a SQL-reachable crash finding, not
as a natural signal-11 reproduction.

## Fix and verification (2026-12-28)

The rollup now checks the result and libxml error flag after
`xmlXPathCastNodeToString()` before calling `escape_xml()`. A failed cast is
reported as SQLSTATE `53200` inside `xpath_internal()`'s existing `PG_TRY`, so
the error cleanup calls `pg_xml_done(..., true)` instead of reaching the
normal-exit assertion. The XMLTABLE result conversion also checks for a NULL
converted string or pending libxml error before passing the value to the SQL
type input function.

Rebuilt and installed with `--with-libxml --with-libcurl`; active source and
installed backend SHA-256 both equal
`25dc614dfb0d82f2b76138117e44afa5423cb3db0ae2dd3ee60822550ea7f5f7`.

- Deterministic test interposer made node, node-set, boolean, and number XPath
  string conversions return NULL. `xpath()` and all three XMLTABLE paths
  returned SQLSTATE `53200`; each following `SELECT 42` returned 42 and the
  backend exited 0 without SIGSEGV or assertion failure. The harness is
  `xml-cast-null-interposer.c` with SQL in `xml-cast-null-probes.sql`.
- Ordinary XPath and XMLTABLE conversions returned `hello`, `true`, and `123`
  with no SQL errors.
- Recreated the 4,194,311-byte XML fixture and reran the non-superuser-role
  query with an address-space limit set to 24 MiB above the measured backend
  size (`VmSize` 282,480 KiB; `RLIMIT_AS` 307,056 KiB). It returned catchable
  SQLSTATE `53200` (`out of memory`), the following `SELECT 42` returned 42,
  and the backend exited 0 with no assertion or signal-11 marker.

The finding is fixed in the active rollup worktree; the change is not yet
committed.
