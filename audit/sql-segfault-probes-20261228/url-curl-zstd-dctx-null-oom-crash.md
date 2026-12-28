# URL ZSTD context allocation failure — SQL-reachable crash candidate

## Source path

`src/backend/access/external/url_curl.c:442-443` handles an HTTP
`X-GP-ZSTD: 1` header by assigning the result of `ZSTD_createDCtx()` and
immediately passing it to `ZSTD_initDStream()` without checking for NULL.
The header is controlled by the remote endpoint of a readable external web
table. `destroy_curlhandle()` frees only the current `zstd_dctx` pointer;
repeated ZSTD headers overwrite it and leak each earlier context.

## SQL and HTTP reproducer

The test ran on a disposable two-primary cluster with the libcurl/ZSTD build.
The HTTP response carried `X-GP-PROTO: 1`, `X-GP-ZSTD: 1`, and a zero-length
GP_PROTO1 `D` frame. SQL executed:

```sql
CREATE SCHEMA sqlhunt_zstd_null_20261228;
CREATE READABLE EXTERNAL WEB TABLE sqlhunt_zstd_null_20261228.t(v text)
  LOCATION ('http://127.0.0.1:57313/frame') FORMAT 'text';
SELECT count(*) FROM sqlhunt_zstd_null_20261228.t;
```

For deterministic fault injection, a test-only `LD_PRELOAD` wrapper allowed
the first `ZSTD_createDCtx()` (the dispatch decoder) and returned NULL from the
second call (the URL decoder). The external-table SELECT then crashed segment
0 with signal 11. GDB confirmed `url->zstd == 1` and
`url->curl->zstd_dctx == NULL` at `header_callback()` line 443.

```text
Program terminated with signal SIGSEGV, Segmentation fault.
#4  ZSTD_DCtx_reset () from libzstd.so.1
#5  ZSTD_initDStream () from libzstd.so.1
#6  header_callback (...) at url_curl.c:443
#12 fill_buffer (...) at url_curl.c:895
#13 multi_perform_work (...) at url_curl.c:720
#15 url_curl_fopen (...) at url_curl.c:1516
#17 open_external_readable_source (...) at extaccess.c:1380
#19 exttable_IterateForeignScan (...) at gp_exttable_fdw.c:645
```

The QE log recorded `PANIC: Unexpected internal error: Segment process received
signal SIGSEGV`; the QD reported that segment 0's server connection closed.

## Scope still being checked

This establishes the crash when `ZSTD_createDCtx()` fails, but the first run
used fault injection. The duplicate-header context leak is a plausible way for
a SQL-selected endpoint to increase memory use and reach allocation failure;
that path still needs a normal-allocation runtime check before counting this
as a finding.

## Normal-allocation duplicate-header check (2026-12-28)

On the same non-injected two-primary MPP install, a local HTTP endpoint returned
one `X-GP-PROTO: 1` header, 6,000 separate `X-GP-ZSTD: 1` headers, and a
5-byte empty GP_PROTO1 frame. The response headers total about 78 KiB, below
the usual 100 KiB curl header limit. A normal `SELECT count(*) FROM` the
readable external web table completed with `0`; the server logged one GET.

To measure the executor while the scan was active, the endpoint sent headers,
waited 10 seconds, then sent the body. During that delay the segment-0 QE
process reached 258,652 KiB RSS (the ordinary segment processes were about
86 MiB postmasters and 10–15 MiB workers); the other segment worker was
26,496 KiB. This confirms substantial SQL-triggerable per-scan memory pressure
without an allocator failure. The request completed normally. Repeated scans
in one long-lived QD connection did not grow the QD backend's RSS/VSZ, because
the external scan runs in transient segment workers.

At the time of this normal-allocation check, the SQL-driven allocation
failure remained unconfirmed and the SIGSEGV was reproducible only with the
test-only allocator-failure interposer. The final validation below supersedes
that interim status.

## Final validation: ordinary SQL allocation failure (2026-12-28)

The candidate is now confirmed without allocator fault injection. The runtime
was Cloudberry `3.0.0-devel+dev.9557.g95bc745b0c5`, built with both `USE_CURL`
and `USE_ZSTD`; its `src/backend/access/external/url_curl.c` is byte-for-byte
identical to the active rollup source (SHA-256
`5a2823158a417b475cbc2c6b480ed30abe1d668e0b80a8d7637b45cad3b42798`).

The request was run under an effective non-superuser role. The test role was
`NOSUPERUSER NOCREATEDB NOCREATEROLE` and had only
`CREATEEXTTABLE(protocol='http', type='readable')` plus ownership of its
schema. `CREATE READABLE EXTERNAL WEB TABLE` succeeded under `SET ROLE` and
`pg_roles.rolsuper` was `false`.

The role and table setup was:

```sql
-- DBA provisioning in the disposable cluster.
CREATE ROLE sqlhunt_rlimit_user_20261228
  NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE SCHEMA sqlhunt_rlimit_user_20261228
  AUTHORIZATION sqlhunt_rlimit_user_20261228;
ALTER ROLE sqlhunt_rlimit_user_20261228
  CREATEEXTTABLE(protocol='http', type='readable');

-- Run as the effective non-superuser role.
SET ROLE sqlhunt_rlimit_user_20261228;
CREATE READABLE EXTERNAL WEB TABLE sqlhunt_rlimit_user_20261228.t(v text)
  LOCATION ('http://127.0.0.1:57314/frame') FORMAT 'text';
SELECT count(*) FROM sqlhunt_rlimit_user_20261228.t;
```

The loopback HTTP endpoint first sent `X-GP-PROTO: 1` and paused before the
remaining headers. While the QE was paused, its `VmSize` was 492,432 KiB. I
set `RLIMIT_AS` to 512,638,976 bytes (8 MiB above that measured address space)
for that QE process alone, then let the endpoint send 6,000
`X-GP-ZSTD: 1` headers followed by an empty GP_PROTO1 `D` frame. No allocator
fault-injection wrapper was loaded in the QE; the cluster's existing preload
shim only supplies the missing passwd/NSS entry for its process UID.

The segment logged signal 11 for this statement. The natural-failure stack
resolves frame 6 to `header_callback` at `url_curl.c:443`; the top frames were:

```text
4    libzstd.so.1 ZSTD_DCtx_reset + 0x1b
5    libzstd.so.1 ZSTD_initDStream + 0x1a
6    postgres header_callback at src/backend/access/external/url_curl.c:443
7-11 libcurl.so.4 header processing and curl_multi_perform
13   postgres url_curl_fopen + 0xaa3
17   postgres ExecScan + 0x23a
25   postgres standard_ExecutorRun + 0x7ec
```

The segment postmaster logged `server process (PID 310279) was terminated by
signal 11: Segmentation fault`, then reinitialized its processes. A following
`SELECT 42` returned `42`. This is one confirmed additional SQL-reachable
SIGSEGV for builds with HTTP external-table and ZSTD support, available to
roles granted readable HTTP external-table creation. It requires allocation
failure; the 6,000-header normal-allocation run previously recorded above
completed but reached 258,652 KiB RSS in the QE.

## Fix and post-fix regression (2026-12-28)

The rollup fix now reuses the existing ZSTD decompression context when repeated
`X-GP-ZSTD: 1` headers arrive, reports an out-of-memory error if context
creation fails, and checks the result of `ZSTD_initDStream()` before using it.
This also removes the repeated-header context leak.

After rebuilding and installing the patched source with `USE_CURL` and
`USE_ZSTD`, I restarted the disposable three-primary cluster and ran the same
HTTP fixture with 6,000 repeated `X-GP-ZSTD: 1` headers and an empty GP_PROTO1
`D` frame. `SELECT count(*) FROM url_zstd_repeat_fix_20261228.t` returned `0`,
and the subsequent `SELECT 42` returned `42`. This verifies the repeated-header
path completes and the cluster remains responsive after the fix.
