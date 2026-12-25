# SQL-reachable `url_curl.c` negative-length copy after ZSTD trailer

## Result

Confirmed an independent memory-corruption crash in the GP_PROTO1 HTTP/ZSTD
read path on a one-segment Cloudberry cluster. The standalone fix is in this
branch. The reproducer fixture is retained below; it is not wired into
pg_regress because it needs a local HTTP server that sends a trailer mid-block.

The SQL entry point is a `SELECT` from a readable HTTP external web table. A
role allowed to create such a table can point it at the fixture below; an
ordinary role with `SELECT` on an existing table can trigger the read. The
fixture is deliberately malformed: its GP_PROTO1 `D` header advertises 1000
uncompressed bytes, while the ZSTD frame expands to 300000 bytes.

## Source trace

In `src/backend/access/external/url_curl.c`, `gp_proto1_read()` records the
`D` header length in `file->block.datalen` (around line 1847). The ZSTD path
does not clamp `bufsz` to that value before decoding (lines 1873-1878 and
1909-1940). Each decoded chunk is subtracted from `block.datalen` at line
1951, so the malformed frame makes it negative.

The fixture then sends an HTTP trailer `X-GP-ZSTD: 0`. `header_callback()`
accepts this value and turns off `file->zstd`. On the next `gp_proto1_read()`,
the plain-data branch clamps positive `bufsz` to the already negative
`block.datalen` (lines 1881-1888). With 37856 input bytes still buffered, the
`n > bufsz` clamp at lines 1906-1907 changes `n` to the negative datalen, and
the plain branch passes that value to `memcpy()` at line 1944. The negative
`int` length becomes a huge `size_t` and overwrites memory.

## Reproduction

Dedicated test cluster used: `/tmp/cb-url-zstd-sql-repro-runtime/datadirs`,
coordinator port 57300, segment port 57302. The tested binary identified as
Cloudberry `3.0.0-devel+dev.9550.g5e80742edd3`, built with assertions and
libcurl/ZSTD support. The root-owned cluster on port 56700 was not used.

Start `audit/sql-segfault-probes-20261225/fixtures/url-curl-zstd-trailer-mismatch.py`
(it listens on port 57311), then run:

```sql
DROP EXTERNAL TABLE IF EXISTS zstd_trailer_mismatch;
DROP ROLE IF EXISTS zstd_probe_creator;
CREATE ROLE zstd_probe_creator CREATEEXTTABLE(protocol='http', type='readable');
GRANT CREATE ON SCHEMA public TO zstd_probe_creator;
SET ROLE zstd_probe_creator;

CREATE READABLE EXTERNAL WEB TABLE zstd_trailer_mismatch(payload text)
LOCATION ('http://127.0.0.1:57311/zstd')
FORMAT 'text';

SELECT octet_length(payload) FROM zstd_trailer_mismatch;
RESET ROLE;
```

The fixture creates a deterministic 300000-byte lowercase ASCII input and a
178784-byte ZSTD frame. It sends `D + BE32(1000) + frame` in the first chunk,
waits one second, then sends a 65536-byte printable tail and an
`X-GP-ZSTD: 0` trailer. The response headers include `X-GP-PROTO: 1`,
`X-GP-ZSTD: 1`, chunked transfer encoding, and an announced trailer.

## Observed failure

The QE log recorded `block.datalen = -299000` before processing the trailer,
then `want = -326680` with `top - bot = 37856` after the mode switch. The
negative `want` confirms the plain branch was entered with negative
`block.datalen`. The query then logged:

```text
WARNING: problem in alloc set index info: detected write past chunk end
FATAL: Unexpected internal error (assert.c:46)
DETAIL: !HdrMaskIsExternal(chunk->hdrmask) || HdrMaskCheckMagic(chunk->hdrmask)
```

The QE postmaster recorded that the backend running the `SELECT` terminated
by signal 6 and restarted the segment. The available stack is the delayed
allocator corruption check, not the original `memcpy`:

```text
postgres errstart
postgres ExceptionalCondition
postgres AllocSetCheck
postgres MemoryContextCheck
postgres PostgresMain
postgres PostmasterMain
postgres main
```

This is a confirmed write-past-allocation crash, though the exact `memcpy`
frame was not captured because this run did not use ASAN.

## Patched verification

On 2026-12-26, the exact fixture and SQL were rerun with the patched
`url_curl.c` backend from this fix. The query ran as `zstd_probe_creator`
(`rolsuper = false`) and returned the catchable error:

```text
ERROR:  gpfdist error: compressed data exceeds advertised block length
```

The next `SELECT 42` returned 42. A segment-dispatched
`SELECT count(*) FROM gp_dist_random('pg_class')` returned 700, showing the QE
remained available after rejecting the malformed block.
