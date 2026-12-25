# Truncated GP_PROTO1 line-number frame

An ordinary role with `CREATEEXTTABLE(protocol='http', type='readable')` can
create and scan the external web table in `repro.sql`. `fixture.py` returns one
1023-byte GP_PROTO1 body: four valid filename frames totaling 1018 bytes, then
an `L` header advertising an 8-byte line number with no line-number payload.

`url_curl_fopen()` initially allocates a 1024-byte input buffer. Since the
single response body is 1023 bytes, `write_callback()` does not grow it. The
parser consumes the filename frames and reaches `bot == top == 1023`, then
`fill_buffer(file, 8)` returns without adding bytes because the HTTP response
has ended. The `L` branch unconditionally copies eight bytes at
`url_curl.c:1784`; this reads past the logical end and past the 1024-byte
allocation. It then advances `bot` by 8 and fails the assertion at
`url_curl.c:1788`.

The captured run used the local one-segment Cloudberry install built with
assert checking and `LD_PRELOAD=/usr/lib/gcc/x86_64-linux-gnu/13/libasan.so`.
The ordinary-role SELECT reported the assertion, and the post-query
`gp_dist_random('pg_class')` health check returned 699. The segment postmaster
log records the assertion as a FATAL and restarts the QE. The preload did not
report a heap-buffer-overread because the 1024-byte `palloc` buffer sits inside
a pooled MemoryContext block; this run therefore confirms the bounds violation
and debug-build QE abort, but does not establish a release-build SIGSEGV or an
ASan-visible allocation-boundary violation.

In a build without assertions, the code would advance `bot` to 1031 and loop
again. With the response finished, `fill_buffer(file, 5)` returns immediately;
`top - bot` is -8 and the parser reports an incomplete packet before another
buffer dereference. The inspected release path therefore predicts an ordinary
query error after the invalid read; a deterministic release crash has not been
shown.

The complete assertion backtrace is in `stack-excerpt.log`. No source files
were changed for this probe.

## Fixed-branch validation

On `sql-segfault-gpfdist-proto1-truncated-metadata`, the same loopback fixture
was queried as `gpfdist_line_fix_probe` through `line_trunc_fix_probe`. The
backend now reports `gpfdist error: incomplete packet - packet len 8, received
0` before reading the absent payload. `fixed-output.log` records that error and
a successful distributed health check (`gp_dist_random('pg_class')` returned
700); the segment stayed available.

The fix checks the received byte count after `fill_buffer()` for all exact-size
GP_PROTO1 `F`, `O`, and `L` payloads. The current patch has been built and
installed into a disposable one-segment cluster for this validation.
