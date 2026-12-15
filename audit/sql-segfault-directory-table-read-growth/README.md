# Directory table read crashes when a concurrent COPY grows a file

`directory_table()` takes the file size, allocates a `bytea` for that size,
then reads until EOF. A concurrent `COPY BINARY` can open a newly truncated
file after the reader has opened it and measured its initial size. The reader
then copied later chunks past the allocation and crashed in `heap_form_tuple`.

The race was reproduced against an instrumented utility-mode build with two
sessions and the fault points shown in `repro.sql`. Session 1 pauses after
opening the replacement file; session 2 opens that file and pauses immediately
after `UFileSize()`. Resuming session 1 writes a 64 MiB payload. On the
unfixed build, resuming session 2 caused SIGSEGV. On the fixed build, the
reader returned `octet_length(content) = 0` and the backend remained usable.

The fault points only control scheduling. The vulnerable behavior is the
unbounded read/copy loop in `getFileContent()`.

`server-output.txt` contains the captured crash log including the backend
stack. It is from the unfixed build on 2026-12-15.
