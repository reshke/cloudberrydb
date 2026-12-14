# Oversized resource-group cpuset aborts a backend

`CREATE RESOURCE GROUP` calls `checkCpuSetByRole()` before checking the length
of the coordinator-side cpuset. With a semicolon after a prefix of at least
`MaxCpuSetLength` bytes, `strncpy()` writes past its 1024-byte stack buffer.
The tested Ubuntu build has `_FORTIFY_SOURCE`, so `__strncpy_chk()` aborts the
backend with `SIGABRT`; this is a SQL-triggerable stack-buffer overflow, but it
is not counted as a SIGSEGV finding.

The command requires superuser or `pg_manage_resource_groups` privileges. The
reproducer uses psql's `\gexec` to submit the generated `CREATE RESOURCE GROUP`
as a top-level statement. The server log and backtrace below are from the
unfixed build.
