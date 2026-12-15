# `pg_database_size()` long-path recursion

A role with `CREATE` in its schema can create directory tables with a location
under `base/<database oid>`. If that directory path is 2,047 bytes long, the
next child's path is truncated by `db_dir_size()`'s 2,048-byte buffer to the
same directory. The scanner recursively opens that same directory until the
backend stack is exhausted.

This reproduced as the unprivileged role `dbsize_probe` with
`max_files_per_process=16384`; the server process handling
`SELECT pg_database_size(current_database())` exited with SIGSEGV and the
postmaster restarted. With the default `max_files_per_process=1000`, the same
path stopped earlier with `exceeded maxAllocatedDescs (328)` and the session
remained usable. The crash therefore requires a higher file-descriptor limit,
which is configurable only by the administrator.

`repro.sql` creates the directory-table locations. Run its setup statements as
a superuser, reconnect as `dbsize_probe`, then run the `DO` block and final
`SELECT`. `crash-log.txt` records the postmaster's signal report, and
`backtrace.txt` records the symbolic GDB backtrace.

The fix checks the return value of `snprintf()` and reports a catchable
`program_limit_exceeded` error when the path does not fit the buffer. The
regression case in `db_size_functions.sql` checks this error as a non-superuser
and removes the created directories afterward.
