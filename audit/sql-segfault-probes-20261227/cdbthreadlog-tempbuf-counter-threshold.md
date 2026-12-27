# `cdbthreadlog` temp buffer overflow at command-count threshold

## Finding

`src/backend/cdb/cdbthreadlog.c::write_log()` formats `"con%d cmd%d"` with
`sprintf()` into a 25-byte stack buffer. With `gp_session_id = INT_MIN` and
`gp_command_count = 1,000,000`, the formatted string has 25 characters plus
its terminating NUL, so `sprintf()` writes one byte past the buffer. The
command counter is reached through repeated SQL commands; the session ID is a
`PGC_BACKEND` setting that can be supplied at connection startup.

## Runtime reproduction

On a disposable copy of the one-node PGDATA, the single-user backend was
started with text logging and `gp_session_id=-2147483648`. The SQL input ran
999,998 `SET application_name = '';` commands, followed by:

```sql
COPY (SELECT 1) TO PROGRAM 'echo cb-thread-log-overflow-check >&2';
```

The stderr path reached `write_log()` and emitted:

```text
con-2147483648 cmd1000000|:-THREAD MAIN:  read err msg from pipe, len:29 msg:cb-thread-log-overflow-check
```

The backend exited with status 0. This confirms the SQL-triggered one-byte
out-of-bounds write, but it does not produce a SIGSEGV and is not counted as a
SQL segfault. The single-user mode does not exercise ordinary-client
privilege checks. A normal postmaster start on this copied data directory was
also attempted, but the fixture has no segment configuration; `ftsprobe`
restarted rapidly with `number of segment databases cannot be 0` and was
stopped immediately. No ordinary-client connection test was completed.

After the buffer fix, the same million-command input ran again and exited 0;
the log still contained the full `cmd1000000` prefix. The pre-fix and post-fix
runs each completed in about four seconds.

## Fix

Increase the local formatting buffer to 32 bytes. The maximum decimal form of
the two `int` values plus the fixed text and NUL is 29 bytes; the same buffer
also holds the later unsigned-long thread identifier formatting.

The source fix is in the rollup worktree. No regression test was added because
reaching the threshold requires one million commands in a session.
