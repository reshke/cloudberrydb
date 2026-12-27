# HotDR segment-config file parser stack overwrite

## Finding

`readGpSegConfigFromFiles()` in `src/backend/cdb/cdbutil.c` reads each line
into a bounded `buf`, then uses unbounded `%s` conversions to write into
`hostname[MAXHOSTNAMELEN]` and `address[MAXHOSTNAMELEN]`. The line limit does
not limit either token to its destination size.

On platforms where `MAXHOSTNAMELEN` is 64, this 101-byte input line is shorter
than the 160-byte `fgets()` buffer and overflows `hostname` by 19 bytes:

```text
1 0 p p s u 5432 HHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHHH x
```

The parser completes all nine conversions, so the subsequent conversion-count
check does not prevent the overwrite. This establishes a stack out-of-bounds
write from source-level bounds; this report does not claim an observed
SIGSEGV or a runtime exploit.

## SQL reachability and limits

The file is `$PGDATA/gpsegconfig_dump`. In an internal-FTS build with `hot_dr`
enabled, dispatcher component initialization reads this file. `hot_dr` is a
postmaster setting. A SQL role with `pg_write_server_files` can replace the
file using the SQL file-write functions, then the parser is reached after a
component-cache reload. Those file-write functions are not executable by
`PUBLIC` and their C implementations check membership in
`pg_write_server_files`.

For that role, the file replacement can be requested with:

```sql
SELECT pg_file_unlink('gpsegconfig_dump');
SELECT pg_file_write(
  'gpsegconfig_dump',
  '1 0 p p s u 5432 ' || repeat('H', 82) || ' x' || E'\n',
  false);
```

The next dispatcher component-cache reload in this configuration reaches the
parser. This path was exercised against a disposable one-segment MPP fixture
with `hot_dr=on` and internal FTS enabled. A SQL role granted
`pg_write_server_files` replaced the file with a 130-byte hostname using
`pg_file_unlink()` and `pg_file_write()`. A fresh dispatched query
(`SELECT gp_segment_id FROM gp_dist_random('gp_id') ORDER BY 1`) started FTS
probes that read the crafted file.

An ordinary directory-table owner can also reach the file-write operation
through the separately reported directory-table COPY path traversal. That
path is a distinct prerequisite and has not been runtime-tested together with
this parser. The ordinary-role chain and the HotDR-specific trigger point
therefore remain unverified here.

## Fix

Parse into buffers as large as the bounded input line, reject host and address
tokens that do not fit their destination fields, then copy them into the
fixed-size fields. This prevents `%s` from writing beyond either destination
and rejects overlong configuration values.

## Validation status

Source review confirms the destination overflow. Runtime logs confirm that the
SQL-written file reached `readGpSegConfigFromFiles()`: an FTS worker logged
`Invalid length (65) of hostname (HHHH...x)` from
`cdbcomponent_getCdbComponents()` and exited with code 1. The dispatched client
stalled while FTS workers repeatedly restarted; it was interrupted and the
disposable cluster was stopped. No SIGSEGV or core was observed. The SQL route
also required `pg_write_server_files`; the ordinary directory-table route has
not been tested end to end. This remains a confirmed source-level stack
out-of-bounds write, but it is not counted as a confirmed SQL-reachable
segfault finding. The proposed parser fix is in the rollup worktree and passed
`git diff --check`.
