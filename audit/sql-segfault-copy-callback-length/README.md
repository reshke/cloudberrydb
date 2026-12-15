# COPY callback length can crash a segment

## Classification

Confirmed SQL-triggered SIGSEGV in the core COPY parser when a trusted custom external protocol reports more bytes than COPY requested. The reproducer requires a superuser to install a malformed trusted protocol; a role granted `CREATE` on the database/schema and `SELECT` on that protocol can then create the external table and crash a QE with a plain `SELECT`. This is a robustness bug in the callback boundary, not a way for a role to create a protocol or install code.

## Root cause

`CopyGetData()` forwarded the `COPY_CALLBACK` return value without checking it against `maxread`. A custom protocol can return an `int4` larger than the provided buffer. `CopyLoadRawBuf()` then treats that value as the initialized length of `raw_buf`, writes a terminator at that offset, and the text parser reads beyond the allocation. The tested reader returned 134217728 bytes for a 65536-byte request; the segment crashed in `CopyReadLineText()`.

The fix rejects negative callback lengths and any length greater than `maxread` with an ERROR before COPY updates its buffer state. Regression coverage is in `contrib/extprotocol/sql/exttableext.sql` (Test 105).

## SQL reproducer on the unpatched build

Run the setup as a superuser:

```sql
CREATE ROLE badproto_user;
GRANT CREATE ON DATABASE postgres TO badproto_user;
GRANT USAGE, CREATE ON SCHEMA public TO badproto_user;

CREATE FUNCTION badproto_read() RETURNS integer
  LANGUAGE sql VOLATILE AS $$ SELECT 134217728::integer $$;
CREATE TRUSTED PROTOCOL badproto (readfunc = 'badproto_read');
GRANT SELECT ON PROTOCOL badproto TO badproto_user;
```

Then run as the unprivileged role:

```sql
SET ROLE badproto_user;
CREATE READABLE EXTERNAL TABLE public.ext_badproto_user (payload text)
  LOCATION ('badproto://unused') FORMAT 'text';
SELECT * FROM public.ext_badproto_user;
```

The coordinator reports a lost QE connection. The segment log records `signal 11` while executing the SELECT; the verbatim segment log and backtrace are in [crash-log.txt](crash-log.txt).

## Verification after the fix

The same non-superuser SELECT returns:

```text
ERROR: COPY data source callback returned invalid byte count 134217728 (maximum 65536) (copyfromparse.c:358) (seg0 ...)
```

The cluster remains available and dispatches to segment IDs 0, 1, and 2. `make -C contrib/extprotocol installcheck PGHOST=/tmp PGPORT=56440 PGUSER=reshke bindir=/tmp/cb-dynscan-install/bin` passed both `setup` and `exttableext`.
