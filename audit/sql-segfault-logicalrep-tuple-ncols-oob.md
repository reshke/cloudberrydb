# Logical replication tuple column-count mismatch

## Finding

`slot_store_data()`, `slot_modify_data()`, and the UPDATE changed-column scan
used `remoteattnum` to index `LogicalRepTupleData` arrays after an `Assert`
only. An untrusted publisher can send a tuple with fewer columns than the
preceding relation metadata. A subscriber whose local column order maps a
local attribute to a remote attribute outside the tuple's `ncols` then reads
out of bounds. The ordinary publisher INSERT below, passed through the test
proxy in `src/test/subscription/t/034_malformed_tuple.pl`, reproduces the
malformed wire tuple.

## SQL and wire setup

On the publisher, create login `pub` with REPLICATION and password
authentication, then create the relation and publication:

```sql
CREATE ROLE pub REPLICATION LOGIN PASSWORD 'pw';
SELECT format('CREATE TABLE public.lrepro16 (%s)',
       string_agg(format('c%s %s', g,
                         CASE WHEN g < 16 THEN 'text' ELSE 'integer' END),
                  ', ' ORDER BY g))
FROM generate_series(0, 128) AS g
\gexec
CREATE PUBLICATION lrep_pub16 FOR TABLE public.lrepro16;
GRANT SELECT ON public.lrepro16 TO pub;
SELECT * FROM pg_create_logical_replication_slot('lrep_slot16', 'pgoutput');
```

On the subscriber, create ordinary login `sub`, grant the privileges needed
to create a subscription, and create the same columns with `c128` first:

```sql
CREATE ROLE sub LOGIN PASSWORD 'subpw';
GRANT pg_create_subscription TO sub;
GRANT CREATE ON DATABASE postgres TO sub;
SELECT format('CREATE TABLE public.lrepro16 (c128 integer, %s)',
       string_agg(format('c%s %s', g,
                         CASE WHEN g < 16 THEN 'text' ELSE 'integer' END),
                  ', ' ORDER BY g))
FROM generate_series(0, 127) AS g
\gexec
ALTER TABLE public.lrepro16 OWNER TO sub;
```

Start the test proxy on loopback. It forwards PostgreSQL protocol traffic and
changes the uint16 `ncols` in the INSERT pgoutput message from 129 to 16,
without changing the relation metadata or remaining message bytes. As `sub`,
create the subscription through that proxy (using a publisher connection that
requires password authentication):

```sql
SET ROLE sub;
CREATE SUBSCRIPTION lrep_sub16
  CONNECTION 'host=127.0.0.1 port=<proxy-port> dbname=postgres user=pub password=pw sslmode=disable gssencmode=disable'
  PUBLICATION lrep_pub16
  WITH (slot_name = 'lrep_slot16', create_slot = false, copy_data = false);
RESET ROLE;
```

Then insert an ordinary row on the publisher:

```sql
INSERT INTO public.lrepro16
  (c0, c1, c2, c3, c4, c5, c6, c7,
   c8, c9, c10, c11, c12, c13, c14, c15)
VALUES
  (repeat('t',200), repeat('t',200), repeat('t',200), repeat('t',200),
   repeat('t',200), repeat('t',200), repeat('t',200), repeat('t',200),
   repeat('t',200), repeat('t',200), repeat('t',200), repeat('t',200),
   repeat('t',200), repeat('t',200), repeat('t',200), repeat('t',200));
```

With the vulnerable release backend, the apply worker dereferenced the
out-of-range `colvalues[128]` and crashed in `int4in`. The release postmaster
logged:

```text
2026-12-23 01:50:38.864488 MSK,,,p3928583,th-2060601536,,,,0,,,seg-1,,,,,"LOG","00000","background worker ""logical replication worker"" (PID 3952357) was terminated by signal 11: Segmentation fault",,,,,,,0,,"postmaster.c",4278,
```

GDB backtrace from the release apply worker:

```text
#0  0x000055fe8e549ee2 in pg_strtoint32_safe (s=0x7474747474747474 <error: Cannot access memory at address 0x7474747474747474>, escontext=0x0) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/utils/adt/numutils.c:408
#1  0x000055fe8e506ff1 in int4in (fcinfo=<optimized out>) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/utils/adt/int.c:320
#2  0x000055fe8e5fa722 in InputFunctionCall (flinfo=flinfo@entry=0x7fff86eb44f0, str=str@entry=0x7474747474747474 <error: Cannot access memory at address 0x7474747474747474>, typioparam=typioparam@entry=23, typmod=typmod@entry=-1) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/utils/fmgr/fmgr.c:1520
#3  0x000055fe8e5fac0f in OidInputFunctionCall (functionId=<optimized out>, str=0x7474747474747474 <error: Cannot access memory at address 0x7474747474747474>, typioparam=23, typmod=-1) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/utils/fmgr/fmgr.c:1732
#4  0x000055fe8e41ea40 in slot_store_data (slot=slot@entry=0x55fe9015b8e8, rel=rel@entry=0x55fe901569a8, tupleData=tupleData@entry=0x7fff86eb4690) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/replication/logical/worker.c:841
#5  0x000055fe8e421791 in apply_handle_insert (s=0x7fff86eb48a0) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/replication/logical/worker.c:2441
#6  apply_dispatch (s=s@entry=0x7fff86eb48a0) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/replication/logical/worker.c:3312
#7  0x000055fe8e423954 in LogicalRepApplyLoop (last_received=77239400) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/replication/logical/worker.c:3606
#8  start_apply (origin_startpos=77238976) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/replication/logical/worker.c:4443
#9  0x000055fe8e4247f7 in ApplyWorkerMain (main_arg=<optimized out>) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/replication/logical/worker.c:4763
#10 0x000055fe8e3e7478 in StartBackgroundWorker () at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/postmaster/bgworker.c:917
#11 0x000055fe8e3ed666 in do_start_bgworker (rw=rw@entry=0x55fe9004ad20) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/postmaster/postmaster.c:6548
#12 0x000055fe8e3ed820 in maybe_start_bgworkers () at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/postmaster/postmaster.c:6808
#13 0x000055fe8e3ef6c2 in process_pm_pmsignal () at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/postmaster/postmaster.c:5807
#14 ServerLoop () at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/postmaster/postmaster.c:2098
#15 0x000055fe8e3f173f in PostmasterMain (argc=argc@entry=19, argv=argv@entry=0x55fe90005780) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/postmaster/postmaster.c:1750
#16 0x000055fe8e2befe9 in main (argc=19, argv=0x55fe90005780) at /home/reshke/cloudberry/.worktrees/sql-segfault-directory-table-null-relative-path/src/backend/main/main.c:260
```

## Fix and verification

The fix checks the received tuple column count before indexing `colvalues` or
`colstatus` in insert, update, and update-column tracking. The apply worker
now reports SQLSTATE `08P01` with `logical replication tuple has 16 columns
but requires remote column 129`; with `disable_on_error = true`, it disables
the subscription and the subscriber stays available.

Verified with:

```text
prove -v src/test/subscription/t/034_malformed_tuple.pl
ok 1 - malformed tuple disables subscription with a protocol error
ok 2 - subscriber remains available and does not apply the malformed tuple
1..2
All tests successful.
```
