# CREATE TABLE INHERITS catalog crash in binary-upgrade mode

Status: confirmed SQL-reachable SIGSEGV; requires binary-upgrade mode and a
caller with ownership of the inherited system catalog. It is an upgrade-mode
reliability bug, not an ordinary-user remote crash.

## Reproducer

On a disposable copy of the initialized Cloudberry PGDATA, run the backend in
single-user binary-upgrade mode:

```sh
postgres --single -b -D /tmp/cb-next30-inherit-binary-upgrade-candidate-core postgres
```

Then submit:

```sql
CREATE TABLE public.inherit_pg_class_probe (probe integer)
INHERITS (pg_catalog.pg_class);
```

The command terminates the backend with `SIGSEGV`. The same statement in
single-user mode without `-b` succeeds on the disposable cluster. An ordinary
role cannot use `pg_class` as a parent: the attempted `SET ROLE inheritprobe`
control returned `ERROR: must be owner of table pg_class`. The vulnerable mode
is relevant to cluster upgrade because `src/bin/pg_upgrade/server.c` starts the
temporary server with `-b`, and `postgres.c` sets `IsBinaryUpgrade` from this
undocumented server flag.

The reproduction used the installed backend build based on `95bc745b0c5`; the
candidate code in `transformDistributedBy()` is unchanged from that commit to
the tested rollup HEAD (`git log 95bc745..HEAD -- src/backend/parser/parse_utilcmd.c`
is empty).

## Root cause and crash trace

`src/backend/parser/parse_utilcmd.c:2589-2608` deliberately permits a missing
parent distribution policy when `IsBinaryUpgrade` is true. The later condition
at line 2616 dereferences `parentPolicy->nattrs` without checking for NULL.
In the reproducer, `parentPolicy` is NULL.

Verbatim GDB stack from the core file:

```text
Program terminated with signal SIGSEGV, Segmentation fault.
#0  0x00007f344225ebec in pthread_kill () from /lib/x86_64-linux-gnu/libc.so.6
#1  0x00007f344220527e in raise () from /lib/x86_64-linux-gnu/libc.so.6
#2  0x00005629c9b31296 in StandardHandlerForSigillSigsegvSigbus_OnMainThread ()
#3  <signal handler called>
#4  0x00005629c963e821 in transformDistributedBy.constprop.0 ()
#5  0x00005629c96404d5 in transformCreateStmt ()
#6  0x00005629c99a8f68 in ProcessUtilitySlow.isra.0 ()
#7  0x00005629c99a7eb8 in standard_ProcessUtility ()
#8  0x00005629c99a8cad in ProcessUtility ()
#9  0x00005629c99a61d3 in PortalRunUtility ()
#10 0x00005629c99a63d6 in PortalRunMulti ()
#11 0x00005629c99a6a5b in PortalRun ()
#12 0x00005629c999f42a in exec_simple_query ()
#13 0x00005629c99a4252 in PostgresMain ()
#14 0x00005629c99a4a71 in PostgresSingleUserMain ()
#15 0x00005629c94ad325 in main ()
```

At frame 4, GDB showed `rbp == 0`; the faulting instruction was
`mov 0xc(%rbp),%edi`, matching the access to `parentPolicy->nattrs`.

## Fix validation

Added a `parentPolicy != NULL` guard before reading `nattrs`. Rebuilt the
backend from the rollup worktree and reran the same SQL in `--single -b` mode
on a fresh disposable PGDATA copy. It no longer segfaults; execution proceeds
to the binary-upgrade OID validation and returns a catchable
`ERROR: no pre-assigned OID for pg_class tuple "inherit_pg_class_probe"`.

## Scope

The crash is reachable by SQL during a binary-upgrade backend invocation. It
requires a privileged upgrade path (or an equivalent binary-upgrade startup)
and a statement inheriting from a relation with no distribution policy. Do not
describe it as an unprivileged SQL-user crash.
