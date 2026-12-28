# HLL dense-unpacked compression OOM returns a NULL varlena — confirmed SQL crash with allocation fault injection

## Status

The SQL path is confirmed to raise `SIGSEGV` when the `malloc()` used by
`gp_hll_compress_dense_unpacked()` fails. The crash was reproduced with a
one-shot allocator fault injection on an ordinary `NOSUPERUSER` role. It was
not reproduced naturally with `RLIMIT_AS`: the tested limits caused PostgreSQL
AllocSet allocations to raise `53200` before or after this allocation. Treat
this as an OOM-dependent SQL crash, with the allocator failure explicitly
injected in the runtime proof.

## Root cause

`gp_hll_compress_dense_unpacked()` allocates `data_rawsize + 4` bytes at
`src/backend/utils/hyperloglog/gp_hyperloglog.c:662`. If allocation fails, the
first NULL branch returns `0`; the following `ereport(ERROR)` check is then
unreachable. `gp_hll_compress()` propagates that NULL to
`gp_hyperloglog_comp()`, which calls `PG_RETURN_BYTEA_P(hyperloglog)` without
setting `fcinfo->isnull`. The executor therefore treats the NULL pointer as a
non-NULL varlena and calls `gp_hyperloglog_out()`. `VARSIZE_ANY_EXHDR(data)`
then reaches `pg_detoast_datum(NULL)` and segfaults.

## SQL reproducer

Run the setup as a superuser. The crafted HLL state is structurally valid:
`b=18`, four-bit registers, version 2, `UNPACKED` format, dense `idx=-1`, and
262144 zero-valued registers.

```sql
DROP TABLE IF EXISTS hll_oom_state;
DROP ROLE IF EXISTS cbprobe;
CREATE ROLE cbprobe NOSUPERUSER;
CREATE TABLE hll_oom_state(v gp_hyperloglog_estimator);
INSERT INTO hll_oom_state
SELECT replace(encode(set_byte(set_byte(set_byte(set_byte(
         set_byte(set_byte(set_byte(set_byte(
         decode(repeat('00', 80 + 262144), 'hex'), 0, 18), 1, 4), 2, 2), 3, 2),
         4, 255), 5, 255), 6, 255), 7, 255), 'base64'), chr(10), '')::gp_hyperloglog_estimator;
GRANT SELECT ON hll_oom_state TO cbprobe;
SET ROLE cbprobe;
SELECT current_user;
SELECT gp_hyperloglog_comp(v)::text IS NOT NULL FROM hll_oom_state;
```

`gp_hyperloglog_comp` has `proacl IS NULL`, and
`has_function_privilege('cbprobe', 'gp_hyperloglog_comp(gp_hyperloglog_estimator)',
'EXECUTE')` returned true. The reproducer printed `current_user = cbprobe`;
`cbprobe.rolsuper` was false.

## Runtime proof

Tested with the rollup `postgres` binary at `f15d57f4dffd3ff12288bcc6e9a9e2cf20a40bc9` in single-user mode against an isolated copy of the test data directory. A preload shim failed the first `malloc(262148)` call and printed:

```text
test allocator: forced malloc(262148) failure
```

The backend exited with status 139 (`SIGSEGV`, core dumped). GDB on the saved core showed:

```text
#0  pthread_kill
#1  raise
#2  StandardHandlerForSigillSigsegvSigbus_OnMainThread
#3  CdbProgramErrorHandler
#4  <signal handler called>
#5  pg_detoast_datum
#6  gp_hyperloglog_out
#7  ExecInterpExpr
#8  ExecInterpExprStillValid
#9  ExecEvalExprSwitchContext
#10 ExecProject
#11 ExecScan
```

The fault-injection shim used for this proof was:

```c
#include <stddef.h>
#include <unistd.h>
extern void *__libc_malloc(size_t size);
static int did_fail;
void *malloc(size_t size)
{
    if (size == 262148 && !did_fail)
    {
        static const char message[] = "test allocator: forced malloc(262148) failure\n";
        did_fail = 1;
        (void) write(2, message, sizeof(message) - 1);
        return NULL;
    }
    return __libc_malloc(size);
}
```

This is distinct from the previous HLL invalid-register finding: the input
state here passes validation, and the failure occurs in the dense-unpacked
compression allocation path.

## Fix verification

The dense-unpacked compressor now raises `ERRCODE_OUT_OF_MEMORY` immediately
when its output buffer allocation fails. Rebuilt with
`make -C src/backend -j4 postgres`. Re-running the SQL above as `cbprobe` with
the exact `malloc(262148)` failure returned:

```text
ERROR 53200: out of memory
Failed on request of size 262148.
```

The single-user backend remained alive and accepted the follow-up `SELECT 42`.
