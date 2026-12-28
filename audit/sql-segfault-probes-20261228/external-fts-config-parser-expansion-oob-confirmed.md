# External-FTS segment config parser expansion OOB — confirmed SQL crash

Status: confirmed SQL-reachable SIGSEGV in the `--enable-external-fts` code
path. The function is executable by a regular login role through its default
PUBLIC EXECUTE grant.

## Reproducer

The probe ran against a disposable single-node Cloudberry cluster built from
rollup HEAD `fb881e7d14f738b5f018eb809b5ebb31f841033b`, with external FTS
enabled. Catalog inspection returned `proacl=NULL` for
`pg_catalog.gp_rewrite_segments_info(text)`, and
`has_function_privilege('cbprobe', 'pg_catalog.gp_rewrite_segments_info(text)',
'EXECUTE')` returned `true` for the non-superuser login `cbprobe`.

As `cbprobe`, this SQL passed 501 syntactically valid segment rows to the
public function:

```sql
SELECT pg_catalog.gp_rewrite_segments_info(
       string_agg(format('%s %s p p s u 5432 localhost localhost /tmp', s, s - 1), E'\n' ORDER BY s))
FROM generate_series(1, 501) AS gs(s);
```

The pre-fix client reported:

```text
server closed the connection unexpectedly
This probably means the server terminated abnormally
before or while processing the request.
```

The postmaster log recorded:

```text
LOG:  server process (PID 3074146) was terminated by signal 11: Segmentation fault
DETAIL:  Failed process was running: SELECT pg_catalog.gp_rewrite_segments_info(
       string_agg(format('%s %s p p s u 5432 localhost localhost /tmp', s, s - 1), E'\n' ORDER BY s))
FROM generate_series(1, 501) AS gs(s);
```

GDB stack from the resulting core:

```text
#0  0x00007f2a21912bec in pthread_kill () from /lib/x86_64-linux-gnu/libc.so.6
#1  0x00007f2a218b927e in raise () from /lib/x86_64-linux-gnu/libc.so.6
#2  0x000055b37242bac8 in StandardHandlerForSigillSigsegvSigbus_OnMainThread ()
#3  0x000055b3721f140f in CdbProgramErrorHandler ()
#4  <signal handler called>
#5  0x00007f2a21a15efa in ?? () from /lib/x86_64-linux-gnu/libc.so.6
#6  0x000055b3725390a6 in readGpSegConfig ()
#7  0x000055b37253997b in rewriteSegments ()
#8  0x000055b3724bf37a in gp_rewrite_segments_info ()
#9  0x000055b371e6d12f in ExecInterpExpr ()
#10 0x000055b371e8e1c3 in ExecAgg ()
#11 0x000055b371e7f3df in ExecProcNodeGPDB ()
#12 0x000055b371e76a5a in ExecutePlan ()
#13 0x000055b371e7649d in standard_ExecutorRun ()
#14 0x000055b371e7619c in ExecutorRun ()
#15 0x000055b3721f82fd in PortalRunSelect ()
#16 0x000055b3721f7d92 in PortalRun ()
#17 0x000055b3721ecbeb in exec_simple_query ()
#18 0x000055b3721f01f7 in PostgresMain ()
#19 0x000055b3720feb46 in BackendRun ()
#20 0x000055b3720fbd28 in BackendStartup ()
#21 0x000055b3720f9362 in ServerLoop ()
#22 0x000055b3720f7f1b in PostmasterMain ()
#23 0x000055b371f0cc3a in main ()
```

The faulting libc instruction was `rep stos %al,%es:(%rdi)` from `memset`.
At the call site in `readGpSegConfig`, GDB showed `rdx=60000` and a destination
computed by adding `expand_size` to the `GpSegConfigEntry *` base. In this
build `sizeof(GpSegConfigEntry)==120`.

## Root cause and fix

In `src/backend/cdb/cdbutil.c`, `readGpSegConfig()` doubles the array when
`idx` reaches 500. It then computes the new half's byte length as
`sizeof(GpSegConfigEntry) * array_size / 2`, but passes that byte count as an
element offset in `configs + expand_size`. The resulting `memset` starts far
beyond the allocation and faults while clearing the newly grown half.

The worktree fix saves the old element count and clears from
`configs + old_array_size` for `sizeof(GpSegConfigEntry) * old_array_size`
bytes.

After rebuilding with the fix, the same 501-row call by `cbprobe` completed
without a crash and returned `1` with the expected warning that the supplied
configuration count differed from the empty ETCD state. A subsequent
`SELECT 42` returned `42`; the post-fix log added no signal-11 event.

## Build caveat

The available machine has the Jansson 2.14 runtime library but no development
header. The test build therefore used temporary Jansson declarations under
`/tmp` and linked the real system library. The source also has an unrelated
external-FTS build reference to `checkGpSegConfigFtsFiles()` with no definition
outside the internal-FTS branch; a temporary no-op link stub was supplied only
for that unrelated GUC callback. Neither temporary shim changed
`readGpSegConfig()`, `rewriteSegments()`, or `gp_rewrite_segments_info()`.
Thus the runtime crash is demonstrated in the external-FTS code path, though a
stock external-FTS build of this checkout has that separate build issue.
