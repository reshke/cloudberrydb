# Resource-group slot-pool exhaustion — SQL-reachable SIGSEGV confirmed

Status: confirmed new SQL-reachable crash candidate on the full-rollup branch.

## Root cause and route

The shared resource-group slot pool has `MaxConnections` entries
(`src/backend/utils/resgroup/resgroup.c:68, 1045-1077`).
`groupGetSlot()` checks only the destination group's concurrency limit and then
unconditionally calls `slotpoolAllocSlot()` (`resgroup.c:1113-1137`). The
allocator only has an `Assert(pResGroupControl->freeSlot != NULL)` before it
dereferences the free-list head (`resgroup.c:1071-1083`); release builds do
not turn that assertion into a recoverable error.

`pg_resgroup_move_query()` is callable by a member of
`pg_manage_resource_groups` (`src/backend/utils/resgroup/resgroup_helper.c:463-512`).
`ResGroupMoveQuery()` acquires a destination-group slot before handing that
slot to the target (`resgroup.c:3495-3554`). If `MaxConnections` active
sessions already own all slots, the move asks for one extra slot while the
target still owns its source slot. The destination group can have concurrency
available even though the global free list is empty.

## SQL reproduction

The isolated copied coordinator used `gp_resource_manager=group`,
`resource_scheduler=on`, `max_connections=12`, and
`superuser_reserved_connections=0`. Two groups were created with concurrency
12 and CPU cap 10; `rg_slot_load` and `rg_slot_mover` were assigned to the
source group, and `rg_slot_mover` was granted `pg_manage_resource_groups`.

Eleven authenticated `rg_slot_load` sessions ran
`SELECT pg_sleep(300)`. One was tagged `application_name=rg_slot_target`.
The twelfth connection authenticated as `rg_slot_mover` and ran:

```sql
SELECT pg_resgroup_move_query(pid, 'rg_slot_dst')
FROM pg_stat_activity
WHERE application_name = 'rg_slot_target'
  AND pid <> pg_backend_pid();
```

The move backend crashed with SIGSEGV. The postmaster reported:

```text
LOG:  server process (PID 1528176) was terminated by signal 11: Segmentation fault
DETAIL:  Failed process was running: select pg_resgroup_move_query(pid, 'rg_slot_dst') from pg_stat_activity where application_name = 'rg_slot_target' and pid <> pg_backend_pid()
```

GDB on the generated core showed:

```text
#4  groupAcquireSlot.isra.0 ()
#5  ResGroupMoveQuery ()
#6  pg_resgroup_move_query ()
#7  ExecInterpExpr ()
```

At `groupAcquireSlot.isra.0+88`, the faulting instruction was
`mov 0x18(%rbp),%rdx` with `rbp == 0`. This is the inlined
`slot->next` read in `slotpoolAllocSlot()` after `pResGroupControl->freeSlot`
was NULL.

## Runtime harness boundary

The host's cgroup mounts are read-only, so normal group mode cannot start.
For this disposable SQL run only, `initCgroup()` was temporarily redirected
to the existing dummy cgroup ops and the dummy ops were made probe-successful;
a missing dummy `setcpuweight` callback was also supplied. The coordinator,
segment, SQL role checks, resource-group concurrency accounting, slot pool,
`groupGetSlot()`, and `ResGroupMoveQuery()` were built from the full-rollup
source. No slot-pool or move-query logic was changed for the harness. The
cgroup stubs only replaced OS resource-control operations, not the scheduler's
shared slot accounting.

This finding is promoted from the earlier unconfirmed source candidate. The
previous failed attempts documented there did not exercise active group mode;
this copied MPP fixture reached the exact SQL path and produced the SIGSEGV
and matching null-dereference backtrace.

## Fix applied

`slotpoolAllocSlot()` now returns `NULL` when the shared free list is empty.
`groupGetSlot()` propagates that condition so a resource-group move waits for
a slot instead of dereferencing a null free-list head. The QE first-slot path
also reports `ERRCODE_INSUFFICIENT_RESOURCES` if the pool is exhausted.
`make -C src/backend postgres` completed successfully after the change. The
post-fix two-node runtime reproduction has not yet been rerun.
