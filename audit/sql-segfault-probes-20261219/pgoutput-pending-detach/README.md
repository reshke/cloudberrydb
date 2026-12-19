# pgoutput pending-detach candidate: rejected

The candidate was an unchecked `llast_oid(ancestors)` in
`src/backend/replication/pgoutput/pgoutput.c:get_rel_sync_entry()`. A partition
with `inhdetachpending` is reported as a partition by `pg_class`, while
`get_partition_ancestors()` returns an empty list for a pending detach; that
combination would make the `pub->alltables && pub->pubviaroot` branch unsafe.

It is not SQL-reachable in this Cloudberry tree. In
`src/backend/commands/tablecmds.c:ATExecDetachPartition()`, the function emits
`FEATURE_NOT_SUPPORTED` whenever `concurrent` is true, before the later code
that calls `MarkInheritDetached()`. With `concurrent` false, it calls
`RemoveInheritance()` directly, so the SQL detach path never sets
`pg_inherits.inhdetachpending`. The pgoutput candidate therefore is not a
confirmed crash and is not counted.
