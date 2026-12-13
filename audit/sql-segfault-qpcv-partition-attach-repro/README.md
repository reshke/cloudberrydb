# QueuePartitionConstraintValidation stack exhaustion

Confirmed on the clean, uninstrumented Cloudberry PostgreSQL 16.9 backend built from `sql-segfault-search-next-30`. A stand-alone backend processing the final statement in `repro.sql` terminated with SIGSEGV. The saved offline GDB backtrace has `GetPrivateRefCountEntry` at the crashing top frame and repeated recursive `QueuePartitionConstraintValidation` frames (`tablecmds.c:23363`). The deepest tree is built by the SQL setup and contains about 105,000 nested partition levels across the default-partition wrappers.

The final statement is:

```sql
ALTER TABLE n0 ATTACH PARTITION n_attach FOR VALUES FROM (3000) TO (3001);
```

`depth-log.txt` is from an earlier diagnostic run that logged recursion depth; the SIGSEGV and `backtrace.txt` are from the clean binary. `server-output.txt` records the clean backend session output (the `CREATE TABLE n_attach` error there is because that relation was already present from setup; the subsequent ALTER is the crashing statement).

The fix adds `check_stack_depth()` to the recursive function. On a normal
postmaster, the same ALTER with `max_stack_depth = '100kB'` returns SQLSTATE
`54001` (`stack depth limit exceeded`) instead of crashing. A 2,000-level
variant also reaches this error and is used by the regression case in
`src/test/regress/sql/partition_info.sql`.
