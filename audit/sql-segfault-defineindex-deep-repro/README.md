# Deep partition index creation stack overflow

`index.sql` is the crashing statement. Its prerequisite is a root partitioned
relation named `k0` with approximately 100,000 nested default partitions. On
that relation, `CREATE INDEX k0_k_idx2 ON k0 (k);` terminated the backend with
SIGSEGV (shell exit status 139). The saved GDB transcript is in
`backtrace.txt`; its top frame is `dopr()` in `snprintf.c`, followed by
`mdopenfork()` and repeated recursive `DefineIndex()` frames at
`indexcmds.c:1945`.

The regression test in `src/test/regress/sql/partition_info.sql` uses a
2,000-level tree and a reduced `max_stack_depth` to verify that index creation
now raises `statement_too_complex` instead of exhausting the backend stack.
