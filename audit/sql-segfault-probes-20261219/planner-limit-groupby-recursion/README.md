# Nested UNION ALL planner recursion probe

## Source candidate

`is_query_contain_limit_groupby()` in `src/backend/optimizer/path/allpaths.c`
recursively visits the left and right query levels under a `SetOperationStmt`
when planning a correlated subquery in `set_subquery_pathlist()`. It has no
local `check_stack_depth()` call. A deep chain of stored UNION ALL views under
an outer-correlated LATERAL set operation appears to reach that walk.

## Result

The probe created 1,200 nested views, disabled ORCA, and ran a correlated
`LATERAL` UNION ALL query under `EXPLAIN`. The coordinator-side backend was
terminated by signal 9 while executing `EXPLAIN`; the postmaster shut down
because `restart_after_crash=off`. The server log contains no signal 11,
SIGSEGV, ASan report, or backtrace. The backend termination cause is unknown
and may be resource exhaustion.

A second probe built 1,500 nested UNION ALL views with a `LIMIT 1` at the
bottom. Reading `v500` completed, and a correlated LATERAL aggregate over
`v500` completed planning in 38.674 seconds. Replacing `v500` with `v1000`
caused another signal 9 during planning. This run also produced no SQL error,
SIGSEGV, ASan report, or backtrace. Its query is retained in
`bounded-lateral-repro.sql`.

These probes do **not** confirm a SQL-reachable segmentation fault and are not
counted as findings. The backend termination cause is unconfirmed; resource
exhaustion remains plausible.
