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
and may be resource exhaustion. The post-query health check could not run
because the postmaster was down.

This probe does **not** confirm a SQL-reachable segmentation fault and is not
counted as a finding. Repro SQL, client output, and server log are retained in
this directory. A bounded variant or lower-cost construction is needed before
classifying the source-level recursion further.
