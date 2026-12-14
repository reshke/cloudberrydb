# Refuted: deep CTE chain crashed only in the standalone test harness

The earlier SIGSEGV was produced by `postgres --single`, which does not establish a stack-depth reference. In that mode `stack_is_too_deep()` sees `stack_base_ptr == NULL` and disables the check. The crash therefore does not demonstrate a SQL crash in a normal postmaster backend and is excluded from the finding count.

The 10,001-CTE input in `singleuser-repro.sql` did terminate the uninstrumented single-user backend with SIGSEGV. Its offline trace shows repeated `set_cte_pathlist()` / `subquery_planner()` frames and a top frame in `deconstruct_recurse()`.

To test the stack guard, a temporary harness change called `set_stack_base()` after `InitProcess()` in `PostgresSingleUserMain()`; the exact one-line patch is in `stackbase-harness.patch`. The 8,000-CTE SQL in `stack-base-check.sql` ran as `vulntest` (`is_superuser = off`) and returned SQLSTATE `54001`, `stack depth limit exceeded`, instead of SIGSEGV. The temporary source change was then reverted. A normal postmaster establishes this reference in `postmaster.c` before starting backend children (`set_stack_base()` around line 1355).

Conclusion: harness artifact, not a confirmed Cloudberry SQL-reachable segfault.
