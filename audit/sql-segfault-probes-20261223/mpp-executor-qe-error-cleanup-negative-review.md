# MPP executor and motion cleanup after QE errors: negative review

Base: `01758d6193947c2e63f918c7996f69badb626b25` (`sql-segfault-search-next-30-rollup`).

Scope: SQL-planned Motion IDs and tuple receivers, Motion rescan/squelch/end,
cross-slice `ShareInputScan` lease and tuplestore cleanup, and QD/QE executor
error teardown.

No new SQL-reachable UAF, out-of-bounds access, or SIGSEGV was established. No
candidate produced a SQL reproducer or a backend signal/backtrace.

Source checks:

* `build_slice_table_walker()` in `src/backend/cdb/cdbllize.c` assigns each
  Motion the index of its sender slice. The root is slice 0; sender slices are
  appended after it. `UpdateMotionLayerNode()` rejects IDs below 1 and IDs
  above the allocated entry count. `getMotionNodeEntry()` lacks its own lower
  bound check, which would index before `mnEntries` for ID 0, but ordinary SQL
  planning cannot produce that ID through this assignment path.
* `ExecReScanMotion()` permits only a receive Motion that has returned no
  tuples; its legal path is a no-op. Other rescan requests raise the explicit
  `illegal rescan of motion node: invalid plan` error.
* Executor error handling calls `mppExecutorCleanup()`, which tears down the
  interconnect and cleans dispatcher state. The failed query's executor state
  is not resumed. Normal executor end runs `mppExecutorFinishup()` and then
  `ExecEndPlan()`; Motion cleanup frees its tuple heap and per-node motion
  resources. This did not expose a path that reuses a freed receiver slot or
  motion entry after a QE error.
* Cross-slice `ShareInputScan` references are removed from the tracked lease
  list and decremented under `ShareInputScanLock`; transaction-abort resource
  cleanup releases still-live references. Consumer squelch notifies completion
  before releasing its reference. The reviewed state is query/lease scoped and
  no SQL-controlled index or pointer was found.

Relevant prior runtime ledger entries on this branch:

* `server-core-cdb-50-qe-errors-caught-in-plpgsql-subtransactions-no-crash`
* `server-core-cdb-shareinput-cross-slice-cte-early-limit-and-25-caught-consumer-errors-followed-by-read-no-crash-two-segment`
* `server-core-ShareInputScan-local-materialized-CTE-200-SPI-errors-caught-final42-no-crash-cross-slice-lease-path-not-exercised`
* `server-core-ExecSquelchNode-nested-LIMIT-views-depth1200-returns-row-and42-depth4000-backend-SIGKILL-after-2m-no-SIGSEGV`

These are negative runtime observations, not proof against every possible MPP
schedule. No code change, regression test, issue branch, or push was made.
