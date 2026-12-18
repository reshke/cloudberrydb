# Concurrent MERGE EvalPlanQual probe

This probe exercises three `ExecMergeMatched()` retry outcomes on the assert
build from `sql-segfault-search-next-30`, in a local single-node utility
backend. For each case, start transaction A first, then start transaction B
while A is sleeping; B waits for A's row locks and must recheck the target
version.

1. `setup-update.sql`, then `tx-update-a.sql` concurrently with
   `tx-update-b.sql`. The update case completed `MERGE 1000`; the result was
   1,000 EPQ-updated rows, zero directly updated rows, and 1,000 total.
2. `reset-delete.sql`, then `tx-delete-a.sql` concurrently with
   `tx-delete-b.sql`. The delete case completed `MERGE 1000`; all 1,000 rows
   were present after the matched-to-not-matched retries.
3. `reset-key-update.sql`, then `tx-key-update-a.sql` concurrently with
   `tx-key-update-b.sql`. The key-update case completed `MERGE 1`; the target
   held `(10001, 1)` and the unmatched source row was inserted as `(1, 100)`.

Each MERGE was followed by `SELECT 42`, which returned successfully. The three
backend sessions completed without `ERROR`, `FATAL`, `PANIC`, or `SIGSEGV`. This
is a negative probe and does not add to the independent crash count. It covers
single-node utility execution; distributed execution was not exercised.
