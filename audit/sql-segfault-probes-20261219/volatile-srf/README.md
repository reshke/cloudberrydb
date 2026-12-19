# Volatile set-returning catalog functions

Ran 22 read-only SQL probes against volatile set-returning functions and
catalog views as an ordinary role in a local assert-enabled utility-mode
postmaster. The set covered relation-size aggregation, distributed transaction
and snapshot views, locks, statistics, partition tree traversal, text-search
statistics, and multixact lookup. Four calls returned catchable SQL errors,
including the expected utility-mode errors for Cloudberry segment metadata.
The block completed, `SELECT 42` succeeded, and no SIGSEGV occurred.

`get_ao_distribution()` is excluded from the SQL corpus: calling it in this
utility-only test server hits its explicit `Gp_role == GP_ROLE_DISPATCH`
assertion and aborts with SIGABRT. That is a harness-mode assertion, not a
normal distributed SQL SIGSEGV candidate. The call is not counted.
The exact SQL, abort report, and top stack frames are recorded in
[`get-ao-distribution-utility-mode-abort.txt`](get-ao-distribution-utility-mode-abort.txt).

Reproduction SQL and output are in [`probe.sql`](probe.sql) and
[`probe.out`](probe.out).
