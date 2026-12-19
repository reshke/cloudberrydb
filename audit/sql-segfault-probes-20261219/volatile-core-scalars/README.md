# Volatile scalar `pg_catalog` probe

Ran 49 bounded calls to public or ordinary-role-callable volatile scalar
functions in a local assert-enabled utility-mode postmaster. The set covered
Cloudberry execution/statistics accessors, relation-size helpers, advisory
locks, transaction-status functions, random functions, and array sampling and
shuffling. Five calls returned catchable SQL errors. The DO block completed,
`SELECT 42` succeeded afterward, and no backend termination or SIGSEGV was
observed. Stateful or cluster-management functions and set-returning functions
were excluded. This is a negative probe, not a finding.

Reproduction SQL and output are in [`probe.sql`](probe.sql) and
[`probe.out`](probe.out).
