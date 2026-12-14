# Untriaged candidate: deep inlined CTE chain

A generated SQL statement containing 10,001 `NOT MATERIALIZED` CTEs was run as the ordinary role `vulntest` with `optimizer=off` on Cloudberry 16.9. The stand-alone backend exited with status `-11` (SIGSEGV) while processing the query.

This is only a candidate, not yet a confirmed report: ptrace is blocked in the environment, no core file was produced, and the crashing function/backtrace and minimum reproducer depth have not been established. Do not count this toward confirmed findings until those are verified.

`repro.sql` starts with `SET SESSION AUTHORIZATION vulntest`, so the role must exist in the test cluster. The recorded invocation used a stand-alone backend with `gp_role=utility`, `gp_dbid=-1`, and `gp_contentid=-1`.
