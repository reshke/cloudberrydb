# Prepared statement deallocated during planning: confirmed SQL-reachable SIGSEGV

## Result

Confirmed repeatable coordinator SIGSEGV while executing a prepared statement as an effective `NOSUPERUSER` role. Two consecutive runs under `sqlseg_plan_uaf_probe` crashed on `EXECUTE victim_6`; the postmaster recovered and accepted a subsequent `SELECT 42`.

The role is allowed to create functions in its own schema. The captured psql output prints `current_user = sqlseg_plan_uaf_probe` and `rolsuper = f`. The local test cluster's `pg_hba.conf` has no direct-login rule for this role, so the harness connected as the test owner and used `SET ROLE`; the SQL statements after that ran with the non-superuser effective identity.

Test server reported:

```text
PostgreSQL 16.9 (Apache Cloudberry 3.0.0-devel+dev.9572.gfb881e7d14f build dev)
```

The running server executable SHA-256 was `08a52fa4136baf2c51240e63d6af751e735e320cb1db2265ea8f727199db04ba`. Its build commit was `fb881e7d14f738b5f018eb809b5ebb31f841033b`. The audited worktree is at `feea09d5e49b4702ee7479ee258e6dd56b488701`; `src/backend/utils/cache/plancache.c` and `src/backend/commands/prepare.c` match the tested build commit byte-for-byte.

## Reproducer

Run `prepared-plan-source-reuse-uaf-followup.sql`. The `kill_stmt()` function is declared `IMMUTABLE`, so planning its prepared query invokes it during constant folding. It calls a volatile PL/pgSQL helper that deallocates the prepared statement currently being planned and performs 300 `PREPARE`/`DEALLOCATE` cycles to reuse the freed memory. The first five executions return the expected missing-prepared-statement error; the sixth reliably reaches the stale cached-plan source and segfaults.

The role needs only normal schema privileges to create the two functions. It does not need to be superuser or hold `pg_execute_server_program`. The psql transcript is in `prepared-plan-source-reuse-uaf-followup.out`.

## Crash log

Postmaster log from the run at 2026-12-30 20:39:10 MSK:

```text
PANIC: Unexpected internal error: Master process received signal SIGSEGV
1    0x558e4c580f82 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x1c2
2    0x558e4c340d8f postgres <symbol not found> + 0x4c340d8f
3    0x7fe59975a330 libc.so.6 <symbol not found> + 0x9975a330
4    0x558e4c54cb69 postgres <symbol not found> + 0x4c54cb69
5    0x558e4c54cdc5 postgres GetCachedPlan + 0x135
6    0x558e4bec5284 postgres ExecuteQuery + 0x184
7    0x558e4c34a58e postgres standard_ProcessUtility + 0x83e
8    0x558e4c349cb7 postgres ProcessUtility + 0x117
9    0x558e4c3491ba postgres <symbol not found> + 0x4c3491ba
10   0x558e4c347ae2 postgres <symbol not found> + 0x4c347ae2
11   0x558e4c3476fc postgres PortalRun + 0x24c
12   0x558e4c33c56b postgres exec_simple_query + 0x87b
13   0x558e4c33fb77 postgres PostgresMain + 0xe47

server process (PID 1595643) was terminated by signal 11: Segmentation fault
Failed process was running: EXECUTE victim_6;
```

Disassembly of the exact running executable maps `GetCachedPlan + 0x135` to the return address immediately after its call to `ReleaseGenericPlan()`. The inner frames include the generic-plan release path.

## Source-level cause

`BuildCachedPlan()` calls `pg_plan_queries()` (`plancache.c:979-980`). Planning constant-folds the user-defined immutable function, which re-enters SQL and executes `DEALLOCATE victim_N`. `DropPreparedStatement()` then calls `DropCachedPlan()`, whose `MemoryContextDelete(plansource->context)` frees the active `CachedPlanSource` (`prepare.c:665-678`, `plancache.c:518-540`).

After planning returns, `GetCachedPlan()` calls `ReleaseGenericPlan(plansource)` and continues using `plansource` (`plancache.c:1291-1309`). With the context freed and reused by the helper's churn, this dereferences stale plan-source state and crashes. The existing `RecheckPreparedStatement()` guard in `ExecuteQuery()` runs after parameter evaluation (`prepare.c:772-779`); it does not cover SQL re-entry from the planner while `GetCachedPlan()` is building a plan.

This is the confirmed, memory-churned follow-up to `prepared-self-deallocate-during-planning-no-crash.md`: that earlier no-churn reproducer remains accurately recorded as non-crashing, while this variant establishes the crash. It is also a separate execution point from the existing parameter-evaluation recheck path; final issue/CVE deduplication should treat both under the prepared-plan lifetime root cause.

## Patch verification on the active rollup

Rebuilt `src/backend/postgres` from the active worktree, including the local
`GetCachedPlan()` source pin and `BuildCachedPlan()` dropped-source guard. Ran
the same SQL body as the non-superuser role `sqlseg_plan_uaf_probe` against a
disposable single-user test database. The test body was supplied with each
function definition on one line because single-user mode reads one command per
line. All six `EXECUTE victim_N` calls returned catchable SQLSTATE `55000`
(`cached plan source was dropped while building a plan`); the final `SELECT
42` succeeded and the backend exited normally. Captured output:
`prepared-plan-source-reuse-uaf-patched-single-user.out`.

Patched backend SHA-256: `0459ef6f29c54ec1ad129c02efb66e6981d125d00783371fbd37cea59e00ed71`.
This verifies the coordinator planning path in single-user mode; it does not
exercise MPP dispatch.
