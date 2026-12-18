# RLS policy invalidation race probe

## Candidate reviewed

`get_policies_for_relation()` iterates policy descriptors stored in
`relation->rd_rsdesc`. `check_role_for_policy()` reads `roles[i]` from the
policy's `ArrayType` while `has_privs_of_role()` can wait on
`pg_auth_members`. A concurrent role drop can publish catalog/relcache
invalidations while that query is waiting, so this is a plausible stale-policy
pointer path in source.

## Cloudberry reproduction

The SQL schedule in this directory used a local ordinary postmaster from the
`sql-segfault-search-next-30` build. Test role `rls_owner` owned a table with
FORCE ROW LEVEL SECURITY and a SELECT policy for `dropme, keepme`. The
administrative session held `ACCESS EXCLUSIVE` on `pg_auth_members`; the
`rls_owner` SELECT was observed waiting for `ACCESS SHARE`; then the
administrative session ran `DROP OWNED BY dropme; DROP ROLE dropme; COMMIT`.

Both lock gates were observed. On the regular assert build, both clients exited
0, the SELECT completed, and a follow-up `SELECT 42` succeeded. The same SQL
schedule was repeated with AddressSanitizer instrumentation enabled for
`src/backend/rewrite/rowsecurity.c` (the file containing
`check_role_for_policy()`); both clients again exited 0, `SELECT 42` succeeded,
and the server log contained no ASan report, SIGSEGV, or PANIC. The test did
not confirm a Cloudberry memory-safety failure, so this is excluded from the
new-finding count. It is not evidence that the adjacent PostgreSQL finding is
present in Cloudberry.

The `baseline/` and `asan/` directories retain the gate results, client output,
health query, and server-log delta. SQL is split into the setup, lock-holder,
reader, and role-drop files. Re-run them with the same three-session schedule;
use a normal Cloudberry postmaster and monitor `pg_locks` using the two probe
queries before sending the role-drop statements.
