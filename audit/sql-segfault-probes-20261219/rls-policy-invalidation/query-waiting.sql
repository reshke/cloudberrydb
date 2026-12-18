SELECT count(*)
FROM pg_locks l
JOIN pg_stat_activity a USING (pid)
WHERE l.relation = 'pg_auth_members'::regclass
  AND l.mode = 'AccessShareLock'
  AND NOT l.granted
  AND a.usename = 'rls_owner'
  AND position('rls_test.t' in a.query) > 0;
