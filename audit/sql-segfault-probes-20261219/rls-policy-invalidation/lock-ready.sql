SELECT count(*)
FROM pg_locks l
JOIN pg_stat_activity a USING (pid)
WHERE l.relation = 'pg_auth_members'::regclass
  AND l.mode = 'AccessExclusiveLock'
  AND l.granted
  AND a.query LIKE 'LOCK TABLE pg_auth_members%';
