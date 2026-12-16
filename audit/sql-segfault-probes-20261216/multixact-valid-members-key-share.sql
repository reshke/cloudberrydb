BEGIN;
SELECT id
FROM mx_valid_members_probe.locked
WHERE id = 1
FOR KEY SHARE;
SELECT pg_sleep(30);
COMMIT;
