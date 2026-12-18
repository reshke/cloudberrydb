BEGIN;
UPDATE merge_concurrent_probe.target SET id = 10001, v = 1 WHERE id = 1;
SELECT pg_sleep(1.5);
COMMIT;
