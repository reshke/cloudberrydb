BEGIN;
UPDATE merge_concurrent_probe.target SET v = v + 1;
SELECT pg_sleep(1.5);
COMMIT;
