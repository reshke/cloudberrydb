BEGIN;
DELETE FROM merge_concurrent_probe.target WHERE id % 2 = 0;
SELECT pg_sleep(1.5);
COMMIT;
