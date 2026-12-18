CREATE TEMP TABLE stale_rec_probe (a int, b text);
INSERT INTO stale_rec_probe VALUES (7, 'old');
BEGIN;
DECLARE stale_cur CURSOR WITH HOLD FOR
  SELECT stale_rec_probe FROM stale_rec_probe;
COMMIT;
ALTER TABLE stale_rec_probe ADD COLUMN c text;
FETCH ALL FROM stale_cur;
SELECT 42;
