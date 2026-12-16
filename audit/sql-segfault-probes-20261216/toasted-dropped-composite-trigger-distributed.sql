\set ON_ERROR_STOP on
SET optimizer = off;
SET search_path = sqlseg_toast_probe_20261216, pg_catalog;

CREATE TABLE src (id int, junk text, b text, v int)
    DISTRIBUTED BY (id);
ALTER TABLE src ALTER COLUMN b SET STORAGE EXTERNAL;
INSERT INTO src VALUES (1, 'x', repeat('ffoob', 4000), 0);
ALTER TABLE src DROP COLUMN junk;

CREATE TABLE snap2 (big text, whole jsonb) DISTRIBUTED BY (big);

CREATE FUNCTION snapshot(p sqlseg_toast_probe_20261216.src) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sqlseg_toast_probe_20261216.snap2 (big, whole)
    VALUES (p.b, to_jsonb(p));
END
$$;

CREATE FUNCTION bump() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM sqlseg_toast_probe_20261216.snapshot(NEW);
    RETURN NULL;
END
$$;

CREATE TRIGGER src_au
AFTER UPDATE ON src
FOR EACH ROW EXECUTE FUNCTION bump();

SET plan_cache_mode = force_generic_plan;
UPDATE src SET v = v + 1 WHERE id = 1;

SELECT count(*), max(length(big)), max(length(whole::text)) FROM snap2;
SELECT 42;
