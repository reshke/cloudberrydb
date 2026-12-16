\set ON_ERROR_STOP on
CREATE TEMP TABLE driver(id int, v int, payload text, removed text);
CREATE TEMP TABLE driver_audit(id int, v int, payload text, removed text);
ALTER TABLE driver ALTER COLUMN payload SET STORAGE EXTERNAL;
ALTER TABLE driver_audit ALTER COLUMN payload SET STORAGE EXTERNAL;
ALTER TABLE driver DROP COLUMN removed;
ALTER TABLE driver_audit DROP COLUMN removed;

INSERT INTO driver
SELECT i, 0, repeat('ffoob' || i::text, 4000)
FROM generate_series(1, 100) AS rows(i);

CREATE FUNCTION pg_temp.capture_driver_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO driver_audit(id, v, payload)
    VALUES (NEW.id, NEW.v, NEW.payload);
    PERFORM to_jsonb(NEW);
    RETURN NEW;
END
$$;

CREATE TRIGGER capture_driver_update
AFTER UPDATE ON driver
FOR EACH ROW EXECUTE FUNCTION pg_temp.capture_driver_update();

UPDATE driver SET v = v + 1 WHERE id BETWEEN 1 AND 100;
SELECT count(*) AS copied_rows,
       bool_and(d.v = 1 AND a.v = 1 AND d.payload = a.payload) AS values_match
FROM driver d JOIN driver_audit a USING (id);
SELECT 42;
