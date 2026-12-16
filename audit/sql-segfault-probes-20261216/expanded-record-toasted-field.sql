\set ON_ERROR_STOP on
CREATE TEMP TABLE toasted_hole (id int, junk text, b text);
ALTER TABLE toasted_hole ALTER COLUMN b SET STORAGE EXTERNAL;
INSERT INTO toasted_hole VALUES (1, 'x', repeat('ffoob', 4000));
ALTER TABLE toasted_hole DROP COLUMN junk;

CREATE FUNCTION pg_temp.toasted_hole_test() RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    r toasted_hole;
BEGIN
    SELECT * INTO r FROM toasted_hole;
    RETURN r.b = (to_jsonb(r) ->> 'b');
END
$$;

SELECT pg_temp.toasted_hole_test();
SELECT 42;
