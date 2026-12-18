SET search_path = rowconv_priv, pg_catalog;
CREATE TABLE rowconv_parent (a integer, b integer, c integer);
CREATE TABLE rowconv_child (d integer) INHERITS (rowconv_parent);
INSERT INTO rowconv_child VALUES (257, 4, 5, 6);
BEGIN;
DECLARE rowconv_cur CURSOR WITH HOLD FOR
    SELECT x AS child_row FROM rowconv_child AS x ORDER BY a;
COMMIT;
ALTER TABLE rowconv_parent ALTER COLUMN a TYPE text USING a::text;
ALTER TABLE rowconv_parent DROP COLUMN b;
ALTER TABLE rowconv_parent DROP COLUMN c;
CREATE TABLE rowconv_sink (v rowconv_parent);
CREATE PROCEDURE rowconv_copy_cursor(cur refcursor)
LANGUAGE plpgsql AS $$
DECLARE
    r record;
    val rowconv_parent;
BEGIN
    FETCH cur INTO r;
    val := r.child_row::rowconv_parent;
    INSERT INTO rowconv_sink VALUES (val);
    CLOSE cur;
END;
$$;
CALL rowconv_copy_cursor('rowconv_cur');
SELECT 42;
