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
CREATE TABLE rowconv_sink (a_len integer, d integer);
CREATE FUNCTION rowconv_echo_srf(v rowconv_child) RETURNS SETOF rowconv_child
LANGUAGE plpgsql AS $$
BEGIN
    RETURN NEXT v;
END;
$$;
CREATE PROCEDURE rowconv_run_srf(cur refcursor)
LANGUAGE plpgsql AS $$
DECLARE
    r record;
BEGIN
    FETCH cur INTO r;
    INSERT INTO rowconv_sink SELECT length(a), d
        FROM rowconv_echo_srf(r.child_row);
    CLOSE cur;
END;
$$;
CALL rowconv_run_srf('rowconv_cur');
SELECT 42;
