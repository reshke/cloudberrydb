-- Run as a superuser: max_stack_depth is superuser-settable.
DROP SCHEMA IF EXISTS recurse_probe CASCADE;
DROP ROLE IF EXISTS recurse_probe;
CREATE ROLE recurse_probe LOGIN;
CREATE SCHEMA recurse_probe AUTHORIZATION recurse_probe;

SET ROLE recurse_probe;
CREATE FUNCTION recurse_probe.recurse_sql() RETURNS int
LANGUAGE sql AS 'SELECT recurse_probe.recurse_sql()';
CREATE FUNCTION recurse_probe.recurse_pl() RETURNS int
LANGUAGE plpgsql AS $$ BEGIN RETURN recurse_probe.recurse_pl(); END $$;
RESET ROLE;

SET max_stack_depth = '100kB';
SET ROLE recurse_probe;
SELECT recurse_probe.recurse_sql(); -- stack depth limit exceeded
SELECT recurse_probe.recurse_pl();  -- stack depth limit exceeded
SELECT 42;                        -- succeeds in same session
RESET ROLE;
RESET max_stack_depth;

DROP SCHEMA recurse_probe CASCADE;
DROP ROLE recurse_probe;
