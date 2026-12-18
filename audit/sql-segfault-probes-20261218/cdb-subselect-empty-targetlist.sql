CREATE ROLE segprobe LOGIN;
SET ROLE segprobe;
CREATE TEMP TABLE empty_target ();

-- Empty target lists are allowed in a plain SELECT.
SELECT FROM empty_target;

-- A zero-column NOT IN subquery is rejected during parse analysis, before
-- CDB's NOT IN pull-up can inspect its target list.
SELECT 1 WHERE 1 NOT IN (SELECT * FROM empty_target);

SELECT 42;
DROP TABLE empty_target;
RESET ROLE;
DROP ROLE segprobe;
