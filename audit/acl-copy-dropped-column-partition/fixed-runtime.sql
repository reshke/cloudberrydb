DROP SCHEMA IF EXISTS acl_runtime_schema_20261222 CASCADE;
DROP ROLE IF EXISTS acl_runtime_owner_20261222;
DROP ROLE IF EXISTS acl_runtime_reader_20261222;
CREATE ROLE acl_runtime_owner_20261222;
CREATE ROLE acl_runtime_reader_20261222;
CREATE SCHEMA acl_runtime_schema_20261222 AUTHORIZATION acl_runtime_owner_20261222;
SET ROLE acl_runtime_owner_20261222;
SET search_path = acl_runtime_schema_20261222;
CREATE TABLE acl_parent_20261222 (a int, b int, c int) PARTITION BY RANGE (b);
GRANT SELECT (c) ON acl_parent_20261222 TO acl_runtime_reader_20261222;
ALTER TABLE acl_parent_20261222 DROP COLUMN a;
CREATE TABLE acl_child_20261222 PARTITION OF acl_parent_20261222
    FOR VALUES FROM (0) TO (10);
SELECT has_column_privilege('acl_runtime_reader_20261222', 'acl_child_20261222', 'b', 'SELECT') AS b_select,
       has_column_privilege('acl_runtime_reader_20261222', 'acl_child_20261222', 'c', 'SELECT') AS c_select;
SELECT 42;
