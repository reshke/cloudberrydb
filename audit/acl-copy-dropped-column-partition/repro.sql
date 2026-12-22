-- Run the first two statements as a superuser in a fresh database.
CREATE ROLE regex_hunt_20261222 NOSUPERUSER;
CREATE SCHEMA acl_hunt_20261222 AUTHORIZATION regex_hunt_20261222;

-- Run the rest as the ordinary schema/table owner.
SET ROLE regex_hunt_20261222;
SET search_path = acl_hunt_20261222;
CREATE TABLE acl_parent_20261222 (a int, b int, c int) PARTITION BY RANGE (b);
GRANT SELECT (c) ON acl_parent_20261222 TO PUBLIC;
ALTER TABLE acl_parent_20261222 DROP COLUMN a;
CREATE TABLE acl_child_20261222 PARTITION OF acl_parent_20261222
    FOR VALUES FROM (0) TO (10);
SELECT 42;
