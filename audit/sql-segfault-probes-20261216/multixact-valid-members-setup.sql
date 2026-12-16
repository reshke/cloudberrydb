DROP SCHEMA IF EXISTS mx_valid_members_probe CASCADE;
DROP ROLE IF EXISTS mx_valid_members_reader;
CREATE ROLE mx_valid_members_reader LOGIN;
CREATE SCHEMA mx_valid_members_probe;
CREATE TABLE mx_valid_members_probe.locked (id int PRIMARY KEY);
INSERT INTO mx_valid_members_probe.locked VALUES (1);
GRANT USAGE ON SCHEMA mx_valid_members_probe TO mx_valid_members_reader;
GRANT SELECT ON mx_valid_members_probe.locked TO mx_valid_members_reader;
