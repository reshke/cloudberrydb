-- Run as an administrative role on a fresh test database.
DROP SCHEMA IF EXISTS rls_test CASCADE;
DROP ROLE IF EXISTS rls_owner;
DROP ROLE IF EXISTS dropme;
DROP ROLE IF EXISTS keepme;

CREATE ROLE rls_owner LOGIN;
CREATE ROLE dropme NOLOGIN;
CREATE ROLE keepme NOLOGIN;
CREATE SCHEMA rls_test AUTHORIZATION rls_owner;

SET ROLE rls_owner;
CREATE TABLE rls_test.t (id integer);
ALTER TABLE rls_test.t ENABLE ROW LEVEL SECURITY;
ALTER TABLE rls_test.t FORCE ROW LEVEL SECURITY;
CREATE POLICY p ON rls_test.t FOR SELECT TO dropme, keepme USING (true);
RESET ROLE;
