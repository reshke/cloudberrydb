-- Run as viewlock_dispatch_user in normal gp_role=dispatch mode.
CREATE SCHEMA vlock_dispatch AUTHORIZATION viewlock_dispatch_user;
CREATE VIEW vlock_dispatch.v0 AS SELECT 1 AS x;
CREATE VIEW vlock_dispatch.v1 AS SELECT * FROM vlock_dispatch.v0;

DO $body$
DECLARE
    i integer;
BEGIN
    FOR i IN 2..20000 LOOP
        EXECUTE format('CREATE VIEW vlock_dispatch.v%s AS SELECT * FROM vlock_dispatch.v%s', i, i - 1);
    END LOOP;
END
$body$;

BEGIN;
LOCK TABLE vlock_dispatch.v20000 IN ACCESS SHARE MODE;
COMMIT;
