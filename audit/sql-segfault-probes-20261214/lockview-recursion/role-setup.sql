-- Run as a superuser in the test database.
CREATE ROLE viewlock_dispatch_user LOGIN;
GRANT CREATE ON DATABASE postgres TO viewlock_dispatch_user;
