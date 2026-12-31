# `pg_get_object_address` storage user mapping type confusion

## Reachability

`pg_get_object_address(text, text[], text[])` is callable by an ordinary
database role. A privileged administrator creates a storage server and a
mapping for that role. The role then calls the function with the storage
mapping object type, its role name, and server name.

## Reproducer

```sql
CREATE ROLE sqlhunt_storage_map_user;
CREATE STORAGE SERVER sqlhunt_storage_map_server OPTIONS (endpoint 'example');
CREATE STORAGE USER MAPPING FOR sqlhunt_storage_map_user
  STORAGE SERVER sqlhunt_storage_map_server;
SET ROLE sqlhunt_storage_map_user;
SELECT pg_get_object_address(
  'storage user mapping',
  ARRAY['sqlhunt_storage_map_user'],
  ARRAY['sqlhunt_storage_map_server']);
SELECT 42;
```

Against the pre-fix ASAN/assert build, the lookup terminated the backend:

```text
FATAL:  Unexpected internal error (assert.c:50)
DETAIL:  ("ptr == NULL || nodeTag(ptr) == type", File: "../../../src/include/nodes/nodes.h", Line: 197)
server closed the connection unexpectedly
```

The next connection succeeded. `OBJECT_STORAGE_USER_MAPPING` was routed to
`get_object_address_unqualified()` and its `List` argument was cast to a
`String`. The dedicated lookup now resolves the role, server, and mapping
catalog tuple.

## Verification

The fix and regression case were compiled in the release rollup build. The
same SQL setup and lookup then ran as the non-superuser and returned
`(6131,16386,0)`; `SELECT 42` succeeded. The regression case is added to
`object_address.sql` and its expected output.
