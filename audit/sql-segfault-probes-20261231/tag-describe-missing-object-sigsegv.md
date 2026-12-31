# Missing tag OID crashes pg_describe_object

Baseline runtime: Cloudberry 3.0.0-devel+dev.9584.gfeea09d5e49, assert-enabled local cluster.

An unprivileged role can crash a backend with one call to the public built-in
pg_describe_object function:

    SET ROLE sqlhunt_storage_map_user;
    SELECT pg_catalog.pg_describe_object(6461::oid, 0::oid, 0);

6461 is the pg_tag catalog OID ('pg_catalog.pg_tag'::regclass). The function
has default ACLs, which include EXECUTE for PUBLIC. Catalog ACL inspection
returned public_execute = true; sqlhunt_storage_map_user is NOSUPERUSER.

The backend received SIGSEGV. Verbatim server log stack:

    PANIC: Unexpected internal error: Segment process received signal SIGSEGV
    1    libc.so.6 <symbol not found> + 0xa41a1330
    2    postgres TagGetNameByOid + 0x7b
    3    postgres getObjectDescription + 0x167a
    4    postgres pg_describe_object + 0x12d
    ...
    server process (PID 1990863) was terminated by signal 11: Segmentation fault
    Failed process was running: SET ROLE sqlhunt_storage_map_user; SELECT pg_catalog.pg_describe_object(6461::oid, 0::oid, 0);

The postmaster recovered and a new connection returned SELECT 42.

TagGetNameByOid() (src/backend/commands/tag.c) handles a missing cache tuple
when missing_ok is true by setting tagname to NULL, then falls through to
ReleaseSysCache(tuple) with an invalid tuple. The object description and
identity SQL functions call it with missing_ok = true. Returning NULL
immediately for the missing tuple avoids the invalid release.

The existing object_address regression now includes
('pg_tag'::regclass, 0, 0) in the missing-object matrix. A rebuilt backend
passed the three-object-function query as a newly created NOSUPERUSER role:
the identity fields were NULL, the type was tag, pg_describe_object returned
NULL, and the following SELECT 42 succeeded. make -C src/backend -j2 postgres
succeeded. The full regression harness was not run.
