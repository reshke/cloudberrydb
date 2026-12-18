# pgoutput partition DDL probe

Ran [`probe.sql`](probe.sql) against the current branch's assert build in an
isolated single-node utility backend with `wal_level=logical`. The publication
uses `publish_via_partition_root = true`; its attached leaves include reordered
columns and a dropped leading column. The probe consumes `pgoutput` binary
changes after inserts, updates, and root-column add/drop/add DDL, with 5-KiB
text values to exercise TOAST handling.

Observed 110 messages after 100 inserts, 60 after 50 updates, and 5 after
post-DDL insert. The backend then returned `SELECT 42`, and the script removed
the publication, schema, and logical slot. The session completed without
`ERROR`, `FATAL`, `PANIC`, or `SIGSEGV`. This is a negative probe and does not
add to the independent crash count. It covers single-node utility execution;
distributed execution was not exercised.
