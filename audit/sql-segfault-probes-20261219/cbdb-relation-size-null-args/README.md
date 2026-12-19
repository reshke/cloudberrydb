# `cbdb_relation_size` NULL arguments: candidate rejected

The C-backed `cbdb_relation_size(oid[], text)` catalog entry does not spell
out `proisstrict` in `pg_proc.dat`, which initially suggested that the function
could receive NULL arguments and dereference them through `PG_GETARG_*`.

That is not its catalog behavior: `pg_proc.proisstrict` has
`BKI_DEFAULT(t)`, and the initialized catalog reports `proisstrict = true` for
OID 8961. An ordinary role has EXECUTE, but strict-call handling bypasses the
C function when either argument is NULL.

Probe as an ordinary login role:

```sql
SELECT count(*)
FROM pg_catalog.cbdb_relation_size(NULL::oid[], 'main');
SELECT 42;
```

The first query returned `0`; the second returned `42`. No crash occurred, so
this is not a finding.
