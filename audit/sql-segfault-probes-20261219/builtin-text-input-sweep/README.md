# Built-in scalar text input sweep

`probe.sql` applies 15 malformed and boundary strings to the defined built-in
base, domain, range, and multirange types in `pg_catalog` (77 types, 1,155
casts). Expected input errors were caught inside PL/pgSQL. The server remained
available and returned `SELECT 42`; no SIGSEGV was observed.

This is a broad smoke sweep. It does not replace focused fuzzing of individual
input parsers or establish coverage of binary receive functions.
