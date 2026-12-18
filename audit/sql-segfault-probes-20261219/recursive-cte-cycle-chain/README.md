# Recursive CTE `SEARCH`/`CYCLE` chain

Ran the SQL in `repro.sql` against the local assert-enabled Cloudberry 3.0.0-devel
utility server (PostgreSQL 16.9, zero configured segments). The recursive CTE
walks a chain of 6,000 values, then links back to 1. `SEARCH DEPTH FIRST` builds
its ordering path and `CYCLE` detects the repeated key and stops recursion. The
query returned 6,001 rows, maximum cycle-path length 6,001, and one cycle row;
the same connection then returned `42`. No backend crash occurred.

This raises the previously tested SEARCH/CYCLE path depth from 500 to 6,000,
but is a negative result, not a finding. Utility mode exercises the local
executor only; it does not test segment execution or MPP dispatch.
