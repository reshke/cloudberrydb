# Stale record output and HashJoin rescan follow-ups

These are negative follow-ups to two core candidates.

## Record output after rowtype alteration

`record_out()` in `src/backend/utils/adt/rowtypes.c` eventually calls
`record_deform_tuple()`, which validates the tuple against the current row
descriptor before deforming it. A holdable cursor kept a row from a temporary
table across commit; after adding a column, fetching and outputting the old
row returned `(7,old,)` and the same session returned `42`. No backend failure
was observed. SQL and compact client output are in `record-output.sql` and
`record-output.out`.

## Multi-batch HashJoin rescan

The probe builds two 200,000-row tables with a skewed key, uses 4 MB
`work_mem`, and makes a correlated lateral subquery return one row from a
HashJoin on each outer iteration. `EXPLAIN ANALYZE` showed four hash batches
and three HashJoin loops, but the Hash and its input Seq Scan also ran three
times and each processed 200,000 rows. The hash table was rebuilt on each
loop, so this SQL shape did not exercise reuse of the old hash table through
`ExecReScanHashJoin()` and does not confirm the stale-skew-table candidate.
The SQL and plan are in `hashjoin-rescan.sql` and `hashjoin-rescan.out`.
