# SQL crash probes (2026-12-16)

## Encoding conversion boundary matrix

Ran `conversion-edge-matrix.sql` against the existing local one-segment
Cloudberry cluster (`3.0.0-devel+dev.9243.g3a1ba4e1fd1`, assert build). It
attempted 272,640 `convert_from(bytea, encoding)` calls: every individual byte
for all 41 server encodings, plus every two-byte sequence with a high-bit lead
byte for `EUC_CN`, `EUC_TW`, `EUC_JIS_2004`, `MULE_INTERNAL`, `GBK`, `UHC`,
`GB18030`, and `JOHAB`. Per-input conversion errors were caught; the block
completed and the same session returned `42` afterward. No SQL-reachable crash
was observed. This is a negative probe, not a finding.

## Datetime and numeric formatting

Ran `datetime-number-format-fuzz.sql` on the same assert build. It made 20,000
calls across `to_timestamp`, `to_date`, `to_number`, and timestamp `to_char`,
using deterministic combinations of valid and malformed format tokens and
inputs. Expected SQL errors were caught; the block completed and the same
session returned `42`. No SQL-reachable crash was observed. This is a negative
probe, not a finding.

## Date/time/interval text input

Ran `datetime-input-fuzz.sql` on the same assert build. It made 18,000 casts
across `date`, `time`, `timetz`, `timestamp`, `timestamptz`, and `interval`,
using deterministic combinations of date fields, timezone names and offsets,
interval syntax, long numbers, punctuation, and multibyte text. Expected input
errors were caught; the block completed and the same session returned `42`.
No SQL-reachable crash was observed. This is a negative probe, not a finding.

## CDB correlated aggregate pull-up with deep joins

Source review found that `ProcessSubqueryToJoin_walker()` and
`RemoveInnerJoinQuals_walker()` recurse without local stack-depth checks. A
correlated aggregate query with 100 and 300 inner joins completed planning.
The 600-join GPORCA plan was canceled after prolonged join-order search. A
600-join run with GPORCA disabled ended with the backend terminated by signal
9; the postmaster recovered and subsequent coordinator and segment queries
returned normally. No SIGSEGV or backtrace was recorded. This is a resource
kill/inconclusive probe, not a finding; it is excluded from the target count.

## CDB recursive planner and dispatcher candidates

Reviewed the unguarded recursion in `cdbpath_create_motion_path()` by making
views of the form `SELECT a FROM previous_view ORDER BY a + 1 LIMIT 100`, then
explaining the outer view. A 1,000-view chain completed planning and produced
1,001 `Subquery Scan` nodes with one `Gather Motion`. The 2,000-view chain's
`EXPLAIN` backend was later terminated by signal 9; the postmaster recovered,
and the probe transaction rolled back. No SIGSEGV or backtrace was recorded.
This is a resource kill/inconclusive probe, not a finding.

Also reviewed `markbit_dep_children()`, which recursively walks the dispatcher
slice dependency graph. A short nested aggregate-view chain executed with eight
dependent slices. A 50-level chain failed before dispatch because the segment
hit its 30-connection limit (including the FTS reserve). No crash was observed;
the deep path remains unverified and is excluded from the finding count.

The recursive CDB nullability helpers `expr_is_null_if_null()` and
`is_exprs_nullable_internal()` were exercised with correlated aggregate and
`NOT IN` expressions. 3,000 strict operators completed, while deeper cases
returned the normal `stack depth limit exceeded` error at the default 2 MiB
limit and at a session limit of 7 MiB. No SIGSEGV occurred; these are negative
probes, not findings.

Also reviewed PostgreSQL's recursive `examine_simple_variable()` statistics
lookup. A 1,000-view chain with `LIMIT 1000000` at each level retained 1,002
`Limit` nodes and planned an equality filter successfully. The same probe at
1,800 levels was terminated by signal 9 while planning `EXPLAIN`; the
postmaster recovered and the transactional DDL rolled back. No SIGSEGV or
backtrace was recorded, so this is a resource kill/inconclusive probe, not a
finding.

## JSONPath text parser

Ran `jsonpath-text-parser-fuzz.sql` on the same assert build. It attempted
5,000 deterministic malformed/valid token combinations plus a 3,000-level
parenthesized path. Expected parse errors were caught; the block completed and
the same session returned `42`. No SQL-reachable crash was observed. This is a
negative probe, not a finding.
