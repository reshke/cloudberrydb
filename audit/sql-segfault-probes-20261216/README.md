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

## Built-in multirange binary receive

Sent 320 deterministically generated binary `COPY` rows to a temporary
`int4multirange` table. The cases varied multirange counts, range lengths and
flags, truncated messages, inconsistent lengths, overlapping ranges, and
trailing bytes. Invalid rows raised normal input/allocation errors; `psql`
completed with exit status 0 and the final `SELECT 42` succeeded. The
postmaster start time was unchanged and the current log contains no new
`SIGSEGV`, `PANIC`, or backend termination for this probe. No crash was
observed.

## Deep partition UPDATE attribute translation

Source review found that `adjust_inherited_attnums_multilevel()` recursively
translates update-column numbers through a partition chain without a local
stack-depth check. Created nested range-partition chains with 250 and 500
edges and ran:

```sql
EXPLAIN (COSTS OFF)
UPDATE part_adj_deep_20261216.p0
SET a = a + 1 WHERE a = 0 RETURNING a;
```

Both plans reached the leaf (`p250` / `p500`) and completed; the subsequent
`SELECT 42` succeeded and both temporary schemas were dropped. The
partition-expansion recursion itself calls `check_stack_depth()`. No
SQL-reachable SIGSEGV was observed in this bounded test; this candidate is
not counted as a finding.

## Extended-statistics combination recursion

Reviewed `generate_combinations_recurse()` in `statistics/mvdistinct.c` as a
possible stack-overflow path during `ANALYZE`. SQL creation is capped at
`STATS_MAX_DIMENSIONS` (8) by `statscmds.c` before the statistics builder is
called, so this recursion cannot be made deep through SQL. The apparent
large-`n` allocation arithmetic is likewise unreachable from a valid
statistics object. No crash candidate was confirmed.

## Built-in range and multirange operations at integer boundaries

Ran [`range-multirange-boundary.sql`](range-multirange-boundary.sql) on the
local assert build. It generated `int4range` values from 144 combinations of
NULL/infinite, `INT32_MIN`, `INT32_MAX`, and small integer endpoints with all
four inclusive/exclusive bound forms. Expected range-construction overflows
were caught; pairwise range intersection, ordering/containment operators,
`range_merge`, and multirange union/difference/intersection and predicates
completed. The following `SELECT 42` succeeded, postmaster start time was
unchanged, and the current coordinator log has no new backend termination,
`PANIC`, or `SIGSEGV`. No crash was observed.

## Array operations at signed 32-bit subscript boundaries

Ran [`array-int32-boundary.sql`](array-int32-boundary.sql). It generated arrays
with zero through three elements at lower bounds `INT32_MIN`, `-1`, `0`, `1`,
and `INT32_MAX`, then exercised dimensions, upper/lower bounds, fetches,
slices, prepend/append/concatenation, and element assignment at the first and
last subscripts and just beyond the end where representable. Expected bounds
errors were caught. The DO block completed and `SELECT 42` succeeded; the
postmaster start time was unchanged and the current log has no new backend
termination, `PANIC`, or `SIGSEGV`. No crash was observed.

## AO large-content block read

Ran [`ao-large-content.sql`](ao-large-content.sql) against the local
one-segment assert build. Inserted the same eight text sizes in row-oriented
and column-oriented AO tables: 32,767, 32,768, 32,769, 65,535, 65,536,
65,537, 1,048,576, and 3,000,000 bytes. Scans computed each length and MD5;
all values matched. The following `SELECT 42` and a coordinator-to-segment
query succeeded. Postmaster start time was unchanged, and the current log
contains no new backend termination, `PANIC`, or `SIGSEGV`. No crash was
observed in the large-content reader paths.

## Compressed AO large-content read

Ran [`ao-compressed-large-content.sql`](ao-compressed-large-content.sql) against
the same one-segment assert build, with `compresstype=zstd` and
`compresslevel=1`, for row-oriented and column-oriented AO tables. The probe
inserted and scanned values of 32,767, 32,768, 32,769, 65,535, 65,536,
65,537, 1,048,576, and 3,000,000 bytes. All lengths and MD5 values matched;
both tables returned eight rows totaling 4,343,488 bytes. `SELECT 42` and a
coordinator-to-segment query succeeded. Postmaster start time remained
`2026-12-15 14:34:26.996239+03`, and the current log has no signal 11, `PANIC`,
or backend termination after earlier signal-9 resource kills at 02:05. No
crash was observed.

The first attempt used `compresstype=zlib` and stopped with `unknown
compresstype "zlib"`; the local build was configured with `--without-zlib`.
That invalid probe left only a temporary schema, which was dropped before the
zstd run.

## Nested `GROUPING SETS` parser/transform recursion

Generated `EXPLAIN SELECT 1 GROUP BY ` followed by `n` nested
`GROUPING SETS (` wrappers around `()` and `n` closing parentheses. At 1,200
levels the query parsed and planned. At 5,000 levels it returned
`ERROR: memory exhausted at or near "SETS"`; the same connection then ran
`SELECT 42`. The postmaster start time was unchanged, segment 0 remained
reachable, and the log showed no new backend termination, signal 11, or
`PANIC`. This is not a crash finding. Source review also shows
`flatten_grouping_sets()` calls `check_stack_depth()` before recursing.

## Binary `int4[]` receive path

Ran [`array-binary-recv-probe.c`](array-binary-recv-probe.c), which uses
libpq's extended-query protocol to send 2,000 binary `int4[]` parameters to
`SELECT $1::int4[]`. Cases included every prefix of a valid value, single-bit
mutations, bounded random dimensions/lower bounds/element lengths, and
signed-limit header values. The server returned 918 ordinary input errors and
accepted 1,082 cases; the harness's follow-up `SELECT 42` succeeded. The
postmaster start time remained `2026-12-15 14:34:26.996239+03`, segment 0 was
reachable, and no new backend termination, signal 11, or `PANIC` appeared in
the log. `array_recv()` did not produce a crash in this probe; no finding is
counted.

To repeat against a local test cluster, compile with `cc -O2
array-binary-recv-probe.c $(pkg-config --cflags --libs libpq)` and run it with
the test endpoint in its connection string.

## Binary `numeric` receive with scale and weight boundaries

Ran [`numeric-binary-recv-probe.c`](numeric-binary-recv-probe.c), sending
1,713 binary `numeric` parameters through libpq to
`SELECT pg_column_size($1::numeric), length(($1::numeric)::text)`. The cases
covered truncated values, single-bit mutations, digit arrays with zero through
31 digits, weights from `INT16_MIN` to `INT16_MAX`, scale values around the
numeric mask boundary, valid and invalid signs/digits, and the maximum uint16
digit count with a truncated payload. The server returned 985 ordinary input
errors and accepted 728 cases; `SELECT 42` succeeded on the same connection.
Postmaster start time remained `2026-12-15 14:34:26.996239+03`, segment 0 was
reachable, and no new backend termination, signal 11, or `PANIC` appeared in
the log. No crash was observed.

Repeat with `cc -O2 numeric-binary-recv-probe.c $(pkg-config --cflags --libs
libpq)` against the local test endpoint.

## Binary `int4range` receive at flag and length boundaries

Ran [`range-binary-recv-probe.c`](range-binary-recv-probe.c) through libpq,
sending 1,819 binary parameters to `SELECT pg_column_size($1::int4range),
length(($1::int4range)::text)`. The cases included truncated valid values,
single-bit mutations, random supported and unsupported flags, `INT32_MIN` and
`INT32_MAX` endpoints, and bound lengths from negative and zero values through
`INT32_MAX`. The server returned 970 ordinary input errors and accepted 849
cases; the same connection then returned `42`. Postmaster start time remained
`2026-12-15 14:34:26.996239+03`, segment 0 was reachable, and no new backend
termination, signal 11, or `PANIC` appeared in the log. No crash was observed.

Repeat with `cc -O2 range-binary-recv-probe.c $(pkg-config --cflags --libs
libpq)` against the local test endpoint.

## Binary text-search type receivers

Ran [`tsearch-binary-recv-probe.c`](tsearch-binary-recv-probe.c), sending
2,446 binary `tsvector` and `tsquery` parameters over libpq. It exercised
truncated values, single-bit mutations, bounded random vectors/operators,
position counts through and beyond `MAXNUMPOS`, and unary `tsquery` depths up
to 4,096. Calls also exercised vector-to-array conversion, `numnode()`, and
tsquery text output. The server returned 1,130 ordinary input errors and
accepted 1,316 cases; the same session then returned `42`. Postmaster start
time remained `2026-12-15 14:34:26.996239+03`, segment 0 was reachable, and no
new backend termination, signal 11, or `PANIC` appeared in the log. No crash
was observed.

Repeat with `cc -O2 tsearch-binary-recv-probe.c $(pkg-config --cflags --libs
libpq)` against the local test endpoint.

## CDB correlated-subquery pull-up recursion

Reviewed `SubqueryToJoinWalker()` and `ProcessSubqueryToJoin_walker()` in
`src/backend/cdb/cdbsubselect.c`; both manually traverse nested expressions
or `JoinExpr` trees. Exercised the aggregate scalar-subquery pull-up path with
correlated `AND` chains through 8,000 levels; each query planned, while 10,000
and 12,000 levels returned the parser's ordinary `memory exhausted` error and
the same connection returned `42`.

Also generated nested inner-join trees inside the correlated aggregate
subquery. Queries through 2,000 joins completed and returned zero rows. The
5,000-join run with `statement_mem=512MB` ended when the backend was killed by
signal 9; the postmaster recovered and the coordinator/segment control query
succeeded. This is a resource kill, not a SIGSEGV, and is excluded from the
finding count. No signal 11 or `PANIC` was recorded for these probes.

## SIRV single-row query recursion

Reviewed `single_row_query()` in `src/backend/optimizer/plan/transform.c`,
which recursively follows `RTE_SUBQUERY` entries without a local stack-depth
check. An explicit nested-derived-table query at depth 500 planned. At depth
1,500, the backend was killed by signal 9 while planning; the postmaster
recovered. To reduce parser nesting, also created chains of ordinary views:
depths 500 and 1,000 planned and returned the control value `42`; depth 1,500
again ended in signal 9 while planning. The surviving catalog objects were
dropped and verified absent. These are resource kills, not SIGSEGVs, and are
excluded from the finding count.

## Skip-level correlation through nested views

Reviewed `QueryHasDistributedRelation()` in
`src/backend/optimizer/plan/subselect.c`, which recursively follows view
`RTE_SUBQUERY` entries without a local stack-depth check. With the legacy
planner (`optimizer=off`), reproduced the existing skip-level-correlated
subquery shape and placed its distributed base table behind a 1,000-view
chain. Planning reached the normal `correlated subquery with skip-level
correlations is not supported` error, then the same session returned `42`.
The probe schema was dropped. The recursion is SQL-reachable at this depth,
but no crash occurred; this candidate is not counted.

## Turkish Snowball recursive suffix chain

Reviewed the generated `r_stem_suffix_chain_before_ki()` in
`src/backend/snowball/libstemmer/stem_UTF_8_turkish.c`; it recursively strips
`ki`, `dA`, and `lAr` suffix groups without a stack-depth check. SQL can call
the dictionary directly with `ts_lexize('turkish_stem', ...)`, but
`dsnowball_lexize()` in `dict_snowball.c` deliberately skips stemming inputs
longer than 1,000 bytes to bound this recursion. `ts_lexize()` on 100 repeated
`lardaki` groups completed and returned the short stem; a 1,000-group input
was returned unchanged because it exceeded the byte limit. `to_tsvector()`
also ignores words beyond `MAXSTRLEN` (2,047 bytes). The same session returned
`42`; no crash was observed. The SQL paths bound the recursive input, so this
source-level candidate is not counted.

## Geometry binary receive functions

Ran [`geo-binary-recv-probe.c`](geo-binary-recv-probe.c) through libpq against
the built-in `point`, `lseg`, `path`, `box`, `polygon`, `line`, and `circle`
receivers. The 4,440 parameters included every truncated prefix of valid
values, single-bit mutations, bounded random payloads, and malformed path or
polygon point counts from signed boundaries through one million. The query
also invoked each type's text output function. The server accepted 2,076
values and returned ordinary input errors for 2,364; the same session then
returned `42`. The coordinator's postmaster start time was unchanged, one
primary segment remained configured, and the log had no new signal 11 or
`PANIC`. No crash was observed.

Repeat with `cc -O2 -Wall -Wextra -I/usr/include/postgresql
geo-binary-recv-probe.c -lpq` against the local test endpoint.

## Binary interval extremes and arithmetic

Ran [`interval-binary-edge-probe.c`](interval-binary-edge-probe.c) through
libpq with 13 binary `interval` values combining `INT64_MIN`/`INT64_MAX` time
fields and `INT32_MIN`/`INT32_MAX` day and month fields. For each value, SQL
exercised text output, `timestamp + interval`, `justify_interval()`,
`extract(epoch ...)`, multiplication, and addition. Of 65 calls, 45 returned
values and 20 raised ordinary SQL errors; the same session then returned
`42`. The coordinator postmaster start time was unchanged, one primary
segment remained configured, and the log had no new signal 11 or `PANIC`. No
crash was observed.

Repeat with `cc -O2 -Wall -Wextra -I/usr/include/postgresql
interval-binary-edge-probe.c -lpq` against the local test endpoint.

## Valid MultiXact member lookup

Retried the `pg_get_multixact_members(xid)` valid-member path on the one-segment
MPP cluster. A transaction held `FOR KEY SHARE` on a test tuple while a second
transaction attempted `FOR SHARE`; the second statement timed out waiting for
the relation-level `ExclusiveLock` acquired by the first session. The tuple
still had `xmax = 0`, so no valid MultiXact was produced and the SRF's valid
member path remains untested. The probe did not crash the server; the temporary
schema was dropped and verified absent. This is not a finding.

## Partition-tree and ancestor SRFs at depth 1,000

As a regular table-owning role, created a 1,001-relation nested range-partition
chain and exercised `pg_partition_tree()`, `pg_partition_ancestors()`, and
`pg_partition_root()`. The tree and ancestor SRFs each returned 1,001 rows,
the root check returned true, and the same session returned `42`. The schema
and role were dropped and verified absent; the coordinator postmaster start
time was unchanged, and the corresponding log interval contained no signal
11 or `PANIC`. The bounded probe found no crash. Reproducer:
[`partition-tree-depth.sql`](partition-tree-depth.sql).
