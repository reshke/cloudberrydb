# SQL crash probes (2026-12-16)

## Additional core SIGSEGV search count

This branch's additional search objective is 30 independent SQL-reachable
SIGSEGVs. So far, one new independent crash is confirmed: the AO stale MemTuple
binding documented below. The held-composite crash is a related stale ROW
descriptor variant of an existing finding and is not included in this count.
Another SQL-reachable SIGSEGV was confirmed through `jsonb_populate_record`
after changing a named row type's descriptor. Its independence from the
held-composite stale-descriptor finding is still under review, so it is not
included in the count yet; the repro and core backtrace are recorded in
[`jsonb-populate-record-rowtype.sql`](jsonb-populate-record-rowtype.sql),
[`jsonb-populate-record-rowtype.out`](jsonb-populate-record-rowtype.out), and
[`jsonb-populate-record-rowtype.core.bt.txt`](jsonb-populate-record-rowtype.core.bt.txt).

## `jsonb_populate_record` with a stale named-rowtype tuple

Ran [`jsonb-populate-record-rowtype.sql`](jsonb-populate-record-rowtype.sql)
against the assert build. After a temporary table's first column changed from
`integer` to `text`, passing the previously fetched `%ROWTYPE` value as the
base record to `jsonb_populate_record` terminated the backend with SIGSEGV.
The core shows `heap_deform_tuple()` called by `populate_record()` in
`jsonfuncs.c`, which attempts to fetch an `int4` datum through the new
descriptor. The postmaster recovered. This is a confirmed crash path; it is
not counted as independent until its relationship to the held-composite
descriptor finding is reviewed. The guard now validates the tuple before
`heap_deform_tuple()`; rerunning the scenario with the patched assert binary in
single-user mode returned `ERROR: malformed record datum`, then completed
`SELECT 42`. See the saved vulnerable backtrace
([`core.bt.txt`](jsonb-populate-record-rowtype.core.bt.txt)), patched output
([`fixed.out`](jsonb-populate-record-rowtype.fixed.out)), and server notes.

The same stale tuple also crashes `row_to_json()` and `to_jsonb()`: both
serialize composite fields through `heap_getattr()` using the current
descriptor. Added the same tuple validation before those reads. Both patched
single-user repros now return `ERROR: malformed record datum` and then
`SELECT 42`; they are tracked as related call paths and are not separate
independent findings. SQL and before/after outputs are in
[`row-to-json-stale-rowtype.sql`](row-to-json-stale-rowtype.sql),
[`to-jsonb-stale-rowtype.sql`](to-jsonb-stale-rowtype.sql), and their `.out`
files. The vulnerable runs terminated with SIGSEGV (exit status 139). A core
was retained, but GDB could not recover the backend caller frame. See
[`row-json-stale-rowtype.server.txt`](row-json-stale-rowtype.server.txt) for
the run notes and patched output, and
[`row-to-json-stale-rowtype.core.bt.txt`](row-to-json-stale-rowtype.core.bt.txt)
for the GDB output recovered from the vulnerable core.

## Distributed `UPDATE` distribution-key SplitUpdate smoke probe

Reviewed `nodeSplitUpdate.c`'s junk-attribute and tuple-value indexing, then
ran [`splitupdate-smoke.sql`](splitupdate-smoke.sql) on the two-segment assert
build. Heap updates (including `UPDATE ... FROM`), AO row and AOCS updates,
and an ORCA heap update changed the distribution key and returned rows
successfully. `SELECT 42` succeeded in the same connection and the transaction
was rolled back. No SQL-reachable SIGSEGV was observed; this is a negative
probe, not a finding.

## `ts_rank_cd` repeated-operand counter candidate rejected

Source review noticed that `get_docrep()` stores the number of repeated
matching query operands at one document position in an `int16`, while its
`items` array is sized using `query->size`. A SQL query with 32,769 repeated
`QI_VAL` operands preserves 65,537 `QueryItem`s, but `ts_rank_cd` first tries
to allocate its `QueryRepresentationOperand` array. The allocator rejects
2,148,040,712 bytes with `invalid memory alloc request size` before reaching
`get_docrep()`. Since every `QueryRepresentationOperand` embeds
`MAXENTRYPOS` positions, that earlier allocation bounds the reachable query
size below the `int16` overflow. The same utility backend then returned
`SELECT 42`; this is not a crash finding. Probe:
[`ts-rank-cd-repeated-operand-precondition.sql`](ts-rank-cd-repeated-operand-precondition.sql).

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

A separate 4,000-view chain using `LIMIT 100` without `ORDER BY` was created
successfully as an unprivileged role. Re-running the final `SELECT` with direct
postmaster logging showed the backend was killed by signal 9 while executing
`SELECT * FROM v4000`; the postmaster completed recovery and logged that it
was ready again. The cause of SIGKILL is not established (OOM cannot be
confirmed), and no signal 11 was recorded. This is not counted as a SIGSEGV.
Reproduction, client output, and server log:
[`firerir-nested-limit-views-4000.sql`](firerir-nested-limit-views-4000.sql),
[`firerir-nested-limit-views-4000.out`](firerir-nested-limit-views-4000.out),
and
[`firerir-nested-limit-views-4000.server.log`](firerir-nested-limit-views-4000.server.log).

## Parallel Append locus compatibility candidate

Source review noticed that the unmatched-locus check after
`parallel_append_locus_compatibility_table` compares its index against the
length of the non-parallel table. Exercised a replicated-table `UNION ALL`
with a regular replicated scan and a parallel replicated scan on the two-segment
cluster. The plan used `Parallel Append`; the corresponding
`SegmentGeneralWorkers` + `SegmentGeneral` pair is explicitly supported by the
table. The transaction rolled back and no crash occurred. This did not
reproduce an incompatible locus pair or a SQL-reachable SIGSEGV, and is not a
finding. Reproducer and plan:
[`append-locus-compatibility.sql`](append-locus-compatibility.sql) and
[`append-locus-compatibility.out`](append-locus-compatibility.out).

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

## CDB dispatcher cleanup with deeply nested savepoints

`CdbResourceOwnerWalker()` recursively visits a `ResourceOwner` tree without
a stack-depth check, and distributed query cleanup invokes it on abort. Ran a
distributed `SELECT count(*) FROM gp_dist_random('pg_class')` inside
transactions with 2,000, 40,000, and 80,000 nested `SAVEPOINT s` commands,
then rolled each transaction back. Each distributed query returned 19,123;
the 80,000-savepoint case completed without a backend crash, and coordinator
and segment health checks succeeded afterward. This path is not a confirmed
finding.

Retried the same sequence with 100,000 savepoints in one libpq
multi-statement request to remove per-command client round trips. It completed
in 767 seconds; the final `SELECT 42` succeeded, and a separate distributed
segment query also returned successfully. No crash was observed.

## Catalog dependency walker on deep view trees

`find_expr_references_walker()` has no local stack-depth check. `CREATE TEMP
VIEW` with a left-deep arithmetic expression completed at depths 10,000,
15,000, and 20,000 with `max_stack_depth` raised to 6MB/7MB; depth 40,000
returned the ordinary stack-depth error before view creation. A view with
1,500 nested `RTE_SUBQUERY`s also completed at the default limit. At 3,000
levels the parser returned `memory exhausted` before view creation. No crash
was observed; this is not counted as a finding.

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

## Extended-statistics build, load, and DDL invalidation

Created statistics with `ndistinct`, `dependencies`, and `mcv` over eight
columns and 20,000 rows, analyzed the table, and planned correlated predicates.
Then dropped and recreated a statistics column, built expression statistics,
changed a column type, and repeated `ANALYZE`/`EXPLAIN`. The isolated
single-user backend completed every operation and reached `SELECT 42`; no
SQL-reachable SIGSEGV was observed. Probe and output:
[`extstats-ddl-probe.sql`](extstats-ddl-probe.sql) and
[`extstats-ddl-probe.out`](extstats-ddl-probe.out).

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

Also reviewed `get_rule_groupingset()` in `ruleutils.c`, which recursively
deparses grouping-set nodes. Created views containing 1,000, 1,200, and 1,500
nested `GROUPING SETS` wrappers and called `pg_get_viewdef()` as an unprivileged
role. Each deparsed definition was only 45 bytes; the stored query had been
flattened to `GROUP BY GROUPING SETS (())` during parse transformation. Thus the
SQL input does not reach deep recursion in the deparser. The session returned
`42`; this candidate is not counted. Probe and output:
[`groupingset-deparse-depth.sql`](groupingset-deparse-depth.sql) and
[`groupingset-deparse-depth.out`](groupingset-deparse-depth.out).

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

## Binary range and multirange family receive

Extended receive-path fuzzing to `int8range`, `numrange`, `daterange`,
`tsrange`, `tstzrange`, and their built-in multirange counterparts. For each
type, the probe obtained a valid binary seed from the server, sent every
truncated prefix, each single-bit mutation, and 256 deterministic short random
payloads. Multirange random counts were capped at 64 to avoid resource-only
cases. Across 6,467 payloads, 1,246 were accepted and 5,221 returned ordinary
SQL errors. The isolated backend remained responsive and returned `42`; no
signal 11 was observed. This is a negative probe, not a finding. Harness and
counts: [`range-family-binary-fuzz.c`](range-family-binary-fuzz.c) and
[`range-family-binary-fuzz.out`](range-family-binary-fuzz.out).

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

## CASE expression collation walker

Reviewed the unguarded recursive `assign_collations_walker()` path in
`src/backend/parser/parse_collate.c` using nested text-valued `CASE` expressions.
A chain of 1,000 `CASE WHEN true THEN <previous> ELSE 'y' END` expressions
returned `x`; depths 2,000 and 4,000 stopped with the parser's ordinary
`memory exhausted` error near `WHEN`. `SELECT 42` succeeded after each probe.
No `SIGSEGV` or `PANIC` was observed. This is a negative probe, not a finding.

## Deep partition UPDATE translation

Reviewed `adjust_appendrel_attrs_multilevel()` with the existing
1,000-level partition subtree, using:

```sql
SET optimizer=off;
SET statement_timeout='60s';
EXPLAIN (COSTS OFF)
UPDATE sqlseg_rentrig_10000_20261216.p8340
SET k = k + 1 WHERE k = 0 RETURNING k;
```

The coordinator backend was terminated by `SIGKILL` after about 11 minutes
while planning. The postmaster recovered; the log contains no `SIGSEGV` or
backtrace. This is an inconclusive resource-kill probe, not a finding, and is
excluded from the target count. `SET statement_timeout` and `EXPLAIN` were sent
in one `psql -c` query message, so the timeout setting did not govern that
`EXPLAIN` statement.

## Degenerate polygon operators

Exercised core polygon operators on one-point, two-point, repeated-point, and
`NaN`/`Infinity` polygon literals, including `poly_overlap`, `poly_contain`,
`poly_distance`, `poly_contain_pt`, and `poly_center`. All accepted inputs
returned values, and the same session returned `42` afterward. `area(polygon)`
was also tried but is not a defined function; that ordinary lookup error is not
part of the probe result. No `SIGSEGV` or `PANIC` was observed. This is a
negative probe, not a finding.

## Minimal path operators

Exercised SQL-callable `path_length`, `path_inter`, and `path_distance` on
closed and open one-point paths, repeated points, and two paths sharing an
endpoint. Calls returned ordinary values (`0`, `false`, or `NULL` as
appropriate), and the session returned `42` afterward. `path_area`,
`path_isclosed`, and `path_isopen` are not registered SQL functions in this
build, so their C implementations are not reachable by direct SQL. No
`SIGSEGV` or `PANIC` was observed. This is a negative probe, not a finding.

## Nested domain cast path review

Reviewed the existing 2,000-level domain-chain candidate. The earlier probe
created the nested domains but did not cast a value to the deepest domain.
Source inspection shows the likely deep paths are iterative: `getBaseTypeAndTypmod()`
walks `pg_type.typbasetype` in a loop, and `load_domaintype_info()` walks the
domain ancestry in a loop while collecting constraints. `findoprnd`-style
recursive execution is not involved in this case. This invalidates the
suspected unbounded C recursion; no crash candidate was confirmed.

## `tsvector` text input and duplicate-lexeme merge

Ran [`tsvector-text-input.sql`](tsvector-text-input.sql), which submitted
10,000 generated text inputs to `pg_input_is_valid(..., 'tsvector')`. It
accepted 9,000 and rejected 1,000 through ordinary input validation; the same
session then returned `42`. This includes quoted and escaped lexemes,
position-list boundaries, control characters, empty input, and malformed
positions. No crash was observed.

The parser's `uniqueentry()` path also merges 1,000 duplicate lexemes with
overlapping position lists. It returned one `same` lexeme with the 256
distinct positions allowed by the type, and `SELECT 42` succeeded afterward.
No `SIGSEGV` or `PANIC` was observed; these are negative probes, not findings.

## Degenerate line, segment, box, and circle operators

Ran [`geo-degenerate-core-ops.sql`](geo-degenerate-core-ops.sql) over pairs of
zero-length segments, intersecting/parallel/degenerate lines, point-sized and
infinite/NaN boxes, and zero/tiny/infinite/NaN circles. The 25 line pairs, 36
segment pairs, 25 box pairs, and 36 circle pairs all returned ordinary values;
the session then returned `42`. No crash was observed. A negative-radius
circle was rejected by the input routine and was excluded from the matrix.

## GiST box index build and maintenance

Built a GiST index over 10,000 boxes including point-sized, infinite, and NaN
boxes. Forced index scans for overlap/containment predicates, deleted 588
rows, vacuumed, reindexed, repeated an indexed scan, and then ran `SELECT 42`.
All steps returned normally. No `SIGSEGV` or `PANIC` was observed; this is a
negative probe, not a finding. Reproducer: [`gist-box-index.sql`](gist-box-index.sql).

## Binary date/time boundary paths

Submitted exact binary boundary values for `date`, `time`, `timetz`,
`timestamp`, and `timestamptz` through libpq, then exercised textual output,
calendar extraction, date truncation, timezone conversion, and formatting. The
probe covered timestamp sentinels and `MIN_TIMESTAMP`/`END_TIMESTAMP` edges,
invalid and endpoint dates/times, and invalid/extreme `timetz` offsets. There
were 141 successful results and 202 ordinary range or timezone errors; the
connection remained usable and `SELECT 42` succeeded. No crash was observed.
Reproducer: [`datetime-binary-edge-probe.c`](datetime-binary-edge-probe.c).

## Toasted expanded-record conversion

Ran [`expanded-record-toasted-field.sql`](expanded-record-toasted-field.sql)
with a dropped physical column, an externally toasted field, a PL/pgSQL row
variable, and `to_jsonb(record)`. The function returned the expected `true`,
and the backend returned `42` afterward. The normal Cloudberry build showed no
crash. This does not substitute for an ASan run of the separate upstream trace;
it is only a negative SQL crash probe here.

## BRIN minmax-multi numeric serialization and maintenance

Built a `numeric_minmax_multi_ops` BRIN index over 50,000 values including
NaN, infinities, and large positive/negative magnitudes, then forced bitmap
range scans. Added 5,000 more rows, ran `brin_summarize_new_values`, deleted
and updated rows, vacuumed, reindexed, and repeated the scan. The default
`values_per_range` setting was used because this Cloudberry build does not
accept that reloption explicitly. Every command completed and `SELECT 42`
returned. No crash was observed; this is a negative probe, not a finding.
Reproducer: [`brin-minmax-multi-numeric.sql`](brin-minmax-multi-numeric.sql).

## Heap tuple copy from a TOASTed row trigger

Ran [`toast-trigger-heap-copy.sql`](toast-trigger-heap-copy.sql) directly on
the local segment in utility mode because QE-side PL/pgSQL triggers cannot run
non-SELECT statements. The test used two tables with dropped physical columns,
100 externally toasted rows, and an AFTER UPDATE trigger that inserted the
updated row into a second table and converted `NEW` to JSONB. All 100 rows
matched; `SELECT 42` succeeded. No crash was observed. This is a negative
probe, not a finding.

## GiST network index build and scan

Built a GiST `inet_ops` index over 30,000 IPv4/IPv6 values with mask lengths
from `/0` through `/32` and `/128`, including family boundaries, all-zero/all-
one addresses, and IPv6 loopback. Forced indexed subnetwork, overlap,
ordering, and equality scans, vacuumed, deleted and updated rows, reindexed,
and scanned again. The included-column equality scan returned the expected
rows; the session returned `42`. No crash was observed. This is a negative
probe, not a finding. Reproducer: [`gist-inet-index.sql`](gist-inet-index.sql).

## Toasting a dropped-column composite inside an UPDATE trigger

Reproduced an adjacent core crash candidate using
[`toasted-dropped-composite-trigger.sql`](toasted-dropped-composite-trigger.sql)
on the local Cloudberry 3.0.0-devel PG16.9 assert build. The test creates a
row with a dropped physical column and a large `EXTERNAL`-storage text value,
passes that composite row through PL/pgSQL from an `AFTER UPDATE` trigger, then
inserts both the toasted field and `to_jsonb(row)` into another table. The
`UPDATE` aborts the segment backend at the assertion
`VARATT_EXTERNAL_IS_COMPRESSED(toast_pointer)` in `toast_save_datum()`;
the log stack passes through `toast_tuple_externalize()`,
`heap_toast_insert_or_update()`, and `heap_insert()`. The same failure
reproduced as a non-superuser (`rolsuper = false`) connected directly to the
segment with `gp_role=utility` in the startup options. The client received
`FATAL`, the segment postmaster recovered, and both the coordinator and
segment subsequently returned `42`.

The upstream PostgreSQL 20 ASan run of the corresponding workload reported a
31-byte heap-buffer-overflow read in `heap_fill_tuple()` immediately past a
20,144-byte allocation; the captured log is
[`postgres20-toasted-composite-asan.log`](postgres20-toasted-composite-asan.log).
Cloudberry's assert build emitted `SIGABRT`, not `SIGSEGV`. Replayed the SQL
as an unprivileged `gp_role=utility` session on a separate Cloudberry 16.9
release build (`3.0.0-devel+dev.9205.g0f2e42ba6de`), whose heap and TOAST
sources match this search branch. The update completed but wrote a JSONB value
with an invalid zero container header. A sweep of 20 JSONB operators,
serializers, and both GIN opclasses returned catchable errors or completed;
the session reached `42`, and the server log has no signal 11, `PANIC`, or
process termination. This confirms data corruption in this direct utility
mode repro, but not a SQL-reachable segfault, so it remains outside the
30-SIGSEGV count. The direct-segment endpoint requirement also remains
relevant to production reachability. Captured assert-build client output and
server stack are in
[`toasted-dropped-composite-trigger-unpriv.out`](toasted-dropped-composite-trigger-unpriv.out)
and
[`toasted-dropped-composite-trigger-server.log`](toasted-dropped-composite-trigger-server.log).
Tried the same test as a temporary non-superuser through the coordinator.
That normal dispatched path stopped before toast processing because the QE
trigger could not read the temporary source relation; the role was then
dropped. See
[`toasted-dropped-composite-trigger-coordinator-unpriv.out`](toasted-dropped-composite-trigger-coordinator-unpriv.out).
This does not establish an ordinary coordinator-client repro for the data
corruption; the test remains an uncounted direct-segment candidate.
Also tried permanent distributed tables owned by a non-superuser so the QE
could read the trigger's source row. The nested PL/pgSQL `INSERT` was rejected
before toast processing with `function cannot execute on a QE slice because it
issues a non-SELECT statement`. The test schema and role were removed. The
captured result is
[`toasted-dropped-composite-trigger-distributed-unpriv.out`](toasted-dropped-composite-trigger-distributed-unpriv.out).

Follow-up attempts used only coordinator-dispatched statements on permanent
distributed tables: a `BEFORE UPDATE` trigger copied `NEW` to a `%ROWTYPE`
variable and stored `to_jsonb(row)` back into the updated tuple; direct
`UPDATE ... SET whole = to_jsonb(row)` and an SQL wrapper taking the composite
as an argument were tried; and a top-level `INSERT ... SELECT` stored both the
large text field and the serialized composite in another distributed table.
All three paths completed as the non-superuser, returned the expected roughly
20 KB values, and the coordinator and segment log showed no SIGSEGV or PANIC.
A trigger SPI `SELECT` from a separate distributed source relation failed
cleanly with the QE relation-access error before reaching TOAST. Each test was
rolled back, the test role/schema are absent, and a subsequent `SELECT 42`
succeeded. The assert failure/data corruption therefore remains limited to
the direct-segment utility path tested earlier; this is not counted as an
ordinary coordinator SQL crash.

## `array_agg(anyarray)` partial-state combination

Ran [`array-agg-array-combine.sql`](array-agg-array-combine.sql) over 4,000
two-dimensional arrays with lower bounds `[0:1][5:7]`, alternating populated
and all-NULL element bitmaps. `EXPLAIN` confirmed the
`Streaming Partial HashAggregate` → `Gather Motion` → `Finalize HashAggregate`
path, exercising serialization/deserialization and state combination. The
final array had dimensions `[1:4000][0:1][5:7]` and 24,000 elements; grouped
partial aggregates returned 32 groups totaling 24,000 elements. Mismatched
dimensionality and empty input arrays raised their expected catchable errors,
and the session returned `42`. No crash was observed; this is a negative
probe, not a finding.

## Variable-bit operators at signed-integer boundaries

Ran [`varbit-operator-edge-probe.sql`](varbit-operator-edge-probe.sql) over
bit strings of every length from 0 to 96. It exercised both shifts at
`INT32_MIN`/`INT32_MAX` and byte boundaries, substring and overlay with
extreme starts and lengths, `get_bit`/`set_bit` at and outside the valid
range, and all 9,409 pairs of generated strings through `position()`. The
DO block completed and `SELECT 42` succeeded. Invalid ranges were caught as
ordinary SQL errors; no crash was observed.

## Ordered-set aggregate percentile arrays and hypothetical rows

Ran [`ordered-set-aggregate-edge-probe.sql`](ordered-set-aggregate-edge-probe.sql)
over 20,000 rows containing NULL, infinities, NaN, duplicate text values, and
distinct sort keys. `percentile_disc` preserved a 2-D fraction array's
`[0:1][2:3]` bounds and NULL entry; `percentile_cont` preserved `[0:2]` bounds.
`mode`, `rank`, `percent_rank`, and `cume_dist` with a hypothetical row all
returned. Empty fraction arrays returned an empty result array, and invalid or
NaN fractions raised catchable range errors. The follow-up `SELECT 42`
succeeded; no crash was observed.

## `date_bin` timestamp and interval boundaries

Ran [`date-bin-boundary-probe.sql`](date-bin-boundary-probe.sql) over finite
timestamp endpoints and infinities, extreme positive/negative day fields,
subsecond intervals, zero/negative strides, and a month-containing stride.
Expected range and feature errors were caught. Four `timestamptz` samples
around Sydney's DST transitions binned successfully. `SELECT 42` succeeded;
no crash was observed.

## `width_bucket(anyelement, anyarray)` variable-width bounds

Ran [`width-bucket-array-variable-probe.sql`](width-bucket-array-variable-probe.sql)
against the local assert build. The probe passed 1,500 text thresholds of
2,053 bytes each through the variable-width comparison path, including the
first, middle, last, and above-all buckets. It also checked a non-default
array lower bound, duplicate thresholds, numeric and float infinities/NaNs,
an empty array, and catchable NULL/multidimensional-array errors. The query
completed and the same session returned `42`; no crash was observed.

## Malformed binary composite input

Ran [`record-binary-recv-probe.c`](record-binary-recv-probe.c) against the
local coordinator using binary bind parameters to a temporary composite type
with `int4`, `text`, `int4[]`, and `bytea` fields. The harness sent a valid
record, every truncated prefix, every single-bit mutation, field-count and
field-length boundary mutations, and 1,000 deterministic short random
payloads through `record_recv`. It accepted 289 values and rejected 1,516
with ordinary SQL errors. The caller stayed connected and its final
`SELECT 42` succeeded; no crash was observed. Details are in
[`record-binary-recv-probe.out`](record-binary-recv-probe.out).

## Binary JSONB receive and nested parser limits

Ran [`jsonb-binary-recv-probe.c`](jsonb-binary-recv-probe.c) using binary
parameters on the local coordinator. It sent valid nested JSON, every
truncated prefix, every single-bit mutation, nested arrays and objects at
depths through 2,048, and 1,200 deterministic malformed byte strings through
`jsonb_recv`. Of 1,779 calls, 43 succeeded and 1,736 returned ordinary SQL
errors; the same session returned `42` afterward. No crash was observed.
Captured counts are in
[`jsonb-binary-recv-probe.out`](jsonb-binary-recv-probe.out).

## XML parser and XPath input boundaries

Ran [`xml-parser-xpath-probe.sql`](xml-parser-xpath-probe.sql) on the local
coordinator. It exercised well-formed and malformed XML, document nesting
through 4,096 levels, XML namespaces/entities/encoding boundaries, XPath
syntax and result operations, and a bounded 256-KiB text node with a 64-KiB
attribute. Per-input errors were caught; the block completed and the same
session returned `42`. No crash was observed. Output:
[`xml-parser-xpath-probe.out`](xml-parser-xpath-probe.out).

## Parallel B-tree ScalarArrayOpExpr reachability

Retried the earlier parallel-index candidate directly on the utility segment
with `enable_parallel=on`, four requested workers, and zero parallel costs.
`EXPLAIN ANALYZE` still selected a serial `Index Scan` (no PostgreSQL `Gather`
or `Parallel Index Scan`) over 500,000 rows, then returned `42`. This confirms
that the utility endpoint does not reach the parallel worker path; it is not a
negative test of that path and is not counted as a finding. Captured plan:
[`parallel-btree-scalar-array-utility.out`](parallel-btree-scalar-array-utility.out).

## Partitioned-table row-trigger enable/disable recursion

`EnableDisableTrigger()` recursively visits partition children for row
triggers and has no local `check_stack_depth()`. Created a 2,000-level nested
range-partition chain as its owner, created a row trigger on the root, and ran
`ALTER TABLE p0 DISABLE TRIGGER row_clone`. The command cloned and disabled all
2,001 trigger rows; the session then returned `42`, and the test schema and
role were dropped. No crash was observed. The complete bounded probe is
[`enable-disable-trigger-depth-2000.sql`](enable-disable-trigger-depth-2000.sql)
and its output is
[`enable-disable-trigger-depth-2000.out`](enable-disable-trigger-depth-2000.out).

A 10,000-level setup was attempted separately but canceled after about ten
minutes while creating partition `p7261`; the trigger operation was never
reached. Its files are retained as an incomplete probe. This does not confirm
a crash and is not counted as a finding; deeper recursion remains unverified.

## ORCA grouped-window `maxSortGroupRef_walker()` recursion

Source review found that `maxSortGroupRef_walker()` recursively traverses
grouping expressions without a local `check_stack_depth()`. A grouped-window
query (`SELECT count(*) OVER () ... GROUP BY ...`) reached the ORCA
grouped-window transformation with left-deep arithmetic group expressions.
Depths 1,000, 1,500, and 2,500 completed. With `max_stack_depth` raised to
6MB, depth 10,000 completed; depth 20,000 returned the ordinary
`stack depth limit exceeded` error at both 6MB and 7MB. The 5,000-depth query
at the default 2MB limit also returned that error. Follow-up coordinator and
segment queries succeeded. No SIGSEGV was observed; this is not counted as a
finding.

## Append-only large-content reader recursion

Reviewed `AppendOnlyStorageRead_Content()`, which recursively calls itself
while copying fragmented large AO content. Ran
[`ao-large-content.sql`](ao-large-content.sql) against row and column AO tables
with uncompressed payload lengths around block boundaries and up to 3 MB.
Ran [`ao-compressed-large-content.sql`](ao-compressed-large-content.sql) with
Zstandard compression and the same sizes. All rows round-tripped with matching
lengths and hashes; both scripts reached `SELECT 42` and dropped their schemas.
No crash was observed. The recursive call only processes a small content
fragment, so this is not counted as a finding. Outputs:
[`ao-large-content.out`](ao-large-content.out) and
[`ao-compressed-large-content.out`](ao-compressed-large-content.out).

## Array, range, conversion and parser boundary probes

Ran the remaining bounded SQL probes on the coordinator. Array construction,
subscripting, slicing and assignment at `INT_MIN`/`INT_MAX` bounds completed;
the range/multirange boundary matrix, including empty and infinite bounds,
completed; and 272,640 encoding conversion inputs returned normally or raised
catchable errors. The text parsers also completed 5,001 JSONPath inputs, 18,000
date/time/interval casts and 20,000 datetime/numeric formatting calls. Every
script reached its final `SELECT 42`; no crash was observed. Captured outputs:
[`array-int32-boundary.out`](array-int32-boundary.out),
[`range-multirange-boundary.out`](range-multirange-boundary.out),
[`conversion-edge-matrix.out`](conversion-edge-matrix.out),
[`jsonpath-text-parser-fuzz.out`](jsonpath-text-parser-fuzz.out),
[`datetime-input-fuzz.out`](datetime-input-fuzz.out), and
[`datetime-number-format-fuzz.out`](datetime-number-format-fuzz.out).

## JSON and JSONB text input fuzzing

Ran 1,200 deterministic SQL-generated strings through both `text::json` and
`text::jsonb` in an isolated single-user backend (2,400 casts). Inputs varied
nested arrays and objects up to depth 699, escaped strings, malformed Unicode
escape sequences, long decimal and exponent forms, and duplicate object keys
with whitespace. Input errors were caught per case; the backend completed the
final `SELECT 42`. No SQL-reachable SIGSEGV was observed. Probe and output:
[`json-text-fuzz.sql`](json-text-fuzz.sql) and
[`json-text-fuzz.out`](json-text-fuzz.out).

## Generated SQL expression mix

Executed 1,200 deterministic query variations over a 2,000-row table, with
projections, joins, aggregates, grouping, windows, CTEs, `DISTINCT ON`, and
array operations. All 1,206 statements completed in the isolated single-user
utility backend; the final `SELECT 42` succeeded and the backend log contains
no SQL error or crash signal. This pass does not cover distributed execution.
SQL and result summary:
[`sql-mix-fuzz.sql`](sql-mix-fuzz.sql) and
[`sql-mix-fuzz.out`](sql-mix-fuzz.out).

## Partition catalog tree functions at depth 1,000

As an unprivileged schema owner, created a 1,001-relation nested range
partition chain and called `pg_partition_tree()`, `pg_partition_ancestors()`
and `pg_partition_root()` on its endpoints. The functions returned the
expected 1,001-relation counts and root; the session then returned `42` and
dropped the temporary schema and role. No crash was observed. Output:
[`partition-tree-depth.out`](partition-tree-depth.out).

## Array and numeric static-analyzer candidates

Ran Clang Static Analyzer on `arrayfuncs.c`, `array_userfuncs.c`, `numeric.c`,
`cdbpath.c`, `cdbmutate.c` and `cdbsubselect.c`. The reported array bitmap path
requires `newhasnulls` to be true while `newarray->dataoffset` is zero, contrary
to the assignment immediately before the branch. The numeric warnings require
an invalid parse of a finite `float4` formatting result or an out-of-range
`round_var()` digit index; the relevant bounds make both paths unreachable.
Exercised numeric `round()`/`trunc()` with scale limits and numeric variance /
standard-deviation aggregates over zero, finite extremes, NaN and infinities;
all returned normally and the session reached `42`. No crash candidate was
confirmed. Probe: [`numeric-round-aggregate-edges.sql`](numeric-round-aggregate-edges.sql).

Clang also flagged `text_position_next_internal()` reading an uninitialized
Boyer–Moore skip-table mask. The mask is initialized whenever the needle can
enter that branch (`haystack_len >= needle_len > 1`); a longer needle makes the
search loop empty before the mask is read. Exercised `position`, `replace`,
`split_part`, `left`, `right`, `substring` and `overlay` with multibyte and
8-KiB inputs plus `INT_MIN`/`INT_MAX` positions and lengths. The session
returned `42`; no crash was observed. Probe:
[`text-position-slice-boundaries.sql`](text-position-slice-boundaries.sql).

## SP-GiST point index paths

Built `quad_point_ops` and `kd_point_ops` indexes over 40,000 point rows with
many duplicates, nulls, collinear values and coordinates up to `1e300`. Forced
the PostgreSQL planner and verified bitmap scans through each opclass, then a
KNN index-only scan through `kd_point_ops`. Delete, vacuum, reindex and cleanup
completed; the session returned `42`. No crash was observed. Clang's
`spgdoinsert.c` null-page warning was inconsistent with the code's initialized
`offnumParent`/`parent.buffer` guard and did not reproduce with indexed NULLs.
Probe and plan: [`spgist-point-skew.sql`](spgist-point-skew.sql) and
[`spgist-point-skew.out`](spgist-point-skew.out).

Also built a SP-GiST `text_ops` index over 20,000 long strings with 32- to
1,500-byte shared prefixes, searched the index by ranges, then deleted rows,
vacuumed and reindexed. The forced plan used `Bitmap Index Scan` and the session
returned `42`; no crash was observed. Clang reported no warnings in
`spgtextproc.c`. Probe: [`spgist-text-long-prefix.sql`](spgist-text-long-prefix.sql)
and [`spgist-text-long-prefix.out`](spgist-text-long-prefix.out).

## BRIN minmax-multi over boundary values

Ran [`brin-minmax-multi-edge-types.sql`](brin-minmax-multi-edge-types.sql)
against the local assert-build cluster. Built BRIN `minmax_multi` indexes for
15 supported types: float4/float8, date/timestamp/timestamptz, time/timetz,
interval, inet, macaddr/macaddr8, uuid, numeric, oid, and pg_lsn. Each column
had 2,400 values with NaN/infinities where supported, date/time infinities,
both address families, and values distributed across small page ranges. The
probe ran ordered scans, predicates, `VACUUM`, and `REINDEX`; it finished with
`SELECT 42`. No SQL-reachable crash was observed. This is a negative probe.

## COPY FROM CSV read-buffer boundaries

Generated 26 valid CSV rows with payload sizes around 32 KiB, 64 KiB, and
128 KiB, including quotes, delimiters, backslashes, CR, and LF inside fields.
Loaded them with `COPY FROM` into a temporary text table. All rows loaded and
the measured payload total matched the generator; `SELECT 42` succeeded. No
SQL-reachable crash was observed. Reproduce by running
[`copyfrom-boundary-probe.py`](copyfrom-boundary-probe.py) followed by
[`copyfrom-boundary-probe.sql`](copyfrom-boundary-probe.sql); the generator's
CSV file is temporary and is removed after the run.

## Numeric `to_char` long-format paths

Ran [`numeric-to-char-format-edges.sql`](numeric-to-char-format-edges.sql)
against the local assert-build cluster. It made 200 calls across zero,
negative values, tiny and large numerics, NaN/infinities, 4,096-digit values,
4,096-character digit masks, repeated locale tokens, Roman numerals, and
multibyte quoted literals. 145 formats returned normally and 55 raised
catchable format/value errors; the following `SELECT 42` succeeded. No
SQL-reachable crash was observed. This is a negative probe.

## `ts_headline` word-list and fragment boundaries

Ran [`ts-headline-boundary-matrix.sql`](ts-headline-boundary-matrix.sql) on
the assert-build cluster. The matrix exercised 360 combinations of empty,
punctuation-only, stopword-only, HTML-like, single-word, repeated-word, and
phrase-containing text with empty, plain, phrase, prefix, negated, and
boolean `tsquery` values. It covered default selection, `HighlightAll`,
`MaxFragments`, and the largest accepted `MaxWords` value. The JSONB headline
path and empty-input fragment fallback also returned normally. The session
completed; no SQL-reachable crash was observed. This is a negative probe.

## GiST range and multirange split classes

Built GiST indexes over 30,000 `int4range` values and corresponding sparse
`int4multirange` values. Inputs included empty ranges, empty multiranges,
unbounded endpoints, equal bounds, all four bound-flag combinations, and
disjoint multiranges. Forced index scans for overlap and containment, then
deleted rows, vacuumed, and reindexed both indexes. The scans used the expected
GiST indexes and the session finished with `SELECT 42`; no SQL-reachable crash
was observed. Probe: [`range-gist-split-classes.sql`](range-gist-split-classes.sql).

## SP-GiST range empty and bound classes

Created an SP-GiST index over 15,000 duplicate empty ranges first, then
inserted 30,000 additional values spanning empty, unbounded, equal-bound, and
all four inclusivity combinations. This exercises the empty-only root path,
later non-empty insertion, and mixed range splits. With the PostgreSQL planner
and sequential scans disabled, `EXPLAIN` confirmed SP-GiST bitmap index scans
for overlap, contains-element, contained-by, adjacent, before, and after.
Delete, update, vacuum, and reindex completed, followed by `SELECT 42`. No
SQL-reachable crash was observed. Probe:
[`range-spgist-empty-and-bound-classes.sql`](range-spgist-empty-and-bound-classes.sql).

Also built SP-GiST indexes for 6,000 values each of `daterange`, `tsrange`,
and `numrange`, including subtype infinities, unbounded and empty ranges,
duplicate bounds, inclusivity variants, and numeric NaN. PostgreSQL planner
plans confirmed bitmap index scans for overlap and element containment. The
probe also exercised adjacency and before searches, then delete, update,
vacuum, and reindex. It finished with `SELECT 42`; no crash was observed.
Probe: [`range-spgist-subtype-extremes.sql`](range-spgist-subtype-extremes.sql).

## Text-search ranking document representation

Ran 1,024 `ts_rank`/`ts_rank_cd` combinations over empty and positionless
vectors, weighted vectors with positions 1/2/2047, and a 2,047-lexeme vector.
Queries included empty, boolean, negated, prefix, phrase, and distance-16,383
forms; all 32 normalization masks and custom weights were covered. Also ranked
a 2,047-lexeme vector against a 64-way duplicate prefix query. Every call
returned, and the session reached `SELECT 42`; no crash was observed. Probe:
[`tsrank-docrep-position-edges.sql`](tsrank-docrep-position-edges.sql).

## Partition pruning with empty subpartition branches

Built a nested range/list partition tree with default partitions and a
partitioned child that deliberately has no leaves. Inserted rows into every
reachable branch, including NULL and default cases. A forced generic prepared
plan removed six subplans for an absent key; queries with pruning enabled and
disabled returned the same count. A join-driven dynamic partition selector,
delete, update, and final scan also completed. The session reached
`SELECT 42`; no SQL-reachable crash was observed. Probe:
[`partition-pruning-empty-branches.sql`](partition-pruning-empty-branches.sql).

## Core matrix and pivot aggregates

Exercised `sum()` over `int2[]`/`int4[]` values, including two-dimensional
arrays with different lower bounds, then called the matrix transition
function directly with non-default lower bounds and an empty array. Ran
`pivot_sum` over 10,000 rows and checked duplicate/NULL labels plus a missing
label. Results were returned with the expected shapes and the session reached
`SELECT 42`; no crash was observed. Probe:
[`matrix-and-pivot-aggregate-edges.sql`](matrix-and-pivot-aggregate-edges.sql).

## AOCS drop/add-column compaction path

Created a compressed AOCS table with 12,000 rows, deleted and updated rows,
dropped three alternating columns, added two columns, inserted 4,000 new rows,
then updated/deleted again and ran `VACUUM FULL` plus `ANALYZE`. The final
aggregate scan returned 10,909 rows and the session reached `SELECT 42`; no
crash was observed. The probe dropped its temporary schema. Script:
[`aocs-drop-add-column-compaction.sql`](aocs-drop-add-column-compaction.sql).

## Verification of prior interval-percentile crash fix

Replayed the exact two-row `gp_percentile_cont(interval)` window query from
the previous crash log. It returned two NULL rows and the session reached
`SELECT 42`; the old NULL-state interpolation crash did not recur on this
branch. This verifies a prior fix and is not counted as a new finding. Probe:
[`gp-percentile-cont-interval-prior-crash.sql`](gp-percentile-cont-interval-prior-crash.sql).

Also exercised `gp_percentile_cont(interval)` with `total_rows` and
`peer_count` at both signed 64-bit extremes. Both window queries returned
without a crash and the session reached `SELECT 42`. Probe:
[`gp-percentile-window-count-boundaries.sql`](gp-percentile-window-count-boundaries.sql).

## Deep ordinary-view rewrite through `gp_dump_query_oids`

Confirmed `gp_dump_query_oids(text)` has `PUBLIC EXECUTE` by checking it under
a temporary NOLOGIN role. A 1,000-view chain and a 4,000-view chain both
expanded through this function and returned dependency lists (lengths 6,040
and 24,040); no SIGSEGV occurred. A separate direct `SELECT count(*)` over a
4,000-view chain caused a global OOM kill: the kernel killed the backend at
about 3.9 GiB RSS with SIGKILL, and the postmaster reinitialized. This is
resource exhaustion, not a confirmed memory-safety crash, so it is excluded
from the SQL-segfault count. The test schema and role were removed after
recovery. Probe files:
[`gp-dump-query-oids-view-chain-1000.sql`](gp-dump-query-oids-view-chain-1000.sql),
[`gp-dump-query-oids-view-chain-4000.sql`](gp-dump-query-oids-view-chain-4000.sql),
[`view-chain-select-4000.sql`](view-chain-select-4000.sql),
[`view-chain-select-4000.kernel.out`](view-chain-select-4000.kernel.out).

An 8,000-level materialized-view chain did not exercise recursive expansion:
the result remained the empty dependency object, so it is not evidence about
deep rewrite behavior. Its setup and output are retained for audit only.

## Recursive `LOCK TABLE` over nested views

`LockViewRecurse()` in `src/backend/commands/lockcmds.c` has no explicit stack
depth check. Created ordinary view chains of 1,000, 4,000, and 10,000 levels,
granted a temporary NOLOGIN role `SELECT` on the views, and ran
`LOCK TABLE <top_view> IN ACCESS SHARE MODE` in a transaction. Each lock,
commit, and follow-up `SELECT 42` succeeded; no signal or server recovery was
observed. The probe did not reproduce a SQL-reachable SIGSEGV. Scripts and
outputs: [`lock-view-chain-1000.sql`](lock-view-chain-1000.sql),
[`lock-view-chain-4000.sql`](lock-view-chain-4000.sql),
[`lock-view-chain-10000.sql`](lock-view-chain-10000.sql).

## DML rewrite through nested updatable views

Created a temporary base table and chains of 1,000 and 3,000 simple views,
each defined as `SELECT * FROM previous_view`. `INSERT INTO` the top view
completed at both depths; the base table contained the inserted row, and the
same utility backend returned `42` afterward. No SIGSEGV or PANIC was
observed. This DML rewrite path is not a crash finding.

## `pgoutput` with a partition pending concurrent detach

Compared `src/backend/replication/pgoutput/pgoutput.c` with PostgreSQL commit
`00e61be2ff8`. Cloudberry still tests `relispartition` before calling
`get_partition_ancestors()` and passes the result to `llast_oid()`. PostgreSQL
changed this because a canceled `DETACH PARTITION ... CONCURRENTLY` leaves the
partition flag set while `get_partition_ancestors()` returns an empty list.
The upstream reproducer uses `pgoutput`, a `FOR ALL TABLES` publication, and a
change to the pending partition. I did not establish that ordinary coordinator
SQL in Cloudberry can deliver this relation's local WAL to `pgoutput`; no SQL
crash was reproduced, so this is not counted as a finding. I temporarily
changed the isolated cluster's `wal_level` to `logical` while checking the
prerequisites, then restored `replica`; the cluster answered `SELECT 42` after
restart.

## Recursive MCV selectivity over nested Boolean expressions

Reviewed `mcv_get_match_bitmap()` in `src/backend/statistics/mcv.c`, which
recurses into nested AND/OR/NOT clauses without a local stack-depth check.
Created two-column MCV statistics and ran `EXPLAIN` with alternating nested
AND/OR predicates at depths 1,000 and 3,000 using the Postgres planner. Both
plans completed and each script reached `SELECT 42`. At depth 4,500, parsing
stopped with the expected `memory exhausted` error before planning; the
temporary table was removed and the cluster returned `42`. No SIGSEGV or
backend restart occurred. These are negative probes, not findings. Scripts
and outputs:
[`mcv-match-recursion-depth-1000.sql`](mcv-match-recursion-depth-1000.sql),
[`mcv-match-recursion-depth-3000.sql`](mcv-match-recursion-depth-3000.sql),
[`mcv-match-recursion-depth-4500.sql`](mcv-match-recursion-depth-4500.sql).

## Deep JOIN USING deparse recursion

Reviewed the unguarded `has_dangerous_join_using()` and `set_using_names()`
walks in `src/backend/utils/adt/ruleutils.c`. A 4,000-join left-deep tree with
`USING` and a bottom `FULL JOIN` was created and deparsed by `pg_get_viewdef()`;
the result was 234,891 bytes and the session reached `SELECT 42`. At depth
8,000, `CREATE VIEW` stopped with the ordinary `stack depth limit exceeded`
before `pg_get_viewdef()` ran. Neither probe produced a SIGSEGV. Scripts and
outputs:
[`ruleutils-using-join-depth-4000.sql`](ruleutils-using-join-depth-4000.sql),
[`ruleutils-using-join-depth-8000.sql`](ruleutils-using-join-depth-8000.sql).

## Thesaurus fallback recursion in `LexizeExec()`

Reviewed the recursive fallback/reprocessing paths in
`src/backend/tsearch/ts_parse.c`. With a thesaurus rule containing repeated
`alpha` lexemes and a final `omega`, inputs of 1,000 and 3,000 `alpha` tokens
followed by `beta` completed and reached `SELECT 42`. At 5,000 tokens, the
`to_tsvector()` call hit the configured 60-second `statement_timeout`; it did
not produce a SIGSEGV. The psql script stopped on that expected error before
its inline follow-up query. After the demo cluster was restarted, a separate
connection returned `SELECT 42`, and the temporary dictionary/configuration
were dropped. The coordinator log's later immediate shutdown was caused by
administrative removal of its PID lock during cleanup, not by the SQL probe.
This is a negative probe, not a finding. Scripts and output:
[`lexize-recursion-1000-20261216.sql`](lexize-recursion-1000-20261216.sql),
[`lexize_recursion_3000_20261216.sql`](lexize_recursion_3000_20261216.sql),
[`lexize_recursion_5000_20261216.sql`](lexize_recursion_5000_20261216.sql).

## Nested regex cleanup recursion

Reviewed `removecaptures()` and `freesubre()` in `src/backend/regex/regcomp.c`;
they recursively walk the parsed regex tree without their own stack check, while
the parser checks depth in `subre()`. Boolean regex matches with nested
noncapturing groups at depths 300, 800, 1,500, and 5,000 succeeded. Depth
10,000 was rejected with `regular expression is too complex`, and the same
session reached `SELECT 42`. This is a negative probe, not a finding. Scripts
and outputs:
[`regex-nested-groups-recursive-cleanup.sql`](regex-nested-groups-recursive-cleanup.sql),
[`regex-nested-groups-recursive-cleanup-depth.sql`](regex-nested-groups-recursive-cleanup-depth.sql).

## COPY with no QD-side fields: assertion abort, not counted as SIGSEGV

An 8 KiB single-column input row to a `DISTRIBUTED RANDOMLY` table aborts the
coordinator in both CSV and text formats on this `--enable-cassert` build. The
server reports `copyfromparse.c:2232` for CSV and `copyfromparse.c:2014` for
text, then records signal 6 (`Aborted`). A sweep through 1,023–8,193-byte rows
first aborted on the 8,192-byte row. A short one-byte row passed once, but the
source still has the same unguarded pointer decrement when no QD fields are
parsed; the allocator-layout threshold was not isolated.

The source path is concrete: `InitCopyFromDispatchSplit()` leaves
`first_qe_processed_field` at zero for random distribution, so the QD-side
`CopyReadAttributesCSV()` / `CopyReadAttributesText()` loop immediately stops
without parsing any field. Both functions then unconditionally decrement
`output_ptr` and inspect the byte before `attribute_buf.data`. The 8 KiB
allocation makes the assertion fail. This is a SQL-reachable assertion abort
and out-of-bounds pointer operation in an assert-enabled build; a crash in a
non-assert build has not been demonstrated, so it is recorded separately and
not counted toward the SIGSEGV goal. After each abort the postmaster recovered;
a fresh connection returned `SELECT 42`.

Reproduction inputs are generated by
[`copyfrom-random-distribution-8k-generate.py`](copyfrom-random-distribution-8k-generate.py);
the size sweep uses
[`copyfrom-random-distribution-size-sweep.py`](copyfrom-random-distribution-size-sweep.py).
The psql scripts and outputs are
[`copyfrom-random-distribution-8k.sql`](copyfrom-random-distribution-8k.sql),
[`copyfrom-random-distribution-8k.out`](copyfrom-random-distribution-8k.out),
[`copyfrom-random-distribution-text-8k.sql`](copyfrom-random-distribution-text-8k.sql),
and [`copyfrom-random-distribution-text-8k.out`](copyfrom-random-distribution-text-8k.out).
The server's verbatim FATAL stack and signal records are in
[`copyfrom-random-distribution-8k.server.log`](copyfrom-random-distribution-8k.server.log).

## Cloudberry recursive slice walkers and SPI backward-scan walk

Reviewed `AssignWriterGangFirst()`, `InventorySliceTree()`, and
`markbit_dep_children()` in the distributed dispatch path. A PL/pgSQL
`RETURN QUERY` with five nested correlated subqueries over a temporary
distributed table produced seven slices and returned `42`. At 500 levels,
the plan produced 502 slices but the test hit the cluster VMEM runaway guard
at about 7.5 GiB; segment workers logged `runaway_cleaner.c:83` assertion
failures and exited with signal 6. The coordinator and both segments recovered
and returned `42`. This is a resource/`SIGABRT` result, not a SIGSEGV.

Also reviewed `ExecSupportsBackwardScan()`, which recursively follows plan
nodes and is called by SPI for PL/pgSQL `RETURN QUERY`. Nested `LIMIT 1 OFFSET
0` subqueries at depths 100 and 500 returned `42`. At depth 1,000, the
coordinator backend was killed by signal 9 while executing the function; no
signal 11 was recorded, and the function was dropped after recovery. This is
an OOM/resource kill, not a SIGSEGV.

## GEQO `merge_clump()` candidate

`merge_clump()` is recursive in `src/backend/optimizer/geqo/geqo_eval.c`, but
the Cloudberry 3.0 test build reports the `geqo` family of settings as
defunct and ignores them. A 100-relation `EXPLAIN` completed with
`GEQO_DONE`; this did not exercise the GEQO code and is not a finding.

## Complex-power `INT_MIN` candidate

Reviewed `pg_cpow_n()` in `src/backend/utils/adt/complex_type.c`. The SQL
`power(complex(2.0, 0.0), complex(-2147483648.0, 0.0))` returned the ordinary
floating-point underflow error. With a base of `1.0`, it returned `1 - 0i`
and the same backend returned `42`, demonstrating that this build did not
enter the suspected unbounded recursion for `INT_MIN`. Not a SIGSEGV finding.

## Executor squelching of deeply nested `LIMIT` plans

Reviewed `ExecSquelchNode()`, which recursively visits plan children without
a local stack-depth check. A 1,200-view chain, with each view adding `LIMIT 1`
over a two-row temporary table, produced 1,200 `Limit` nodes. Executing the
outer query returned one row and drove the `LIMIT` end-of-window squelch path
through the nested plan; the following `SELECT 42` succeeded. At 4,000
levels, the query connection was lost after about two minutes. The coordinator
log records the backend terminated by signal 9 while processing the query,
then cluster recovery; a fresh connection returned `42`. No signal 11 or
backtrace was recorded, and the 4,000-level run did not confirm that execution
reached the squelch path. This is resource/inconclusive evidence, not a
SIGSEGV finding.

Reproducer scripts and captured outcomes:
[`exec-squelch-deep-limits-1200.sql`](exec-squelch-deep-limits-1200.sql),
[`exec-squelch-deep-limits-1200.out`](exec-squelch-deep-limits-1200.out),
[`exec-squelch-deep-limits-4000.sql`](exec-squelch-deep-limits-4000.sql),
[`exec-squelch-deep-limits-4000.out`](exec-squelch-deep-limits-4000.out), and
[`exec-squelch-deep-limits-4000.server.log`](exec-squelch-deep-limits-4000.server.log).

## Binary `COPY FROM` framing and tuple input

Ran [`copyfrom-binary-fuzz.c`](copyfrom-binary-fuzz.c) against a temporary
three-column table through SQL `COPY ... FROM STDIN BINARY`. The deterministic
corpus included malformed field counts and lengths, header flag and extension
boundaries, every truncated prefix and single-bit mutation of a valid stream,
and 1,000 seeded random binary bodies. Of 1,429 COPY commands, 106 were
accepted and 1,323 returned errors; the same connection completed `SELECT 42`.
No crash was observed. Output: [`copyfrom-binary-fuzz.out`](copyfrom-binary-fuzz.out).

## Set-operation qual-pushdown recursion

Reviewed `recurse_pushdown_safe()` and `recurse_push_qual()` in
`optimizer/path/allpaths.c`, which recursively traverse a set-operation tree
without their own stack-depth check. A 2,500-arm left-deep `UNION ALL` under
an outer filter returned zero rows and then `42`. At 10,000 arms the ordinary
2 MiB stack-depth guard raised `ERROR: stack depth limit exceeded`; the same
session then returned `42`. Neither run produced a SIGSEGV. Scripts and
outputs: [`setop-pushdown-depth-2500.sql`](setop-pushdown-depth-2500.sql),
[`setop-pushdown-depth-2500.out`](setop-pushdown-depth-2500.out),
[`setop-pushdown-depth-10000.sql`](setop-pushdown-depth-10000.sql), and
[`setop-pushdown-depth-10000.out`](setop-pushdown-depth-10000.out).
At 20,000 arms with `max_stack_depth = 6MB`, the query also returned zero rows
and `42`, without a crash: [`setop-pushdown-depth-20000.sql`](setop-pushdown-depth-20000.sql)
and [`setop-pushdown-depth-20000.out`](setop-pushdown-depth-20000.out).

Also reviewed `coerceSetOpTypes()` in `src/backend/parser/analyze.c`, which
recurses through the transformed set-operation tree without its own stack-depth
check. Executed `count(*)` over 2,000-, 5,000-, and 10,000-arm `UNION ALL`
queries; each returned the correct count, and the same utility backend then
returned `42`. The preceding `transformSetOperationTree_internal()` pass has
its own stack-depth check. No SIGSEGV was observed; this is not a finding.

## Deserializing a deep stored view expression

Created a temporary view whose target expression is a 20,000-deep left-
associated `a + a + ...` tree while `max_stack_depth` was 7 MiB, then lowered
the setting to 2 MiB and called `pg_get_viewdef()`. The call returned the
ordinary `stack depth limit exceeded` error; the same session then returned
`42`. No SIGSEGV was observed. This does not isolate whether the guard fired
while reading the stored node tree or during deparsing, so it is recorded as a
negative candidate only. Probe: [`node-read-deep-view-20000.sql`](node-read-deep-view-20000.sql)
and [`node-read-deep-view-20000.out`](node-read-deep-view-20000.out).

## Nested bitmap planner recursion

Reviewed `create_bitmap_subplan()` and `bitmap_subplan_mark_shared()` in
`optimizer/plan/createplan.c`. A 40-level alternating AND/OR predicate over
independent indexed columns was planned with the PostgreSQL optimizer and
bitmap scans forced on. `EXPLAIN` produced a shallow bitmap tree; remaining
clauses stayed in the heap-scan filter. The follow-up `SELECT 42` succeeded.
No SIGSEGV was observed, and this did not demonstrate unbounded recursion in
the plan built for this query. Probe and output:
[`bitmap-subplan-nested-boolean-depth-40.sql`](bitmap-subplan-nested-boolean-depth-40.sql)
and [`bitmap-subplan-nested-boolean-depth-40.out`](bitmap-subplan-nested-boolean-depth-40.out).

## Built-in geometric text input fuzzing

Ran 6,475 deterministic malformed and boundary strings through the built-in
`point`, `box`, `lseg`, `line`, `path`, `polygon`, and `circle` input functions.
The corpus covered delimiter imbalance and nesting, malformed numeric forms,
large exponents, NaN/infinities, long comma runs, and seeded random punctuation.
Every input either returned a catchable input error or a value; the same session
then returned `42`. No SIGSEGV was observed. Probe and output:
[`geometry-text-input-fuzz.sql`](geometry-text-input-fuzz.sql) and
[`geometry-text-input-fuzz.out`](geometry-text-input-fuzz.out).

## Built-in network and MAC text input fuzzing

Ran 2,348 deterministic malformed and boundary strings through `inet`, `cidr`,
`macaddr`, and `macaddr8` input. Inputs covered IPv4/IPv6 compression and masks,
long numeric prefixes and octets, mixed delimiters, overlong hex MAC fields,
whitespace, and seeded random punctuation. Every conversion either succeeded
or raised a catchable error; the same session then returned `42`. No SIGSEGV
was observed. Probe and output:
[`network-text-input-fuzz.sql`](network-text-input-fuzz.sql) and
[`network-text-input-fuzz.out`](network-text-input-fuzz.out).

## Text-search input parser fuzzing

Ran 10,626 deterministic malformed and boundary strings through direct
`tsvector` and `tsquery` casts and the `to_tsquery`, `plainto_tsquery`,
`phraseto_tsquery`, and `websearch_to_tsquery` parsers. The corpus included
quoted/escaped lexemes, malformed and oversized positions, operator and weight
syntax, nested parentheses/unary operators, long tokens, and seeded random
text. Errors were caught per input; the session completed with `SELECT 42`.
No SIGSEGV was observed. Probe and output:
[`tsearch-text-input-fuzz.sql`](tsearch-text-input-fuzz.sql) and
[`tsearch-text-input-fuzz.out`](tsearch-text-input-fuzz.out).

## SQL regular-expression parser and execution fuzzing

Ran 6,460 calls across `~`, `regexp_match`, `regexp_replace`, and
`regexp_split_to_table` using 1,615 deterministic patterns. The corpus covered
malformed delimiters and escapes, invalid ranges, capture references, nested
operators, large quantifiers, long tokens, and seeded random metacharacters.
Pattern errors were caught per call; the session finished with `SELECT 42`.
No SIGSEGV was observed. Probe and output:
[`regex-text-input-fuzz.sql`](regex-text-input-fuzz.sql) and
[`regex-text-input-fuzz.out`](regex-text-input-fuzz.out).

## Distributed CSV COPY malformed-record boundaries

Ran 1,729 individual CSV `COPY FROM STDIN` inputs with malformed quoting,
empty fields, delimiters, and seeded boundary/random records into a temporary
distributed table. The psql script completed and its final `SELECT 42`
succeeded; the QD log has no signal-11 termination for this run. No SIGSEGV was
observed. Probe and captured successful-command output:
[`copyfrom-csv-malformed-boundaries.sql`](copyfrom-csv-malformed-boundaries.sql)
and [`copyfrom-csv-malformed-boundaries.out`](copyfrom-csv-malformed-boundaries.out).

## Executor tuple-bound propagation through security-barrier views

Created a 1,200-view `security_barrier` chain and ran `EXPLAIN` plus a limited
select. The planner flattened the chain to a `Limit` over `Gather Motion` and a
single base-table scan, so this did not exercise deep `ExecSetTupleBound`
recursion. The probe refutes this particular route to that function; it is not
a negative test of a deep plan. SQL and output:
[`exec-set-tuple-bound-security-barrier-chain.sql`](exec-set-tuple-bound-security-barrier-chain.sql)
and [`exec-set-tuple-bound-security-barrier-chain.out`](exec-set-tuple-bound-security-barrier-chain.out).

## Deep nested outer-join planner recursion

An `EXPLAIN` of 1,000 nested `LEFT JOIN`s using two-row `VALUES` inputs lost
its connection when segment 1 terminated the backend with signal 9 while
planning. The log records no signal 11 and no stack trace; the cause is
unresolved, so this is excluded from the SIGSEGV count. The coordinator and
segment recovered, and a subsequent `SELECT 42` succeeded. Probe and captured
output:
[`deep-outer-join-tree-reduce-outer-joins.sql`](deep-outer-join-tree-reduce-outer-joins.sql)
and [`deep-outer-join-tree-reduce-outer-joins.out`](deep-outer-join-tree-reduce-outer-joins.out).

## Logical-decoding subtransaction recursion

Reviewed `ReorderBufferSerializeTXN()`, `ReorderBufferCleanupTXN()`, and
`ReorderBufferTruncateTXN()` in `src/backend/replication/logical/reorderbuffer.c`.
Although serialization recursively visits children, `ReorderBufferAssignChild()`
always attaches known subtransactions directly to the top-level transaction and
asserts that a child has no subtransactions of its own. Cleanup and truncation
also assert this invariant. SQL-created savepoint depth therefore does not
produce a deep transaction tree for these calls. A temporary `wal_level=logical`
cluster only reached slot-creation and basic decoding smoke tests; no crash was
observed or claimed. This candidate was rejected by the source invariant and
was not counted.

## Deep XPath union expression candidate

Tried 1,000 through 16,000 repeated XPath union terms using SQL `xpath()` calls
on the debug Cloudberry build. This build has no libxml support: every call
returned `ERROR: unsupported XML feature`, and the same session then returned
`42`. The candidate is not SQL-reachable in this build and was not counted.
Probe and output: [`xml-xpath-union-depth.sql`](xml-xpath-union-depth.sql) and
[`xml-xpath-union-depth.out`](xml-xpath-union-depth.out).

## Subtransaction visibility recursion candidate

Reviewed `TransactionIdDidCommit()` and `TransactionIdDidAbort()` in
`src/backend/access/transam/transam.c`. The unprivileged SQL function
`pg_xact_status()` reaches `TransactionIdIsInProgress()`, which can call
`TransactionIdDidAbort()` recursively while walking `pg_subtrans` for an
overflowed subxid cache. A 12,000-level nested-savepoint probe released the
children, queried the deepest subxid from a second unprivileged connection, and
received `in progress`; the reader then returned `42` with no SIGSEGV. A
100,000-level attempt stopped at insertion with `out of shared memory` from
the default lock table before reaching the status query. This candidate did
not produce a crash under the default configuration and was not counted.
Artifacts: [`xid-visibility-subxid-chain-12000.sql`](xid-visibility-subxid-chain-12000.sql),
[`xid-visibility-subxid-chain-12000.out`](xid-visibility-subxid-chain-12000.out),
[`xid-visibility-subxid-chain-12000-reader.out`](xid-visibility-subxid-chain-12000-reader.out),
and [`xid-visibility-subxid-chain-100000.out`](xid-visibility-subxid-chain-100000.out).

## Mark/restore recursion through a nested partition path

Reviewed `ExecSupportsMarkRestore()` in `src/backend/executor/execAmi.c`,
which recursively follows unary `AppendPath` and `ProjectionPath` nodes without
a stack-depth check. A 20-level one-child partition hierarchy was joined using
a forced merge join, both with and without a partition filter. The planner
flattened both paths to the leaf table (`p_20`), so the probe did not exercise
a deep unary `AppendPath`. The same session returned `42`; this is an
unreached candidate, not a crash finding. Probe and output:
[`exec-supports-markrestore-nested-partition-smoke.sql`](exec-supports-markrestore-nested-partition-smoke.sql)
and [`exec-supports-markrestore-nested-partition-smoke.out`](exec-supports-markrestore-nested-partition-smoke.out).

## Dependency walker on deeply nested CASE expressions

Reviewed `find_expr_references_walker()` in `src/backend/catalog/dependency.c`,
which recursively follows expression nodes while recording object dependencies
for a view. `CREATE VIEW` statements with 150 through 1,500 nested `CASE`
expressions succeeded. Depths 2,000 through 5,000 stopped in parsing with
`ERROR: memory exhausted at or near "true"`; no SIGSEGV occurred. The backend
remained responsive and returned `42` afterward. This path was not counted.
Probe and output:
[`dependency-walker-case-depth.sql`](dependency-walker-case-depth.sql),
[`dependency-walker-case-depth.out`](dependency-walker-case-depth.out),
[`dependency-walker-case-depth-large.sql`](dependency-walker-case-depth-large.sql),
and [`dependency-walker-case-depth-large.out`](dependency-walker-case-depth-large.out).

## Cascading foreign-key trigger chain

Attempted a 1,000-table `ON UPDATE CASCADE` chain as an ordinary role to test
recursive RI-trigger execution. Cloudberry emitted `WARNING: referential
integrity (FOREIGN KEY) constraints are not supported in Apache Cloudberry,
will not be enforced` for each constraint. Updating the root table affected
only that row, and the same session returned `42`. The RI cascade path is not
SQL-reachable in this build and was not counted.

## Binary receive matrix: snapshot, network, bit strings, and scalar types

Ran [`binary-recv-matrix-probe.c`](binary-recv-matrix-probe.c) against a
temporary Cloudberry 3.0.0-devel assert build (`3a1ba4e1fd1`, PostgreSQL
16.9). For `pg_snapshot`, `inet`, `cidr`, `bit`, `varbit`, `macaddr`,
`macaddr8`, `uuid`, `tid`, `json`, `pg_lsn`, `xid`, `xid8`, and `money`, the
libpq harness sent a valid seed, every truncated prefix, every single-bit
mutation, and 256 deterministic short random payloads. Bit-string random
lengths were capped at 8,192 bits to avoid artificial large allocations. Of
4,741 total payloads across the 14 supported types, 743 were accepted and
3,998 returned ordinary SQL errors. The prepared-query loop completed, its
final `SELECT 42` succeeded, and the server log showed no new backend
termination, signal 11, or `PANIC`.
The tested receiver source files are unchanged between the installed build
revision and this search branch. No SIGSEGV was observed; this is a negative
probe, not a finding.

The same harness attempted 293 `xml_recv` payloads, but all returned
`unsupported XML feature`: this build was configured without libxml, so that
receiver is not exercised and is excluded from the result. Per-type counts are
in [`binary-recv-matrix-probe.out`](binary-recv-matrix-probe.out).
Captured server log:
[`binary-recv-matrix-probe.server.txt`](binary-recv-matrix-probe.server.txt).

## Nested domain receive recursion candidate

Reviewed `domain_recv()` as a possible stack-overflow path for a SQL-created
chain of domains. `domain_state_setup()` obtains `typentry->domainBaseType`,
which `lookup_type_cache()` fills using `getBaseTypeAndTypmod()`. That helper
iteratively follows `typbasetype` to the ultimate non-domain type, so
`domain_recv()` calls the underlying receiver directly rather than recursing
once per domain level. This candidate is not reachable as a recursive receive
chain and was rejected without a runtime probe.

## Complex type input and arithmetic boundaries

Ran [`complex-type-boundary-probe.sql`](complex-type-boundary-probe.sql) on
the assert build. It tried 5,000 deterministic malformed text inputs, special
floating-point values and Unicode-space separators, then exercised the
complex arithmetic/transcendental functions across the boundary-value matrix
and `dotproduct()` with ordinary, NULL-containing, empty, and non-1-based
arrays. Expected input and arithmetic errors were caught; the script reached
`SELECT 42`. The server log has no signal 11, backend termination, or `PANIC`.
No SQL-reachable SIGSEGV was observed. Script, output, and server log:
[`complex-type-boundary-probe.sql`](complex-type-boundary-probe.sql),
[`complex-type-boundary-probe.out`](complex-type-boundary-probe.out), and
[`complex-type-boundary-probe.server.txt`](complex-type-boundary-probe.server.txt).

Also exercised the custom `complex` type's binary receive path with 2,048
16-byte values: signed zero, subnormals, infinities, quiet/signaling NaNs,
largest finite magnitudes, and deterministic arbitrary IEEE-754 bit patterns.
Each value ran through `complex_out`, magnitude/real/imaginary accessors,
square/cube roots, logarithm, exponential, sine, cosine, and arcsine. 540
queries completed and 1,508 returned catchable SQL errors; the libpq
connection remained healthy. The coordinator postmaster start time was
unchanged and both segments answered a distributed health query. No
SQL-reachable SIGSEGV was observed. This is a negative probe, not a finding.
Harness: [`complex-binary-fuzz.c`](complex-binary-fuzz.c).

## Explicitly non-strict built-in C functions and NULL arguments

Cross-checked the 448 `pg_proc.dat` entries explicitly marked
`proisstrict = false` against their core C implementations. After excluding
pseudo-type-only entry points, only four functions read an argument index
without an explicit `PG_ARGISNULL` check: `pg_resgroup_get_status(oid)`,
`gp_foreign_server_id(oid)`, `get_ao_distribution(regclass)`, and the final
`int8` peer-count argument of `gp_percentile_disc_transition()`. The first
three pass a by-value OID to catalog/relation APIs; the percentile function
uses the unchecked argument only as an `int64`. No unguarded pointer argument
was found in this pass, so these did not produce a memory-safety candidate.

## Binary `tsquery` receive and execution

Ran [`tsquery-binary-probe.c`](tsquery-binary-probe.c) against the local
Cloudberry cluster. It sent 10 hand-built phrase queries with distances from
`-32768` through `32767`, plus 1,000 deterministic prefix trees, through
binary `tsquery` parameters. Each value was passed to ten read-only SQL paths:
output/deparse, `querytree`, `numnode`, `ts_rank`, `ts_rank_cd`, vector match,
boolean operators, `ts_rewrite()`, and `tsquery_phrase()`. All 11,110 calls
completed, the libpq connection remained healthy, and no SQL-reachable SIGSEGV
was observed.
The binary receiver accepts out-of-range phrase distances; this probe did not
find a crash in consumers exercised here. Results:
[`tsquery-binary-probe.out`](tsquery-binary-probe.out).

## Binary `tsvector` receive and consumers

Ran [`tsvector-binary-probe.c`](tsvector-binary-probe.c) against the same
cluster. It sent 300 payloads, including a leading zero position, duplicate
lexemes, unsorted input lexemes, and position data stored in a different order
from sorted `WordEntry`s. The values reached 14 read-only operations including
`unnest`, `tsvector_to_array`, `ts_delete`, `ts_filter`, concatenation,
`ts_rank`, `ts_rank_cd`, and `@@`. All 4,200 calls completed on one connection;
no SQL-reachable SIGSEGV was observed. The branch already contains the
upstream `tsvector_delete()` allocation fix, so this does not identify a new
finding. Results: [`tsvector-binary-probe.out`](tsvector-binary-probe.out).

## Recursive backend helper source sweep

Reviewed several directly recursive backend helpers that were not covered by
the SQL-depth probes above. `DeadLockCheckRecurse()` stops at
`maxCurConstraints == MaxBackends`; `FindLockCycleRecurse()` terminates on
already visited processes and its visited-process and detail arrays are sized
to `MaxBackends`. Their recursion depth is therefore bounded by configured
backend capacity, not by an unbounded SQL expression. `walkdir()` in
`src/backend/storage/file/fd.c` only receives server-managed data-directory
paths from cleanup/startup and fsync callers, not a path supplied by SQL.
`print_plan_recursive()` is reached only from `print_plan()`, whose sole call
site in `geqo_main.c` is under `#ifdef NOT_USED`. These paths did not yield a
new SQL-reachable SIGSEGV candidate.

Also reviewed the core `gp_read_error_log()` reader. Its on-disk tuple length
comes from the server-owned error-log file; SQL COPY input controls row fields
but not the serialized tuple length or CRC. A corrupted file can make the
reader allocate based on a bad length before the CRC check, but no SQL-only
path to forge that file header was found. This is not counted as a finding.

## Memoize eviction and rescan

Ran a non-superuser lateral join in a connection-local utility session with
`work_mem = '64kB'`. The plan included a `Memoize` node and reported 9,990
cache hits, 110 misses, 68 evictions, and no overflows while scanning 10,100
outer rows; a following `SELECT 42` succeeded. The transaction was rolled
back. This exercised the cache-eviction path without a crash and is not a new
finding.

## Binary `int2vector` and `oidvector` receive

Extended-query protocol probes sent binary parameters declared as the built-in
`int2vector` and `oidvector` types, then selected each value so both the
receiver and text output function ran. For each type the probe used a valid
one-element vector, every truncated prefix, every single-bit mutation, and
256 deterministic short random payloads. It ran after `SET ROLE
pg_read_all_data`, whose permissions are non-superuser; `PUBLIC` also has
`USAGE` on both types. The `int2vector` run accepted 36 payloads and rejected
455; `oidvector` accepted 52 and rejected 457. A subsequent `SELECT 42`
succeeded, and the postmaster start time was unchanged while both segments
returned from `gp_dist_random('gp_id')`. No SQL-reachable crash was observed.
This closes the vector receive-path review without a new finding. Harness and
results: [`binary-recv-matrix-probe.c`](binary-recv-matrix-probe.c) and
[`binary-recv-matrix-probe.out`](binary-recv-matrix-probe.out).

## Stale ROW descriptor after ALTER TYPE

An open cursor keeps its executor expression state across `ALTER TYPE`. The
next `FETCH` forms a named composite using the old descriptor; `record_out`
then interprets the tuple using the new descriptor and passes the old integer
Datum to `text_to_cstring`, crashing the coordinator.

The SQL reproducer is
[`rowtype-stale-descriptor.sql`](rowtype-stale-descriptor.sql). On the
unfixed build, the second `FETCH` terminated the backend with SIGSEGV. The
verbatim PANIC backtrace and postmaster log are in
[`rowtype-stale-descriptor-crash.log`](rowtype-stale-descriptor-crash.log).

A rebuilt backend from this search branch returned
`ERROR: row type rowtype_cursor_probe_20261216.t has changed` on the second
`FETCH`; the session then rolled back, dropped the test schema, and returned
`42` from `SELECT 42`. Regression coverage is also in
`src/test/regress/sql/rowtypes.sql`.

## Held composite datum after ALTER TYPE

Confirmed an additional crash path through `record_out()`. A non-superuser
creates a composite value containing three `integer` fields and stores rows in
a table. A `WITH HOLD` cursor materializes the values; after commit, the table
is dropped and the first attribute is changed from `integer` to `text` while
the other two are dropped. Fetching the saved second row interprets the old
integer bytes as an indirect TOAST pointer and terminates the coordinator
backend with signal 11 in `detoast_attr -> text_to_cstring -> record_out`.
The probe completed this crash twice, including under a NOLOGIN role with
`CREATE` only on its dedicated schema. The cluster recovered and both segments
responded afterward. Reproducer and backtrace:
[`held-composite-alter-type-sigsegv.sql`](held-composite-alter-type-sigsegv.sql),
[`held-composite-alter-type-sigsegv.server.txt`](held-composite-alter-type-sigsegv.server.txt).

This reaches a different reader path from the existing `ExecEvalRow` stale
descriptor finding, but shares its stale composite descriptor root cause; it is
tracked as a related variant, not as a separate independent finding in the
search count. The current rowtypes guard rejects the stale fixed-width value
and three UUID payloads whose bytes imitate indirect/expanded varlena tags;
the corresponding `rowtypes_alter.sql` cases returned
`ERROR: malformed record datum`, and the session then returned `42` on the
isolated backend built from this branch. `make -j4` passed. Full `pg_regress`
remains unrun because the existing MPP cluster is on an older build.

A PL/pgSQL record expression exposed another reader in this same class. A
holdable cursor retained a composite value; after changing its first `integer`
attribute to `text` and dropping the remaining attributes, the second row was
fetched into a `record` and `(r.val).a` was formatted by `RAISE NOTICE`. The
unfixed assert backend terminated with signal 11 in
`detoast_attr -> text_to_cstring -> exec_stmt_raise`. This is not counted as an
independent finding because the stale composite descriptor is the same root
cause. The fix validates raw composite tuples in executor `FieldSelect`, row
null checks, and `FieldStore` deformation. The regression case is in
`src/test/regress/sql/rowtypes_alter.sql`; the vulnerable SQL and server trace
are preserved in
[`plpgsql-stale-composite-field.sql`](../sql-segfault-probes-20261218/plpgsql-stale-composite-field.sql)
and
[`plpgsql-stale-composite-field.server.csv`](../sql-segfault-probes-20261218/plpgsql-stale-composite-field.server.csv).
On the patched assert backend, the SQL returned `ERROR: malformed record
datum`, then `SELECT 42` succeeded.

## AO row scan retains a stale MemTuple binding

An AO row index scan returns a newly inserted, full-width tuple followed by an
older tuple written before a fast `ADD COLUMN`. Materializing the first tuple
makes the scan slot own a matching binding. Reusing the slot for the older,
narrower tuple keeps that binding, so AO insertion reads the old tuple using
the wrong attribute map and crashes while forming the destination MemTuple.
The minimal SQL and captured psql output are in
[`ao-memtuple-stale-binding.sql`](ao-memtuple-stale-binding.sql) and
[`ao-memtuple-stale-binding.out`](ao-memtuple-stale-binding.out). The raw
segment PANIC/backtrace and postmaster SIGSEGV entry are in
[`ao-memtuple-stale-binding.server.txt`](ao-memtuple-stale-binding.server.txt).
The regression case is `src/test/regress/sql/ao_memtuple_slot.sql`.

## COPY ON SEGMENT receiver candidate

Source review suggested that `COPY (SELECT ...) TO ... ON SEGMENT` could call
`CopyOneRowTo()` with an uninitialized row context. The receiver startup on each
QE actually calls `BeginCopyToOnSegment()`, so the context is initialized. On
the two-segment MPP cluster, this SQL completed with `COPY 2` and wrote `1` to
each segment's `<SEGID>`-qualified file:

```sql
COPY (SELECT 1) TO
  '/tmp/cb_copy_on_segment_null_rowcontext_20261217_<SEGID>.txt'
  ON SEGMENT;
```

The coordinator remained healthy (`SELECT 42` succeeded); the two temporary
files were removed. This source-level candidate is rejected, not a SIGSEGV
finding.

## Parallel RECORD typcache candidate

Reviewed `build_tuple_node_list()` because it iterates shared record typmods
and indexes the backend-local `RecordCacheArray`. Tested dynamic `RETURNS
RECORD` output with `enable_parallel = on`, a table configured with
`parallel_workers = 3`, and a plan containing `Gather Motion 6:1` over
`Parallel Seq Scan`. When a single row constructed a new RECORD shape through
dynamic SQL and the RECORD itself crossed Motion, the query returned the
ordinary error `received unknown record type with typmod 2 (tupleremap.c:533)`;
the coordinator and segments remained available. An aggregate variant that
sent only a scalar completed successfully. No signal 11 or SIGSEGV stack was
observed, so neither query counts as a crash finding. Source review also found
that the shared typmod registry is used by PostgreSQL parallel contexts and
retrieve endpoints, while Cloudberry MPP parallel workers do not attach to a
common registry through the Motion sender path; the suspected NULL dereference
has not been shown SQL-reachable.

## `ALTER TABLE ... OWNER` released-catalog-tuple candidate

`ATExecChangeOwner()` passes a `Form_pg_class` pointer to
`MetaTrackValidKindNsp()` after `ReleaseSysCache(tuple)`. A rollback-only SQL
probe that created a role, schema, table, and changed the table owner completed
without SIGSEGV; `SELECT 42` succeeded afterward. This is a source-level
lifetime concern but is not counted as a confirmed crash.

## Large-object `lo_get` offset boundary

Reviewed `lo_get(oid, int8, int4)` and found that `INT64_MIN` can overflow the
`loSize - offset` calculation in `lo_get_fragment_internal()`. The SQL path
created a three-byte large object, called `lo_get()` with that offset, caught
`SQLSTATE 54000: large object read request is too large`, then returned `42`;
the transaction rolled back. No SIGSEGV occurred, so this arithmetic edge is
not counted as a crash finding.

## Nested savepoint rollback state-machine candidate

An uncommitted neighboring worktree contained a change replacing recursive
`CommitTransactionCommand()` calls in `TBLOCK_SUBABORT_PENDING` and
`TBLOCK_SUBABORT_END` with an iterative retry. To check whether this exposed a
SQL-reachable crash, created 30,000 and then 100,000 uniquely named nested
savepoints, raised division-by-zero in the deepest subtransaction, and rolled
back to the outer `target` savepoint. Both runs completed; `SELECT 42` succeeded
after the rollback, both QEs answered a distributed health query, and current
logs contained no SIGSEGV, signal 11, or PANIC. This candidate is not counted.

The 100,000-level sequence can be generated with psql:

```sql
BEGIN;
SAVEPOINT target;
SELECT string_agg(format('SAVEPOINT s%s;', n), E'\n' ORDER BY n)
FROM generate_series(1, 100000) AS n
\gexec
SELECT 1 / 0;
ROLLBACK TO target;
SELECT 42;
ROLLBACK;
```

## FunctionScan and SRF descriptor lifetime review

Reviewed `FunctionScan` result assembly and rescan paths, including
`ValuePerCall`, materialized SRFs, `ROWS FROM`, dynamic `record` descriptors,
and lateral parameter changes. The parser caps `ROWS FROM`'s total columns;
the materialize path checks the returned descriptor before reading rows; and
rescan releases changed-function tuplestores while rewinding unchanged ones.
No concrete SQL-reachable invalid access was identified. Existing SRF and
record-descriptor probes cover these lifetimes; this review produced no new
SIGSEGV finding.

## HashAgg spill and rescan review

Source review of hashed aggregate spill/refill found no concrete SQL-reachable
use-after-free or out-of-bounds path. A batch refill clears `hash_pergroup`
before resetting its context, spill structures remain local until their tapes
are transferred to the pending-batch list, and rescan clears pending spill
state before rebuilding the hash table. Filling and refilling run
synchronously within an executor call, so SQL `LIMIT` cannot interrupt them
mid-batch. A possible forced-squelch/reuse state combination was not shown to
be reachable for the same aggregate node and is not counted.

## Binary receive and COPY BINARY source review

Reviewed remaining core built-in binary receive and `COPY BINARY` paths after
the existing receiver fuzz probes. `CopyReadBinaryAttribute` bounds each
field, grows its buffer through `enlargeStringInfo`, and rejects unread bytes
after the type receive function returns. Protocol Bind and Fastpath also
require full receiver consumption; fixed-width receivers read through
`pq_getmsg*`, which errors on truncation. Inet checks family and address size
before copying, while `varbit` and snapshot receivers cap allocation sizes.
Pseudo/catalog-only statistics receivers reject external input, and helper
deserializers taking `internal` cannot be explicitly invoked from SQL. No new
malformed-input-to-SIGSEGV path was identified.

## Bitmap scan executor lifetime review

Reviewed exact/lossy page results, prefetch iterator ownership, bitmap index
key arrays, BitmapAnd/BitmapOr rescans, parallel iterator reinitialization, and
DynamicBitmapHeapScan partition-pruning sidecars. Local iterators are freed
without later dereference, shared DSM iterators are reset only after worker
completion, and bitmap result pointers are cleared before child rescans. A
possible dynamic-pruning correctness issue and a per-call bitmapset leak did
not establish an invalid access or SQL-reachable SIGSEGV; no finding was
counted.

## WindowAgg and tuplestore lifetime review

Reviewed partition spool/release, frame and mark/seek read pointers,
tuplestore trimming, rescan, and result-Datum lifetimes. Frame slots request
physical copies, dedicated read pointers retain required rows across spills,
and partition-local function memory is cleared before its context resets.
Rescan releases partition state and reinitializes the read positions. No
concrete SQL-reachable stale pointer or out-of-bounds path was identified;
existing frame and spill probes were not repeated.

## Sort, IncrementalSort, and GatherMerge lifetime review

Reviewed sort eager-free and rescan transitions, IncrementalSort tuple
ownership while switching between prefix and full sorts, tuplesort run/tape
and abbreviated-key handling, and GatherMerge reader/slot buffers. Abbreviated
keys are disabled before serialized runs are read; transfer tuples remain
owned until required full-sort reads complete; GatherMerge indexes and pending
tuple ownership stay within allocated bounds. Existing focused sort and
GatherMerge probes were not repeated. No new SQL-reachable invalid access was
identified.

## IVM unique-index expression attribute walk candidate

`indexcmds.c` walks `pull_varattnos()` results before the later general
system-column validation. A whole-row `Var` decodes to `attno == 0`, and a
system-column `Var` such as `ctid` decodes to a negative number; both reach
`TupleDescAttr(rel->rd_att, attno - 1)` without a positive-attribute guard in
this IVM unique-index path. A SQL attempt to create a unique expression index
on an incremental materialized view was first tried on the available MPP
server compiled from `3.0.0-devel+dev.9243.g3a1ba4e1fd1`; it completed or
returned the normal system-column error without SIGSEGV, but that binary did
not match this source revision. The test was then repeated on an isolated
server from this worktree. `pg_class.relisivm` was true and `pg_index.indexprs`
contained a whole-row `Var` with `varattno = 0`, but index creation completed
without SIGSEGV. The `ctid::text` expression returned the ordinary
`index creation on system columns is not supported` error. This is a
source-level out-of-bounds read candidate without a confirmed SQL SIGSEGV, so
it is not counted. All test objects and the isolated server were temporary.

## `jsonb_populate_record` stale descriptor hypothesis

`jsonb_populate_record()` reaches `heap_deform_tuple()` for a non-NULL base
record. A PL/pgSQL record was selected from a temporary `(integer, integer)`
table, the first column was changed to `text`, and then a nonempty JSON object
was applied to the old record. Both `500000` and `1000000000` as the original
integer value completed the `DO` block; a following `SELECT 42` succeeded on
the isolated backend. This overlaps the stale-composite descriptor class and
did not produce a SIGSEGV, so it is not counted.

## HashJoin skew-table rescan candidate

Source review found that a multi-batch HashJoin rescan can call
`ExecHashTableReset()` directly after setting `curbatch = -1`, while the normal
first-batch transition clears skew-table state before resetting its memory
context. A stale `skewBucket`/`skewBucketNums` pointer could therefore be
reused after an early stop. An isolated single-node probe used two 200,000-row
tables with a common value, 4 MB `work_mem`, and a lateral outer parameter in
the join filter. `EXPLAIN ANALYZE` showed the HashJoin and Hash child each ran
three times and the hash used four batches, without a SIGSEGV:

```sql
SET work_mem = '4MB';
SET enable_hashjoin = on;
SET enable_nestloop = off;
SET enable_mergejoin = off;
SET enable_material = off;
CREATE TABLE hj_skew_a AS
  SELECT CASE WHEN g <= 3000 THEN 1 ELSE g END::int AS k
  FROM generate_series(1, 200000) g;
CREATE TABLE hj_skew_b AS
  SELECT CASE WHEN g <= 3000 THEN 1 ELSE g END::int AS k
  FROM generate_series(1, 200000) g;
ALTER TABLE hj_skew_a ALTER COLUMN k SET STATISTICS 1000;
ALTER TABLE hj_skew_b ALTER COLUMN k SET STATISTICS 1000;
ANALYZE hj_skew_a;
ANALYZE hj_skew_b;
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF, TIMING OFF)
SELECT count(s.k)
FROM (VALUES (1), (2), (3)) o(k)
CROSS JOIN LATERAL (
  SELECT a.k
  FROM hj_skew_a a JOIN hj_skew_b b
    ON a.k = b.k AND random() + o.k > 0
  LIMIT 1
) s;
```

The probe produced no SIGSEGV/backtrace. A 400,000-row follow-up used 100
values repeated 40 times each; `pg_stats` reported total MCV frequency
`0.00997`, below `SKEW_MIN_OUTER_FRACTION` (`0.01`), so that run did not enable
skew optimization. A second run used 110 repeated values, with MCV frequency
`0.01102`, `work_mem = '8MB'`, and `MALLOC_PERTURB_=165` on the isolated
postmaster. The Hash and HashJoin nodes each ran three times with four batches,
and the backend still did not crash. A later instrumented run of the 200,000-row
case confirmed `ExecHashBuildSkewHash()` ran with a valid skew table and four
batches, but `skewEnabled` was already false at both rescan entries; the
suspected `ExecHashTableReset()` path was not reached. No SIGSEGV occurred, so
this remains an unconfirmed candidate and is not counted.

A parameterized follow-up confined the correlated value to the probe-side scan
and used a fixed, skewed hash-build table. The plan had a four-batch
`Hash Left Join`, but `Hash` and its build scan both ran five times, so the
executor rebuilt the hash table on each lateral iteration instead of reaching
the suspected reuse/reset path. The query returned all five rows and then
`SELECT 42`; no SIGSEGV occurred. This still does not confirm the candidate.
Exact SQL and output are in
[`hashjoin-skew-rescan.sql`](../sql-segfault-probes-20261219/hashjoin-skew-rescan.sql)
and
[`hashjoin-skew-rescan.out`](../sql-segfault-probes-20261219/hashjoin-skew-rescan.out).

## NestedLoop and MergeJoin tuple-lifetime review

Reviewed rescan parameters, child-slot lifetimes, join projection, and
MergeJoin mark/restore state. NestLoop parameter IDs come from planned
`nestParams`; MergeJoin's saved mark slot is copied using the fixed inner
descriptor and is cleared before child rescans. `ExecSupportsMarkRestore()`
lists `ShareInputScan` even though its mark/restore callbacks have no dedicated
case; the observed path leads to an unsupported-operation error, not an
invalid access or SIGSEGV. No concrete crash candidate was confirmed.

## Hashed SubPlan memory-lifetime review

Reviewed hashed `ANY`/`NOT IN` evaluation, null-row matching, hash-table
rebuilds on rescan, and initplan parameter handling. The hash metadata and
bucket array survive resetting the tuple-copy context; clearing the minimal
tuple slot does not dereference its old tuple pointer. Planner checks bound
hashed-subplan shape and reject direct correlation. No concrete SQL-reachable
invalid access or SIGSEGV was identified. A prior stale `PARAM_EXEC` dispatch
crash is already fixed elsewhere and was excluded as a duplicate.

## RecursiveUnion and CTE tuplestore lifetime review

Reviewed RecursiveUnion generation swaps, WorkTableScan read pointers,
RecursiveUnion rescan/hash reset, and shared CTE tuplestore ownership. Each
generation's old store is ended only after its child reaches EOF; the next
store gets matching read pointers before the child is rescanned. Hash entry
contexts are deleted before resetting surviving query-context metadata. CTE
scan slots copy tuples and the shared store is released only at final plan
shutdown. No concrete SQL-reachable stale pointer or out-of-bounds path was
identified.

## Async Append null-eventset regression (excluded from the new-finding count)

An unordered `UNION ALL` over two `postgres_fdw` tables with server option
`async_capable = true` produces `Append -> Async Foreign Scan` children. On an
isolated backend built from this worktree, the SELECT terminated its backend
with signal 11. `PG_FINALLY` unconditionally frees and nulls `as_eventset`,
then normal flow passed that NULL to `GetNumRegisteredWaitEvents()`, which
dereferenced it. The exact SQL, client output, and server log/backtrace are in
[`async-append-null-eventset.sql`](async-append-null-eventset.sql),
[`async-append-null-eventset.out`](async-append-null-eventset.out), and
[`async-append-null-eventset.server.log`](async-append-null-eventset.server.log).

The fix removes the post-`PG_FINALLY` access to the freed event set and the
second wait, relying on the `noccurred` value set inside `PG_TRY`. It preserves
the `WL_LATCH_SET` event, which wakes the backend to process interrupts. After
rebuilding the backend, the same SELECT returned all four rows and the server
stayed alive. Existing `contrib/postgres_fdw` async regression queries already
exercise an Append with two async foreign scans plus SELECT/INSERT paths, so no
duplicate regression was added.

This source path has an equivalent earlier fix in repository commit
`f8a53133ac8` on `REL_2_STABLE`; current main carried the unsafe path after a
later merge. The regression fix is not counted among the 30 new independent
findings.

## ModifyTable DML executor lifetime review

Reviewed generated-column slot copies, insert/update projections, partition
routing and transition capture, ON CONFLICT existing/EXCLUDED slots, EPQ and
RETURNING materialization, MERGE action state, and rescan/eager-free paths.
The SplitMerge tuple copy is bounded by the planner-produced descriptor shape;
existing regression cases cover reordered/dropped partition columns and large
varlena values. No concrete SQL-reachable out-of-bounds or stale-pointer path
was identified.

## SeqScan, IndexScan, TidScan, and ExecScan source review

Reviewed table-AM slot ownership and rescan, IndexScan reorder-queue copies,
TID bounds, and the common scan fetch/EPQ path. ORDER BY datums and heap tuples
are copied before their source contexts can be reused; planner-generated key
attnums are validated before opfamily indexing; invalid TID block/offsets
return safely. A signed `numTids + ndatums` overflow would require over two
billion TIDs in one expression list and multi-gigabyte materialization, with
allocation failure first; it is not counted as a practical crash candidate.
Runtime-filter key copying is not SQL-reachable because no current TableAM
advertises that capability.

## LockRows and EvalPlanQual lifetime review

Reviewed rowmark initialization/indexing, `LockRows`, EPQ substitution,
partition rowmark expansion, junk-column mapping, and `WHERE CURRENT OF`.
Planner-generated RTIs map to child relations/descriptors; shared rowmark IDs
are intentional for the same identity columns. LockRows copies CTIDs before
table calls and clears mark slots, while EPQ slots remain query-lifetime.
Partitioned DML uses target RTI 1 with matching child descriptors. A
hypothetical dynamic-partition descriptor mismatch had no valid SQL path to an
invalid access, so no crash candidate was counted.

## Limit, Result, ProjectSet, and SubqueryScan lifetime review

Reviewed `LIMIT WITH TIES` boundary-slot copying, Result projection/hash-filter
rescan, ProjectSet SRF argument contexts, and SubqueryScan child-slot/EPQ
ownership. Limit copies its saved boundary tuple; ProjectSet resets SRF
argument storage only after completing output for the current input row; child
slots are consumed before the next fetch. Hash-filter allocation growth is a
resource concern, not a memory-safety crash. No concrete SQL-reachable invalid
access was found.

## Material and Memoize cache lifetime review

Reviewed changed-parameter rescan, eager-free/squelch, EOF cleanup,
mark/restore, Memoize entry eviction, LRU key moves, bypass mode, and cache
purge. Material clears result slots before freeing changed stores; stale
non-owning pointers left at EOF are not dereferenced by clear/rescan/end.
Memoize nulls active-entry pointers before purge, and its cache-owned tuples
remain separate from executor output slots. An assertion-only partial-entry
accounting case after allocation failure is not a credible SQL memory-safety
path. No concrete crash candidate was found.

## `PG_FINALLY` cleanup/use review

Reviewed all 15 core files containing `PG_FINALLY`, including nested utility
and XML paths. No other post-`PG_END_TRY` use of freed/nullified state or
invalid return path was found. Other cleanup blocks restore scalar/global
state, release resources at function exit, or leave separate live values for
the following code. Async Append was the only concrete cleanup/use bug in
this sweep and is documented above as an existing regression fix.

## `PG_ENSURE_ERROR_CLEANUP` callback lifetime review

Reviewed all four active core cleanup-callback sites: base backup, backup
start, btree bulk delete, and `CREATE DATABASE`. Error callbacks run before
rethrow and reference live stack/global state; successful paths cancel them
before their arguments leave scope. The `movedb` site is compiled out, and no
`PG_ERROR_OCCURED`/`PG_ERROR_OCCURRED` uses exist. No SQL-reachable invalid
access or SIGSEGV candidate was found.

## Runtime partition descriptor remap candidate

`CreatePartitionPruneState()` remaps `subplan_map`/`subpart_map` by partition
OID when the runtime descriptor differs, but copies planner-time
`present_parts`. If runtime `nparts` shrank, a stale high bitmap member could
index beyond the remapped arrays during a later execution-time prune. In this
fork the required `DETACH PARTITION CONCURRENTLY` path is rejected with
`FEATURE_NOT_SUPPORTED`; ordinary detach requires `AccessExclusiveLock`, and
concurrent attach only grows the descriptor. No valid SQL DDL schedule was
found that shrinks `nparts` while retaining the old plan, so this is not a
SQL-reachable crash candidate here.

## Sorted Agg and grouping-set lifetime review

Reviewed `AGG_SORTED`/`AGG_PLAIN`, grouping-set rollup contexts, transition and
final-function by-reference Datums, representative tuples, ordered DISTINCT,
and eager-free/rescan. Transition values are copied into their owning
aggcontexts before input storage resets; each grouping set is reinitialized
after its own context reset; prior output remains valid until the parent
consumes it. Representative-tuple ownership transfers once to the scan slot.
No concrete SQL-reachable stale pointer or out-of-bounds path was identified.

## Geometry binary receive count-boundary extension

The built-in geometry binary receivers were already covered by
[`geo-binary-recv-probe.c`](geo-binary-recv-probe.c), including ordinary
malformed `path` and `polygon` point counts through one million. Extended that
coverage with counts near signed 32-bit and allocation-size boundaries, and
random payloads with bounded flexible-array counts. Also reran valid binary
representations, every truncated prefix, every one-bit mutation, and 256
deterministic short random payloads for `point`, `box`, `line`, `lseg`, `path`,
`polygon`, and `circle`. Each accepted value is sent through its text output
function and `pg_column_size`; invalid binary inputs return catchable errors.
The assert-enabled utility backend remained connected, the same postmaster
remained live, and a final `SELECT 42` succeeded. No SQL-reachable SIGSEGV or
PANIC was observed. This is an extended negative probe, not a finding. Harness
and results:
[`geometry-binary-recv-fuzz.c`](../sql-segfault-probes-20261219/geometry-binary-recv-fuzz.c)
and
[`geometry-binary-recv-fuzz.out`](../sql-segfault-probes-20261219/geometry-binary-recv-fuzz.out).

Run with `cc -O2 -Wall -Wextra -Werror -I/usr/include/postgresql
geometry-binary-recv-fuzz.c -lpq -o geometry-binary-recv-fuzz` and
`./geometry-binary-recv-fuzz 'host=/tmp port=56791 dbname=postgres user=reshke'`.

## Recursive MCV boolean matcher

Reviewed `mcv_get_match_bitmap()` in `src/backend/statistics/mcv.c`, which
recurses into nested `AND`, `OR`, and `NOT` clauses without a local stack-depth
check. On a table with perfectly correlated boolean columns and MCV
statistics, `EXPLAIN ... WHERE a AND b` estimated 600 rows (the actual count
was 600). A 1,000-view chain of `(a AND (b OR x))` expressions also completed
planning and returned 600 rows. The recursive matcher was not instrumented,
so this establishes reachability of the surrounding statistics path, not
that every nested clause took that exact recursive branch. Extending the
chain to 2,500 views caused the single-user backend to be killed with exit
status 137 while planning. The next invocation recovered the temporary
cluster and returned `42`; no SIGSEGV or backtrace was captured. This is an
inconclusive resource kill and is excluded from the SIGSEGV count.

A direct 3,000-level boolean expression completed with `SELECT 42`. At 5,000
levels the parser returned `memory exhausted` before planning. A stored view
with a 3,000-level expression also completed `pg_get_viewdef()` (22,539-byte
result), a scan, and `SELECT 42`; creating the 4,000-level view returned the
parser's ordinary `memory exhausted` error. These are negative results for the
tested paths, not findings.

## Numeric binary receive and consumers

Submitted 1,200 deterministic one-column `COPY BINARY` payloads to
`numeric_recv()`, including truncated/random payloads, sign/scale/digit
boundaries, extreme weights, and one 65,535-digit value. Each accepted value
was passed through numeric text output, addition, subtraction, multiplication,
`abs`, `trunc`, `round`, and comparison inside an error-catching SQL block.
463 cases completed all those operations; other inputs raised catchable SQL
errors. The same utility backend returned `42`; no SIGSEGV or PANIC occurred.
This is a negative probe, not a finding.

## Nested join-OR extraction

Reviewed the recursive call to `extract_or_clause()` in
`src/backend/optimizer/util/orclauses.c`. A generated join condition of the
form `((a.k = b.k AND previous_or) OR (a.k = b.k AND a.k = n))` reached
planning with 2,000 nested OR/AND levels and produced a plan; the backend then
returned `42`. At 3,000 levels, the parser returned its ordinary
`memory exhausted` error before planning. No SIGSEGV or PANIC was observed. This
candidate is not counted as a finding.
