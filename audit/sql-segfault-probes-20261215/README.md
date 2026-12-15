# SQL crash probes (2026-12-15)

These probes ran against the `sql-segfault-search-next-30` branch at
`447206563f9`, using a debug/assert build of Cloudberry 16.9. The MPP checks
used a coordinator and three primary segments. All temporary tables were
removed by the scripts.

No new SQL-reachable crash was confirmed in this pass.

## GPORCA scalar translation depth

`deep-case-gporca.sql` generates a 1,500-level nested `CASE` expression from a
row value, runs `EXPLAIN`, and then executes the expression. The plan reports
`Optimizer: GPORCA`; it returned `t` without a backend error or crash. This
exercises the recursive SQL-expression-to-DXL path rather than constant folding.

## Large by-reference values through MPP executor paths

`wide-text-mpp.sql` redistributes a three-segment source for an `UPDATE`, writes
3-MB text values, and then evaluates a sliding `min(text)` window. The update
completed for 12 rows; all rows had 3,000,000-byte values and distinct expected
MD5 results. The window query returned 12 rows with 3,000,000-byte results.
No segment crash occurred.

`splitmerge-fixed.sql` reruns the known 5-MB SplitMerge distribution-key case
on the fixed branch. `EXPLAIN` includes `Split Merge` under an `Explicit
Redistribute Motion`; `MERGE 2` completed and the resulting row had a 5,000,000-
byte key. This confirms the existing SplitMerge fix on the rebuilt current
branch; it is not a new finding.

## SQL-callable text and encoding decoders

The following public SQL entry points completed in a PL/pgSQL loop that caught
expected input errors per case; a following `SELECT 42` succeeded each time:

- `format()`: 3,021 generated formats, including malformed specifiers,
  positional and indirect widths, Unicode, and integer-boundary widths.
- `parse_ident()`: 2,526 inputs with unmatched/doubled quotes, dots, whitespace,
  and valid UTF-8 edge strings.
- `decode()`: 7,584 calls across `hex`, `base64`, and `escape` for malformed,
  boundary, and Unicode inputs.
- `convert()` and `convert_from()`: 16,968 calls over random byte sequences and
  UTF8, LATIN1, SQL_ASCII, EUC_JP, EUC_KR, SJIS, and BIG5 conversions.

The generated SQL inputs are preserved in this directory.

## Array lower-bound arithmetic

`array-fill-bounds.sql` exercises `array_fill()` and `array_dims()` at signed
32-bit lower-bound boundaries. The cases that exceed the supported upper bound
returned the expected SQL error; representable negative bounds returned the
expected dimensions. The final statement returned `42` on the same connection.

## Regular expression entry points

`regexp-extended-fuzz.sql` ran 18,252 calls across `regexp_count`, `regexp_instr`,
`regexp_like`, `regexp_match`, `regexp_matches`, `regexp_replace`, both regexp
split functions, and `regexp_substr`. It used 156 fixed and generated patterns
over 13 empty, ASCII, multibyte, and 1-KiB subjects. Invalid patterns, flags,
positions, and occurrence numbers raised caught SQL errors where expected; the
block completed and the final `SELECT 42` succeeded.

## Merge Join and incremental-sort executor states

`mergejoin-mark-restore.sql` forces the Postgres planner to use Merge Join with
`work_mem = 64kB` over duplicate and NULL keys. The plans include inner
`Materialize`, Merge Left/Full/Semi Join, and sorted inputs. Forty generated
join variants completed, followed by `SELECT 42`.

`incremental-sort-windowagg.sql` forces Incremental Sort from an index ordered
on a prefix key, with two WindowAgg nodes above it. The plan was confirmed by
`EXPLAIN`; 60,000 input rows, a 5,000-row `LIMIT`, and forty variations of
window ordering, frame size, and `lag()` completed without a crash.

## Runtime window-frame offsets

`window-variable-offsets.sql` uses per-row offsets in `ROWS`, `RANGE`, and
`GROUPS` frames, causing frame heads and tails to move both forwards and
backwards. The plan includes WindowAgg and the computed aggregates completed
for 12,000 rows on the three-segment cluster.

`window-range-extremes.sql` tests runtime `RANGE` arithmetic at smallint and
bigint limits, with float infinities/NaN and date/interval boundaries. Invalid
offsets and out-of-range date arithmetic returned catchable SQL errors; the
block completed and `SELECT 42` succeeded.

## MPP MERGE actions

`merge-splitmerge-matrix.sql` confirms an MPP plan with `Split Merge` under
`Explicit Redistribute Motion`. The query updates the distribution key and
also exercises DELETE, UPDATE, and INSERT actions; an initial execution
affected 1,652 rows, and sixteen further executions after resetting the target
completed. The final `SELECT 42` succeeded.

These are negative probes; none confirms a new SQL-reachable crash.

## Deep Append plans through stored UNION ALL views

To reach a nested plan without a deeply nested SQL statement, created a chain
of views where each `vN` selects from `vN-1` through a subquery with `OFFSET 0`
and adds one `UNION ALL` arm:

```sql
CREATE VIEW v0 AS SELECT 0::int AS i;
CREATE VIEW v1 AS
  SELECT i FROM (SELECT i FROM v0 OFFSET 0) q UNION ALL SELECT 1;
-- Repeat the same definition through v300.
EXPLAIN (FORMAT JSON, COSTS OFF) SELECT * FROM v300 LIMIT 1;
SELECT * FROM v300 LIMIT 1;
SELECT 42;
```

The plan contained 300 `Append` nodes; execution with `LIMIT 1` and the
following query both completed. Extending the chain through `v1000` let the
view definitions finish, but the subsequent `EXPLAIN` backend was killed by
signal 9. The postmaster log records a crash recovery; it does not report
SIGSEGV, and the query did not reach executor execution. This is a resource
kill rather than a confirmed SQL SIGSEGV, so it is not counted as a finding.

## Recursive trigger disabling on deep partition trees

On the debug/assert postmaster with `max_stack_depth = 2MB`, created a
partition chain with 10,000 levels, installed a row trigger on the root, and
confirmed that PostgreSQL had cloned it to 10,002 relations. The recursive
`ALTER TABLE p0 DISABLE TRIGGER chaintr` completed, and the same connection
then returned `42`. Repeated at 3,000 and 6,000 levels with the same result.
This exercises `EnableDisableTrigger()`'s partition walk; it did not produce a
SQL-reachable crash.

## Rename cloned triggers on a deep partition chain

As a non-superuser owner, created a 2,000-level range-partition chain in the
one-segment MPP cluster and created a row trigger on the root. Trigger creation
cloned 2,001 triggers. `ALTER TRIGGER trigger_old ON p0 RENAME TO trigger_new`
renamed all 2,001 successfully, and the next `SELECT 42` succeeded. The
recursive helper `renametrig_partition()` has no local stack-depth check, but
the tested SQL path did not crash at this depth. This is not a finding.

## Static-analyzer follow-ups

The following checks ran against the cumulative branch at `c0f74fe7fda` on
the debug build with three primary segments:

- `AtExecGPSplitPartition()` can receive a null `boundspec` only if a child
  relation has a null `pg_class.relpartbound`. A SQL-created DEFAULT
  partition has a non-null `PartitionBoundSpec` (`is_default = true`). Running
  `ALTER TABLE ... SPLIT DEFAULT PARTITION ...` on that table completed and
  the table was dropped normally. This warning is not reachable through SQL
  without catalog corruption.
- The analyzer's possible null `QueryDesc.ddesc` in CTAS was probed with both
  top-level CTAS and dynamic CTAS inside a PL/pgSQL `DO` block. Both completed;
  the SPI-created temp table returned its row and the following `SELECT 42`
  succeeded. No crash was reproduced.
- The analyzer's possible null `pathelem` in `setPathObject()` is guarded by
  `setPath()` rejecting a NULL path element before recursion. The minimal
  `jsonb_set('{}', ARRAY[NULL::text], '"v"', true)` call returned the expected
  error, and the same session then returned `42`.
- Empty arrays with dimensions `[50000,50000,0]`, `[50000,0,50000]`, and
  `[0,50000,50000]` were checked against the matrix aggregate's dimension
  multiplication. The first is rejected by `array_fill()` at the array-size
  limit; the other two become zero-dimensional empty arrays. All statements
  completed or raised the expected SQL error, followed by a successful
  `SELECT 42`.

A Clang static-analyzer pass over `src/backend/utils/adt/*.c` produced
warnings in ACL updates, array construction, datetime token decoding, JSONB,
numeric rounding, ranges, text comparison, and tsquery cleanup. The candidate
paths inspected in this pass were guarded by input validation or allocation
invariants; none produced a SQL-reachable crash. This is a source review, not
a claim that every possible input to every ADT routine was fuzzed.

## Cloudberry-specific dispatcher and COPY cleanup

Clang static analysis completed on 60 `src/backend/cdb` translation units,
excluding unit-test sources. It reported 16 warnings. The apparent null paths
were checked against callers and data contracts: `cdbCopyEnd()` is called with
both row-count pointers set or both NULL; a null DTX result array is returned
with `resultCount = 0`; `isParamExecutableNow()` rejects a null SubPlanState;
utility-plan bytes and length are assigned together; and INSERT result
relations supply a distribution policy. The remaining warnings were dead
stores or planner/list invariants. No new SQL-reachable crash candidate was
confirmed.

`copy-to-cancel-cleanup.sql` cancels three distributed `COPY (SELECT ...)
TO STDOUT` operations using a 100-ms statement timeout. Each returned the
expected cancellation error, the psql script completed, and a following
`SELECT 42` succeeded.

## Extended CSV COPY and array text input probes

On the debug/assert build of the cumulative branch, an unprivileged role ran
4,020 separate `COPY FROM STDIN WITH (FORMAT csv)` cases. Inputs covered
unmatched and doubled quotes, extra delimiters, CR/LF inside and outside
quoted fields, and raw generated fields up to 65,536 bytes. The table contained
1,599 accepted rows; the rest returned CSV errors. The same connection then
returned `42`; the postmaster stayed up and logged no `SIGSEGV` or `PANIC`.

The same role loaded 6,021 generated array input strings and passed each
through `pg_input_is_valid()` for ten built-in array types: `int2[]`, `int4[]`,
`numeric[]`, `text[]`, `bytea[]`, `uuid[]`, `jsonb[]`, `int4range[]`, `inet[]`,
and `box[]`. Cases included malformed quoting and braces, ragged dimensions,
dimension-boundary integers, nested arrays, and large elements. All returned
validity results and the backend remained alive.

Large objects are partially supported. As `vuln`, one DO block exercised 73
`lo_get()`/`lo_put()` calls over signed 64-bit offset and signed 32-bit length
boundaries, including a one-byte sparse write at `MAX_LARGE_OBJECT_SIZE - 1`.
Expected invalid offsets and lengths raised catchable errors; the block and a
following `SELECT 42` completed without a crash. Descriptor-based operations
such as `lo_open()` and `lo_create()`, and `lo_import()`, immediately raise
`FEATURE_NOT_SUPPORTED` in `src/backend/libpq/be-fsstubs.c`.

The self-referential `ON DELETE CASCADE` candidate is not reachable in
Cloudberry: constraint creation warns that foreign keys are unsupported, and
deleting the root of a 3,000-row chain removed only that row, leaving all 2,999
children. PostgreSQL's RI cascade trigger path does not run. The CSV, array,
and large-object checks are negative probes, not confirmed SQL-reachable
crashes.

## `pg_snapshot` binary receive and accessors

As an ordinary role, loaded 33 generated one-row binary `COPY` streams into a
`pg_snapshot` column. The cases covered negative and oversized element counts,
truncated headers and XIDs, invalid bounds and ordering, duplicate XIDs,
trailing bytes, epoch wrap, and maximum 64-bit XIDs. Eleven inputs were
accepted; the rest returned catchable binary-format or invalid-snapshot
errors. Reading the accepted values through `pg_snapshot_xmin()`,
`pg_snapshot_xmax()`, and `pg_snapshot_xip()` succeeded, and a following
`SELECT 42` succeeded. The postmaster remained running and its log contained
no `SIGSEGV`, `PANIC`, or `FATAL`. This is a negative probe, not a crash
finding. The input generator is `pg-snapshot-binary-fuzz.py`.

## `gp_acquire_sample_rows` caller record descriptors

As the non-superuser owner of a ten-row heap table, called the SQL-executable
`gp_acquire_sample_rows` helper with its matching five-column record
descriptor, then with too few columns, incompatible column types, and too many
columns. The valid call returned two sample rows and a summary row. Each bad
descriptor returned the expected catchable record-shape/type error. A
following `SELECT 42` succeeded; the postmaster stayed up with no crash
indicator in its log. Reproducer: `gp-acquire-sample-rows-shape.sql`. This
candidate is refuted as a SQL-reachable crash.

## Extended-statistics MCV SRF

As a non-superuser table owner, created a 250,000-row table with eight
correlated dimensions (`integer`, `text`, `numeric`, `integer[]`, `jsonb`,
`uuid`, `bytea`, and `timestamptz`), collected an MCV list, then read the
owner-visible `pg_stats_ext` view. The generated list contained 50 items and
400 values/null flags; the largest text value was 514 bytes. As the database
superuser, `pg_mcv_list_items()` returned all 50 items. One hundred repeated
planner queries using the same statistics completed, followed by `SELECT 42`.
No `SIGSEGV` or `PANIC` appeared in the postmaster log. Reproducer:
`mcv-srf.sql`. This is a negative probe.

## Text splitting SRF boundaries

As a non-superuser, ran 1,200 calls through `string_to_table()` and
`string_to_array()` with empty and NULL separators, control-byte separators,
overlapping multibyte separators, combining marks, emoji, empty fields, and
NULL markers. Ten further calls each materialized 100,001 fields from a
100,000-separator input with `work_mem` set to 64 kB. Both DO blocks completed,
the following `SELECT 42` succeeded, and the postmaster log contained no
`SIGSEGV` or `PANIC`. Reproducer: `text-table-srf.sql`. This is a negative
probe.

## `pg_get_multixact_members(xid)` boundary handling

As the ordinary role `mxprobe`, called the SQL-executable members SRF with
XIDs 0, 1, 2, 3, 2^31-1, 2^31, 2^32-2, and 2^32-1 while the cluster's
`next_multixact_id` was 1. All eight invalid/future IDs raised catchable
errors; the DO block and following `SELECT 42` completed. The postmaster log
contained no `SIGSEGV` or `PANIC`. Reproducer: `multixact-members.sql`.

The attempt to exercise a valid MultiXact used concurrent `FOR KEY SHARE` and
`FOR SHARE` sessions. In this disposable single-node utility-mode server,
Cloudberry took a relation-level `ExclusiveLock` for the first query and the
second query waited on that relation lock; no MultiXact was generated (the
tuple retained `xmax = 0`, and `next_multixact_id` remained 1). The companion
lock scripts are preserved for use in a full cluster, but the valid-member
read path remains unverified here. This probe does not establish a crash.

## INSERT planning with dropped physical attributes

On the local one-segment MPP cluster, created a table distributed by its
fourth physical attribute, dropped the first three attributes, and ran
`EXPLAIN INSERT` from a randomly distributed source and `EXPLAIN UPDATE` of
the distribution key with `optimizer=off`. The PostgreSQL planner produced
Redistribute Motion plans for both INSERT and Split UPDATE. The following
`SELECT 42` succeeded, the temporary schema was dropped, and the postmaster
logs contained no `SIGSEGV` or `PANIC`. Reproducer:
`cdb-path-attribute-slots.sql`. This probe did not reproduce a crash.

## Hashed locus translation through projected subqueries

On the local one-segment MPP cluster with `optimizer=off`, exercised a
LIMIT subquery and aggregate subqueries whose underlying table was distributed
by `b`. The aggregate cases retained a local `HashAggregate` on `b` beneath a
`Subquery Scan` and gathered only above it; one projected the hash key as
output column 2, the other as output column 8 after seven unused aggregate
outputs. All `EXPLAIN` statements and the following `SELECT 42` succeeded,
the test schema was dropped, and the postmaster logs contained no `SIGSEGV`
or `PANIC`. Reproducer: `cdb-subquery-locus-projection.sql`. This probe did
not reproduce a crash.

## `UNION ALL` appendrel-member locus translation

On the local one-segment MPP cluster with `optimizer=off`, planned a `UNION
ALL` over two eight-column tables distributed by `b`, then selected only the
eighth output column (the hash key). The PostgreSQL planner produced an
`Append` of both scans followed by `Gather Motion`; the query and following
`SELECT 42` completed, the temporary schema was dropped, and the postmaster
logs contained no `SIGSEGV` or `PANIC`. Reproducer:
`cdb-union-appendrel-locus.sql`. This probe did not reproduce a crash.

## Deep EXPLAIN plan traversal

Built a chain of 1,000 stored views, each adding a `LIMIT`, so the plan
contained 1,000 nested `Limit` nodes over a `Seq Scan`. `EXPLAIN (FORMAT JSON)`
completed and a following `SELECT 42` succeeded. This exercises the recursive
`ExplainNode()` plan walk at that depth; no SIGSEGV occurred. Reproducer:
`explain-limit-chain-1000.sql`.

## Recursive partition-pruning steps

On a range-partitioned table, planned a predicate with 3,000 alternating
nested `AND`/`OR` terms on the partition key. The plan pruned the high range
and scanned only the low partition; a following `SELECT 42` succeeded. This
reached the recursive partition-pruning path without a crash. A 5,000-term
variant stopped in parsing with a catchable `memory exhausted` error near term
3,329; `SELECT 42` then succeeded. Reproducer:
`partprune-alternating-3000.sql`.

## JSONPath GIN recheck recursion

Created a `jsonb_ops` GIN index and queried it with a JSONPath predicate of
2,000 alternating `&&`/`||` operators. `EXPLAIN` showed a `Bitmap Index Scan`
and `Bitmap Heap Scan`; the query returned one row and a following
`SELECT 42` succeeded. This exercised JSONPath GIN extraction and recheck,
including `execute_jsp_gin_node()`, without a crash. Reproducer:
`jsonpath-gin-deep-2000.sql`.

## Recursive CTE with deep Append paths

Joined a recursive CTE's `WorkTable Scan` against a stored-view chain whose
PostgreSQL plan contained 299 nested `Append` nodes. `EXPLAIN` and a following
`SELECT 42` succeeded. This checks the `cdbpath_contains_wts()` join-planning
walk at that depth; no crash was observed. A 600-level variant was terminated
by SIGKILL during prolonged planning and is inconclusive, not a finding.

## Complex exponent at `INT_MIN`

Evaluated `SELECT '2+0i'::complex ^ '-2147483648+0i'::complex`. On the current
GCC dev build, it raised the catchable `value out of range: underflow` error
and the following `SELECT 42` succeeded. It did not enter the recursive
`pg_cpow_n()` path or crash.

## Deep view rewrite limit

Generated 5,000 stored views, each wrapping its predecessor in a `LIMIT`, and
attempted to query the 5,000th view. The query did not finish within the
120-second external timeout; the backend was killed. No SIGSEGV or backtrace
was captured, so this is inconclusive and is not counted.

A simpler pass-through view chain with 1,000 views completed and returned 42.
At 2,500 views, creation completed but selecting the final view caused the
backend running `SELECT * FROM rewrite_probe.v2500` to be killed by signal 9;
the postmaster entered recovery. No SIGSEGV or backtrace was captured, so this
is resource exhaustion/inconclusive and is not counted.

## Nested `ARRAY` expression transformation

Source review found that `transformArrayExpr()` directly recurses into nested
`A_ArrayExpr` nodes, while `transformExprRecurse()` performs a stack-depth
check. In utility mode, a view containing 3,500 nested typed `ARRAY[]`
expressions was created and deparsed successfully; `pg_get_viewdef()` returned
24,532 characters and a following `SELECT 42` succeeded. At depth 4,500,
`CREATE VIEW` succeeded but `pg_get_viewdef()` raised the catchable
`stack depth limit exceeded` error; the backend remained usable. At depth
8,000, parsing raised catchable `memory exhausted`. No SIGSEGV was observed.

## Maximum-width distributed merge join

On a disposable one-segment dispatch/execute cluster, created two tables with
1,600 integer columns each and distributed each table by all 1,600 columns.
With the Postgres optimizer enabled, hash and nested-loop joins disabled, and
merge joins enabled, `EXPLAIN` planned a join on all distribution keys as a
`Merge Join` beneath `Gather Motion 1:1`. The plan and following `SELECT 42`
completed, and the tables were dropped. No SIGSEGV, PANIC, or stack-depth
error was observed. This did not reproduce a crash in the deep CDB
distribution-key matching path.

## Renaming cloned triggers on a deep partition chain

Source review found that `renametrig_partition()` recursively descends through
partition children without an explicit stack-depth check. As the non-superuser
owner of a 1,000-level range-partition chain, created a row trigger on the root
and renamed it. Trigger creation cloned the trigger to all 1,001 relations;
the rename completed, the catalog count was 1,001, and the following
`SELECT 42` succeeded. Reproducer and captured output are
`rename-trigger-partition-chain-1000.sql` and
`rename-trigger-partition-chain-1000.out`.

A 14,000-level chain (14,001 relations) was also created. Creating the root
trigger did not complete within the 600-second timeout; the backend was
cancelled with SQLSTATE `57P01` before the rename began. This is an expensive,
inconclusive probe, not a SIGSEGV finding. The setup and timeout output are
preserved in `rename-trigger-partition-chain-14000.sql` and
`rename-trigger-partition-chain-14000-timeout.out`.

## Built-in geometric text input functions

As the non-superuser role `geofuzz`, exercised `pg_input_is_valid()` against
2,048 deterministic generated strings for each of `point`, `lseg`, `line`,
`box`, `path`, `polygon`, and `circle` (14,336 type-input attempts). The inputs
included malformed delimiters, long coordinate lists, deep parentheses,
extreme exponents, NaN/infinity spellings, and multibyte text. All calls
completed; the following `SELECT 42` succeeded. No SIGSEGV was observed.
`geo-text-fuzz.py` generates the SQL and `geo-text-fuzz.out` records the run.

## Binary `tsvector` receive and consumers

Reviewed the SQL-reachable `tsvector` receive path and the alignment-sensitive
consumers `strip`, `ts_filter`, both `setweight` overloads, concatenation,
array conversion, binary send, `ts_rank`, and `ts_rank_cd`. The deterministic
generator `tsvector-binary-consumers.py` produced 272 binary-COPY cases,
including truncated and mutated payloads, boundary counts, empty and oversized
lexemes, excessive or misordered positions, and accepted vectors with varied
lexeme lengths and position counts. On the disposable loopback-only utility
cluster, 187 values were accepted and each reached the consumer query; 85
payloads raised catchable receive errors. All errors were reported on the
binary `COPY` lines; no consumer error or backend disconnect occurred, and the
final `SELECT 42` succeeded. The alignment candidate is refuted as a crash
finding.

## `pg_database_size()` long directory recursion

Reviewed `db_dir_size()`'s unchecked `snprintf()` into a 2,048-byte buffer.
As a non-superuser with schema `CREATE`, created directory tables with nested
locations under `base/<current database OID>` such that a child path was
truncated back to its parent, causing recursive scans to revisit the same
directory. `pg_database_size(current_database())` stopped with
`exceeded maxAllocatedDescs (328)` on the disposable utility cluster; a
subsequent `SELECT 42` succeeded. The descriptor cap unwinds the recursion
before it can exhaust the backend stack under the tested default
`max_files_per_process=1000`; this is not counted as a segfault finding.

## Materialized-view base-relation walker on deep JOIN trees

Reviewed Cloudberry's `extract_base_relids_from_jointree()`, reached by
`CREATE MATERIALIZED VIEW ... WITH NO DATA`, which recursively visits `JoinExpr`
nodes without a local stack-depth check. A low-privilege role with `CREATE` in
its schema and `SELECT` on one table tried left-deep self-join trees. At 10,000
and 15,000 joins, the command returned the catchable `stack depth limit
exceeded` error and the session remained usable. At 3,000 joins, the test
backend was killed with signal 9; the postmaster recovered, and no SIGSEGV or
backtrace was captured. This was resource exhaustion/inconclusive, not a
segfault finding.
