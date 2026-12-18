# SQL crash probes (2026-12-18)

## Stable non-strict built-ins with NULL arguments

Generated 52 scalar calls to non-strict, non-volatile C or internal-language
functions in `pg_catalog`, casting every argument to its declared type and
passing SQL NULL. This focused runtime pass complements the earlier source
review of non-strict functions. Six range-constructor variants returned the
expected error that range flags cannot be NULL; the remaining calls completed.
The final `SELECT 42` succeeded, the normal postmaster remained available, and
the server log showed no backend termination, SIGSEGV, or PANIC. This is a
negative probe, not a finding. See [`nonstrict-probes.sql`](nonstrict-probes.sql)
and [`nonstrict-probes.out`](nonstrict-probes.out).

## Immutable built-in scalar-call sweep

Generated and ran calls to 458 supported scalar functions from
`pg_catalog` implemented in C or the internal language. All selected
signatures were immutable, non-set-returning, and not extension-owned; calls
used small typed values across numeric, text, array, range, date/time, network,
JSON, and geometric families. Some inputs produced ordinary errors (including
unsupported XML in this build and invalid casts for a few system types). The
same psql session completed all 458 calls and `SELECT 42`; there was no lost
connection or observed backend termination. This is a negative probe, not a
finding. The exact call corpus and output are in
[`immutable-calls.sql`](immutable-calls.sql) and
[`immutable-calls.out`](immutable-calls.out).

## Correlated aggregate with a deep strict expression

An earlier single-user-only SIGSEGV candidate used a correlated aggregate with
15,000 nested `+ 1` operators. The single-user backend had
`stack_base_ptr == NULL`, so `check_stack_depth()` was inactive in that mode.
Running the same SQL through a normal postmaster returned the expected
`stack depth limit exceeded`, then completed `SELECT 42` in the same session.
This is a test-harness false positive and is not counted. Reproduction and
normal-postmaster output are in [`cdb-nullrec-15000.sql`](cdb-nullrec-15000.sql)
and [`cdb-nullrec-normal-15000.out`](cdb-nullrec-normal-15000.out).

## Nested `DO INSTEAD` rule rewrite chain

Reviewed the unguarded recursive `RewriteQuery()` path by creating a chain of
1,500 tables whose `ON INSERT DO INSTEAD` rules each inserted into the next
table. In a normal postmaster, the insert reached the last table, the count
was one, and the same session returned `42`. A 6,000-table chain caused the
backend to be terminated by signal 9 during the insert; the postmaster
recovered. The termination cause was not established, and no signal 11 or
backtrace was recorded, so this is an inconclusive resource-limit probe and
not a SIGSEGV finding. SQL and client output are in
[`rule-rewrite-chain/probe-1500.sql`](rule-rewrite-chain/probe-1500.sql),
[`rule-rewrite-chain/probe-1500.out`](rule-rewrite-chain/probe-1500.out),
[`rule-rewrite-chain/probe-6000.sql`](rule-rewrite-chain/probe-6000.sql), and
[`rule-rewrite-chain/probe-6000.out`](rule-rewrite-chain/probe-6000.out).

## Stable core built-in call sweep

A generated SQL block invoked 430 supported stable scalar functions in
`pg_catalog` implemented in C or the internal language, with small non-NULL
inputs cast to each declared argument type. Calls that rejected the sample
input raised catchable SQL errors; 134 additional candidates were skipped
because the argument types were outside the sweep's literal map. The block
completed, reported 166 caught errors, and the same session returned `42`.
No backend or postmaster termination was observed. This is a negative probe,
not a finding. The exact calls and output are in
[`stable-core-call-sweep.sql`](stable-core-call-sweep.sql) and
[`stable-core-call-sweep.out`](stable-core-call-sweep.out).

## POSIX timezone text parsing

Ran 8,192 deterministic malformed and boundary-generated timezone strings
through `timestamptz AT TIME ZONE`, catching ordinary parse errors per input.
The block completed and the same session returned `42`; no backend loss or
SIGSEGV occurred. This is a negative probe, not a finding. See
[`timezone-posix-fuzz.sql`](timezone-posix-fuzz.sql) and
[`timezone-posix-fuzz.out`](timezone-posix-fuzz.out).

## `WHERE CURRENT OF` through a deep cursor plan

Created a 1,200-view `LIMIT` chain over one heap table, fetched from a cursor
on the top view, then updated the base table with `WHERE CURRENT OF`. The
executor returned the ordinary error that the cursor is not a simply
updatable scan; the aborted transaction rolled back, `SELECT 42` succeeded,
and the schema was dropped. No backend termination occurred. This does not
confirm a crash in `search_plan_tree()` and is not a finding. The SQL and
client output are in [`current-of-depth-1200.sql`](current-of-depth-1200.sql)
and [`current-of-depth-1200.out`](current-of-depth-1200.out).

## Stable core set-returning built-ins

Issued 30 `count(*)` queries against stable set-returning core built-ins,
including timezone catalogs, statistics views, tsearch, JSON record conversion,
and JSONPath. Twenty-nine produced a result; one publication-table function
call was rejected by normal function resolution. The session returned `42`
after the sweep, with no backend termination. This is a negative probe, not a
finding. See [`stable-srf-core-sweep.sql`](stable-srf-core-sweep.sql) and
[`stable-srf-core-sweep.out`](stable-srf-core-sweep.out).

## SQL-mix workload through a normal postmaster

Reran the 1,200-query deterministic SQL-mix workload from the earlier
single-user probe through the normal postmaster with ORCA enabled. The workload
used a 2,000-row table declared `DISTRIBUTED BY (i)`, exercised joins,
aggregates, windows, CTEs, `DISTINCT ON`, and arrays, then dropped its schema.
`psql` exited 0, emitted no SQL errors or connection-loss messages, and the
final `SELECT 42` returned 42; a separate health query also returned 42. The
cluster's `gp_segment_configuration` was empty, so this run exercised the
coordinator only and did not verify segment execution. This is a negative
probe, not a finding. The exact SQL is in
[`sql-mix-fuzz-distributed.sql`](sql-mix-fuzz-distributed.sql); the compact
result record is in [`sql-mix-fuzz-distributed.out`](sql-mix-fuzz-distributed.out).

## SQL-mix workload on a two-segment MPP cluster

Repeated the same 1,200-query workload on a real two-primary-segment cluster.
The run exited successfully, emitted no SQL errors or connection-loss
messages, and ended with `SELECT 42`; a separate health query also returned
42. Stderr contained only the expected schema-drop NOTICE. The compact result
record is in [`sql-mix-fuzz-mpp.out`](sql-mix-fuzz-mpp.out); the raw 4 MB
client output was discarded after checking it. This is a negative probe, not
a finding.

## Two-segment execution proof

Created a 20,000-row distributed table on the two-segment cluster. Segment
counts were 9,977 and 10,023, and `EXPLAIN ANALYZE` showed `Gather Motion 2:1`
with two segments. The query and output are in
[`mpp-segment-proof.sql`](mpp-segment-proof.sql) and
[`mpp-segment-proof.out`](mpp-segment-proof.out).

## Parallel executor paths on MPP

Ran aggregate and hash-join queries with the PostgreSQL optimizer and parallel
execution enabled on the two-segment cluster. The plans exercised MPP
`Parallel Seq Scan`, `Parallel Hash Join`, and `Parallel Hash`, with
`Gather Motion 6:1`; both queries and the final `SELECT 42` completed. No
backend loss was observed. This is a negative probe, not a finding. See
[`parallel-worker-path-mpp.sql`](parallel-worker-path-mpp.sql) and
[`parallel-worker-path-mpp.out`](parallel-worker-path-mpp.out). The equivalent
single-node normal-postmaster baseline is recorded in
[`parallel-worker-path.sql`](parallel-worker-path.sql) and
[`parallel-worker-path.out`](parallel-worker-path.out).

[`parallel-hash-mpp.sql`](parallel-hash-mpp.sql) is a follow-up workload
covering skew, NULL keys, low `work_mem`, and hash-join variants. It has not
been run, so no result is claimed for it.

## PL/pgSQL record access after composite type alteration

A holdable cursor retained a composite value while its named type changed.
Fetching the second row into a PL/pgSQL `record` and evaluating `(r.val).a`
terminated the backend with SIGSEGV in `detoast_attr -> text_to_cstring ->
exec_stmt_raise`. This exercises the stale composite descriptor issue already
documented in the 2026-12-16 probes; it is a related reader path, not an
independent finding. The SQL and vulnerable server trace are in
[`plpgsql-stale-composite-field.sql`](plpgsql-stale-composite-field.sql) and
[`plpgsql-stale-composite-field.server.csv`](plpgsql-stale-composite-field.server.csv).
The executor now validates raw composite tuples before the affected field
reads. On the patched assert backend, the SQL returned `ERROR: malformed
record datum`, then `SELECT 42` succeeded. The focused SQL was run directly;
full `pg_regress rowtypes_alter` could not run because the utility-mode test
cluster lacked `gp_segment_configuration` content 0.

## AOCS sampling, bitmap/index scans, and zero-column tables

On the assert build, a 50,000-row AOCS table completed `TABLESAMPLE SYSTEM`
at 0%, 1%, 50%, and 100%, plus `BERNOULLI` at 1% and 100%. A separate
zero-column AOCS table retained all three rows through `count(*)`. A 50,000-row
eight-column AOCS table also ran several pushed predicates at sample thresholds
1, 100, and 5,000; all aggregates matched the predicate-pushdown-disabled
baseline, and the same session returned `42`. No backend termination or
SIGSEGV was observed. These ran in utility mode, so the probes cover local
AOCS execution, not segment dispatch. SQL and outputs:
[`aocs-sample-scan.sql`](aocs-sample-scan.sql),
[`aocs-zero-column.sql`](aocs-zero-column.sql), and
[`aocs-predicate-pushdown-sample.sql`](aocs-predicate-pushdown-sample.sql).
Index-backed AOCO bitmap scans over a key, an expression, and a constant-only
index also completed; the exact/indexed aggregates agreed and the session
returned `42`. See [`aocs-index-projection.sql`](aocs-index-projection.sql)
and [`aocs-index-projection.out`](aocs-index-projection.out).

## AOCS missing columns and repeated DDL on two segments

Repeated the AOCO checks through a live two-primary-segment cluster running
this branch's assert build; `gp_dist_random('gp_id')` returned content IDs 0
and 1. On a 20,000-row distributed table, dropped two columns, added a
defaulted column, inserted more rows, added a missing column, updated it,
indexed it, and compared predicate pushdown at sample sizes 1 and 100 with
pushdown disabled. All three aggregate results matched. A bitmap index scan
and heap scan over the added column used `Gather Motion 2:1` and completed;
then the table dropped and re-added another column with a default, updated,
vacuumed, and returned `42`. No backend termination or SIGSEGV was observed.
See [`aocs-mpp-ddl-state.sql`](aocs-mpp-ddl-state.sql) and
[`aocs-mpp-ddl-state.out`](aocs-mpp-ddl-state.out).

A second MPP stress pass added 12 defaulted columns one at a time, updated
each, dropped the six original data columns, created three indexes, then ran
`VACUUM FULL`, `ANALYZE`, and `REINDEX`. Counts and sums matched the generated
values and the session returned `42`; no SIGSEGV was observed. This is a
negative probe, not a finding. See
[`aocs-mpp-attrstress.sql`](aocs-mpp-attrstress.sql) and
[`aocs-mpp-attrstress.out`](aocs-mpp-attrstress.out).

## PL/pgSQL `FOREACH` array-slice iteration

Exercised scalar and sliced `FOREACH` loops over NULL elements, empty arrays,
non-default lower bounds, NULL-containing multidimensional arrays, `EXIT`,
`CONTINUE`, and 500 repeated exception-subtransaction cleanup paths. The DO
block completed and the same session returned `42`; no SIGSEGV or backend
termination was observed. This is a negative probe, not a finding. See
[`plpgsql-foreach-slices.sql`](plpgsql-foreach-slices.sql) and
[`plpgsql-foreach-slices.out`](plpgsql-foreach-slices.out).

## ICU nondeterministic collation and B-tree paths

Created an ICU level-1 nondeterministic collation, then inserted 20,000
strings containing case-equivalent values, composed/decomposed accents,
Turkish-I variants, and long multibyte values on both segments. Built and
reindexed a B-tree, exercised DISTINCT/GROUP BY, equality/range comparisons,
an index-only ordered scan with `Gather Motion 2:1`, and the corresponding
sequential comparison path. The indexed and sequential range aggregates
matched, both segments returned through `gp_dist_random`, and the session
reached `42`. No backend termination or SIGSEGV was observed. This is a
negative probe, not a finding. See
[`icu-collation-core.sql`](icu-collation-core.sql) and
[`icu-collation-core.out`](icu-collation-core.out).

## User-defined operators with built-in selectivity estimators

Reviewed planner paths where a SQL-created operator can select a built-in
restriction or join estimator, focusing on places that reinterpret a `Const`
Datum as a pointer. The CTID-specific branch in `scalarineqsel()` requires the
constant type to be `tid` before reading it as an `ItemPointer`. The array,
range, and multirange estimators check the constant's type before detoasting
it, and the network estimator rejects operator OIDs outside its supported
inet operators. These checks prevent the mismatched-Datum dereference pattern
in the reviewed paths. This was source review only; it found no new crash
candidate and is not a finding.

## Numeric and ACL text-input follow-up (2026-12-18)

On a disposable Cloudberry 3.0 utility-mode postmaster, a non-superuser passed
6,056 generated strings through `pg_input_is_valid(..., 'numeric')`, including
decimal/exponent boundaries, malformed separators, and binary/octal/hex
prefixes. The server accepted 1,748 and rejected the rest; the session
returned `42`. A second non-superuser pass sent 6,031 generated ACL strings
through `pg_input_is_valid(..., 'aclitem')`, covering quoted/escaped/overlong
names, privilege strings, and grantor syntax. It accepted 69; the session
again returned `42`. The postmaster remained responsive, with no SIGSEGV or
PANIC in its log. These are negative parser probes, not findings.

## GPORCA recursive helper screening

Reviewed several self-recursive expression helpers that lack their own
`GPOS_CHECK_STACK_SIZE`. `CUtils::FExprHasAnyCrFromCrs()` is called only from
`CExpressionPreprocessor::PexprExistWithPredFromINSubq()`, whose recursive
walk checks stack size at every node before it reaches the helper. The same
expression depth has therefore already passed a guarded walk; this is not an
independent unbounded-recursion candidate.

Also reviewed `CUtils::ReplaceColrefWithProjectExpr()`, which is called from
the guarded `PexprTransposeSelectAndProject()` path after the input expression
has been visited by guarded `PexprCollapseProjects()`. `FHasCountAggMatchingColumn()`
and `FHasAggWindowFunc()` still have no local stack check in their recursive
walks. On a disposable one-segment MPP cluster, a correlated `IN` subquery
wrapped its `sum(...) OVER (PARTITION BY ...)` expression in 1,500 nested
`abs()` calls. GPORCA planned the query and the same session returned `42`.
The probe used distributed tables `orca_recursion_probe.outer_t(i, j)` and
`orca_recursion_probe.inner_t(i)` with distribution key `i` and rows
`(1, 10), (2, 20)` and `(1), (2), (2)`, respectively.
At 3,000 wrappers, GPORCA fell back after its stack check reported `Out of
stack space` in `CTranslatorDXLToExpr`; the PostgreSQL planner completed the
plan and `SELECT 42` succeeded. At 8,000 wrappers, parsing stopped with
`memory exhausted` before optimization and the session still returned `42`.
These probes did not establish that either helper was entered or produce a
SIGSEGV, so these source-level leads remain unverified and are not counted.
The 1,500-level query and its output are in
[`orca-aggwindow-depth-1500.sql`](orca-aggwindow-depth-1500.sql) and
[`orca-aggwindow-depth-1500.out`](orca-aggwindow-depth-1500.out).

## Composite conversion after table descriptor changes

A held cursor over a child table retained a composite row across parent-table
DDL. A non-superuser then cast that stale child row to the parent row type and
inserted it into a sink table. Before the fix, the call crashed in
`ExecEvalConvertRowtype()` while detoasting the first field. The checked-in
reproduction, setup, and server backtrace are in
[`rowtype-convert-stale-child`](rowtype-convert-stale-child/README.md). The
executor conversion path now validates the composite datum against its input
descriptor, and `rowtypes_alter.sql` covers the error path. This uses the same
stale-row-descriptor setup as the existing `FieldSelect` crash but reaches a
separate executor conversion path; count it as related rather than an
independent root-cause class until the broader audit classifies it.

## Stale composite returned through an SRF

A non-superuser reproduced a second SIGSEGV through a PL/pgSQL set-returning
function. A holdable cursor retained a child-row composite before parent-table
DDL; `RETURN NEXT` passed it to a FunctionScan tuplestore, and `length(a)` read
the stale int4 bytes as a text varlena. The stack reaches `textlen()` and
`toast_raw_datum_size()`. The repro and logs are in
[`srf-stale-composite`](srf-stale-composite/README.md). ValuePerCall SRF tuples
are checked before tuplestore insertion, and FunctionScan validates fetched
tuples before projection, covering materialized SRFs too. The regression SQL
returns `malformed record datum` and continues to `42`. This is a separate
SQL-reachable crash path but related to the stale-row-descriptor root-cause
class above.

## Stale composite passed as a distributed `record` parameter

An ordinary role can also crash a segment while a stale named-composite row is
remapped inside a transient `record` parameter. A holdable cursor keeps the
old row, DDL changes an `integer` field to `text`, and a PL/pgSQL procedure
passes the cursor value to a query over a distributed table. Before the fix,
the segment SIGSEGV'd in `heap_deform_tuple()` called by `TRRemapTuple()` from
`deserializeExternParams()`. The setup, SQL, and verbatim stack are in
[`tupleremap-stale-composite`](tupleremap-stale-composite/README.md).

The remapper now validates both heap and minimal tuples before deformation.
The unprivileged reproduction on the patched two-segment build returned the
catchable `malformed record datum` error, then returned `42`; a follow-up
distributed query reached both segments. The existing `rowtypes_alter.sql`
regression block catches SQLSTATE `XX001` and reports a stable notice.

## Deep POSIX regex capture nesting

Reviewed the recursive `cdissect()` subexpression matcher with valid nested
capture groups, which were not covered by the malformed-pattern sweep. An
ordinary role ran `SELECT cardinality(regexp_match('x', repeat('(', 7500) ||
  'x' || repeat(')', 7500)))`; it returned 7,500, followed by `42`. Depths
1,000 and 5,000 also completed. Depths 9,000 and 10,000 returned the normal
`regular expression is too complex` error. No backend signal or SIGSEGV was
observed, so this is a negative probe and not a finding.

## Deep JSONB array nesting

As `phuser`, nested JSON text at depths 1,000, 3,000, 5,000, and 6,500
converted to `jsonb` successfully. Depths 20,000, 40,000, 60,000, and 100,000
returned the normal `stack depth limit exceeded` error; each query was followed
by another successful statement, ending in `SELECT 42`. No backend signal or
SIGSEGV occurred. This is a negative input-parser probe, not a finding.

## Placeholder traversal in deep join trees

Reviewed `find_placeholders_recurse()` in `optimizer/util/placeholder.c`,
which has no local stack check. SQL join trees are also traversed recursively
by `transformFromClauseItem()` and `pull_up_subqueries_recurse()`, both of
which call `check_stack_depth()` before descending. A 200-join non-superuser
query with a pulled-up `COALESCE` subquery planned and completed with a follow-up
`SELECT 42`. A 600-join table variant hit a cassert in join path generation
(`outer_skip_rows <= outer_rows` in `costsize.c`), not a SIGSEGV; the constant
join variant exceeded the statement timeout. No independent memory-safety
finding was confirmed.

## Range and multirange input and binary receive

As `phuser`, `pg_input_is_valid()` processed 1,509 valid, malformed, and
deterministically randomized `int4multirange` text inputs; 8 were accepted and
the session returned `42`. Binary `COPY` then sent 100 handcrafted and random
`int4multirange` payloads and 250 `int4range` payloads through their receive
functions. Invalid range lengths and negative multirange counts returned
ordinary errors, successful rows were copied, and the same session returned
`42`. No backend signal or SIGSEGV occurred; these are negative decoder probes.

## Nested `DO INSTEAD` rule rewrite follow-up

As a non-superuser, a 2,500-table `ON INSERT DO INSTEAD` chain returned the
ordinary `stack depth limit exceeded` error at `max_stack_depth = 100kB`; a
separate query in the same postmaster returned `42`. This is consistent with
the earlier 1,500-level success and does not establish a SQL-reachable crash
under normal settings. A separate 6,000-level run had ended with signal 9,
without a SIGSEGV backtrace, so that resource-limited result remains
inconclusive and is not counted.

## Thesaurus fallback recursion bound

`LexizeExec()` recurses when a thesaurus asks for another word and the next
token is mapped to a different dictionary. A role with schema `CREATE` built a
configuration with the maximum supported 100 dictionaries, mapped `asciiword`
to all of them and `uint` to the last one, then ran `to_tsvector()` over
`one 123`. It returned `'1':1`, and the session returned `42`; no crash was
observed. The source caps the number of dictionaries per token type at
`MAXDICTSPERTT = 100`. An attempted 1,000-dictionary mapping was rejected by
that guard before execution. This is not a finding.

## Materialized-view join-tree traversal resource probe

Reviewed the unguarded recursive `extract_base_relids_from_jointree()` path
used by materialized-view creation. A `CREATE MATERIALIZED VIEW` statement
with 1,000 explicit joins of aliases of one table ran for about twelve minutes
before the backend was killed by signal 9. There was no signal 11 or backtrace,
and the local utility-mode cluster had no segment databases. This does not
confirm a SIGSEGV and is not counted as a finding.

A follow-up on the assert build disabled join flattening (`join_collapse_limit`
and `from_collapse_limit` set to 1) to reduce planner work. Both 500- and
1,000-join variants then returned SQLSTATE `54001` (`stack depth limit
exceeded`) with `max_stack_depth = 100kB`; `SELECT 42` succeeded after each.
The verbose error identified `check_stack_depth()` but not its caller, so this
still does not show that the unguarded materialized-view walker is reachable
before another stack guard. No SIGSEGV was observed.
The 500-join input and output are preserved in
[`matview-join-collapse-1.sql`](matview-join-collapse-1.sql) and
[`matview-join-collapse-1.out`](matview-join-collapse-1.out).

## Logical output during pending partition detach candidate

Reviewed `pgoutput`'s `publish_via_partition_root` handling, where an empty
ancestor list would reach `llast_oid()`. The apparent trigger requires a
partition marked `inhdetachpending`, but Cloudberry rejects
`ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY` in `ATExecDetachPartition()`
with `FEATURE_NOT_SUPPORTED`. The pending-detach state therefore cannot be
created through SQL in this build. This source-level candidate is unreachable
and is not counted.

## Empty target list in CDB `NOT IN` pull-up candidate

Reviewed `cdbsubselect.c:has_resjunk()`, which calls `llast(tlist)` without an
empty-list check. A zero-column temporary table permits `SELECT FROM
empty_target`, which returns zero rows of zero columns without a crash. Using
that query as the right side of `NOT IN` is rejected during parse analysis
with `subquery has too few columns`, before the CDB pull-up calls
`mutate_targetlist()` / `has_resjunk()`. The non-superuser probe then returned
`SELECT 42` in the same session. The empty-list dereference is therefore not
reachable through this SQL form and is not counted. See
[`cdb-subselect-empty-targetlist.sql`](cdb-subselect-empty-targetlist.sql) and
[`cdb-subselect-empty-targetlist.out`](cdb-subselect-empty-targetlist.out).

## Zero-column set operations through MPP

As an ordinary role on a one-segment MPP cluster, created a permanent
zero-column table with random distribution, inserted two rows, and ran
zero-column `UNION ALL`, `INTERSECT`, and `EXCEPT` queries over it. The segment
scan returned content 0, the set operations returned 4, 1, and 0 rows, and the
same session returned `42` before dropping the table. No backend termination
or SIGSEGV occurred. This follow-up did not reproduce an empty-targetlist
crash. The SQL is in
[`zero-column-setops-mpp.sql`](zero-column-setops-mpp.sql).
