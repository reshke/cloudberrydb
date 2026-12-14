# SQL crash probes (2026-12-14)

One new SQL-reachable SIGSEGV was confirmed in this pass: SplitMerge could
free a projected text distribution key before hashing it. The fix and a
regression test are on `sql-segfault-search-next-30`; see
[`splitmerge-large-text-distkey.md`](splitmerge-large-text-distkey.md) and its
preserved crash log. The original negative probes ran against the
`sql-segfault-search-next-30` build (`ff8ef8786c2`, PostgreSQL 16.9, debug and
assertions enabled); the supplemental probes at the end ran against the fixed
build (`74fd8ef853d`).

## Built-in geometry operations

Enumerated built-in `pg_catalog` routines with `point`, `lseg`, `line`, `box`,
`path`, `polygon`, or `circle` arguments. Internal-only routines were excluded
from call generation when their argument types were `internal`. As the ordinary
role `vulntest`, a PL/pgSQL block attempted 2,160 calls using extreme values
(NaN, infinities, extreme finite coordinates, zero-length segments, zero and
negative radii, and degenerate paths/polygons), then 672 calls using one- and
two-point and otherwise degenerate path/polygon inputs. SQL errors were caught
per call so later cases still ran. Both blocks completed; neither backend
reported a crash.

An earlier safe-input pass attempted 1,296 additional calls across the same
catalog inventory. It also completed without a crash.

## Date, time, and interval operations

Enumerated non-set-returning built-in `pg_catalog` routines with date, time,
timetz, timestamp, timestamptz, or interval arguments. As `vulntest`, attempted
2,640 calls over ten combinations per routine. Inputs included finite limits,
positive and negative infinity, BC dates, 24:00 time, extreme UTC offsets,
large intervals, fractional intervals, and date/time field and timezone text.
Expected SQL errors were caught per call. The block completed without a crash.

## Nested-partition maintenance and DDL

The existing test database contains a 2,500-edge partition chain in schema
`s`. These commands completed without a crash:

```sql
ANALYZE s.p0;
VACUUM s.p0;
SET SESSION AUTHORIZATION sqltester;
ALTER TABLE s.p0 ADD COLUMN c int;
ALTER TABLE s.p0 DROP COLUMN c;
```

`ANALYZE` and `VACUUM` ran in separate standalone-backend invocations because
`VACUUM` cannot run inside a transaction block.

## Environment and limits

The SQL probes ran in Cloudberry standalone utility mode because this sandbox
rejects binding a Unix-domain socket for a postmaster. The geometry and
date/time calls were issued after `SET SESSION AUTHORIZATION vulntest`; the
partition DDL ran as its owning role. These probes are not evidence about deep
C-stack behavior: standalone mode lacks the normal postmaster stack-base setup.
They add no finding to the SQL SIGSEGV count.

## Prepared statement self-deallocation

In the debug postmaster on port 55456, tested a prepared statement whose
PL/pgSQL function body executes `DEALLOCATE` for that same statement name:

```sql
CREATE FUNCTION public.dealloc_self_probe() RETURNS int LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE 'DEALLOCATE q_self_probe';
    RETURN 42;
END
$$;
PREPARE q_self_probe AS SELECT public.dealloc_self_probe();
EXECUTE q_self_probe;
```

The dynamic command returned `ERROR: prepared statement "q_self_probe" does not
exist`; a following `SELECT` on the same connection succeeded. No backend crash
occurred. This did not reproduce the cached-plan candidate.

## Concurrent `regoperator` lookup and operator drop

Created a test SQL operator `public.## (integer, integer)` backed by a trivial
immutable SQL function. One backend called
`to_regoperator('public.##(integer,integer)')` 500,000 times while another
backend ran 300 autocommitted `DROP OPERATOR` / `CREATE OPERATOR` cycles. Both
psql processes exited 0; the test operator and function were then removed. No
backend crash occurred.

## `pg_localtime` at timestamptz boundaries

As `vulntest`, attempted conversions with `AT TIME ZONE` for eight timestamps
from both infinities and the minimum/maximum finite values through the Unix
32-bit boundaries, across all names in `pg_timezone_names`. The sweep completed
4,606 conversions; 178 out-of-range conversions raised catchable SQL errors.
A subsequent query on the same connection succeeded. No backend crash occurred.

## `ts_rank_cd` prefix-match count growth

As `vulntest`, built one `tsvector` containing 50,000 distinct lexemes sharing
the `pre` prefix, then ran `ts_rank_cd` with `pre:*` both with and without
normalization. This exercises prefix `nitem` growth and the saturated
`WordEntryPos` range. It returned ranks `5000` and `0.9998`; the backend
continued successfully with no crash.

## BRIN scan workspace with a wide index and many scan keys

Built a BRIN index over 32 integer attributes on a 1,000-row heap, with
`pages_per_range = 1`. Forced bitmap index scans and queried with 12 lower- and
12 upper-bound quals per attribute (768 total). `EXPLAIN` showed both a Bitmap
Heap Scan and Bitmap Index Scan; the query returned all 1,000 rows. The backend
survived and the temporary table was dropped.

## Concurrent `regprocedure` lookup and function drop

One session, running as the ordinary role `vulntest`, called
`to_regprocedure('public.cache_probe(integer)')` 200,000 times while another
session ran 300 autocommitted `DROP FUNCTION` / `CREATE FUNCTION` cycles for
that signature. Both processes exited 0, and the test function was removed.
No backend crash occurred.

## Binary COPY receivers across built-in base types

Used binary `COPY FROM` on the three-segment debug cluster to send 312 short
boundary and malformed payloads through 52 `pg_catalog` base-type receivers.
196 payloads were accepted and the rest raised SQL errors. No segment or
coordinator SIGSEGV occurred. This supplements the narrower array and composite
receiver passes recorded above.

## SplitUpdate and TupleSplit context-lifetime candidates

The SplitUpdate probe changed a distributed text key to a 5,000,000-character
value with `optimizer = off`; `EXPLAIN` showed `Split Update` under
`Explicit Redistribute Motion`, and the update completed. A separate query
forced `TupleSplit` with two distinct 5,000,000-character text expressions;
the plan completed and returned both aggregate counts. Neither candidate
reproduced a crash.

## Deep composite binary input in a normal MPP postmaster

Created a 5,001-type nested composite chain as SQL DDL, then sent a 60,016-byte
binary `COPY` value to a distributed table on the three-segment cluster. The
copy completed (`COPY 1`) without a backend crash. The temporary schema and
payload files were removed afterward. This extends the earlier 5,000-level
utility-mode receive probe to the regular postmaster path.

## `ts_stat` tree depth and degenerate vectors

As `vulntest`, invoked `ts_stat` over one 50,000-lexeme vector, a vector with
10,000 repeated occurrences, an empty vector, and a hand-written weighted
vector. Both the default-weight and `D`-only forms completed, returning 50,002
and 50,001 lexemes. A subsequent query on the same connection succeeded; no
backend crash occurred.

## PGLZ TOAST match boundaries from SQL values

As `vulntest`, inserted 16 compressible text values using repeated-pattern
periods from 1 through 4,095 bytes. All 16 were stored using PGLZ. Full detoast,
MD5, and prefix/tail slice detoast completed and matched all 142,685 raw bytes;
the backend survived. This checks SQL values compressed by the server's PGLZ
compressor; it does not demonstrate an SQL path for injecting a malformed PGLZ
stream.

## Deep composite-field assignment

As `vulntest`, created a transactional chain of 2,000 composite types, each
containing the previous type, then parsed and executed an `UPDATE` assigning
through 2,000 nested `.a` fields. The statement completed; all setup was rolled
back and the deepest type was absent afterward. Source review confirms
`transformAssignmentIndirection()` calls `check_stack_depth()` at each
recursive entry (`src/backend/parser/parse_target.c`). No SQL crash was
reproduced.

## Concurrent search-path schema invalidation

As `vulntest`, one session executed 60,000 separate `SELECT f(1)` statements
with `search_path = sp_race, pg_catalog`, while a second session dropped and
recreated `sp_race` and its `f(integer)` function 300 times. The reader caught
6,880 expected `function f(integer) does not exist` errors, then completed a
subsequent `SELECT 42`; both sessions exited normally. The temporary database
`CREATE` grant was revoked and the schema was removed afterward. No backend
crash occurred.

## Array operations at signed 32-bit subscript boundaries

As `vulntest`, tested array input, access, slicing, bounds and length
introspection, concatenation, append, prepend, position lookup, and `array_fill`
with accepted arrays whose lower bound is `INT32_MIN`. The parser rejected
upper bounds near `INT32_MAX` and malformed empty dimensions with ordinary SQL
errors; `array_prepend()` at `INT32_MIN` returned `integer out of range`. The
backend survived, and a following `SELECT 42` succeeded. No SQL crash was
reproduced.

## Prepared SQL-function plans during function replacement

As `vulntest`, prepared a query calling `ssprobe.f_plansource(integer)`, then
executed it 40,000 times while another session performed 800 autocommitted
`CREATE OR REPLACE FUNCTION` operations alternating the SQL body. Both sessions
exited normally; the reader's following `SELECT 42` succeeded and produced no
SQL errors. The test function was removed afterward. No backend crash was
reproduced.

## Deep JSONB text input

As `vulntest`, parsed and serialized 20 nested JSON documents: arrays and
objects at depths 1, 8, 64, 128, 256, 512, 1,000, 2,000, 5,000, and 10,000.
All inputs and subsequent `jsonb_typeof`, text output, and equality operations
completed; the next `SELECT 42` succeeded. No backend crash was reproduced.

## WindowAgg frame and tuplestore spill

As `vulntest` with `work_mem = 64kB`, executed 15 window expressions over
50,000 generated rows. The query combined ranking, offset, value and aggregate
functions with `ROWS`, `RANGE`, and `GROUPS` frames. `EXPLAIN ANALYZE` confirmed
multiple WindowAgg nodes and temporary-file reads/writes; the query returned
50,000 rows and completed in about 0.51 seconds. A following query succeeded;
no backend crash occurred.

## Heap tuple deformation at the column limit

As `vulntest`, created a heap table at the 1,600-column limit, inserted a row
with every column set, and forced full tuple deformation through `row_to_json`.
Also created a 1,200-column row, dropped 400 columns, added 400 new columns to
reach 1,600 physical attributes, updated the row, and serialized it. Both
layouts completed and a subsequent query succeeded. No backend crash occurred.

## Built-in type input with structured boundary strings

As `vulntest`, attempted 24,824 text casts: 58 structured values against each
of 428 defined `pg_catalog` base and array types. Inputs included empty and
special values, extreme numeric/time/identifier forms, delimiters, newlines,
and 4 KiB repeated strings. Expected parse errors were caught per cast; the
block and a following `SELECT 42` completed. No backend crash occurred.

## Correlated subplans in DML RETURNING

As `vulntest`, ran `UPDATE`, `DELETE`, `INSERT`, and `INSERT ... ON CONFLICT DO
UPDATE` statements whose `RETURNING` lists contained correlated scalar
subqueries reading the target table. All statements returned normally and a
following `SELECT 42` succeeded. The backend did not crash.

## ProjectSet and FunctionScan SRF lifetimes

As `vulntest`, executed three SRFs (`unnest`, `regexp_split_to_table`, and
`jsonb_array_elements_text`) over 500 input rows with 2 KiB values. The first
query used one `ProjectSet` to combine the SRFs; the second used a lateral
`ROWS FROM` `FunctionScan` rescanned 500 times. Both produced 1,000 rows, and
the following `SELECT 42` succeeded. No backend crash occurred.

## FunctionScan plans during SQL SRF replacement

As `vulntest`, prepared an aggregate over `srfprobe.srf(1000)`, a SQL-language
set-returning function that produces three 1 KiB text rows. One session executed
the prepared query 20,000 times while another replaced the function body 600
times with the same result shape. Both sessions exited normally; the reader's
next `SELECT 42` succeeded without SQL errors. The test schema was removed.

## Reentrant AFTER-trigger query-stack growth

As `vulntest`, an `AFTER INSERT` trigger recursively inserted rows through
nested SPI queries. Chains of 33 and 257 trigger invocations completed. A
1,025-row chain was stopped by the expected `stack depth limit exceeded`
error; the statement rolled back and a following `SELECT 42` succeeded. The
trigger schema was removed. No backend crash occurred.

## Deferred AFTER-trigger event-queue growth

As `vulntest`, inserted one row into a table with an initially deferred
constraint trigger. At `COMMIT`, each trigger invocation inserted one more row,
adding another deferred event until a 2,001-row chain completed. The transaction
committed and a following `SELECT 42` succeeded. The test schema was removed;
no backend crash occurred.

## Deferred-trigger state after savepoint rollback

As `vulntest`, inserted a row under a savepoint, forced its deferred trigger
and recursively queued 65 additional events with `SET CONSTRAINTS ALL IMMEDIATE`,
then rolled back to the savepoint. After restoring deferred mode, a second
32-row chain committed. Exactly those 33 rows survived, and the next `SELECT
42` succeeded. The schema was removed; no backend crash occurred.

## COPY with dropped and re-added attributes at the heap column limit

As `vulntest`, created a 1,200-column table, dropped 400 columns, and added
400 replacements (1,600 physical attributes). `COPY FROM STDIN` loaded a row
through the full live-column layout and a second row through a sparse list
spanning early, late, and re-added attributes. Full row JSON conversion and
tuple-size inspection returned the expected values; both COPY operations
completed and a following `SELECT 42` succeeded. No backend crash occurred.

## XML/XPath parser depth and XMLTABLE lifetimes

The original disposable build had XML support disabled, so I built a separate
debug/assert configuration with `--with-libxml`. As `vulntest`, XPath
expressions nested to depth 256 returned normally; depths 512 through 4,096
produced the expected `Recursion limit exceeded` SQL error. XML documents
nested through depth 256 parsed; depths 512 through 2,048 were rejected as
not well formed. XMLTABLE returned two expected rows, materialized and
serialized 10,000 rows, completed 100 lateral rescans with the expected sum
of 5,050, and raised a caught integer-input error for a malformed column
value. XMLTABLE with 1,663 and 1,664 columns serialized successfully; 1,665
columns returned the expected limit error. A following `SELECT 42` succeeded.
No backend crash occurred.

## SQL expression parser and transform recursion

As `vulntest`, nested unary `NOT` expressions through depth 4,096, nested
`CASE` expressions through depth 1,024, and nested `coalesce` calls through
depth 2,048 completed. A depth-2,048 `CASE` expression returned the expected
`memory exhausted` parse error. A following `SELECT 42` succeeded; no backend
crash occurred.

## JSONB path update recursion

As `vulntest`, applied `jsonb_set` and `jsonb_delete_path` to matching nested
objects with path lengths through 2,048; both returned valid JSONB. A
`jsonb_set` path of 4,096 completed, while depths 8,192 and 16,384 returned
the expected `stack depth limit exceeded` error. A following `SELECT 42`
succeeded. No backend crash occurred.

## Deep inlined CTE chain in a postmaster backend

As `vulntest` over a normal postmaster connection with `optimizer=off`, ran
chains of 8,000 and 10,000 `NOT MATERIALIZED` CTEs. Both returned the expected
`stack depth limit exceeded` SQL error, and a following `SELECT 42` succeeded.
This refutes the standalone-harness SIGSEGV as a normal SQL-session crash; no
backend crash occurred.

## `regexp_replace` empty-match advancement

As `vulntest`, ran 11,400 replacements across empty and nonempty patterns
(including `a*`, `b*`, anchors, and capturing groups), empty/ASCII/multibyte
and repeated text, six flag combinations, starts through and past the string
end, and replacement counts 0 through 3. All calls completed; the following
`SELECT 42` succeeded. No backend crash occurred.

## `tsvector` operations with text-array inputs

As `vulntest`, exercised `setweight(tsvector, char, text[])`, `ts_delete` with
short text elements and a NULL array element, and `ts_filter` with the internal
`"char"[]` weight array. The expected lexemes and weights were returned, and a
following `SELECT 42` succeeded. No backend crash occurred.

## `tsvector_filter` output alignment

As `vulntest`, filtered, reweighted, and selectively deleted entries from a
5,000-lexeme vector. Lexeme lengths varied from 7 to 19 bytes; every entry
had positions carrying all four weights. The filter returned 5,000 lexemes,
reweighting preserved 5,000, and deleting every seventh lexeme returned
4,285. A following `SELECT 42` succeeded. No backend crash occurred.

## `phraseto_tsquery` stopword-distance saturation

As `vulntest`, generated English phrase queries with 1, 100, 5,000, and
20,000 stopwords between surviving lexemes. The query stayed a three-node
phrase; distance increased up to the expected 16,382 position limit, and the
backend completed a following `SELECT 42`. No backend crash occurred.

## WindowAgg run-condition list growth

As `vulntest`, executed a query with 256 distinct `row_number()` window
expressions (`ORDER BY i + k`) and a matching `<= 1` predicate for every
expression. `EXPLAIN (FORMAT JSON)` showed 256 `WindowAgg` nodes, each with a
`Run Condition`; the query returned one row. A following `SELECT 42` succeeded.
No backend crash occurred.

A second query used 256 aliases of the same `row_number() OVER (ORDER BY i)`
expression. `EXPLAIN (FORMAT JSON)` showed one `WindowAgg` with all 256
predicates combined in its `Run Condition`; execution returned one row, and
the following `SELECT 42` succeeded. No backend crash occurred.

## JSON recordset with a wide descriptor and repeated rescans

As `vulntest`, called `jsonb_to_recordset` for 100 correlated lateral inputs.
Each call returned three JSON objects into a 1,600-column record descriptor;
`work_mem` was 64 kB. The query returned 300 rows and `sum(c1600) = 480000`;
a following `SELECT 42` succeeded. No backend crash occurred.

## Deep composite population from JSONB

In a rolled-back transaction, created 1,601 nested composite types and called
`jsonb_populate_record` with a 1,601-level nested JSON object. The conversion
completed, the transaction rolled back, and a following `SELECT 42` succeeded.
No backend crash occurred. This ran in the utility-mode test cluster, so it is
not evidence about C-stack limits in a normal postmaster backend.

## `jsonb_path_query` SRF result-list lifetime

As `vulntest`, ran `jsonb_path_query` over a 50,000-element JSONB array and
over 1,000 correlated arrays with four elements each. The queries returned the
expected row counts and sums (`50000` / `1250025000` and `4000` / `2008000`);
a following `SELECT 42` succeeded. No backend crash occurred.

## Prepared JSON record conversion after composite-type invalidation

In a rolled-back transaction, prepared a call to `jsonb_populate_record`,
executed it, added a composite attribute with `ALTER TYPE`, and executed the
prepared statement again. The results changed from `(1)` to `(1,2)` as
expected, and a following `SELECT 42` succeeded. No backend crash occurred.

## Array subscript parser list bounds

As `vulntest`, tested array element and slice indirection lists of 7 and 512
items. All four statements returned the expected “number of array dimensions
exceeds the maximum allowed (6)” error; a following `SELECT 42` succeeded.
No backend crash occurred.

## JSONB subscripting path setup and assignment

As `vulntest`, fetched and assigned through 512 nested `jsonb['a']` subscripts
on a 512-level document. Both comparisons returned true, the temporary table
was dropped, and a following `SELECT 42` succeeded. No backend crash occurred.

## ICU sort-key and case-conversion boundary

As `vulntest`, sorted 500 strings of 8,192 U+0130 characters plus distinct
suffixes with the built-in ICU `unicode` collation and `work_mem = 64kB`, then
ordered `string_agg` through the same collation and called `lower()` on each
value. The sort returned 500 distinct suffixes and the expected total length
(`8194500`); the backend survived and a following `SELECT 42` succeeded.
No backend crash occurred.

## Unique JSON aggregate window-error cleanup

As `vulntest`, executed 100 trials each of `json_object_agg_unique` and
`jsonb_object_agg_unique` as cumulative window aggregates with duplicate keys.
All 200 duplicate-key errors were caught in PL/pgSQL subtransactions; a valid
unique-key aggregate and following `SELECT 42` succeeded. No backend crash
occurred.

## Unicode normalization expansion

As `vulntest`, normalized repeated compatibility-decomposition characters in
NFKD and NFKC forms and repeated U+0344 characters in NFD and NFC forms. The
10,000 U+FDFA input expanded to 180,000 normalized characters in NFKD and
330,000 bytes in NFKC; the NFD predicate for the U+0344 input returned true.
A following `SELECT 42` succeeded. No backend crash occurred.

## TID scan bounds from SQL input

As `vulntest`, forced heap TID scans over a 1,000-row temp table with zero,
maximum block/offset, equality-array, and range predicates. `EXPLAIN` confirmed
a `Tid Scan`; all counts matched the expected results (zero or one row). The
table was dropped and a following `SELECT 42` succeeded. No backend crash
occurred.

## `generate_series` integer and timestamp limits

As `vulntest`, tested `int4` and `int8` series ending at their signed limits.
The integer series returned the expected three rows and one row respectively;
the upper `int8` step stopped on overflow. A timestamp series at the maximum
finite timestamp raised `timestamp out of range`, and a following `SELECT 42`
succeeded. No backend crash occurred.

## Partitioned `MERGE` with row movement and mixed actions

In a rolled-back transaction, ran `MERGE` against a range-partitioned table
after dropping and re-adding a column. The statement moved an updated row to a
different partition, deleted another row, ignored a matched row, and inserted
a new row; the generated column values and final rows were correct. A following
`SELECT 42` succeeded. No backend crash occurred. This utility-role plan did
not exercise the distributed `SplitMerge` executor path.

## Binary `COPY` array receiver bounds

As `reshke`, ran 512 malformed but correctly framed binary `COPY` rows into an
`integer[]` column. The payloads varied array dimension counts, flags, element
OIDs, dimension lengths/lower bounds, and element lengths. Thirty-one rows were
accepted and 481 raised SQL errors; a following `SELECT 42` succeeded.

Then ran 100 payloads each through the array binary receivers for `numeric`,
`jsonb`, `tsvector`, `tsquery`, `inet`, `cidr`, `int4range`, `bit`, `uuid`, and
`timestamptz`. Nineteen rows were accepted and 981 raised SQL errors. Errors
included the expected receiver validation failures for numeric, text search,
network, bit, and array bounds. The connection and backend remained usable; no
SIGSEGV occurred.

## Nested composite binary receive

Created a 5,000-type nested composite chain in a rolled-back transaction and
fed its value through binary `COPY`. `record_recv` recursively invoked the
composite receive function through all 5,000 levels; `COPY 1` completed and a
following `SELECT 42` succeeded. A separate 1,200-level run also completed.
No backend crash occurred.

## Deep nested regular-expression groups

As `vulntest`, called `regexp_match` with 100, 1,000, 5,000, 10,000, and
20,000 nested capture groups. The first three returned the expected capture
arrays. The latter two raised `invalid regular expression: regular expression
is too complex`, caught inside PL/pgSQL subtransactions. A following `SELECT
42` succeeded; no backend crash occurred.

## Motion serialization with dropped and added columns

Built a distributed table with 1,200 live columns and 1,600 physical
attributes after dropping 400 columns and adding 400 replacements. Inserted a
row into a second table distributed by a different key; `EXPLAIN` showed a
Redistribute Motion. The row crossed the motion and values at the beginning,
middle, and end of the descriptor matched. No crash occurred.

## GIN posting-tree stress

Built array, `jsonb_path_ops`, and `tsvector` GIN indexes over 50,000 rows,
with a common key in every row and `fastupdate=off`. Queried all three indexes
with `work_mem=64kB`, deleted half the rows, reindexed each index, and queried
again. Counts matched (50,000, 1, 50,000, then 1); the MPP backends survived.

## B-tree duplicate posting lists and long keys

Built deduplicating and INCLUDE B-tree indexes on 30,000 rows with 1.7-KiB
common-prefix keys. Forced bitmap and ordered index scans, updated 4,285 rows,
deleted 6,000, reindexed both indexes, and checked counts. The operations
completed without a crash.

## Enum typcache invalidation during sort-order re-numbering

In parallel sessions, added 800 enum labels before the same existing label
(forcing repeated sort-order midpoint exhaustion and re-numbering) while a
reader ran 3,000 `enum_range` loops. Both sessions exited successfully; the
enum type was dropped afterward. No cache or backend crash occurred.

## Hash-index overflow chains and vacuum

Built a hash index over 80,000 rows with 60,000 entries sharing one 880-byte
key. Forced a bitmap index scan, updated 7,272 rows, deleted 11,428, vacuumed,
reindexed, and repeated the lookup. Counts were 60,000 before and 46,754
after; no segment crash occurred.

## COPY single-row error handling

With `LOG ERRORS SEGMENT`, copied 6,000 distributed rows containing 600
malformed integer or oversized `varchar(3)` fields, including 2-KiB bad
tokens. The operation rejected the 600 rows and kept 5,400; no backend
crashed. Repeated the probe on a table with 1,200 live columns and 1,600
physical attributes after 400 drop/add operations. Of 400 rows with a bad
value in the final live column, 360 valid rows were retained. No crash
occurred.

## COPY encoding-error recovery

Sent 1,000 distributed text rows with 100 invalid UTF-8 bytes through
`COPY ... LOG ERRORS SEGMENT`. The coordinator conversion retry rejected the
100 malformed rows, accepted 900, and completed without a backend crash.

## Relation-statistics cache while relations are replaced

One session made 50,000 calls to `pg_stat_get_numscans` and
`pg_stat_get_tuples_returned` for a saved relation OID while another dropped
and recreated the same distributed table 250 times. Both sessions completed
without errors or a backend crash.

## Parallel B-tree ScalarArrayOpExpr candidate

On the three-segment debug postmaster, enabled `enable_parallel`, set
`max_parallel_workers_per_gather = 4`, `min_parallel_index_scan_size = 0`,
zeroed the parallel setup and tuple costs, enabled `debug_parallel_query`, and
disabled sequential and bitmap scans. A distributed 1,000,000-row table had a
B-tree index on `k`. For
`SELECT sum(id) FROM cb_parallel_btree_probe WHERE k = ANY (ARRAY[1,2,3])`,
`EXPLAIN ANALYZE` showed an ordinary QE `Index Scan` below the MPP `Gather
Motion`; each QE scanned 10,035 rows and completed successfully. It did not
show a PostgreSQL `Gather` or `Parallel Index Scan`, so this run did not reach
the parallel B-tree array-scan state under review and is not evidence that the
parallel-worker path is safe.

## Complex exponent at `INT_MIN`

Rechecked `COMPLEX(2.0, 0.0) ^ COMPLEX(-2147483648.0, 0.0)` on the normal
postmaster after reviewing `complex_type.c`. The expression is executable by
an ordinary role. In the current GCC build the `abs(k) <= 65536` condition
lowers to a signed range check that excludes `INT_MIN`, so `pg_cpow_n()` is
not entered; the query raises `value out of range: underflow` and the backend
survives. `COMPLEX(1.0, 0.0)` at the same exponent returns `1 + -0i`. This
matches the earlier negative probe and is not a SIGSEGV finding.

## Deep PL/pgSQL block execution

`exec_stmt_block()` recursively executes nested PL/pgSQL blocks without an
explicit `check_stack_depth()`. Generated functions with 3,000 and 3,300
nested `BEGIN`/`END` blocks, created and invoked by a non-superuser in its own
schema, returned normally at `max_stack_depth = 2MB`; a following `SELECT 42`
also succeeded. A 3,000-deep block with `RETURN 7` was stopped by the normal
`stack depth limit exceeded` check while evaluating the return expression.
The PL/pgSQL parser rejected 3,334 nested blocks with `memory exhausted` before
execution. No SQL-reachable SIGSEGV was observed in the accepted range, so this
candidate is not counted.

## Deep PL/pgSQL IF execution

As `vulntest`, created and invoked `void` PL/pgSQL functions containing 1,000,
2,000, 3,000, 3,200, and 3,300 nested `IF true THEN` statements, each unwound
by a single `RETURN`. Every accepted function returned and a following
`SELECT 42` succeeded at the default 2MB `max_stack_depth`. A 4,000-level
function was rejected during compilation with `memory exhausted` at the
3,334th `IF`. No SQL-reachable SIGSEGV was observed; this related interpreter
recursion path is not counted.

## Deep shared-input plan traversal

As `vulntest`, built a chain of materialized CTEs where each CTE reads the
previous CTE twice with `UNION ALL`, then ran `EXPLAIN (COSTS OFF)` on the
last CTE. This produces a deeply nested plan of `Shared Scan` and `Append`
nodes; depths 1,000 and 1,500 completed. At depth 2,000 planning returned
`stack depth limit exceeded` with the default 2MB `max_stack_depth`. A
separate `SELECT 42` succeeded afterward. No SIGSEGV occurred, so this
candidate is not counted.

## MPP slice-tree recursion

`AssignWriterGangFirst()` and `InventorySliceTree()` recursively walk the
planner's slice tree without an explicit stack-depth check. As an ordinary
user, ran nested scalar subqueries against a distributed table with GPORCA
disabled and `statement_mem = '1GB'`. The depth-500 plan contained slice IDs
through 1001, and depth 1,000 executed with the default 2MB `max_stack_depth`;
a following `SELECT 42` succeeded. Depth 2,000 was canceled by the runaway
VMEM guard before execution. No SIGSEGV was observed, so this candidate is not
counted.

## TupleSplit null-state buffer with dropped physical attributes

Reviewed `ExecInitTupleSplit()` allocating `isnull_orig` from the outer
targetlist length, while `ExecTupleSplit()` copies `tts_nvalid` null flags.
Created a 1,600-column table, dropped columns 2 through 1,598, and ran a
multiphase DQA query using the two remaining high-numbered columns. `EXPLAIN`
showed `TupleSplit` over a scan projecting only `c1599` and `c1600`. The query
returned `(0, 3)`, and a following `SELECT 42` succeeded on the three-segment
debug cluster built from this branch. No SIGSEGV was observed; this case is not
counted. Reproducer: [`tuplesplit-dropped-attributes.sql`](tuplesplit-dropped-attributes.sql);
captured output: [`tuplesplit-dropped-attributes.out`](tuplesplit-dropped-attributes.out).

## `LOCK TABLE` on a deep view chain

Reviewed `LockViewRecurse()` in `src/backend/commands/lockcmds.c`, which
recurses through referenced views without an explicit local stack-depth check.
As an ordinary login role in a normal dispatch-mode session, created 20,000
chained views and ran `LOCK TABLE vlock_dispatch.v20000 IN ACCESS SHARE MODE`.
The coordinator returned SQLSTATE `54001`, `stack depth limit exceeded`,
instead of SIGSEGV; a subsequent `SELECT 42` succeeded. The recursive path
passes through `expression_tree_walker_impl()`, which calls
`check_stack_depth()`, so this is not a crash finding. Reproducer:
[`lockview-recursion/repro.sql`](lockview-recursion/repro.sql); output:
[`lockview-recursion/repro.out`](lockview-recursion/repro.out); server log:
[`lockview-recursion/server-output.txt`](lockview-recursion/server-output.txt).
