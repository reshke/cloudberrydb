# SplitMerge projected distribution key lifetime crash

Status: confirmed SQL-reachable SIGSEGV on `sql-segfault-search-next-30` at
`ff8ef8786c2`. The crash reproduced twice on a three-primary-segment debug
cluster (Cloudberry 3.0.0-devel, PostgreSQL 16.9, assertions enabled).

## Reproduction

```sql
SET optimizer = off;
CREATE TABLE public.cb_splitmerge_t(id text, val text) DISTRIBUTED BY (id);
CREATE TABLE public.cb_splitmerge_s(id text, new_id text) DISTRIBUTED BY (id);
INSERT INTO public.cb_splitmerge_t VALUES ('old-key', 'old');
INSERT INTO public.cb_splitmerge_s VALUES ('old-key', 'x');
MERGE INTO public.cb_splitmerge_t t USING public.cb_splitmerge_s s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET id = repeat(s.new_id, 5000000), val = 'updated';
```

`EXPLAIN (VERBOSE, COSTS OFF)` showed `Split Merge` under an `Explicit
Redistribute Motion` across all three segments. The target row was on content 2.
The coordinator reported a segment process crash and the transaction rolled
back. The identical `MERGE` caused the same crash again after segment recovery.

## Verbatim server log and backtrace

The unmodified segment PANIC record, full stack trace, and postmaster's
signal-11 record are preserved in [splitmerge-large-text-distkey.log](splitmerge-large-text-distkey.log).

Address resolution with the PIE load bias maps the SplitMerge frames to:

```text
evalHashKey                         nodeSplitMerge.c:61
computeTargetSegment                nodeSplitMerge.c:87
MergeMatchedSplitUpdate             nodeSplitMerge.c:320
ExecSplitMerge                      nodeSplitMerge.c:398
```

## Root cause

`MergeMatchedSplitUpdate()` evaluates the UPDATE projection into an extra slot,
then `computeTargetSegment()` calls `evalHashKey()`. `evalHashKey()` resets the
SplitMerge expression context before hashing the projected distribution key.
For `repeat(s.new_id, 5000000)`, that reset frees the 5-MB text datum; `hashtext`
then dereferences the freed datum in `pg_detoast_datum_packed()`.

## Fix and verification

`evalHashKey()` no longer resets the expression context. `ExecSplitMerge()` now
resets it before fetching the next input row, after any pending INSERT output
from the previous row has been returned. This keeps projected values alive for
the complete lifetime of the DELETE/INSERT outputs while still releasing them
before processing the next input row.

The regression was added to `src/test/regress/sql/merge.sql`. On the fixed
three-segment debug cluster, the same large-text key was exercised for both a
matched UPDATE and a NOT MATCHED INSERT as the ordinary role
`splitmerge_user`; `MERGE 3` completed and both 5,000,000-character rows were
returned. The targeted `make -C src/test/regress installcheck-tests TESTS=merge`
run passed (1/1).
