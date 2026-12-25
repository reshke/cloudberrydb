# CDB dispatch result capacity narrowing candidate (2026-12-25)

## Source path

`cdbdisp_makeDispatchResults()` in `src/backend/cdb/dispatcher/cdbdispatchresult.c`
computes `resultCapacity = largestGangSize * sliceCapacity`, then stores
`resultCapacity * sizeof(resultArray[0])` in an `int nbytes` before passing it
to `palloc0()`. On 64-bit builds, a sufficiently large product can narrow to a
small positive value while `resultCapacity` remains large. `cdbdisp_makeResult()`
later trusts `resultCapacity` and indexes `resultArray[resultCount]`.

## SQL plan shape

On the disposable two-segment cluster, independent uncorrelated `EXISTS`
subqueries over `gp_dist_random('gp_id')` create one receiver and one QE slice
per subquery. Read-only `EXPLAIN` results:

| Subqueries | Slice labels in EXPLAIN |
| ---: | ---: |
| 100 | 200 |
| 1,000 | 2,000 |
| 5,000 | 10,000 |

The 1,000-subquery EXPLAIN succeeded with `statement_mem = 512MB`; the 5,000
case succeeded with `statement_mem = 1GB`. The subqueries were not executed.
The cluster remained responsive (`SELECT 42` succeeded afterward).

Example generator for the verified plan shape:

```python
terms = [
    f"EXISTS (SELECT 1 FROM gp_dist_random('gp_id') g "
    f"WHERE g.gp_segment_id = {i})"
    for i in range(1000)
]
sql = "EXPLAIN (COSTS OFF) SELECT 1 WHERE " + " OR ".join(terms) + ";"
```

## Reachability assessment

At 1,000 segments and 26,844 independent subqueries, the plan has about
53,689 slices. `resultCapacity` is then 53,689,000 and the 80-byte element
product is 4,295,120,000; narrowing to signed `int` on the tested x86-64 ABI
produces 152,704 bytes, enough for only 1,908 entries. This is a credible
underallocation calculation.

However, `cdbdisp_query.c` calls `AssignGangs()` before
`cdbdisp_makeDispatchResults()`. `AssignGangs()` walks every dispatched QE
slice, and `AllocateGang()` creates a new gang and logs on to each segment for
each such slice. Reaching the underallocation point would require roughly
26.8 million live QE connections on a 1,000-segment cluster before the result
array is allocated. The normal connection and resource limits fail far earlier.
No SIGSEGV or OOB was reproduced, and this candidate is excluded from the
finding count.

No source patch was made for this candidate.
