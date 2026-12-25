# Array selectivity estimator reads an uninitialized distribution tail

## Finding

`mcelem_array_contained_selec()` calls `calc_distr(numbers, nmcelem,
unique_nitems, rest)`. For ordinary `array <@ constant` predicates with more
unique constant elements than MCELEM statistics (`m > n`), each recurrence
pass writes only `row[0..min(i,m)]`. The remaining tail is part of the
distribution but was uninitialized. The caller tests every returned entry,
and the Poisson convolution can also read the uninitialized tail from the
previous row. ANALYZE-generated statistics make this path SQL-reachable.

Different `MALLOC_PERTURB_` values produced different `EXPLAIN` estimates for
the same table, statistics, and query. This is an SQL-visible planner result
change from an uninitialized read; it did not produce a SIGSEGV.

## Reproduction

On the local optimized Cloudberry 16.9 single-user build, with a fresh copied
PGDATA:

```sql
SET default_statistics_target = 1;
CREATE TABLE array_sel_probe (a integer[]);
INSERT INTO array_sel_probe
SELECT CASE WHEN g % 100 = 0 THEN ARRAY[1, 10000 + g] ELSE ARRAY[1] END
FROM generate_series(1, 1000) AS g;
ALTER TABLE array_sel_probe ALTER COLUMN a SET STATISTICS 1;
ANALYZE array_sel_probe;
SELECT array_length(most_common_elems, 1), most_common_elems, elem_count_histogram
FROM pg_stats WHERE tablename = 'array_sel_probe';
```

Observed stats: `most_common_elems = {1}` and
`elem_count_histogram = {1,2,1.01}`. The estimator inputs are
`nmcelem = 1`, `unique_nitems = 2`, and `rest = 0.01`.

Run the following in fresh backend processes against the same data directory,
setting `MALLOC_PERTURB_` to each value:

```sql
EXPLAIN SELECT * FROM array_sel_probe WHERE a <@ ARRAY[1, 10000];
SELECT count(*) FROM array_sel_probe WHERE a <@ ARRAY[1, 10000];
SELECT 42;
```

Observed estimates:

| `MALLOC_PERTURB_` | estimated rows |
| ---: | ---: |
| 1 | 498 |
| 37 | 498 |
| 85 | 748 |
| 165 | 498 |
| 254 | 748 |

The predicate matched 990 rows. All backends completed normally and
`SELECT 42` succeeded. This was not an ASAN/MSAN build.

## Fix

Initialize both `calc_distr()` rows across the full `m + 1` range before the
first recurrence. This ensures uncomputed entries remain zero probability
through all row swaps and the optional Poisson convolution.

No regression assertion was added: the defect changes a planner estimate,
and a regression expecting an exact `EXPLAIN` estimate would be allocator
dependent on the vulnerable implementation. The targeted source object
compiled successfully after the fix.
