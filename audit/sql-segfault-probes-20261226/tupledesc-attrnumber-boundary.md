# Tuple descriptor AttrNumber boundary

## Finding

The aggregate path accepted 32,768 target-list entries and narrowed the last
attribute number to `AttrNumber` (`int16`) without checking the tuple
descriptor width. The 32,768th attribute becomes `-32768`. In a release build,
`TupleDescInitEntry()` then indexes before the descriptor's attribute array and
the backend segfaults.

The path is reachable from a plain aggregate call. `transformAggregateCall()`
adds each distinct aggregate `ORDER BY` expression to `Aggref.args`. At
execution startup, `ExecInitAgg()` calls `ExecTypeFromTL(aggref->args)` for the
aggregate sort descriptor. `ExecTypeFromTLInternal()` sizes the descriptor
from the target list and passes an incrementing `int cur_resno` to
`TupleDescInitEntry()`, whose argument is `AttrNumber`. `CreateTemplateTupleDesc()`
had no release-build limit on `natts`; `TupleDescInitEntry()` only asserted the
attribute number before using it as an array index.

This is the same unchecked tuple-descriptor/`AttrNumber` invariant as the
existing function OUT-parameter finding. The aggregate query is another
reachable path to the same root. The patch rejects descriptor widths above
`MaxAttrNumber` in `CreateTemplateTupleDesc()`. Existing stricter
`MaxTupleAttributeNumber` checks for SQL and PL/pgSQL function result rows are
preserved.

## Reproducer

This exact SQL builds and executes the failing aggregate query:

```sql
DO $$
DECLARE sort_expressions text;
BEGIN
  SELECT string_agg(i::text, ',' ORDER BY i)
    INTO sort_expressions
    FROM generate_series(1, 32768) AS g(i);
  EXECUTE 'SELECT count(1 ORDER BY ' || sort_expressions || ')';
END
$$;
```

The generated statement is `SELECT count(1 ORDER BY 1,2,...,32768);` with
every integer from 1 through 32768 present as a separate sort expression.
The first sort expression matches the aggregate's `1` argument, leaving 32,767
additional resjunk entries and 32,768 total `Aggref.args` entries. On the
baseline, 32,767 sort expressions return the existing
`ERROR: number of columns (32767) exceeds limit (1664)` from tuple formation.
With 32,768 sort expressions, the descriptor builder reaches `cur_resno = 32768`;
narrowing that to `AttrNumber` produces `-32768` and crashes before tuple
formation.

## Pre-fix runtime evidence

The generated 32,768-key statement was run on an isolated Cloudberry 16.9
release-type utility cluster built from the updated rollup. The backend logged
the following verbatim stack trace:

```text
2026-12-26 20:38:47.153336 MSK,,,p1873222,th123456,,,2026-12-26 20:38:42 MSK,0,,cmd2,seg-1,,,,,"PANIC","XX000","Unexpected internal error: Segment process received signal SIGSEGV",,,,,,,0,,,,"1    0x55d359884157 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x177
2    0x7f9b763a3330 libc.so.6 <symbol not found> + 0x763a3330
3    0x55d35921db26 postgres TupleDescInitEntry + 0x36
4    0x55d359476480 postgres <symbol not found> + 0x59476480
5    0x55d359480fe7 postgres <symbol not found> + 0x59480fe7
6    0x55d359484a6c postgres ExecInitAgg + 0x10ec
7    0x55d35947234d postgres ExecInitNode + 0x35d
8    0x55d359469741 postgres standard_ExecutorStart + 0x781
9    0x55d3596f8d54 postgres PortalStart + 0x494
10   0x55d3596f2c06 postgres exec_simple_query + 0xa26
11   0x55d3596f71e2 postgres PostgresMain + 0x2022
12   0x55d359642d04 postgres <symbol not found> + 0x59642d04
13   0x55d359643f6a postgres PostmasterMain + 0xf8a
14   0x55d359200298 postgres main + 0x5d8
15   0x7f9b763881ca libc.so.6 <symbol not found> + 0x763881ca
16   0x7f9b7638828b libc.so.6 __libc_start_main + 0x8b
17   0x55d359203645 postgres _start + 0x25
"
2026-12-26 20:38:47.153395 MSK,,,p1872568,th1936023808,,,,0,,,seg-1,,,,,"LOG","00000","server process (PID 1873222) was terminated by signal 11: Segmentation fault","Failed process was running: SELECT count(1 ORDER BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,83,84,85,86,87,88,89,90,91,92,93,94,95,96,97,98,99,100,101,102,103,104,105,106,107,108,109,110,111,112,113,114,115,116,117,118,119,120,121,122,123,124,125,126,127,128,129,130,131,132,133,134,135,136,137,138,139,140,141,142,143,144,145,146,147,148,149,150,151,152,153,154,155,156,157,158,159,160,161,162,163,164,165,166,167,168,169,170,171,172,173,174,175,176,177,178,179,180,181,182,183,184,185,186,187,188,189,190,191,192,193,194,195,196,197,198,199,200,201,202,203,204,205,206,207,208,209,210,211,212,213,214,215,216,217,218,219,220,221,222,223,224,225,226,227,228,229,230,231,232,233,234,235,236,237,238,239,240,241,242,243,244,245,246,247,248,249,250,251,252,253,254,255,256,257,258,259,260,261,262,263,264,265,266,267,268,269,270,271,272,273,274,275,276,277",,,,,,0,,"postmaster.c",4278,
```

The logged SQL is truncated at expression 277 by the server's failed-statement
logging limit. The DO block above reconstructs the exact statement from the
generated sequence.

The backtrace entries, without their CSV fields, were:

```text
1    0x55d359884157 postgres StandardHandlerForSigillSigsegvSigbus_OnMainThread + 0x177
2    0x7f9b763a3330 libc.so.6 <symbol not found> + 0x763a3330
3    0x55d35921db26 postgres TupleDescInitEntry + 0x36
4    0x55d359476480 postgres <symbol not found> + 0x59476480
5    0x55d359480fe7 postgres <symbol not found> + 0x59480fe7
6    0x55d359484a6c postgres ExecInitAgg + 0x10ec
7    0x55d35947234d postgres ExecInitNode + 0x35d
8    0x55d359469741 postgres standard_ExecutorStart + 0x781
9    0x55d3596f8d54 postgres PortalStart + 0x494
10   0x55d3596f2c06 postgres exec_simple_query + 0xa26
11   0x55d3596f71e2 postgres PostgresMain + 0x2022
12   0x55d359642d04 postgres <symbol not found> + 0x59642d04
13   0x55d359643f6a postgres PostmasterMain + 0xf8a
14   0x55d359200298 postgres main + 0x5d8
15   0x7f9b763881ca libc.so.6 <symbol not found> + 0x763881ca
16   0x7f9b7638828b libc.so.6 __libc_start_main + 0x8b
17   0x55d359203645 postgres _start + 0x25
```

## Verification

The patched backend built with `make -j8 -C src/backend postgres` and installed
to an isolated prefix. On that backend, the aggregate reproducer returned the
expected `too_many_columns` error, both existing 1,665-OUT SQL/PL/pgSQL cases
were rejected, and a following `SELECT 42` succeeded. The aggregate regression
uses the SQL generator above and catches `too_many_columns` so the backend
remains alive. The PL/pgSQL regression coverage for the existing function OUT
route remains in `src/pl/plpgsql/src/sql/plpgsql_call.sql`.
