# SQL function OUT-parameter descriptor overflow

## Finding

An ordinary SQL user can make `CREATE FUNCTION` write through a tuple
descriptor with a negative attribute index by declaring 32,768 `OUT` fields
for a PL/pgSQL function. The statement crashes while the language validator
compiles the new function. This is reachable with ordinary schema ownership:
PL/pgSQL is trusted, and function creation checks `CREATE` on the target schema
plus `USAGE` on the language (`src/backend/commands/functioncmds.c:1459-1495`).

`interpret_function_parameter_list()` accumulates all arguments and OUT
arguments without imposing a total-argument ceiling
(`src/backend/commands/functioncmds.c:225-245,517-522`). It builds `proargtypes`
from input arguments only. `ProcedureCreate()` enforces `FUNC_MAX_ARGS` only
on that input vector and explicitly says it does not count output arguments
(`src/backend/catalog/pg_proc.c:140-148`). Thus 32,768 OUT-only fields are
accepted into the catalog arrays.

`ProcedureCreate()` calls the language validator after inserting the catalog
row (`src/backend/catalog/pg_proc.c:767-799`). For PL/pgSQL, compilation groups
multiple OUT variables into a row using `build_row_from_vars()`
(`src/pl/plpgsql/src/pl_comp.c:494-507`). That function allocates a descriptor
using `numvars`, then passes `i + 1` as `AttrNumber` for every field
(`src/pl/plpgsql/src/pl_comp.c:1987-2042`). `AttrNumber` is `int16`
(`src/include/access/attnum.h:21`); at `i == 32767`, `i + 1` converts to a
negative number. In non-assert builds, `TupleDescInitEntry()` uses that value
without a runtime check at `src/backend/access/common/tupdesc.c:614`, and
`TupleDescAttr` is unchecked array pointer arithmetic
(`src/include/access/tupdesc.h:109-110`). The resulting index points before
the descriptor's attribute array. The same unchecked narrowing is also
present in `build_function_result_tupdesc_d()` at
`src/backend/utils/fmgr/funcapi.c:1891-1897`, which constructs descriptors for
SQL-language functions and other RECORD results.

## Reproducer

This generator writes the exact SQL used in the runtime checks. It declares an
ordinary login role, gives it ownership of a schema, switches to that role,
then creates a PL/pgSQL function with 32,768 unnamed OUT parameters and a valid
body:

```python
count = 32768
args = ",".join("OUT int4" for _ in range(count))
print("CREATE ROLE fnuser LOGIN;")
print("CREATE SCHEMA fnuser AUTHORIZATION fnuser;")
print("SET ROLE fnuser;")
print(
    "CREATE FUNCTION fnuser.out_overflow_32768(" + args + ") "
    "RETURNS record LANGUAGE plpgsql "
    "AS $$ BEGIN RETURN; END $$;"
)
```

The failure occurs during `CREATE FUNCTION`; no call to the function is needed.

## Runtime evidence

The Cloudberry 16.9 debug/cassert build reached the target through the SQL
statement and aborted at the expected guard:

```text
Unexpected internal error
("attributeNumber >= 1", File: "tupdesc.c", Line: 606)
...
TupleDescInitEntry
plpgsql_compile
plpgsql_validator
OidFunctionCall1Coll
ProcedureCreate
CreateFunction
```

This is the debug assertion guarding the same bad narrowed attribute number;
it is not the release behavior. The same generated SQL, including the
non-superuser `SET ROLE fnuser` schedule, was run in the system PostgreSQL
16.15 release build. It exited with SIGSEGV (139). GDB on the captured core
reported:

```text
Program terminated with signal SIGSEGV, Segmentation fault.
#0  TupleDescInitEntry ()
#1  plpgsql_compile () from plpgsql.so
#2  plpgsql_validator () from plpgsql.so
#3  OidFunctionCall1Coll ()
#4  ProcedureCreate ()
#5  CreateFunction ()
#6  standard_ProcessUtility ()
#7  PortalRun ()
#8  PostgresMain ()
#9  PostgresSingleUserMain ()
```

The Cloudberry source-level path has the same unchecked `AttrNumber` call.
I later confirmed the crash on a CASSERT-disabled Cloudberry 16.9 build
(configured with `--disable-cassert`, `-O1 -g`). To isolate the vulnerable
site, I temporarily rebuilt only `src/pl/plpgsql/src/pl_comp.c` from the
parent of this finding's fix commit; the rest of the build was the rollup
release-type build. Running the generated 32,768-OUT function definition as
`fn_probe` in an isolated single-user PGDATA terminated Cloudberry with
SIGSEGV (exit status 139).

After restoring the patched `pl_comp.c` and reinstalling `plpgsql.so`, the
same SQL returned `ERROR 54011: function result has too many columns`, and the
following `SELECT 42` succeeded (process exit status 0). The release Cloudberry
run used single-user mode and `SET ROLE fn_probe`; no GDB backtrace was
captured for that release run. The separate PostgreSQL 16.15 release run above
still provides the GDB stack through `TupleDescInitEntry()`.

## Patch and verification

The search branch now rejects output rows larger than
`MaxTupleAttributeNumber` in both `build_row_from_vars()` and
`build_function_result_tupdesc_d()`, before passing an attribute number to
`TupleDescInitEntry()`. The PL/pgSQL regression test builds 1,665 `OUT`
arguments for both PL/pgSQL and SQL functions and asserts that each definition
is rejected with `too_many_columns`.

The modified Cloudberry 16.9 backend and PL/pgSQL module built successfully.
I ran the two oversized `CREATE FUNCTION` cases under `SET ROLE fnuser` in the
single-user backend; both exceptions were caught and `pg_proc` contained no
created function afterward. The standard socket-based pg_regress harness was
not run in this environment.

The source and regression changes are committed locally and have not been
pushed. A `git format-patch` artifact is saved beside this report.
