# ShareInputScan local error-unwind probe

This is a negative probe of the local `ShareInputScan` path in
`src/backend/executor/nodeShareInputScan.c`.

The utility-mode scratch server reported `optimizer = on`, but its plan had one
slice and used the PostgreSQL query optimizer. `EXPLAIN` for the repeated
materialized CTE produced two local `Shared Scan` nodes. The SQL below ran 200
SPI statements that materialized the shared CTE, raised `division_by_zero`
during aggregate evaluation, caught that error in a PL/pgSQL exception block,
and then returned `42` in the same backend.

The probe completed with `DO` and `42`; there was no connection loss or
observed backend termination. It exercises local shared-tuplestore cleanup
after a caught statement error. Because the server had one slice and
`cross_slice = false`, it does not exercise the cross-slice lease references
or `ResourceReleaseCallback` path and is not evidence about that path.

Files:

* `repro.sql` — SQL submitted to the server.
* `explain.out` — plan showing the local shared scans.
* `result.out` — client output from the 200-iteration error-unwind probe.
