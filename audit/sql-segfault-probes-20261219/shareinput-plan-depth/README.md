# Deep nested view plan walk

This is a negative follow-up for recursive plan walkers, including
`shareinput_walker()` in `src/backend/cdb/cdbmutate.c`.

On the assert-enabled local Cloudberry utility server, the repro created 3,000
views, each wrapping the previous view in `LIMIT 1`, then ran `EXPLAIN` with
the PostgreSQL optimizer. The postmaster recorded that the backend running the
`EXPLAIN` process was killed by signal 9. There was no signal 11, backtrace,
ASan report, or SQL-level `ERROR`; the postmaster shut down because
`restart_after_crash=off`. This is consistent with resource exhaustion and
does not establish a segmentation fault. The SQL is in `repro.sql`; the
relevant log and client output are in `server-output.txt`.

Earlier inventory already contains deep nested view and share-input plan
probes (including a 1,500-level plan that completed and 2,000-level stack
depth handling). This result is not an independent finding and is not counted.
