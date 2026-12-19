# AO columnless scan probe

The query in `zero-column.sql` creates a zero-attribute AOCO table, inserts one
row, then selects `count(*)`. On the assert-enabled local utility server, the
backend terminated with signal 6 (SIGABRT) at the assertion
`num_proj_atts > 0` in `GetAOCSSSegFilesTotalsWithProj()` (`aocssegfiles.c:527`).
The coordinator restarted and recovered. The captured server log is in
`server.csv`; the stack enters from the planner. This is an assertion failure,
not a SIGSEGV, and is not counted toward the SQL-segfault goal. In a release
build that assertion is compiled out; the helper's zero-iteration projection
loop does not itself dereference an element, so the evidence does not establish
an invalid access in the release build.

The follow-up in `dropped-column-bitmap.sql` tests the nearby no-live-column
case. A constant-only index remains after dropping the table's only column;
with sequential scans disabled, the plan uses `Bitmap Heap Scan` and
`Bitmap Index Scan`, returns 100, and the backend returns 42 afterward. No
SIGSEGV was observed.
