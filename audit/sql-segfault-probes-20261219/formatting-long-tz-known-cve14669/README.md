# Long timezone abbreviation crashes to_char (known CVE-2026-14669)

This is a confirmed SQL-triggered SIGSEGV in the pre-fix branch build
b79d42ea191. It is **not counted** toward the new-finding goal: PostgreSQL
already fixed and published the same issue as CVE-2026-14669 in commit
83f59e0ae73 ("Guard against overlength time zone abbreviations in to_char").
That fix has now been cherry-picked onto sql-segfault-search-next-30 as
a240da24ae2.

The session can set a POSIX-style timezone abbreviation through the USERSET
TimeZone GUC and call the built-in timestamp to_char function. Before the
fix, datetime_to_char_body() allocated fmt_len * DCH_MAX_ITEM_SIZ + 1
bytes (12 bytes per format character), while DCH_to_char() copied the
timezone abbreviation with strcpy. With a long abbreviation and a format
containing 1000 TZ items, the output overwrote the following FormatNode
array. The backend then SIGSEGV'd while processing the corrupted format nodes.

The original vulnerable run was on the local assert-enabled utility
coordinator, built from b79d42ea191; the session user was reshke, and
pg_settings reported TimeZone context user. The server log recorded
signal 11 for the exact SELECT in repro.sql. A 1-item and a 100-row probe
also logged "detected write past chunk end in ExprContext" but did not crash.

The saved symbolized stack identifies strcpy inside DCH_to_char, followed
by timestamptz_to_char. The source-line table in the installed debug binary
mapped the inlined strcpy to the format-node copy path; the overwrite that
corrupts those nodes occurs first in the timezone branch.

The new regression case is in src/test/regress/sql/horology.sql. On the
patched binary the same statement returns ERROR: time zone format value too
long, then the connection executes RESET TIME ZONE and remains healthy.
