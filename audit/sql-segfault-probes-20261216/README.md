# SQL crash probes (2026-12-16)

## Encoding conversion boundary matrix

Ran `conversion-edge-matrix.sql` against the existing local one-segment
Cloudberry cluster (`3.0.0-devel+dev.9243.g3a1ba4e1fd1`, assert build). It
attempted 272,640 `convert_from(bytea, encoding)` calls: every individual byte
for all 41 server encodings, plus every two-byte sequence with a high-bit lead
byte for `EUC_CN`, `EUC_TW`, `EUC_JIS_2004`, `MULE_INTERNAL`, `GBK`, `UHC`,
`GB18030`, and `JOHAB`. Per-input conversion errors were caught; the block
completed and the same session returned `42` afterward. No SQL-reachable crash
was observed. This is a negative probe, not a finding.

## Datetime and numeric formatting

Ran `datetime-number-format-fuzz.sql` on the same assert build. It made 20,000
calls across `to_timestamp`, `to_date`, `to_number`, and timestamp `to_char`,
using deterministic combinations of valid and malformed format tokens and
inputs. Expected SQL errors were caught; the block completed and the same
session returned `42`. No SQL-reachable crash was observed. This is a negative
probe, not a finding.

## Date/time/interval text input

Ran `datetime-input-fuzz.sql` on the same assert build. It made 18,000 casts
across `date`, `time`, `timetz`, `timestamp`, `timestamptz`, and `interval`,
using deterministic combinations of date fields, timezone names and offsets,
interval syntax, long numbers, punctuation, and multibyte text. Expected input
errors were caught; the block completed and the same session returned `42`.
No SQL-reachable crash was observed. This is a negative probe, not a finding.

## CDB correlated aggregate pull-up with deep joins

Source review found that `ProcessSubqueryToJoin_walker()` and
`RemoveInnerJoinQuals_walker()` recurse without local stack-depth checks. A
correlated aggregate query with 100 and 300 inner joins completed planning.
The 600-join GPORCA plan was canceled after prolonged join-order search. A
600-join run with GPORCA disabled ended with the backend terminated by signal
9; the postmaster recovered and subsequent coordinator and segment queries
returned normally. No SIGSEGV or backtrace was recorded. This is a resource
kill/inconclusive probe, not a finding; it is excluded from the target count.

## JSONPath text parser

Ran `jsonpath-text-parser-fuzz.sql` on the same assert build. It attempted
5,000 deterministic malformed/valid token combinations plus a 3,000-level
parenthesized path. Expected parse errors were caught; the block completed and
the same session returned `42`. No SQL-reachable crash was observed. This is a
negative probe, not a finding.
