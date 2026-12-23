# COPY FROM with no QD-side fields

## Reproducer

On a multi-segment Cloudberry cluster, this SQL aborts the coordinator in a
build with assertions enabled:

```sql
CREATE TEMP TABLE copy_random_zero_qd_fields(v text) DISTRIBUTED RANDOMLY;
COPY (SELECT repeat('a', 8192)) TO '/tmp/copy_random_zero_qd_fields.csv' CSV;
COPY copy_random_zero_qd_fields FROM '/tmp/copy_random_zero_qd_fields.csv' CSV;
```

Random distribution makes `first_qe_processed_field` zero, so the QD stops
before parsing any field. Both text and CSV parsers then decrement the output
pointer while it still points at the beginning of `attribute_buf`; the
assertion reads one byte before the allocation.

## Observed output

The previously captured CSV run reported:

```text
FATAL:  Unexpected internal error (assert.c:46)
DETAIL:  ("*output_ptr == '\0'", File: "copyfromparse.c", Line: 2232)
CONTEXT:  COPY copyfrom_random_8k, line 1: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa..."
```

This is a SQL-triggered assertion abort and out-of-bounds read in an
assert-enabled build. It has not been counted as a SIGSEGV finding.
