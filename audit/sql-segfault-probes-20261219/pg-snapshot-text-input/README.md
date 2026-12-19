# `pg_snapshot` text input boundary probe

`probe.sql` sends 10,000 malformed and boundary strings through the public
`pg_snapshot` text input function, then parses one valid snapshot with 20,000
ordered in-progress transaction IDs to exercise `StringInfo` growth. Invalid
inputs raised catchable SQL errors; the valid value parsed, and the session
returned `SELECT 42`. No SIGSEGV or backend disconnect occurred.
