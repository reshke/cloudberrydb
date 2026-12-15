-- Run once before starting the concurrent sessions.
CREATE EXTENSION IF NOT EXISTS gp_inject_fault;
CREATE DIRECTORY TABLE dt_probe;
COPY BINARY dt_probe FROM '/tmp/cb-dirtable-race-small.bin' 'payload.bin';

-- Prepare /tmp/cb-dirtable-race-large.bin as a 64 MiB file before starting.
-- Session 3 (controller):
SELECT gp_inject_fault('directory_table_copy_after_open', 'suspend', 1);
SELECT gp_inject_fault('directory_table_read_after_size', 'suspend', 1);

-- Session 1 (writer): start this; it pauses after opening the replacement.
BEGIN;
COPY BINARY dt_probe FROM '/tmp/cb-dirtable-race-large.bin' 'payload.bin';
COMMIT;

-- Session 3: wait until the writer reaches its pause.
SELECT gp_wait_until_triggered_fault('directory_table_copy_after_open', 1, -1);

-- Session 2 (reader): start this; it pauses after measuring size 0.
SELECT octet_length(content) FROM directory_table('dt_probe');

-- Session 3: wait for the reader, then resume the writer.
SELECT gp_wait_until_triggered_fault('directory_table_read_after_size', 1, -1);
SELECT gp_inject_fault('directory_table_copy_after_open', 'resume', -1);

-- Wait for session 1 to finish COPY and COMMIT, then resume the reader.
SELECT gp_inject_fault('directory_table_read_after_size', 'resume', -1);

-- The fixed build returns 0 for the reader and this succeeds. The unfixed
-- build terminates the reader backend while forming the result tuple.
SELECT 42;
