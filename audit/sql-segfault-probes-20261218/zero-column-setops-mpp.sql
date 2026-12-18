-- Run as an ordinary role with CREATE on the current schema.
DROP TABLE IF EXISTS sqlseg_zero_target_mpp;
CREATE TABLE sqlseg_zero_target_mpp () DISTRIBUTED RANDOMLY;
INSERT INTO sqlseg_zero_target_mpp DEFAULT VALUES;
INSERT INTO sqlseg_zero_target_mpp DEFAULT VALUES;

SELECT gp_segment_id FROM sqlseg_zero_target_mpp;
SELECT FROM sqlseg_zero_target_mpp
UNION ALL
SELECT FROM sqlseg_zero_target_mpp;
SELECT FROM sqlseg_zero_target_mpp
INTERSECT
SELECT FROM sqlseg_zero_target_mpp;
SELECT FROM sqlseg_zero_target_mpp
EXCEPT
SELECT FROM sqlseg_zero_target_mpp;
SELECT 42;
DROP TABLE sqlseg_zero_target_mpp;
