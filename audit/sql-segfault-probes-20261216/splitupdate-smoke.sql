-- Transactional smoke probe for SplitUpdate junk-attribute mapping.
-- Run against the two-segment assert build; all objects are rolled back.
BEGIN;

SET optimizer = off;

CREATE TABLE audit_splitupdate_heap_20261217
    (id int, grp int, payload text) DISTRIBUTED BY (id);
INSERT INTO audit_splitupdate_heap_20261217
    SELECT i, i % 3, i::text FROM generate_series(1, 20) AS i;
UPDATE audit_splitupdate_heap_20261217
    SET id = id + 100 WHERE id BETWEEN 1 AND 10
    RETURNING id, grp, payload;
WITH src AS (
    SELECT id, grp FROM audit_splitupdate_heap_20261217
    WHERE id BETWEEN 101 AND 105
)
UPDATE audit_splitupdate_heap_20261217 AS t
    SET id = src.id + 1000 FROM src WHERE t.id = src.id
    RETURNING t.id, t.grp;

CREATE TABLE audit_splitupdate_ao_20261217
    (id int, grp int, payload text)
    WITH (appendonly = true, orientation = row) DISTRIBUTED BY (id);
INSERT INTO audit_splitupdate_ao_20261217
    SELECT i, i % 3, i::text FROM generate_series(1, 20) AS i;
UPDATE audit_splitupdate_ao_20261217
    SET id = id + 100 WHERE id BETWEEN 1 AND 10
    RETURNING id, grp, payload;

CREATE TABLE audit_splitupdate_aocs_20261217
    (id int, grp int, payload text)
    WITH (appendonly = true, orientation = column) DISTRIBUTED BY (id);
INSERT INTO audit_splitupdate_aocs_20261217
    SELECT i, i % 3, i::text FROM generate_series(1, 20) AS i;
UPDATE audit_splitupdate_aocs_20261217
    SET id = id + 100 WHERE id BETWEEN 1 AND 10
    RETURNING id, grp, payload;

SET optimizer = on;
CREATE TABLE audit_splitupdate_orca_20261217
    (id int, grp int, payload text) DISTRIBUTED BY (id);
INSERT INTO audit_splitupdate_orca_20261217
    SELECT i, i % 3, i::text FROM generate_series(1, 20) AS i;
UPDATE audit_splitupdate_orca_20261217
    SET id = id + 100 WHERE id BETWEEN 1 AND 10
    RETURNING id, grp, payload;

SELECT 42;
ROLLBACK;
