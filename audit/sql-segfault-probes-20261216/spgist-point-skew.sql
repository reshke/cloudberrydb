\set ON_ERROR_STOP on
CREATE SCHEMA spgist_core_probe_20261216;
CREATE TABLE spgist_core_probe_20261216.points (id int, p point)
    DISTRIBUTED BY (id);
INSERT INTO spgist_core_probe_20261216.points
SELECT i,
       CASE
           WHEN i % 11 = 0 THEN point(0, 0)
           WHEN i % 11 = 1 THEN point(1e300, -1e300)
           WHEN i % 11 = 2 THEN point((i % 3) * 1e300, (i % 7) * -1e300)
           WHEN i % 997 = 0 THEN NULL
           ELSE point((i % 1024)::float8 - 500,
                      (i % 997)::float8 - 500)
       END
FROM generate_series(1, 40000) AS i;

CREATE INDEX points_quad_spgist
    ON spgist_core_probe_20261216.points USING spgist (p quad_point_ops);
CREATE INDEX points_kd_spgist
    ON spgist_core_probe_20261216.points USING spgist (p kd_point_ops);
SET enable_seqscan = off;
SET optimizer = off;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM spgist_core_probe_20261216.points
WHERE p <@ box(point(-1000, -1000), point(1000, 1000));
SELECT count(*) FROM spgist_core_probe_20261216.points
WHERE p <@ box(point(-1000, -1000), point(1000, 1000));
DROP INDEX spgist_core_probe_20261216.points_kd_spgist;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM spgist_core_probe_20261216.points
WHERE p <@ box(point(-1000, -1000), point(1000, 1000));
SELECT count(*) FROM spgist_core_probe_20261216.points
WHERE p <@ box(point(-1000, -1000), point(1000, 1000));
CREATE INDEX points_kd_spgist
    ON spgist_core_probe_20261216.points USING spgist (p kd_point_ops);
EXPLAIN (COSTS OFF)
SELECT p FROM spgist_core_probe_20261216.points
WHERE p IS NOT NULL ORDER BY p <-> point(0, 0) LIMIT 100;
SELECT count(*) FROM (
    SELECT p FROM spgist_core_probe_20261216.points
    WHERE p IS NOT NULL ORDER BY p <-> point(0, 0) LIMIT 100
) AS nearest;
DELETE FROM spgist_core_probe_20261216.points WHERE id % 3 = 0;
VACUUM (ANALYZE) spgist_core_probe_20261216.points;
REINDEX TABLE spgist_core_probe_20261216.points;
SELECT 42;
DROP SCHEMA spgist_core_probe_20261216 CASCADE;
