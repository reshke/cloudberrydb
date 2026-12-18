BEGIN;
SET LOCAL optimizer = off;
SET LOCAL gp_enable_ao_indexscan = on;
SET LOCAL enable_seqscan = off;
SET LOCAL enable_bitmapscan = off;
SET LOCAL enable_indexscan = on;
SET LOCAL enable_indexonlyscan = off;
SET LOCAL seq_page_cost = 1000000;
SET LOCAL random_page_cost = 0.1;

CREATE TABLE ao_memtuple_slot_src (id int, k int)
  WITH (appendonly=true, orientation=row, compresstype=none)
  DISTRIBUTED BY (id);
INSERT INTO ao_memtuple_slot_src
  SELECT 1, g FROM generate_series(100, 199) AS g;
ALTER TABLE ao_memtuple_slot_src ADD COLUMN extra text;
INSERT INTO ao_memtuple_slot_src (id, k, extra) VALUES (1, 1, 'wide');
CREATE INDEX ao_memtuple_slot_src_k_idx ON ao_memtuple_slot_src (k);

CREATE TABLE ao_memtuple_slot_dst (id int, k int, extra text)
  WITH (appendonly=true, orientation=row, compresstype=none)
  DISTRIBUTED BY (id);
ANALYZE ao_memtuple_slot_src;

EXPLAIN (COSTS OFF)
  INSERT INTO ao_memtuple_slot_dst
  SELECT * FROM ao_memtuple_slot_src WHERE k BETWEEN 1 AND 100;
INSERT INTO ao_memtuple_slot_dst
  SELECT * FROM ao_memtuple_slot_src WHERE k BETWEEN 1 AND 100;
SELECT count(*) AS row_count, min(k) AS min_k, max(k) AS max_k,
       count(*) FILTER (WHERE extra IS NULL) AS null_extras
  FROM ao_memtuple_slot_dst;

ROLLBACK;
