--
-- Tests for functions providing information about partitions
--
SELECT * FROM pg_partition_tree(NULL);
SELECT * FROM pg_partition_tree(0);
SELECT * FROM pg_partition_ancestors(NULL);
SELECT * FROM pg_partition_ancestors(0);
SELECT pg_partition_root(NULL);
SELECT pg_partition_root(0);

-- Test table partition trees
CREATE TABLE ptif_test (a int, b int) PARTITION BY range (a);
CREATE TABLE ptif_test0 PARTITION OF ptif_test
  FOR VALUES FROM (minvalue) TO (0) PARTITION BY list (b);
CREATE TABLE ptif_test01 PARTITION OF ptif_test0 FOR VALUES IN (1);
CREATE TABLE ptif_test1 PARTITION OF ptif_test
  FOR VALUES FROM (0) TO (100) PARTITION BY list (b);
CREATE TABLE ptif_test11 PARTITION OF ptif_test1 FOR VALUES IN (1);
CREATE TABLE ptif_test2 PARTITION OF ptif_test
  FOR VALUES FROM (100) TO (200);
-- This partitioned table should remain with no partitions.
CREATE TABLE ptif_test3 PARTITION OF ptif_test
  FOR VALUES FROM (200) TO (maxvalue) PARTITION BY list (b);

-- Test pg_partition_root for tables
SELECT pg_partition_root('ptif_test');
SELECT pg_partition_root('ptif_test0');
SELECT pg_partition_root('ptif_test01');
SELECT pg_partition_root('ptif_test3');

-- Test index partition tree
CREATE INDEX ptif_test_index ON ONLY ptif_test (a);
CREATE INDEX ptif_test0_index ON ONLY ptif_test0 (a);
ALTER INDEX ptif_test_index ATTACH PARTITION ptif_test0_index;
CREATE INDEX ptif_test01_index ON ptif_test01 (a);
ALTER INDEX ptif_test0_index ATTACH PARTITION ptif_test01_index;
CREATE INDEX ptif_test1_index ON ONLY ptif_test1 (a);
ALTER INDEX ptif_test_index ATTACH PARTITION ptif_test1_index;
CREATE INDEX ptif_test11_index ON ptif_test11 (a);
ALTER INDEX ptif_test1_index ATTACH PARTITION ptif_test11_index;
CREATE INDEX ptif_test2_index ON ptif_test2 (a);
ALTER INDEX ptif_test_index ATTACH PARTITION ptif_test2_index;
CREATE INDEX ptif_test3_index ON ptif_test3 (a);
ALTER INDEX ptif_test_index ATTACH PARTITION ptif_test3_index;

-- Test pg_partition_root for indexes
SELECT pg_partition_root('ptif_test_index');
SELECT pg_partition_root('ptif_test0_index');
SELECT pg_partition_root('ptif_test01_index');
SELECT pg_partition_root('ptif_test3_index');

-- List all tables members of the tree
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test');
-- List tables from an intermediate level
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test0') p
  JOIN pg_class c ON (p.relid = c.oid);
-- List from leaf table
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test01') p
  JOIN pg_class c ON (p.relid = c.oid);
-- List from partitioned table with no partitions
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test3') p
  JOIN pg_class c ON (p.relid = c.oid);
-- List all ancestors of root and leaf tables
SELECT * FROM pg_partition_ancestors('ptif_test01');
SELECT * FROM pg_partition_ancestors('ptif_test');
-- List all members using pg_partition_root with leaf table reference
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree(pg_partition_root('ptif_test01')) p
  JOIN pg_class c ON (p.relid = c.oid);

-- List all indexes members of the tree
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test_index');
-- List indexes from an intermediate level
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test0_index') p
  JOIN pg_class c ON (p.relid = c.oid);
-- List from leaf index
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test01_index') p
  JOIN pg_class c ON (p.relid = c.oid);
-- List from partitioned index with no partitions
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_test3_index') p
  JOIN pg_class c ON (p.relid = c.oid);
-- List all members using pg_partition_root with leaf index reference
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree(pg_partition_root('ptif_test01_index')) p
  JOIN pg_class c ON (p.relid = c.oid);
-- List all ancestors of root and leaf indexes
SELECT * FROM pg_partition_ancestors('ptif_test01_index');
SELECT * FROM pg_partition_ancestors('ptif_test_index');

DROP TABLE ptif_test;

-- Table that is not part of any partition tree is not listed.
CREATE TABLE ptif_normal_table(a int);
SELECT relid, parentrelid, level, isleaf
  FROM pg_partition_tree('ptif_normal_table');
SELECT * FROM pg_partition_ancestors('ptif_normal_table');
SELECT pg_partition_root('ptif_normal_table');
DROP TABLE ptif_normal_table;

-- Various partitioning-related functions return empty/NULL if passed relations
-- of types that cannot be part of a partition tree; for example, views,
-- materialized views, legacy inheritance children or parents, etc.
CREATE VIEW ptif_test_view AS SELECT 1;
CREATE MATERIALIZED VIEW ptif_test_matview AS SELECT 1;
CREATE TABLE ptif_li_parent ();
CREATE TABLE ptif_li_child () INHERITS (ptif_li_parent);
SELECT * FROM pg_partition_tree('ptif_test_view');
SELECT * FROM pg_partition_tree('ptif_test_matview');
SELECT * FROM pg_partition_tree('ptif_li_parent');
SELECT * FROM pg_partition_tree('ptif_li_child');
SELECT * FROM pg_partition_ancestors('ptif_test_view');
SELECT * FROM pg_partition_ancestors('ptif_test_matview');
SELECT * FROM pg_partition_ancestors('ptif_li_parent');
SELECT * FROM pg_partition_ancestors('ptif_li_child');
SELECT pg_partition_root('ptif_test_view');
SELECT pg_partition_root('ptif_test_matview');
SELECT pg_partition_root('ptif_li_parent');
SELECT pg_partition_root('ptif_li_child');
DROP VIEW ptif_test_view;
DROP MATERIALIZED VIEW ptif_test_matview;
DROP TABLE ptif_li_parent, ptif_li_child;

-- Recursive partitioned-index validation must stop before exhausting stack.
CREATE SCHEMA partition_index_stack;
DO $$
DECLARE
	i int;
BEGIN
	PERFORM set_config('client_min_messages', 'warning', true);
	EXECUTE 'CREATE TABLE partition_index_stack.t0 (a int) PARTITION BY RANGE (a)';
	FOR i IN 1..1001 LOOP
		IF i <= 1000 THEN
			EXECUTE format('CREATE TABLE partition_index_stack.t%s PARTITION OF partition_index_stack.t%s FOR VALUES FROM (0) TO (1) PARTITION BY RANGE (a)', i, i - 1);
		ELSE
			EXECUTE format('CREATE TABLE partition_index_stack.t%s PARTITION OF partition_index_stack.t%s FOR VALUES FROM (0) TO (1)', i, i - 1);
		END IF;
	END LOOP;
	FOR i IN 0..1000 LOOP
		EXECUTE format('CREATE INDEX i%s ON ONLY partition_index_stack.t%s (a)', i, i);
	END LOOP;
	EXECUTE 'CREATE INDEX i1001 ON partition_index_stack.t1001 (a)';

	PERFORM set_config('max_stack_depth', '100kB', true);
	FOR i IN 0..1000 LOOP
		EXECUTE format('ALTER INDEX partition_index_stack.i%s ATTACH PARTITION partition_index_stack.i%s', i, i + 1);
	END LOOP;
END
$$;
DROP SCHEMA partition_index_stack;

-- Recursive default-partition constraint validation must stop before
-- exhausting the backend stack.
CREATE SCHEMA partition_attach_stack;
CREATE TABLE partition_attach_stack.t0 (a int) PARTITION BY RANGE (a);
CREATE TABLE partition_attach_stack.existing PARTITION OF partition_attach_stack.t0
  FOR VALUES FROM (10) TO (11);
DO $setup$
DECLARE
	i int;
BEGIN
	FOR i IN 1..2000 LOOP
		IF i < 2000 THEN
			EXECUTE format(
				'CREATE TABLE partition_attach_stack.t%s '
				'PARTITION OF partition_attach_stack.t%s DEFAULT '
				'PARTITION BY RANGE (a)', i, i - 1);
		ELSE
			EXECUTE format(
				'CREATE TABLE partition_attach_stack.t%s '
				'PARTITION OF partition_attach_stack.t%s DEFAULT', i, i - 1);
		END IF;
	END LOOP;
END
$setup$;
CREATE TABLE partition_attach_stack.to_attach (a int);
SET client_min_messages = error;
SET max_stack_depth = '100kB';
DO $test$
BEGIN
	BEGIN
		EXECUTE 'ALTER TABLE partition_attach_stack.t0 ATTACH PARTITION partition_attach_stack.to_attach FOR VALUES FROM (3000) TO (3001)';
		RAISE EXCEPTION 'expected stack depth error while validating a default partition';
	EXCEPTION
		WHEN statement_too_complex THEN
			NULL;
	END;
END
$test$;
DO $test$
BEGIN
	BEGIN
		EXECUTE 'CREATE INDEX ON partition_attach_stack.t0 (a)';
		RAISE EXCEPTION 'expected stack depth error while creating an index on a deep partition tree';
	EXCEPTION
		WHEN statement_too_complex THEN
			NULL;
	END;
END
$test$;
RESET max_stack_depth;
DROP SCHEMA partition_attach_stack CASCADE;
RESET client_min_messages;
-- Recursive index creation must stop before exhausting the backend stack.
CREATE SCHEMA define_index_stack;
CREATE TABLE define_index_stack.t0 (a int) PARTITION BY RANGE (a);
DO $setup$
DECLARE
	i int;
BEGIN
	FOR i IN 1..2000 LOOP
		IF i < 2000 THEN
			EXECUTE format(
				'CREATE TABLE define_index_stack.t%s '
				'PARTITION OF define_index_stack.t%s DEFAULT '
				'PARTITION BY RANGE (a)', i, i - 1);
		ELSE
			EXECUTE format(
				'CREATE TABLE define_index_stack.t%s '
				'PARTITION OF define_index_stack.t%s DEFAULT', i, i - 1);
		END IF;
	END LOOP;
END
$setup$;
SET client_min_messages = error;
SET max_stack_depth = '100kB';
DO $test$
BEGIN
	BEGIN
		EXECUTE 'CREATE INDEX ON define_index_stack.t0 (a)';
		RAISE EXCEPTION 'expected stack depth error while creating an index on a deep partition tree';
	EXCEPTION
		WHEN statement_too_complex THEN
			NULL;
	END;
END
$test$;
RESET max_stack_depth;
DROP SCHEMA define_index_stack CASCADE;
RESET client_min_messages;
