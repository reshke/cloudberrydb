\set ON_ERROR_STOP on
SET client_min_messages = warning;
CREATE SCHEMA rule_rewrite_chain_20261218;
DO $setup$
DECLARE i int;
BEGIN
  FOR i IN 1..6000 LOOP
    EXECUTE format('CREATE TABLE rule_rewrite_chain_20261218.t%s (v integer)', i);
  END LOOP;
  FOR i IN 1..5999 LOOP
    EXECUTE format(
      'CREATE RULE r%s AS ON INSERT TO rule_rewrite_chain_20261218.t%s DO INSTEAD INSERT INTO rule_rewrite_chain_20261218.t%s(v) VALUES (NEW.v)',
      i, i, i + 1);
  END LOOP;
END
$setup$;
INSERT INTO rule_rewrite_chain_20261218.t1 VALUES (42);
SELECT count(*) FROM rule_rewrite_chain_20261218.t6000 WHERE v = 42;
SELECT 42;
DROP SCHEMA rule_rewrite_chain_20261218 CASCADE;
