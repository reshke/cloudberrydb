\set ON_ERROR_STOP off
SET ROLE sqlseg_plan_uaf_probe;
SET search_path = sqlseg_plan_uaf_probe, pg_catalog;
SELECT current_user, rolsuper FROM pg_roles WHERE rolname = current_user;
SET statement_timeout = '30s';
CREATE OR REPLACE FUNCTION release_victim(victim_name text) RETURNS void
LANGUAGE plpgsql VOLATILE AS $$
DECLARE i integer;
BEGIN
  EXECUTE 'DEALLOCATE ' || quote_ident(victim_name);
  FOR i IN 1..300 LOOP
    EXECUTE 'PREPARE churn AS SELECT ' || i::text;
    EXECUTE 'DEALLOCATE churn';
  END LOOP;
END
$$;
CREATE OR REPLACE FUNCTION kill_stmt(victim_name text) RETURNS integer
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  PERFORM release_victim(victim_name);
  RETURN 9;
END
$$;
PREPARE victim_1 AS SELECT kill_stmt('victim_1');
EXECUTE victim_1;
PREPARE victim_2 AS SELECT kill_stmt('victim_2');
EXECUTE victim_2;
PREPARE victim_3 AS SELECT kill_stmt('victim_3');
EXECUTE victim_3;
PREPARE victim_4 AS SELECT kill_stmt('victim_4');
EXECUTE victim_4;
PREPARE victim_5 AS SELECT kill_stmt('victim_5');
EXECUTE victim_5;
PREPARE victim_6 AS SELECT kill_stmt('victim_6');
EXECUTE victim_6;
SELECT 42;
DROP FUNCTION kill_stmt(text);
DROP FUNCTION release_victim(text);
