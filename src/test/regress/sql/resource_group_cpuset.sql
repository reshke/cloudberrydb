--
-- Test: cpuset cannot be specified when group is disabled.
--

-- start_ignore
DROP RESOURCE GROUP resource_group1;
-- end_ignore

CREATE RESOURCE GROUP resource_group1 WITH (cpuset='0');

-- An oversized coordinator cpuset used to overrun the stack buffer in
-- checkCpuSetByRole before the length was validated.
DO $test$
DECLARE
	cpuset text := repeat('0', 1024) || ';0';
BEGIN
	BEGIN
		EXECUTE format('CREATE RESOURCE GROUP resource_group1 WITH (cpuset=%L)', cpuset);
		RAISE EXCEPTION 'expected an error for an oversized cpuset';
	EXCEPTION
		WHEN invalid_parameter_value THEN
			IF SQLERRM NOT LIKE 'the length of cpuset reached the upper limit%' THEN
				RAISE;
			END IF;
	END;
END
$test$;

CREATE RESOURCE GROUP resource_group1 WITH (cpu_max_percent=5);
ALTER RESOURCE GROUP resource_group1 SET cpuset '0';

DROP RESOURCE GROUP resource_group1;
