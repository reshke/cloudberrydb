CREATE TABLE ao_zero_probe () WITH (appendoptimized=true, orientation=column);
INSERT INTO ao_zero_probe DEFAULT VALUES;
SELECT count(*) FROM ao_zero_probe;
