-- Exercise the SQL-visible materialized text-splitting SRF with separator,
-- empty-field, NULL-marker, and multibyte-boundary variations.
SET optimizer = off;
SET work_mem = '64kB';
DROP ROLE IF EXISTS textprobe;
CREATE ROLE textprobe;
SET ROLE textprobe;

DO $f$
DECLARE
  i integer;
  input_text text;
  field_sep text;
  null_mark text;
  n bigint;
BEGIN
  FOR i IN 1..1200 LOOP
    CASE i % 8
      WHEN 0 THEN
        input_text := repeat('a,β,,c,', i % 257) || 'tail';
        field_sep := ',';
      WHEN 1 THEN
        input_text := repeat('🦄x🦄', i % 257) || 'end';
        field_sep := '🦄';
      WHEN 2 THEN
        input_text := repeat('aaaaab', i % 257) || 'tail';
        field_sep := 'aa';
      WHEN 3 THEN
        input_text := repeat(chr(1) || 'ab' || chr(1), i % 257) || 'z';
        field_sep := chr(1);
      WHEN 4 THEN
        input_text := repeat('x' || chr(769) || 'y', i % 257);
        field_sep := chr(769);
      WHEN 5 THEN
        input_text := repeat('abcd', i % 257);
        field_sep := repeat('abcd', (i % 5) + 1);
      WHEN 6 THEN
        input_text := repeat('💾🇷🇺', i % 257);
        field_sep := NULL;
      ELSE
        input_text := repeat('::', i % 257);
        field_sep := '';
    END CASE;

    IF i % 17 = 0 THEN
      input_text := NULL;
    END IF;
    IF i % 4 = 0 THEN
      null_mark := '';
    ELSIF i % 4 = 1 THEN
      null_mark := 'a';
    ELSIF i % 4 = 2 THEN
      null_mark := '💾';
    ELSE
      null_mark := NULL;
    END IF;

    SELECT count(*) INTO n
      FROM string_to_table(input_text, field_sep, null_mark) AS t(v);
    PERFORM string_to_array(input_text, field_sep, null_mark);
  END LOOP;
END
$f$;

DO $f$
DECLARE i integer; n bigint;
BEGIN
  FOR i IN 1..10 LOOP
    SELECT count(*) INTO n
      FROM string_to_table(repeat('x,', 100000) || 'end', ',', 'missing') AS t(v);
  END LOOP;
END
$f$;

RESET ROLE;
DROP ROLE textprobe;
SELECT 42;
