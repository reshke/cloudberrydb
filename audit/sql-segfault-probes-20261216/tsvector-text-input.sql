\set ON_ERROR_STOP on
WITH inputs AS
(
    SELECT i,
           CASE i % 10
               WHEN 0 THEN ''
               WHEN 1 THEN 'plain' || i
               WHEN 2 THEN chr(39) || 'word' || i || chr(39)
               WHEN 3 THEN chr(39) || 'word' || i || chr(39) || ':1,2,2047,2048,32767,65535'
               WHEN 4 THEN chr(39) || 'a' || chr(92) || chr(39) || 'b' || chr(39) || ':1A,0B'
               WHEN 5 THEN chr(39) || repeat('x', i % 512) || chr(39) || ':' || (i % 2048)::text
               WHEN 6 THEN repeat(chr(92), i % 64) || chr(39) || 'x' || chr(39)
               WHEN 7 THEN chr(39) || chr((i % 255) + 1) || 'x' || chr(39) || ':1,1,2,2'
               WHEN 8 THEN chr(39) || 'x' || chr(39) || ':' || repeat('9,', i % 64) || '2047'
               ELSE chr(39) || 'x' || chr(39) || ' ' || chr(39) || 'y' || chr(39) || ':3C'
           END AS input
    FROM generate_series(1, 10000) AS g(i)
)
SELECT count(*) FILTER (WHERE pg_input_is_valid(input, 'tsvector')) AS valid_inputs,
       count(*) FILTER (WHERE NOT pg_input_is_valid(input, 'tsvector')) AS rejected_inputs
FROM inputs;

SELECT 42;
