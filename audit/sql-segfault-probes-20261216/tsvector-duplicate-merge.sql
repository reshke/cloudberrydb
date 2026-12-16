\set ON_ERROR_STOP on
WITH duplicate_entries AS
(
    SELECT string_agg(
               chr(39) || 'same' || chr(39) || ':' ||
               (SELECT string_agg(((i * 32 + j) % 2047 + 1)::text, ',')
                  FROM generate_series(1, 32) AS positions(j)),
               ' ') AS input
    FROM generate_series(1, 1000) AS entries(i)
),
parsed AS
(
    SELECT input::tsvector AS value
    FROM duplicate_entries
)
SELECT value::text,
       pg_column_size(value)
FROM parsed;

SELECT 42;
