\set ON_ERROR_STOP on
WITH docs(d) AS (
    VALUES (''::tsvector),
           ('foo bar'::tsvector),
           ('''foo'':1A,2B,2047C ''bar'':1,2,2047'::tsvector),
           ((SELECT string_agg('w' || i::text || ':' || i::text, ' ' ORDER BY i)::tsvector
             FROM generate_series(1, 2047) AS g(i)))
), queries(q) AS (
    VALUES (''::tsquery),
           ('foo & bar'::tsquery),
           ('foo <-> bar'::tsquery),
           ('foo <16383> bar'::tsquery),
           ('w:*'::tsquery),
           ('w1 <2047> w2047'::tsquery),
           ('w:* & !missing'::tsquery),
           ('w1 | !missing'::tsquery)
), norms(n) AS (
    SELECT generate_series(0, 31)
)
SELECT count(*) AS cases,
       count(*) FILTER (WHERE ts_rank(docs.d, queries.q) IS NOT NULL) AS rank_results,
       count(*) FILTER (WHERE ts_rank_cd(ARRAY[0.1, 0.2, 0.4, 1.0]::real[],
                                         docs.d, queries.q, norms.n) IS NOT NULL) AS rank_cd_results,
       sum(ts_rank_cd(docs.d, queries.q, norms.n)) AS rank_cd_sum
FROM docs CROSS JOIN queries CROSS JOIN norms;

WITH doc AS (
    SELECT string_agg('w' || i::text || ':' || i::text, ' ' ORDER BY i)::tsvector AS d
    FROM generate_series(1, 2047) AS g(i)
), query AS (
    SELECT array_to_string(array_fill('w:*'::text, ARRAY[64]), ' | ')::tsquery AS q
)
SELECT ts_rank_cd(doc.d, query.q), ts_rank(doc.d, query.q)
FROM doc CROSS JOIN query;

SELECT 42;
