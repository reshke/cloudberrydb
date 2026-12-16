\set ON_ERROR_STOP on
-- Exercise headline token-list and selector boundaries with empty text,
-- stopwords, punctuation, phrases, negation, and fragments.
WITH texts(txt) AS (
    VALUES ('') ,
           ('   '),
           ('!!! ???'),
           ('a the an of to'),
           ('foo'),
           ('foo bar foo baz'),
           ('<p>foo</p> &amp; bar'),
           (repeat('foo bar ', 64))
), queries(q) AS (
    VALUES (''::tsquery),
           ('foo'::tsquery),
           ('the'::tsquery),
           ('foo & bar'::tsquery),
           ('foo <-> bar'::tsquery),
           ('(foo <-> bar) | foo'::tsquery),
           ('foo & !bar'::tsquery),
           ('!foo'::tsquery),
           ('foo:*'::tsquery)
), options(opt) AS (
    VALUES (''::text),
           ('HighlightAll=true'),
           ('MaxFragments=1, MinWords=1, MaxWords=2'),
           ('MaxFragments=8, MinWords=1, MaxWords=8'),
           ('ShortWord=0, MinWords=1, MaxWords=2147483647')
)
SELECT count(*) AS cases,
       sum(length(ts_headline('english', texts.txt, queries.q, options.opt))) AS output_bytes
FROM texts CROSS JOIN queries CROSS JOIN options;

-- JSONB headline follows the same parser path while transforming string values.
SELECT length(ts_headline('english', '{"a":"foo bar", "b":["the", "foo"]}'::jsonb,
                          'foo <-> bar'::tsquery, 'MaxFragments=2, MinWords=1, MaxWords=8')::text);

-- Empty input and no matching terms still traverse fragment fallback logic.
SELECT ts_headline('english', ''::text, 'foo'::tsquery,
                   'HighlightAll=true, MaxFragments=4');
