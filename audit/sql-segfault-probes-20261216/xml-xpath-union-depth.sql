\set ON_ERROR_STOP off
SET max_stack_depth = '100kB';
SELECT version();
SELECT cardinality(xpath(repeat('/r/a | ', 999) || '/r/a', '<r><a>x</a></r>'::xml)) AS union_terms_1000;
SELECT cardinality(xpath(repeat('/r/a | ', 1999) || '/r/a', '<r><a>x</a></r>'::xml)) AS union_terms_2000;
SELECT cardinality(xpath(repeat('/r/a | ', 3999) || '/r/a', '<r><a>x</a></r>'::xml)) AS union_terms_4000;
SELECT cardinality(xpath(repeat('/r/a | ', 7999) || '/r/a', '<r><a>x</a></r>'::xml)) AS union_terms_8000;
SELECT cardinality(xpath(repeat('/r/a | ', 11999) || '/r/a', '<r><a>x</a></r>'::xml)) AS union_terms_12000;
SELECT cardinality(xpath(repeat('/r/a | ', 15999) || '/r/a', '<r><a>x</a></r>'::xml)) AS union_terms_16000;
SELECT 42;
