-- The duplicate QI_VALs make get_docrep()'s int16 nitem look suspect, but
-- ts_rank_cd allocates its much larger QueryRepresentation first. This query
-- reaches that allocator guard before get_docrep().
SELECT ts_rank_cd(
    to_tsvector('simple', 'a'),
    to_tsquery('simple',
        array_to_string(array_fill('a'::text, ARRAY[32769]), ' | ')));
SELECT 42;
