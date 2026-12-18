CREATE TEXT SEARCH DICTIONARY public.fts_cycle (
    TEMPLATE = pg_catalog.thesaurus,
    DictFile = thesaurus_sample,
    Dictionary = pg_catalog.simple
);
ALTER TEXT SEARCH DICTIONARY public.fts_cycle (Dictionary = fts_cycle);
