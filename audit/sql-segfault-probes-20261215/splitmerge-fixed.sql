SET optimizer = off;
DROP TABLE IF EXISTS public.cb_splitmerge_t;
DROP TABLE IF EXISTS public.cb_splitmerge_s;
CREATE TABLE public.cb_splitmerge_t(id text, val text) DISTRIBUTED BY (id);
CREATE TABLE public.cb_splitmerge_s(id text, new_id text) DISTRIBUTED BY (id);
INSERT INTO public.cb_splitmerge_t VALUES ('old-key', 'old');
INSERT INTO public.cb_splitmerge_s VALUES ('old-key', 'x');
EXPLAIN (COSTS OFF)
MERGE INTO public.cb_splitmerge_t t
USING public.cb_splitmerge_s s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET id = repeat(s.new_id, 5000000), val = 'updated';
MERGE INTO public.cb_splitmerge_t t
USING public.cb_splitmerge_s s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET id = repeat(s.new_id, 5000000), val = 'updated';
SELECT count(*), min(length(id)), max(length(id)) FROM public.cb_splitmerge_t;
DROP TABLE public.cb_splitmerge_t;
DROP TABLE public.cb_splitmerge_s;
