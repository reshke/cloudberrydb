SET ROLE sqlseg_hunt;
SET optimizer = 'on';
-- case 0
SELECT a.i, b.j, a.n / (abs(a.i) + 3), substring(a.t from 2 for 6) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 16;
-- case 1
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 3 ORDER BY 1 LIMIT 8;
-- case 2
SELECT DISTINCT ON ((a.j % 27)) (a.j % 27), a.t, round(a.n,2) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY (a.j % 27), a.t, a.i LIMIT 18;
-- case 3
SELECT a.i, rank() OVER (PARTITION BY (a.j % 5) ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 12 = 0 ORDER BY 1 LIMIT 3;
-- case 4
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY a.i LIMIT 29) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 5
(SELECT a.j AS x, upper(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 6
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i BETWEEN -28 AND 28 ORDER BY b.j LIMIT 2) x ON true WHERE a.i BETWEEN -28 AND 28 ORDER BY a.i LIMIT 20;
-- case 7
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 8
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 9
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -20 AND 20 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 10
SELECT a.i, b.j, a.n / (abs(a.i) + 2), substring(a.t from 2 for 6) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.t IS NULL ORDER BY 1,2 LIMIT 10;
-- case 11
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 2 ORDER BY 1 LIMIT 5;
-- case 12
SELECT DISTINCT ON (a.i) a.i, left(a.t,8), a.n + a.i FROM sqlseg_hunt.t a WHERE a.i BETWEEN -17 AND 17 ORDER BY a.i, left(a.t,8), a.i LIMIT 5;
-- case 13
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -12 AND 12 ORDER BY 1 LIMIT 2;
-- case 14
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 40) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 15
(SELECT (a.j % 15) AS x, left(a.t,9) AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -15 AND 15) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 6 = 0) ORDER BY 1 LIMIT 20;
-- case 16
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 17
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 18
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 19
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 20
SELECT a.i, b.j, a.n / (abs(a.i) + 4), lower(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i < a.j ORDER BY 1,2 LIMIT 10;
-- case 21
SELECT (a.j % 18), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY (a.j % 18) HAVING count(*) >= 0 ORDER BY 1 LIMIT 6;
-- case 22
SELECT DISTINCT ON ((a.j % 5)) (a.j % 5), upper(a.t), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY (a.j % 5), upper(a.t), a.i LIMIT 13;
-- case 23
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 2;
-- case 24
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 ORDER BY a.i LIMIT 39) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 25
(SELECT CASE WHEN a.b THEN a.i ELSE a.j END AS x, left(a.t,2) AS y FROM sqlseg_hunt.t a WHERE a.t IS NULL) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 26
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 27
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 28
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 15 = b.i % 16 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 29
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 30
SELECT a.i, b.j, round(a.n,2), substring(a.t from 2 for 6) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.i < a.j ORDER BY 1,2 LIMIT 5;
-- case 31
SELECT (a.j % 29), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY (a.j % 29) HAVING count(*) >= 1 ORDER BY 1 LIMIT 9;
-- case 32
SELECT DISTINCT ON ((a.j % 27)) (a.j % 27), substring(a.t from 2 for 6), a.n / (abs(a.i) + 4) FROM sqlseg_hunt.t a WHERE a.b ORDER BY (a.j % 27), substring(a.t from 2 for 6), a.i LIMIT 17;
-- case 33
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY left(a.t,8)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY 1 LIMIT 15;
-- case 34
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 7 = 0 ORDER BY a.i LIMIT 5) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 35
(SELECT CASE WHEN a.b THEN a.i ELSE a.j END AS x, left(a.t,6) AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 6 = 0) ORDER BY 1 LIMIT 20;
-- case 36
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 12 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 12 = 0 ORDER BY a.i LIMIT 20;
-- case 37
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 38
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 16 = b.j % 14 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 39
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 40
SELECT a.i, b.j, a.n + a.i, lower(a.t) FROM sqlseg_hunt.t a RIGHT JOIN sqlseg_hunt.t b ON a.j % 3 = b.i % 2 WHERE a.t IS NULL ORDER BY 1,2 LIMIT 1;
-- case 41
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 3 ORDER BY 1 LIMIT 11;
-- case 42
SELECT DISTINCT ON ((a.j % 24)) (a.j % 24), left(a.t,3), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.b ORDER BY (a.j % 24), left(a.t,3), a.i LIMIT 14;
-- case 43
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY a.t), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 ORDER BY 1 LIMIT 17;
-- case 44
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 17) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 45
(SELECT a.i AS x, upper(a.t) AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 46
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i BETWEEN -10 AND 10 ORDER BY b.j LIMIT 2) x ON true WHERE a.i BETWEEN -10 AND 10 ORDER BY a.i LIMIT 20;
-- case 47
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -3 AND 3 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 48
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 8 = b.i % 14 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 49
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'off';
-- case 50
SELECT a.i, b.j, a.n, lower(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j % 3 = b.i % 9 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 6;
-- case 51
SELECT (a.i % 15), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -15 AND 15 GROUP BY (a.i % 15) HAVING count(*) >= 3 ORDER BY 1 LIMIT 13;
-- case 52
SELECT DISTINCT ON ((a.i % 19)) (a.i % 19), lower(a.t), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY (a.i % 19), lower(a.t), a.i LIMIT 6;
-- case 53
SELECT a.i, rank() OVER (PARTITION BY (a.i % 10) ORDER BY a.t), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -10 AND 10 ORDER BY 1 LIMIT 3;
-- case 54
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 ORDER BY a.i LIMIT 44) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 55
(SELECT CASE WHEN a.b THEN a.i ELSE a.j END AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 3 = 0) ORDER BY 1 LIMIT 20;
-- case 56
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i BETWEEN -19 AND 19 ORDER BY b.j LIMIT 2) x ON true WHERE a.i BETWEEN -19 AND 19 ORDER BY a.i LIMIT 20;
-- case 57
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -5 AND 5 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 58
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 5 = b.j % 5 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 59
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -27 AND 27 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 60
SELECT a.i, b.j, a.n, upper(a.t) FROM sqlseg_hunt.t a RIGHT JOIN sqlseg_hunt.t b ON a.i % 3 = b.j % 5 WHERE a.t IS NULL ORDER BY 1,2 LIMIT 9;
-- case 61
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.j HAVING count(*) >= 3 ORDER BY 1 LIMIT 13;
-- case 62
SELECT DISTINCT ON ((a.j % 23)) (a.j % 23), a.t, a.n / (abs(a.i) + 4) FROM sqlseg_hunt.t a WHERE a.i % 7 = 0 ORDER BY (a.j % 23), a.t, a.i LIMIT 12;
-- case 63
SELECT a.i, rank() OVER (PARTITION BY (a.j % 16) ORDER BY left(a.t,9)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY 1 LIMIT 10;
-- case 64
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.i LIMIT 6) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 65
(SELECT (a.j % 29) AS x, left(a.t,6) AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 66
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 67
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 68
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 7 = b.j % 17 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 69
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 70
SELECT a.i, b.j, a.n + a.i, substring(a.t from 2 for 6) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j % 5 = b.i % 15 WHERE a.i % 6 = 0 ORDER BY 1,2 LIMIT 14;
-- case 71
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -27 AND 27 GROUP BY a.i HAVING count(*) >= 1 ORDER BY 1 LIMIT 7;
-- case 72
SELECT DISTINCT ON ((a.j % 28)) (a.j % 28), upper(a.t), a.n - a.j FROM sqlseg_hunt.t a WHERE a.i BETWEEN -28 AND 28 ORDER BY (a.j % 28), upper(a.t), a.i LIMIT 19;
-- case 73
SELECT a.i, rank() OVER (PARTITION BY (a.i % 14) ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 9;
-- case 74
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 8 = 0 ORDER BY a.i LIMIT 23) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 75
(SELECT a.j AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -17 AND 17) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 76
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i BETWEEN -18 AND 18 ORDER BY b.j LIMIT 2) x ON true WHERE a.i BETWEEN -18 AND 18 ORDER BY a.i LIMIT 20;
-- case 77
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i % 2 = 0 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 78
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 79
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -14 AND 14 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 80
SELECT a.i, b.j, a.n / (abs(a.i) + 3), substring(a.t from 2 for 6) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 10;
-- case 81
SELECT (a.i % 11), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY (a.i % 11) HAVING count(*) >= 2 ORDER BY 1 LIMIT 10;
-- case 82
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, substring(a.t from 2 for 6), a.n + a.i FROM sqlseg_hunt.t a WHERE a.i BETWEEN -3 AND 3 ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, substring(a.t from 2 for 6), a.i LIMIT 14;
-- case 83
SELECT a.i, rank() OVER (PARTITION BY (a.i % 26) ORDER BY left(a.t,5)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY 1 LIMIT 2;
-- case 84
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 9) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 85
(SELECT (a.j % 13) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 6 = 0) ORDER BY 1 LIMIT 20;
-- case 86
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 12 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 12 = 0 ORDER BY a.i LIMIT 20;
-- case 87
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 88
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 6 = b.i % 11 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 89
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 90
SELECT a.i, b.j, a.n / (abs(a.i) + 2), a.t FROM sqlseg_hunt.t a RIGHT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i % 3 = 0 ORDER BY 1,2 LIMIT 18;
-- case 91
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -17 AND 17 GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 2 ORDER BY 1 LIMIT 13;
-- case 92
SELECT DISTINCT ON (a.j) a.j, a.t, a.n FROM sqlseg_hunt.t a WHERE a.i BETWEEN -8 AND 8 ORDER BY a.j, a.t, a.i LIMIT 18;
-- case 93
SELECT a.i, rank() OVER (PARTITION BY (a.j % 27) ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 12 = 0 ORDER BY 1 LIMIT 14;
-- case 94
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i LIMIT 28) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 95
(SELECT a.j AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.i % 7 = 0) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 3 = 0) ORDER BY 1 LIMIT 20;
-- case 96
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 9 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 9 = 0 ORDER BY a.i LIMIT 20;
-- case 97
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 98
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 10 = b.j % 3 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 99
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'on';
-- case 100
SELECT a.i, b.j, a.n - a.j, left(a.t,4) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.i % 9 = 0 ORDER BY 1,2 LIMIT 19;
-- case 101
SELECT (a.i % 6), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY (a.i % 6) HAVING count(*) >= 2 ORDER BY 1 LIMIT 12;
-- case 102
SELECT DISTINCT ON (a.j) a.j, substring(a.t from 2 for 6), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.i % 11 = 0 ORDER BY a.j, substring(a.t from 2 for 6), a.i LIMIT 4;
-- case 103
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 9 = 0 ORDER BY 1 LIMIT 8;
-- case 104
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.i LIMIT 27) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 105
(SELECT (a.j % 22) AS x, lower(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 106
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 8 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 8 = 0 ORDER BY a.i LIMIT 20;
-- case 107
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 108
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 13 = b.j % 4 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 109
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 110
SELECT a.i, b.j, a.n + a.i, upper(a.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i % 10 = 0 ORDER BY 1,2 LIMIT 17;
-- case 111
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -29 AND 29 GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 1 ORDER BY 1 LIMIT 5;
-- case 112
SELECT DISTINCT ON (a.i) a.i, left(a.t,2), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i, left(a.t,2), a.i LIMIT 5;
-- case 113
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -3 AND 3 ORDER BY 1 LIMIT 17;
-- case 114
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 11 = 0 ORDER BY a.i LIMIT 35) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 115
(SELECT (a.j % 20) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.t IS NULL) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 6 = 0) ORDER BY 1 LIMIT 20;
-- case 116
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i < b.j ORDER BY b.j LIMIT 2) x ON true WHERE a.i < a.j ORDER BY a.i LIMIT 20;
-- case 117
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -5 AND 5 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 118
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 119
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 120
SELECT a.i, b.j, a.n, lower(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.t IS NULL ORDER BY 1,2 LIMIT 4;
-- case 121
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i HAVING count(*) >= 1 ORDER BY 1 LIMIT 4;
-- case 122
SELECT DISTINCT ON (a.j) a.j, lower(a.t), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -27 AND 27 ORDER BY a.j, lower(a.t), a.i LIMIT 8;
-- case 123
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY left(a.t,10)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 19;
-- case 124
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY a.i LIMIT 43) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 125
(SELECT a.i AS x, lower(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i % 11 = 0) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 2 = 0) ORDER BY 1 LIMIT 20;
-- case 126
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 127
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 128
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 129
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 130
SELECT a.i, b.j, a.n, upper(a.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 8 = b.j % 6 WHERE a.t IS NULL ORDER BY 1,2 LIMIT 15;
-- case 131
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.j HAVING count(*) >= 1 ORDER BY 1 LIMIT 4;
-- case 132
SELECT DISTINCT ON ((a.j % 14)) (a.j % 14), a.t, a.n / (abs(a.i) + 4) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY (a.j % 14), a.t, a.i LIMIT 4;
-- case 133
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 4;
-- case 134
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -17 AND 17 ORDER BY a.i LIMIT 41) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 135
(SELECT a.j AS x, upper(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 136
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 137
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 138
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 15 = b.j % 9 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 139
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 140
SELECT a.i, b.j, a.n, substring(a.t from 2 for 6) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j % 17 = b.i % 6 WHERE a.t IS NULL ORDER BY 1,2 LIMIT 17;
-- case 141
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i HAVING count(*) >= 1 ORDER BY 1 LIMIT 10;
-- case 142
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, a.t, a.n - a.j FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, a.t, a.i LIMIT 15;
-- case 143
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY a.t), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 14;
-- case 144
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY a.i LIMIT 19) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 145
(SELECT (a.j % 18) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 146
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 147
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 148
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 17 = b.j % 9 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 149
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -10 AND 10 GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'off';
-- case 150
SELECT a.i, b.j, a.n + a.i, left(a.t,2) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 18;
-- case 151
SELECT (a.i % 11), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i % 12 = 0 GROUP BY (a.i % 11) HAVING count(*) >= 2 ORDER BY 1 LIMIT 5;
-- case 152
SELECT DISTINCT ON ((a.i % 27)) (a.i % 27), a.t, a.n FROM sqlseg_hunt.t a WHERE a.i % 9 = 0 ORDER BY (a.i % 27), a.t, a.i LIMIT 12;
-- case 153
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 7;
-- case 154
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 ORDER BY a.i LIMIT 40) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 155
(SELECT (a.j % 10) AS x, left(a.t,6) AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 2 = 0) ORDER BY 1 LIMIT 20;
-- case 156
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 157
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 158
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 159
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i % 12 = 0 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 160
SELECT a.i, b.j, a.n - a.j, upper(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.i % 7 = b.j % 12 WHERE a.t IS NULL ORDER BY 1,2 LIMIT 17;
-- case 161
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 3 ORDER BY 1 LIMIT 4;
-- case 162
SELECT DISTINCT ON (a.j) a.j, substring(a.t from 2 for 6), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -21 AND 21 ORDER BY a.j, substring(a.t from 2 for 6), a.i LIMIT 15;
-- case 163
SELECT a.i, rank() OVER (PARTITION BY (a.j % 12) ORDER BY a.t), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 ORDER BY 1 LIMIT 18;
-- case 164
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 8) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 165
(SELECT a.i AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.t IS NULL) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 166
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i < b.j ORDER BY b.j LIMIT 2) x ON true WHERE a.i < a.j ORDER BY a.i LIMIT 20;
-- case 167
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 168
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 17 = b.i % 6 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 169
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 170
SELECT a.i, b.j, a.n + a.i, lower(a.t) FROM sqlseg_hunt.t a RIGHT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i BETWEEN -27 AND 27 ORDER BY 1,2 LIMIT 8;
-- case 171
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i % 3 = 0 GROUP BY a.j HAVING count(*) >= 3 ORDER BY 1 LIMIT 16;
-- case 172
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, lower(a.t), a.n / (abs(a.i) + 1) FROM sqlseg_hunt.t a WHERE a.i % 3 = 0 ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, lower(a.t), a.i LIMIT 15;
-- case 173
SELECT a.i, rank() OVER (PARTITION BY (a.i % 16) ORDER BY left(a.t,10)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -16 AND 16 ORDER BY 1 LIMIT 5;
-- case 174
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.i LIMIT 19) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 175
(SELECT CASE WHEN a.b THEN a.i ELSE a.j END AS x, upper(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -29 AND 29) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 2 = 0) ORDER BY 1 LIMIT 20;
-- case 176
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 177
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 178
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 179
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 180
SELECT a.i, b.j, round(a.n,2), a.t FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j % 9 = b.i % 14 WHERE a.i < a.j ORDER BY 1,2 LIMIT 19;
-- case 181
SELECT (a.i % 22), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY (a.i % 22) HAVING count(*) >= 2 ORDER BY 1 LIMIT 16;
-- case 182
SELECT DISTINCT ON ((a.i % 13)) (a.i % 13), lower(a.t), a.n / (abs(a.i) + 3) FROM sqlseg_hunt.t a WHERE a.i % 7 = 0 ORDER BY (a.i % 13), lower(a.t), a.i LIMIT 16;
-- case 183
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 15;
-- case 184
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i LIMIT 36) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 185
(SELECT (a.i % 14) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 3 = 0) ORDER BY 1 LIMIT 20;
-- case 186
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i BETWEEN -25 AND 25 ORDER BY b.j LIMIT 2) x ON true WHERE a.i BETWEEN -25 AND 25 ORDER BY a.i LIMIT 20;
-- case 187
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -23 AND 23 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 188
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 189
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 190
SELECT a.i, b.j, round(a.n,2), lower(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b ORDER BY 1,2 LIMIT 8;
-- case 191
SELECT (a.i % 24), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -24 AND 24 GROUP BY (a.i % 24) HAVING count(*) >= 0 ORDER BY 1 LIMIT 4;
-- case 192
SELECT DISTINCT ON (a.i) a.i, upper(a.t), a.n - a.j FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i, upper(a.t), a.i LIMIT 4;
-- case 193
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY 1 LIMIT 11;
-- case 194
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 10) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 195
(SELECT (a.i % 18) AS x, upper(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 196
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 197
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 198
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 199
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'on';
-- case 200
SELECT a.i, b.j, round(a.n,2), upper(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 12;
-- case 201
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i HAVING count(*) >= 1 ORDER BY 1 LIMIT 15;
-- case 202
SELECT DISTINCT ON (a.i) a.i, a.t, a.n + a.i FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY a.i, a.t, a.i LIMIT 4;
-- case 203
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY 1 LIMIT 11;
-- case 204
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -22 AND 22 ORDER BY a.i LIMIT 49) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 205
(SELECT a.j AS x, upper(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 6 = 0) ORDER BY 1 LIMIT 20;
-- case 206
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 207
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 208
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 209
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 210
SELECT a.i, b.j, a.n - a.j, left(a.t,5) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.i BETWEEN -5 AND 5 ORDER BY 1,2 LIMIT 1;
-- case 211
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i HAVING count(*) >= 3 ORDER BY 1 LIMIT 12;
-- case 212
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, left(a.t,4), a.n - a.j FROM sqlseg_hunt.t a WHERE a.i BETWEEN -15 AND 15 ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, left(a.t,4), a.i LIMIT 13;
-- case 213
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY left(a.t,9)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -10 AND 10 ORDER BY 1 LIMIT 9;
-- case 214
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.i LIMIT 48) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 215
(SELECT a.j AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 216
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 217
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 218
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 18 = b.i % 7 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 219
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -29 AND 29 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 220
SELECT a.i, b.j, round(a.n,2), a.t FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 5 = b.j % 17 WHERE a.b ORDER BY 1,2 LIMIT 5;
-- case 221
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 3 ORDER BY 1 LIMIT 19;
-- case 222
SELECT DISTINCT ON ((a.i % 10)) (a.i % 10), left(a.t,9), a.n - a.j FROM sqlseg_hunt.t a WHERE a.i % 12 = 0 ORDER BY (a.i % 10), left(a.t,9), a.i LIMIT 8;
-- case 223
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 13;
-- case 224
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 45) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 225
(SELECT (a.i % 18) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -18 AND 18) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 226
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i BETWEEN -21 AND 21 ORDER BY b.j LIMIT 2) x ON true WHERE a.i BETWEEN -21 AND 21 ORDER BY a.i LIMIT 20;
-- case 227
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 228
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 11 = b.i % 2 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 229
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 230
SELECT a.i, b.j, a.n / (abs(a.i) + 2), a.t FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j % 14 = b.i % 10 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 17;
-- case 231
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.j HAVING count(*) >= 1 ORDER BY 1 LIMIT 1;
-- case 232
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, substring(a.t from 2 for 6), a.n - a.j FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, substring(a.t from 2 for 6), a.i LIMIT 16;
-- case 233
SELECT a.i, rank() OVER (PARTITION BY (a.j % 3) ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY 1 LIMIT 11;
-- case 234
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -26 AND 26 ORDER BY a.i LIMIT 27) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 235
(SELECT a.j AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 236
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 237
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -18 AND 18 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 238
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 16 = b.j % 10 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 239
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 240
SELECT a.i, b.j, a.n, a.t FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.t IS NULL ORDER BY 1,2 LIMIT 1;
-- case 241
SELECT (a.i % 8), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY (a.i % 8) HAVING count(*) >= 3 ORDER BY 1 LIMIT 12;
-- case 242
SELECT DISTINCT ON (a.i) a.i, substring(a.t from 2 for 6), a.n + a.i FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i, substring(a.t from 2 for 6), a.i LIMIT 6;
-- case 243
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY left(a.t,9)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -9 AND 9 ORDER BY 1 LIMIT 10;
-- case 244
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -10 AND 10 ORDER BY a.i LIMIT 8) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 245
(SELECT a.j AS x, left(a.t,7) AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -23 AND 23) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 246
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i < b.j ORDER BY b.j LIMIT 2) x ON true WHERE a.i < a.j ORDER BY a.i LIMIT 20;
-- case 247
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 248
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 2 = b.j % 13 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 249
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'off';
-- case 250
SELECT a.i, b.j, round(a.n,2), a.t FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i % 11 = 0 ORDER BY 1,2 LIMIT 2;
-- case 251
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -21 AND 21 GROUP BY a.i HAVING count(*) >= 0 ORDER BY 1 LIMIT 16;
-- case 252
SELECT DISTINCT ON ((a.j % 8)) (a.j % 8), a.t, a.n / (abs(a.i) + 3) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY (a.j % 8), a.t, a.i LIMIT 13;
-- case 253
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY left(a.t,2)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY 1 LIMIT 1;
-- case 254
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -23 AND 23 ORDER BY a.i LIMIT 27) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 255
(SELECT (a.i % 12) AS x, left(a.t,3) AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 256
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 257
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -15 AND 15 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 258
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 259
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 260
SELECT a.i, b.j, a.n - a.j, a.t FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i < a.j ORDER BY 1,2 LIMIT 12;
-- case 261
SELECT (a.j % 25), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -25 AND 25 GROUP BY (a.j % 25) HAVING count(*) >= 3 ORDER BY 1 LIMIT 3;
-- case 262
SELECT DISTINCT ON ((a.i % 24)) (a.i % 24), left(a.t,4), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY (a.i % 24), left(a.t,4), a.i LIMIT 5;
-- case 263
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 7;
-- case 264
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 9 = 0 ORDER BY a.i LIMIT 37) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 265
(SELECT a.j AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 266
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 6 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 6 = 0 ORDER BY a.i LIMIT 20;
-- case 267
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 268
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 12 = b.i % 3 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 269
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 270
SELECT a.i, b.j, a.n - a.j, substring(a.t from 2 for 6) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.t IS NULL ORDER BY 1,2 LIMIT 13;
-- case 271
SELECT (a.i % 25), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY (a.i % 25) HAVING count(*) >= 0 ORDER BY 1 LIMIT 1;
-- case 272
SELECT DISTINCT ON (a.i) a.i, lower(a.t), a.n + a.i FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i, lower(a.t), a.i LIMIT 2;
-- case 273
SELECT a.i, rank() OVER (PARTITION BY (a.j % 25) ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 7 = 0 ORDER BY 1 LIMIT 6;
-- case 274
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i LIMIT 27) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 275
(SELECT CASE WHEN a.b THEN a.i ELSE a.j END AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -5 AND 5) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 276
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 277
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 278
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 279
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 280
SELECT a.i, b.j, a.n - a.j, substring(a.t from 2 for 6) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 1;
-- case 281
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i % 8 = 0 GROUP BY a.j HAVING count(*) >= 2 ORDER BY 1 LIMIT 18;
-- case 282
SELECT DISTINCT ON (a.j) a.j, upper(a.t), a.n + a.i FROM sqlseg_hunt.t a WHERE a.i BETWEEN -16 AND 16 ORDER BY a.j, upper(a.t), a.i LIMIT 14;
-- case 283
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -14 AND 14 ORDER BY 1 LIMIT 15;
-- case 284
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -28 AND 28 ORDER BY a.i LIMIT 42) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 285
(SELECT (a.i % 9) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 3 = 0) ORDER BY 1 LIMIT 20;
-- case 286
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 287
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 288
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 3 = b.j % 6 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 289
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 290
SELECT a.i, b.j, a.n / (abs(a.i) + 2), a.t FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 3 = b.i % 17 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 5;
-- case 291
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 1 ORDER BY 1 LIMIT 7;
-- case 292
SELECT DISTINCT ON ((a.i % 22)) (a.i % 22), left(a.t,7), a.n - a.j FROM sqlseg_hunt.t a WHERE a.i % 9 = 0 ORDER BY (a.i % 22), left(a.t,7), a.i LIMIT 3;
-- case 293
SELECT a.i, rank() OVER (PARTITION BY (a.i % 7) ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 13;
-- case 294
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.i LIMIT 32) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 295
(SELECT CASE WHEN a.b THEN a.i ELSE a.j END AS x, left(a.t,3) AS y FROM sqlseg_hunt.t a WHERE a.t IS NULL) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 296
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 297
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -10 AND 10 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 298
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 299
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -18 AND 18 GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'on';
-- case 300
SELECT a.i, b.j, a.n - a.j, lower(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j % 3 = b.i % 16 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 17;
-- case 301
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.j HAVING count(*) >= 2 ORDER BY 1 LIMIT 15;
-- case 302
SELECT DISTINCT ON (a.j) a.j, substring(a.t from 2 for 6), a.n FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.j, substring(a.t from 2 for 6), a.i LIMIT 14;
-- case 303
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY 1 LIMIT 3;
-- case 304
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -24 AND 24 ORDER BY a.i LIMIT 30) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 305
(SELECT a.i AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.t IS NULL) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 6 = 0) ORDER BY 1 LIMIT 20;
-- case 306
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 307
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -23 AND 23 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 308
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 309
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 310
SELECT a.i, b.j, round(a.n,2), left(a.t,3) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j % 11 = b.i % 6 WHERE a.i < a.j ORDER BY 1,2 LIMIT 14;
-- case 311
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.j HAVING count(*) >= 2 ORDER BY 1 LIMIT 11;
-- case 312
SELECT DISTINCT ON (a.i) a.i, substring(a.t from 2 for 6), a.n + a.i FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY a.i, substring(a.t from 2 for 6), a.i LIMIT 7;
-- case 313
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 3 = 0 ORDER BY 1 LIMIT 9;
-- case 314
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY a.i LIMIT 12) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 315
(SELECT (a.i % 8) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 316
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i < b.j ORDER BY b.j LIMIT 2) x ON true WHERE a.i < a.j ORDER BY a.i LIMIT 20;
-- case 317
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 318
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 319
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -6 AND 6 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 320
SELECT a.i, b.j, round(a.n,2), lower(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b ORDER BY 1,2 LIMIT 15;
-- case 321
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 3 ORDER BY 1 LIMIT 18;
-- case 322
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, a.t, a.n + a.i FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, a.t, a.i LIMIT 18;
-- case 323
SELECT a.i, rank() OVER (PARTITION BY a.j ORDER BY a.t), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY 1 LIMIT 5;
-- case 324
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -18 AND 18 ORDER BY a.i LIMIT 20) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 325
(SELECT (a.i % 8) AS x, left(a.t,3) AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 326
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 2 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 2 = 0 ORDER BY a.i LIMIT 20;
-- case 327
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 328
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 329
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i % 9 = 0 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 330
SELECT a.i, b.j, a.n + a.i, lower(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 12;
-- case 331
SELECT (a.i % 17), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY (a.i % 17) HAVING count(*) >= 1 ORDER BY 1 LIMIT 10;
-- case 332
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, lower(a.t), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -15 AND 15 ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, lower(a.t), a.i LIMIT 8;
-- case 333
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 4 = 0 ORDER BY 1 LIMIT 3;
-- case 334
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 ORDER BY a.i LIMIT 15) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 335
(SELECT a.i AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 336
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 3 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 3 = 0 ORDER BY a.i LIMIT 20;
-- case 337
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 338
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 339
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 340
SELECT a.i, b.j, a.n, lower(a.t) FROM sqlseg_hunt.t a RIGHT JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b ORDER BY 1,2 LIMIT 4;
-- case 341
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i HAVING count(*) >= 3 ORDER BY 1 LIMIT 16;
-- case 342
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, upper(a.t), a.n / (abs(a.i) + 1) FROM sqlseg_hunt.t a WHERE a.b ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, upper(a.t), a.i LIMIT 7;
-- case 343
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 10;
-- case 344
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 3 = 0 ORDER BY a.i LIMIT 21) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 345
(SELECT a.i AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 346
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 4 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 4 = 0 ORDER BY a.i LIMIT 20;
-- case 347
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 348
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 15 = b.i % 7 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 349
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'off';
-- case 350
SELECT a.i, b.j, a.n / (abs(a.i) + 2), lower(a.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 4 = b.i % 14 WHERE a.i < a.j ORDER BY 1,2 LIMIT 19;
-- case 351
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.j HAVING count(*) >= 3 ORDER BY 1 LIMIT 2;
-- case 352
SELECT DISTINCT ON (a.i) a.i, upper(a.t), a.n FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 ORDER BY a.i, upper(a.t), a.i LIMIT 1;
-- case 353
SELECT a.i, rank() OVER (PARTITION BY (a.j % 10) ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY 1 LIMIT 1;
-- case 354
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i LIMIT 18) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 355
(SELECT (a.j % 22) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.i % 6 = 0) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 356
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 357
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 358
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 12 = b.i % 2 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 359
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 360
SELECT a.i, b.j, a.n / (abs(a.i) + 3), lower(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b ORDER BY 1,2 LIMIT 7;
-- case 361
SELECT (a.j % 19), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY (a.j % 19) HAVING count(*) >= 3 ORDER BY 1 LIMIT 6;
-- case 362
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, a.t, a.n / (abs(a.i) + 2) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -13 AND 13 ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, a.t, a.i LIMIT 12;
-- case 363
SELECT a.i, rank() OVER (PARTITION BY (a.i % 6) ORDER BY a.t), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 13;
-- case 364
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i BETWEEN -15 AND 15 ORDER BY a.i LIMIT 10) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 365
(SELECT (a.j % 29) AS x, left(a.t,5) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 366
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 8 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 8 = 0 ORDER BY a.i LIMIT 20;
-- case 367
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 368
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 369
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 370
SELECT a.i, b.j, a.n + a.i, lower(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j % 18 = b.i % 17 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 3;
-- case 371
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 1 ORDER BY 1 LIMIT 4;
-- case 372
SELECT DISTINCT ON (CASE WHEN a.b THEN a.i ELSE a.j END) CASE WHEN a.b THEN a.i ELSE a.j END, left(a.t,7), a.n - a.j FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY CASE WHEN a.b THEN a.i ELSE a.j END, left(a.t,7), a.i LIMIT 7;
-- case 373
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 11 = 0 ORDER BY 1 LIMIT 13;
-- case 374
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i LIMIT 28) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 375
(SELECT (a.i % 26) AS x, left(a.t,6) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 376
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 377
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 378
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 14 = b.i % 16 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 379
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -24 AND 24 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 380
SELECT a.i, b.j, a.n, lower(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b ORDER BY 1,2 LIMIT 13;
-- case 381
SELECT a.i, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i HAVING count(*) >= 0 ORDER BY 1 LIMIT 11;
-- case 382
SELECT DISTINCT ON ((a.i % 22)) (a.i % 22), substring(a.t from 2 for 6), a.n - a.j FROM sqlseg_hunt.t a WHERE a.i % 5 = 0 ORDER BY (a.i % 22), substring(a.t from 2 for 6), a.i LIMIT 5;
-- case 383
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY left(a.t,10)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 5;
-- case 384
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 8 = 0 ORDER BY a.i LIMIT 20) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 385
(SELECT (a.i % 26) AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -26 AND 26) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 386
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 387
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 388
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 14 = b.j % 18 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 389
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 390
SELECT a.i, b.j, a.n - a.j, left(a.t,2) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 3 = b.j % 4 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 19;
-- case 391
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -17 AND 17 GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 1 ORDER BY 1 LIMIT 8;
-- case 392
SELECT DISTINCT ON (a.j) a.j, substring(a.t from 2 for 6), a.n FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.j, substring(a.t from 2 for 6), a.i LIMIT 10;
-- case 393
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY 1 LIMIT 16;
-- case 394
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 32) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 395
(SELECT (a.i % 8) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.i BETWEEN -8 AND 8) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 396
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 397
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 398
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 399
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'on';
-- case 400
SELECT a.i, b.j, a.n / (abs(a.i) + 2), a.t FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.i BETWEEN -3 AND 3 ORDER BY 1,2 LIMIT 14;
-- case 401
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.j HAVING count(*) >= 2 ORDER BY 1 LIMIT 10;
-- case 402
SELECT DISTINCT ON (a.j) a.j, left(a.t,10), a.n - a.j FROM sqlseg_hunt.t a WHERE a.i % 3 = 0 ORDER BY a.j, left(a.t,10), a.i LIMIT 9;
-- case 403
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY left(a.t,9)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY 1 LIMIT 9;
-- case 404
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 ORDER BY a.i LIMIT 23) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 405
(SELECT (a.i % 25) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 406
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 407
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 408
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 409
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 410
SELECT a.i, b.j, a.n - a.j, upper(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i BETWEEN -10 AND 10 ORDER BY 1,2 LIMIT 1;
-- case 411
SELECT (a.j % 15), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -15 AND 15 GROUP BY (a.j % 15) HAVING count(*) >= 0 ORDER BY 1 LIMIT 18;
-- case 412
SELECT DISTINCT ON (a.i) a.i, substring(a.t from 2 for 6), a.n - a.j FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.i, substring(a.t from 2 for 6), a.i LIMIT 14;
-- case 413
SELECT a.i, rank() OVER (PARTITION BY (a.i % 18) ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 2;
-- case 414
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 11 = 0 ORDER BY a.i LIMIT 40) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 415
(SELECT a.i AS x, lower(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 416
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.t IS NULL ORDER BY b.j LIMIT 2) x ON true WHERE a.t IS NULL ORDER BY a.i LIMIT 20;
-- case 417
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i % 9 = 0 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 418
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 419
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 420
SELECT a.i, b.j, a.n, substring(a.t from 2 for 6) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.i % 10 = 0 ORDER BY 1,2 LIMIT 4;
-- case 421
SELECT CASE WHEN a.b THEN a.i ELSE a.j END, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY CASE WHEN a.b THEN a.i ELSE a.j END HAVING count(*) >= 3 ORDER BY 1 LIMIT 17;
-- case 422
SELECT DISTINCT ON ((a.i % 23)) (a.i % 23), left(a.t,10), a.n + a.i FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY (a.i % 23), left(a.t,10), a.i LIMIT 18;
-- case 423
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY upper(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -21 AND 21 ORDER BY 1 LIMIT 10;
-- case 424
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i LIMIT 39) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 425
(SELECT CASE WHEN a.b THEN a.i ELSE a.j END AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i]) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 5 = 0) ORDER BY 1 LIMIT 20;
-- case 426
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 427
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i % 8 = 0 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 428
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 429
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 430
SELECT a.i, b.j, a.n - a.j, lower(a.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 9 = b.i % 4 WHERE a.i BETWEEN -24 AND 24 ORDER BY 1,2 LIMIT 7;
-- case 431
SELECT (a.i % 26), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY (a.i % 26) HAVING count(*) >= 3 ORDER BY 1 LIMIT 17;
-- case 432
SELECT DISTINCT ON ((a.j % 15)) (a.j % 15), left(a.t,10), a.n FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 ORDER BY (a.j % 15), left(a.t,10), a.i LIMIT 11;
-- case 433
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -12 AND 12 ORDER BY 1 LIMIT 10;
-- case 434
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.b ORDER BY a.i LIMIT 7) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 435
(SELECT (a.i % 28) AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 5 = 0) ORDER BY 1 LIMIT 20;
-- case 436
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i < b.j ORDER BY b.j LIMIT 2) x ON true WHERE a.i < a.j ORDER BY a.i LIMIT 20;
-- case 437
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 438
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 14 = b.j % 3 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 439
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 440
SELECT a.i, b.j, a.n, substring(a.t from 2 for 6) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 15 = b.i % 9 WHERE a.t IS NULL ORDER BY 1,2 LIMIT 6;
-- case 441
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 GROUP BY a.j HAVING count(*) >= 2 ORDER BY 1 LIMIT 5;
-- case 442
SELECT DISTINCT ON (a.i) a.i, a.t, a.n - a.j FROM sqlseg_hunt.t a WHERE a.i BETWEEN -21 AND 21 ORDER BY a.i, a.t, a.i LIMIT 4;
-- case 443
SELECT a.i, rank() OVER (PARTITION BY a.i ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 4 = 0 ORDER BY 1 LIMIT 8;
-- case 444
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 3 = 0 ORDER BY a.i LIMIT 45) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 445
(SELECT a.i AS x, left(a.t,6) AS y FROM sqlseg_hunt.t a WHERE a.i % 5 = 0) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 2 = 0) ORDER BY 1 LIMIT 20;
-- case 446
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i % 10 = 0 ORDER BY b.j LIMIT 2) x ON true WHERE a.i % 10 = 0 ORDER BY a.i LIMIT 20;
-- case 447
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 448
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 18 = b.j % 12 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 449
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -24 AND 24 GROUP BY a.i ORDER BY a.i LIMIT 20;
SET optimizer = 'off';
-- case 450
SELECT a.i, b.j, a.n, upper(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.i % 16 = b.j % 13 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 10;
-- case 451
SELECT (a.j % 7), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY (a.j % 7) HAVING count(*) >= 3 ORDER BY 1 LIMIT 16;
-- case 452
SELECT DISTINCT ON (a.j) a.j, lower(a.t), round(a.n,2) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -21 AND 21 ORDER BY a.j, lower(a.t), a.i LIMIT 12;
-- case 453
SELECT a.i, rank() OVER (PARTITION BY (a.j % 10) ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -10 AND 10 ORDER BY 1 LIMIT 3;
-- case 454
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 13) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 455
(SELECT (a.j % 3) AS x, a.t AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 5 = 0) ORDER BY 1 LIMIT 20;
-- case 456
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 457
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 458
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 12 = b.j % 11 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 459
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 460
SELECT a.i, b.j, a.n, lower(a.t) FROM sqlseg_hunt.t a LEFT JOIN sqlseg_hunt.t b ON a.i=b.j WHERE a.i < a.j ORDER BY 1,2 LIMIT 18;
-- case 461
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.j HAVING count(*) >= 3 ORDER BY 1 LIMIT 10;
-- case 462
SELECT DISTINCT ON ((a.i % 13)) (a.i % 13), lower(a.t), a.n - a.j FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 ORDER BY (a.i % 13), lower(a.t), a.i LIMIT 18;
-- case 463
SELECT a.i, rank() OVER (PARTITION BY (a.j % 26) ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.b ORDER BY 1 LIMIT 1;
-- case 464
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 4 = 0 ORDER BY a.i LIMIT 9) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 465
(SELECT (a.j % 13) AS x, lower(a.t) AS y FROM sqlseg_hunt.t a WHERE a.t IS NULL) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 7 = 0) ORDER BY 1 LIMIT 20;
-- case 466
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i < b.j ORDER BY b.j LIMIT 2) x ON true WHERE a.i < a.j ORDER BY a.i LIMIT 20;
-- case 467
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.b GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 468
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 5 = b.j % 6 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 469
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 470
SELECT a.i, b.j, a.n + a.i, a.t FROM sqlseg_hunt.t a RIGHT JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b ORDER BY 1,2 LIMIT 19;
-- case 471
SELECT (a.j % 24), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i < a.j GROUP BY (a.j % 24) HAVING count(*) >= 0 ORDER BY 1 LIMIT 9;
-- case 472
SELECT DISTINCT ON ((a.j % 19)) (a.j % 19), substring(a.t from 2 for 6), a.n FROM sqlseg_hunt.t a WHERE a.i < a.j ORDER BY (a.j % 19), substring(a.t from 2 for 6), a.i LIMIT 17;
-- case 473
SELECT a.i, rank() OVER (PARTITION BY (a.i % 13) ORDER BY substring(a.t from 2 for 6)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i % 5 = 0 ORDER BY 1 LIMIT 1;
-- case 474
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.i % 7 = 0 ORDER BY a.i LIMIT 32) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 475
(SELECT (a.j % 10) AS x, substring(a.t from 2 for 6) AS y FROM sqlseg_hunt.t a WHERE a.t IS NULL) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 8 = 0) ORDER BY 1 LIMIT 20;
-- case 476
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.b ORDER BY b.j LIMIT 2) x ON true WHERE a.b ORDER BY a.i LIMIT 20;
-- case 477
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.t IS NULL GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 478
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 479
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 480
SELECT a.i, b.j, a.n / (abs(a.i) + 2), lower(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.j=b.i WHERE a.t IS NULL ORDER BY 1,2 LIMIT 12;
-- case 481
SELECT a.j, sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.b GROUP BY a.j HAVING count(*) >= 1 ORDER BY 1 LIMIT 14;
-- case 482
SELECT DISTINCT ON (a.j) a.j, lower(a.t), a.n FROM sqlseg_hunt.t a WHERE a.i BETWEEN -7 AND 7 ORDER BY a.j, lower(a.t), a.i LIMIT 13;
-- case 483
SELECT a.i, rank() OVER (PARTITION BY CASE WHEN a.b THEN a.i ELSE a.j END ORDER BY a.t), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY 1 LIMIT 9;
-- case 484
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i LIMIT 39) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 485
(SELECT (a.j % 15) AS x, lower(a.t) AS y FROM sqlseg_hunt.t a WHERE a.i < a.j) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 4 = 0) ORDER BY 1 LIMIT 20;
-- case 486
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.ar @> ARRAY[b.i] ORDER BY b.j LIMIT 2) x ON true WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 20;
-- case 487
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -14 AND 14 GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 488
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.i % 3 = b.j % 16 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 489
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i % 10 = 0 GROUP BY a.i ORDER BY a.i LIMIT 20;
-- case 490
SELECT a.i, b.j, round(a.n,2), lower(a.t) FROM sqlseg_hunt.t a JOIN sqlseg_hunt.t b ON a.i % 14 = b.j % 18 WHERE a.ar @> ARRAY[a.i] ORDER BY 1,2 LIMIT 17;
-- case 491
SELECT (a.j % 27), sum(a.n), count(DISTINCT a.t) FILTER (WHERE a.b), array_agg(a.j ORDER BY a.i) FROM sqlseg_hunt.t a WHERE a.i % 6 = 0 GROUP BY (a.j % 27) HAVING count(*) >= 0 ORDER BY 1 LIMIT 1;
-- case 492
SELECT DISTINCT ON (a.i) a.i, upper(a.t), a.n + a.i FROM sqlseg_hunt.t a WHERE a.t IS NULL ORDER BY a.i, upper(a.t), a.i LIMIT 5;
-- case 493
SELECT a.i, rank() OVER (PARTITION BY (a.j % 3) ORDER BY lower(a.t)), sum(a.n) OVER (PARTITION BY a.j ORDER BY a.i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -3 AND 3 ORDER BY 1 LIMIT 18;
-- case 494
WITH c AS MATERIALIZED (SELECT a.i,a.j,a.n,a.t,a.b FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] ORDER BY a.i LIMIT 27) SELECT c.i,c.j,c.n,c.t FROM c LEFT JOIN sqlseg_hunt.t b ON b.i=c.j WHERE b.b IS DISTINCT FROM false ORDER BY c.i LIMIT 15;
-- case 495
(SELECT (a.j % 3) AS x, lower(a.t) AS y FROM sqlseg_hunt.t a WHERE a.b) UNION ALL (SELECT b.j, b.t FROM sqlseg_hunt.t b WHERE b.j % 3 = 0) ORDER BY 1 LIMIT 20;
-- case 496
SELECT a.i, x.j, x.n FROM sqlseg_hunt.t a LEFT JOIN LATERAL (SELECT b.j,b.n FROM sqlseg_hunt.t b WHERE b.i=a.j AND b.i < b.j ORDER BY b.j LIMIT 2) x ON true WHERE a.i < a.j ORDER BY a.i LIMIT 20;
-- case 497
SELECT a.i,a.j,grouping(a.i,a.j),count(*),sum(a.n) FROM sqlseg_hunt.t a WHERE a.ar @> ARRAY[a.i] GROUP BY GROUPING SETS ((a.i),(a.j),(a.i,a.j),()) HAVING count(*) >= 0 ORDER BY 1 NULLS LAST LIMIT 20;
-- case 498
SELECT coalesce(a.i,b.j), a.t, b.t, count(DISTINCT (a.i,b.j)), array_agg(DISTINCT b.t) FROM sqlseg_hunt.t a FULL JOIN sqlseg_hunt.t b ON a.j % 10 = b.i % 10 WHERE a.b OR b.b GROUP BY coalesce(a.i,b.j),a.t,b.t ORDER BY 1 NULLS LAST LIMIT 20;
-- case 499
SELECT a.i, jsonb_agg(jsonb_build_object('j',a.j,'n',a.n,'t',a.t) ORDER BY a.j), percentile_cont(0.5) WITHIN GROUP (ORDER BY a.n) FROM sqlseg_hunt.t a WHERE a.i BETWEEN -7 AND 7 GROUP BY a.i ORDER BY a.i LIMIT 20;
SELECT 42;
