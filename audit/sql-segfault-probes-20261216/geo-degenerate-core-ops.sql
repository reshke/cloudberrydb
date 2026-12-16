\set ON_ERROR_STOP on
WITH lines(l) AS
(
    VALUES ('{1,0,0}'::line), ('{0,1,0}'::line), ('{1,1,1}'::line),
           ('{NaN,NaN,NaN}'::line),
           ('{Infinity,1,0}'::line)
)
SELECT count(*) AS pairs,
       count(line_interpt(a.l, b.l)) AS intersections,
       count(*) FILTER (WHERE line_intersect(a.l, b.l)) AS intersecting,
       sum(line_distance(a.l, b.l)) IS NOT NULL AS distance_result
FROM lines a CROSS JOIN lines b;

WITH segments(s) AS
(
    VALUES ('[(0,0),(0,0)]'::lseg), ('[(0,0),(1,1)]'::lseg),
           ('[(0,0),(0,1)]'::lseg), ('[(1,0),(0,1)]'::lseg),
           ('[(Infinity,Infinity),(Infinity,Infinity)]'::lseg),
           ('[(NaN,NaN),(NaN,NaN)]'::lseg)
)
SELECT count(*) AS pairs,
       count(lseg_interpt(a.s, b.s)) AS intersections,
       count(*) FILTER (WHERE lseg_intersect(a.s, b.s)) AS intersecting,
       sum(lseg_distance(a.s, b.s)) IS NOT NULL AS distance_result
FROM segments a CROSS JOIN segments b;

WITH boxes(b) AS
(
    VALUES ('((0,0),(0,0))'::box), ('((0,0),(1,1))'::box),
           ('((1,1),(0,0))'::box),
           ('((Infinity,Infinity),(Infinity,Infinity))'::box),
           ('((NaN,NaN),(NaN,NaN))'::box)
)
SELECT count(*) AS pairs,
       count(*) FILTER (WHERE box_overlap(a.b, b.b)) AS overlaps,
       sum(box_distance(a.b, b.b)) IS NOT NULL AS distance_result
FROM boxes a CROSS JOIN boxes b;

WITH circles(c) AS
(
    VALUES ('<(0,0),0>'::circle), ('<(0,0),1>'::circle),
           ('<(1,1),2>'::circle), ('<(0,0),1e-300>'::circle),
           ('<(Infinity,Infinity),Infinity>'::circle),
           ('<(NaN,NaN),NaN>'::circle)
)
SELECT count(*) AS pairs,
       count(*) FILTER (WHERE circle_overlap(a.c, b.c)) AS overlaps,
       count(*) FILTER (WHERE circle_contain(a.c, b.c)) AS contains,
       sum(circle_distance(a.c, b.c)) IS NOT NULL AS distance_result
FROM circles a CROSS JOIN circles b;

SELECT 42;
