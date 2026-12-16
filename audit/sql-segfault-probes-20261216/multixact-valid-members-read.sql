SELECT t.xmax::text AS multixact_id, m.xid::text AS member_xid, m.mode
FROM mx_valid_members_probe.locked AS t
CROSS JOIN LATERAL pg_catalog.pg_get_multixact_members(t.xmax) AS m(xid, mode)
WHERE t.id = 1
ORDER BY m.xid::text;
