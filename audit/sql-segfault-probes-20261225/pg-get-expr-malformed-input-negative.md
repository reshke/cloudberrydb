# `pg_get_expr` malformed node-tree input candidate (2026-12-25)

`pg_get_expr` reaches `stringToNode()` and expression deparsing, so malformed
node trees would be a useful SQL entry point if callers could supply them.
However its catalog signature takes `pg_node_tree`, not `text`, and
`pg_node_tree_in` is deliberately a dummy input function that rejects all
input. This probe:

```sql
SELECT pg_get_expr(
  '{OPEXPR :opno 551 :opfuncid 177 :opresulttype 23 :opretset false '
  ':opcollid 0 :inputcollid 0 :args NIL :location 54}', 0);
```

fails before entering `pg_get_expr` with:

```text
ERROR: cannot accept a value of type pg_node_tree
```

The serialized values in catalog columns are generated internally from
validated SQL expressions. No ordinary-role way to inject a malformed tree
was identified. This is not a finding and no patch was made.
