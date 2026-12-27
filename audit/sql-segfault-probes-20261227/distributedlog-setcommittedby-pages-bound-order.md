# DistributedLog subxid page grouping — one-past read fixed; no SIGSEGV counted

Status: SQL-reachable source-level out-of-bounds read candidate. No backend
crash was reproduced, so this is excluded from the SQL-SIGSEGV finding count.

`DistributedLog_SetCommittedByPages()` in
`src/backend/access/transam/distributedlog.c` grouped child XIDs by DLOG page
with this condition:

```c
while (TransactionIdToPage(subxids[i]) == pageno && i < nsubxids)
```

C evaluates the left operand first. Whenever the final XID belongs to the
current page, the loop increments `i` to `nsubxids` and the next condition
reads `subxids[nsubxids]` before checking the bound. `subxids` comes from the
current transaction's committed child-XID array (`xactGetCommittedChildren`).
On a QE, `DistributedLog_SetCommittedTree()` can process it on one-phase or
prepared DTX commit (`src/backend/access/transam/xact.c:1792` and
`src/backend/access/transam/twophase.c:2525`).

The one-past read is definite for a nonempty final page group, but the memory
following the array can still be mapped and its value is uncontrolled. No
repeatable SIGSEGV or SQL reproducer for a crash was obtained. It must not be
counted as a confirmed crash finding.

The condition now tests `i < nsubxids` first. The backend build completed with
this fix. Runtime validation of a distributed QE transaction with subxacts was
not rerun in this pass.
