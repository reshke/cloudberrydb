# Failed unnamed portal retains plan pointers into MessageContext

## Finding

MarkPortalFailed() in src/backend/utils/mmgr/portalmem.c left portal->stmts and
portal->sourceText pointing into caller-owned memory after marking a portal
failed. For an unnamed portal created by a simple Query message, that memory
can be reset with MessageContext while the failed portal remains registered.
A subsequent extended-protocol Execute walks the stale PlannedStmt list in
exec_execute_message() before PortalRun() checks the portal state. This is a
SQL-session reachable use-after-free. The reproduced SIGSEGV became a QD
PANIC and triggered postmaster recovery.

## Reproduction

The adjacent portal-failed-plan-context-uaf-repro.py sends PostgreSQL v3
protocol messages through the QD's local socket. It runs these simple-query
messages, then sends Execute for the unnamed portal with maxRows=0:

    BEGIN
    SELECT 1/0
    ROLLBACK TO SAVEPOINT f1
    SELECT 1,1,... (20,000 integer literals)

The 20,000-literal statement is parsed while the transaction is aborted and
churns MessageContext. Before the fix, Execute of the unnamed portal
reproducibly crashed the backend.

## Pre-fix evidence

Verbatim QD log messages from the reproduced run:

    PANIC XX000 Unexpected internal error: Master process received signal SIGSEGV
    server process (PID 76522) was terminated by signal 11: Segmentation fault
    Failed process was running: SELECT 1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,...

GDB on the captured pre-fix core placed the fault in exec_execute_message at
src/backend/tcop/postgres.c:2977, on the IsA(stmt, PlannedStmt) type-tag read.
The relevant backtrace was:

    #5 exec_execute_message()
    #6 PostgresMain()
    #7 BackendRun()
    #8 BackendStartup()
    #9 ServerLoop()
    #10 PostmasterMain()
    #11 main()

## Fix and verification

MarkPortalFailed() now clears the failed portal's statement list and copies
sourceText into portalContext before the caller's message memory is released.

Built with make -C src/backend -j8 and installed to the disposable test
prefix. Re-ran the same protocol sequence against the patched 3-primary MPP
cluster: Execute returned a normal SQL error (25P02), a fresh connection
returned SELECT 42, and the QD remained up. No regression SQL file can express
the required mix of simple Query and extended Execute protocol messages, so
the adjacent Python script is the reproducer.
