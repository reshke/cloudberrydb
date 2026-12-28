# Connection startup dereferences failed remote address allocation

## Status

Confirmed connection-startup SIGSEGV with a one-shot `strdup()` failure. A
client connection sent `SELECT 42`, but the backend crashed before processing
the SQL statement. This is a startup-path crash, not a crash in the query
executor. The failure was injected; natural OOM was not reproduced.

The fix keeps the preinitialized empty address strings in `Port` until both
copies have succeeded, frees any partial copy on failure, and raises
`FATAL`/`ERRCODE_OUT_OF_MEMORY`. `BackendInitialize()` runs before
`PostgresMain()` installs the normal `ERROR` recovery frame, so using
`ereport(ERROR)` here is unsafe.

## Cause and reachability

`ProcessStartupPacket()` stores the peer address and port with unchecked libc
`strdup()` calls. If `remote_host` allocation fails, `set_ps_display()` later
passes `port->remote_host` to `appendStringInfoString()`; if `remote_port`
allocation fails, it indexes `port->remote_port[0]`. Both are unchecked NULL
uses during startup of a normal SQL connection.

Runtime used the isolated Cloudberry fixture, with the coordinator on port
62000. One-shot preload shims independently failed the host and port copies
for a local TCP client. The client command was:

```sh
psql -h 127.0.0.1 -p 62000 -U reshke -d postgres -c 'SELECT 42'
```

Before the fix, the `strdup("127.0.0.1")` failure left
`port->remote_host == NULL`; startup later dereferenced it and the coordinator
logged `server process ... was terminated by signal 11: Segmentation fault`.
The client observed a closed connection before its SQL ran.

## Fix verification

An initial check using `ereport(ERROR)` still crashed under the same shim. The
corrected `FATAL` path was rebuilt and installed, then both one-shot failures
were repeated:

* Failure of `strdup("127.0.0.1")` returned `FATAL: out of memory`
  (SQLSTATE `53200`) to the client.
* Failure of the subsequent numeric remote-port `strdup()` returned the same
  `FATAL`/`53200` result.

After each failed connection, a fresh TCP session executed `SELECT 42`
successfully. The coordinator logs contain the expected OOM records and no
signal-11 record for either corrected run. As expected, the query in the
failed connection does not run because the failure occurs during connection
startup.
