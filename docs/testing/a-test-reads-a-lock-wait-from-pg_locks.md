# A test reads a lock wait from pg_locks

A Go test that waits for a backend to queue on a lock, or checks that one still waits, reads it through `lockwaittest.Waiting` or `WaitingOn` or `pg_blocking_pids`, never from `wait_event_type` or `wait_event`, which read nothing each time the waiter is woken.
Envoy's `internal/textcheck` holds Envoy, Envoy's infra and the daemon to this;
`lockwaittest`'s package documentation gives why and what was measured, and the check's doc comment the forms it names and misses.

A test for one request watches that request's backend process id, not a waiter count.
Background work can satisfy a count, even when it is scoped to one holder.
In `packages/envoy/internal/dispatch/api`, `oneConnectionHandler` (`ask_turn_test.go`) runs the request on one backend of its own.
It returns that backend's process id.
Pass the id to `storetest.WaitForQueuedBehind`, which waits for that backend to queue behind a lock the test's transaction holds.
Its second return value is true when the request answers before it queues.
When it is true, fail the test, even when the answer has the expected status.
