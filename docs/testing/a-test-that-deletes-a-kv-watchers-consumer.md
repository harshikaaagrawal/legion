# A test that deletes a KV watcher's consumer

A KV watcher reads its bucket through an ordered consumer nats.go creates and keeps in memory, and a test that deletes that consumer, to stand for one the server lost, has a state that does not last.
nats.go puts a new consumer in its place once the lost one's idle heartbeats have been missing for a whole check: 5 s heartbeats, checked every 10 s, so nominally 5 to 20 s after the delete (nats.go v1.55.0 `js.go`, `orderedHeartbeatsInterval`, `hbcThresh`, `activityCheck`, `resetOrderedConsumer`); those are timers, so a loaded machine moves them later, never earlier.
A check that reads "the consumer is gone" some time after the delete therefore passes on a quick machine and fails on a loaded one: `TestTheListenerShutdownEndsItsKVWatchersBeforeTheDrain` once required the WARN a watcher's end writes for a consumer it finds gone, and failed when the listener's shutdown took 18 s to reach that end, which then deleted nats.go's replacement with nothing to warn of.
While the replacement's create is in flight, after the server made it and before the client read the answer, nats.go has not yet named it to the subscription, so a stop in that moment deletes nothing (`js.go` `deleteConsumer`); nats.go deletes the new consumer once the answer comes and it finds the subscription closed (`resetOrderedConsumer`), but in a goroutine nothing waits for, so a connection closed first leaves it for the server to remove once its interest is gone.
A replacement the server lists may still be in that moment in the client.

So such a test holds the state it means to test, rather than racing nats.go to it.
To test code that meets the consumer gone, delete it with `testnats.HoldConsumerLost` (`packages/envoy/internal/testnats/ordered_loss.go`):
it sends the client, until the test ends, the idle heartbeat the server would, carrying the consumer's own sequences, so nats.go reads the subscription as alive and replaces nothing, however long the code under test takes;
the client must have taken every message the consumer delivered, since a heartbeat naming one it has not taken reads as a gap (`js.go` `checkForSequenceMismatch`), and the bucket must take no write meanwhile.
`TestADrainEndsTheKVWatchersBeforeTheConnection` and the `consumers already gone` row of `TestTheListenerShutdownEndsItsKVWatchersBeforeTheDrain` do;
with a plain delete and a 25 s stall before the end, the first failed 2 of 2, and with the hold it passed 2 of 2.
The heartbeats are the test's own timers, so a stall of a process past a whole check can still let nats.go replace the consumer.
`ConsumerHold.Replaced` says whether it did, from the server's record of the creates (it follows `$JS.API.CONSUMER.CREATE.<stream>.>` from before the delete, so a stall loses none), and a test requires the loss's own outcome only where it did not, and only for that consumer.
A create counts only where it is the lost consumer's own replacement:
nats.go makes that one from the lost one's configuration, by start sequence at the sequence after the last it was delivered, with the same filter, so another consumer made on the stream by start sequence does not count.
To test code that meets nats.go's replacement, wait until the server lists it (it starts at the lost one's next sequence, `DeliverByStartSequencePolicy`;
`awaitReplacedConsumer` in `packages/envoy/cmd/listener/drain_watchers_test.go`), and do not require the bucket empty afterwards, since the replacement may have been in flight.
To have nats.go make the replacement at once, rather than at a heartbeat check 10 to 20 s after the loss, read the consumer with `testnats.OrderedConsumerGap` before the server loses it, and once the client has reconnected send its heartbeat through the client's own connection (`ConsumerGap.Send`):
it reports one delivery past the last the consumer made, which nats.go reads as a gap and answers with the same reset its heartbeat check makes (`js.go` `checkForSequenceMismatch`, `tryResetOrderedConsumer`);
the bucket must take no write between the read and the send.
`TestAfterTheNATSServerRestartsTheVerifyWatchResumesWithNoNewWatch` does; without the heartbeat it passes in 20 s through the heartbeat check.
Either way, read what the code says it did (`kvwatch.Watcher.End` logs `<name> watcher ended` once every stop it made has returned, whatever it found).
A NATS that falls silent for a few seconds loses the client's connection, and the code then meets none of the consumers the test arranged:
a drain finds the connection reconnecting, or a reconnect makes every watcher again first.
Read which from a record independent of the code under test:
the bus's `envoy nats disconnected` and `envoy nats reconnected` lines, in order (`mainConnection` in the same file).
Still lost at the drain (a disconnect with its error after the last reconnect), require only what the code says of a lost connection.
A disconnect with no error is a close, which leaves a lost connection lost:
nats.go reports one whenever the connection has a socket, and a reconnect to a frozen server has one, since the kernel still accepts the dial.
Made again before the drain, require what any run requires, the end of each watcher and the buckets empty, and drop only the outcomes of the arrangement the reconnect replaced:
a test that reads any earlier disconnect as "lost" lets a real leak after a reconnect pass.
A count of what is left reads a listing that reports its own failure (jetstream's `ListConsumers` or `ConsumerNames` and their `Err`), never nats.go's older listing, whose channel closes on a failed request as on an empty stream.
