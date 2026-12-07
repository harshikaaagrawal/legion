package bus

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/contracts"
)

// The role lane's pending limits: what nats.go queues for the lane's subscription before it drops
// a message as a slow consumer. They are finite, so a publisher flood on notifications.role.> can
// never grow the client's buffer without bound, and far above the backlog the lane's handler
// builds while the role bucket answers: the handler hands each forward over and blocks on them
// only once 4,096 are open (cmd/listener/role_lane.go roleForwardWaitLimit), and every open
// forward ends within its window of 2 seconds, the wait for the stream's acknowledgement that it
// stored the forward, so at the measured 40 role messages a second a blocked handler leaves about
// 80 messages queued, and the 400-message silent-holder test never blocks it at all. The handler
// also waits on each message's read of the role's claim record from the role bucket, which it
// makes before it hands the forward over (cmd/listener/delivery.go resolveCoreRoleHolder), for up
// to 2 seconds when the bucket does not answer (roleHolderReadTimeout, a bound of that read's
// own). That is one read per message, so while the bucket does not answer the handler takes at
// most about one message every 2 seconds. A holder whose session record the listener's cache does
// not hold live adds a read of the session bucket, under a bound of its own of the same 2
// seconds, so one message holds the handler for up to about 4 seconds: a claim read that answers
// just inside its bound, then a session read that runs to its own. Reaching RoleLanePendingMsgs
// would take seven hours of arrivals at 40 a second with the handler blocked, or held on those
// reads, throughout; RoleLanePendingBytes, 1 GiB, is the same bound in memory for messages larger
// than a kilobyte. Client.SlowConsumers counts any slow-consumer error the connection reports.
const (
	RoleLanePendingMsgs  = 1_000_000
	RoleLanePendingBytes = 1 << 30
)

// errRoleLaneRefused is wrapped by openRoleLane's error when the server refused the role-lane
// subscription in the queue group it asked for.
var errRoleLaneRefused = errors.New("bus: NATS refused the role-lane subscription")

// ConnectRoleLane opens the listener's role lane: a Client of its own, named "envoy-role-lane"
// unless options name it, holding one core subscription to every role lane
// (contracts.RoleTopicPrefix + ">") under the role lane's pending limits (RoleLanePendingMsgs,
// RoleLanePendingBytes), so nats.go queues every role message the server delivers however far the
// handler falls behind and drops none under any load the lane meets, while the buffer it may grow
// to stays bounded. It connects as Connect does, as the NATS user, through the proxy and under the
// remote-NATS rule the environment names, and it reconnects, re-subscribes and applies the limits
// again on its own. options reach that connect: cmd/listener passes its start's credential wait
// (WithCredentialWait), so the lane's connect waits out a refusal of the credential under the
// listener's start bound, and each connect a refused queue group makes below takes it as well.
//
// It subscribes in the shared queue group RoleLaneQueue, so NATS hands each role message to one
// listener of all of them. A server whose grant predates that group refuses the subscription,
// before the flush's PONG, and nats.go records the refusal as the connection's last error: the lane
// then logs it once, to the logger its client writes to (WithLogger), and subscribes in its
// machine's group, ListenerQueue(machineID), on a new connection, as listeners did before. It
// returns the client, once NATS has accepted the subscription, and the queue group it subscribed
// in. The client's later sends of a refused subscription take the same order
// (Client.ResendRefusedCore, coreQueues): the shared group, then the machine's, so a reload that
// takes only the shared group's grant away leaves the lane in the machine's group, as a start
// would.
func ConnectRoleLane(urls []string, machineID string, handler nats.MsgHandler, options ...ConnectOption) (*Client, string, error) {
	queues := []string{RoleLaneQueue, ListenerQueue(machineID)}
	// The options are read once here: openRoleLane reads them again for the client it builds, and
	// the refusal below is logged before there is a client to read a logger from.
	logger := parseConnectOptions(options).logger
	client, err := openRoleLane(urls, RoleLaneQueue, handler, options)
	if err == nil {
		client.coreQueues = queues
		return client, RoleLaneQueue, nil
	}
	if !errors.Is(err, errRoleLaneRefused) {
		return nil, "", err
	}
	queue := ListenerQueue(machineID)
	logger.Warn("envoy role lane: the NATS user may not subscribe in the shared queue group; subscribing in the machine's",
		slog.String("refused_queue", RoleLaneQueue),
		slog.String("queue", queue),
		slog.String("error", err.Error()))
	if client, err = openRoleLane(urls, queue, handler, options); err != nil {
		return nil, "", err
	}
	client.coreQueues = queues
	return client, queue, nil
}

// openRoleLane connects a role-lane client and subscribes it in queue (ConnectRoleLane). A refusal
// of that very subscription wraps errRoleLaneRefused; any other error the connection recorded by
// the flush is returned as it is. The flush waits up to the client's request wait, nats.go's 10 s
// for a client that set none (flushWithinRequestWait). The client is closed on every error.
func openRoleLane(urls []string, queue string, handler nats.MsgHandler, options []ConnectOption) (*Client, error) {
	client, err := Connect(urls, append([]ConnectOption{WithName("envoy-role-lane")}, options...)...)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	subject := contracts.RoleTopicPrefix + ">"
	before := client.Conn.LastError()
	if _, err := client.subscribeCore(recoverableSubscription{
		transport:    coreSubscription,
		subject:      subject,
		queue:        queue,
		handler:      handler,
		pendingMsgs:  RoleLanePendingMsgs,
		pendingBytes: RoleLanePendingBytes,
	}); err != nil {
		client.Close()
		return nil, fmt.Errorf("subscribe: %w", err)
	}
	if err := client.flushWithinRequestWait(client.Conn, fmt.Sprintf("the role lane's subscription to %s in queue group %q", subject, queue)); err != nil {
		client.Close()
		return nil, err
	}
	if after := client.Conn.LastError(); !sameError(after, before) {
		client.Close()
		if refusal, ok := readSubscriptionRefusal(after); ok && refusal.subject == subject && refusal.queue == queue {
			return nil, fmt.Errorf("%w in queue group %q: %w", errRoleLaneRefused, queue, after)
		}
		return nil, after
	}
	return client, nil
}
