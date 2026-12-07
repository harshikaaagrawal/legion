package rawapi

import "github.com/nats-io/nats.go"

type EmbeddedLeak struct{ *nats.Conn }
