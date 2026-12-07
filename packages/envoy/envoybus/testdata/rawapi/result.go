package rawapi

import "github.com/nats-io/nats.go"

func ResultLeak() *nats.Conn { return nil }
