package rawapi

import "github.com/nats-io/nats.go"

type FieldLeak struct{ Raw *nats.Conn }
