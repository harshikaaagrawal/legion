package rawapi

import nat "github.com/nats-io/nats.go"

func ParameterLeak(*nat.Conn) {}
