package rawapi

import "github.com/nats-io/nats.go/jetstream"

func CallbackLeak(func(jetstream.JetStream)) {}
