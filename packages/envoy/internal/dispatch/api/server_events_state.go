package api

import (
	"sync"

	"github.com/sjawhar/envoy/internal/dispatch/events"
)

// serverEventState holds the process-wide event-log horizon and marks.
type serverEventState struct {
	// eventHorizon is the server's one events.Horizon: the safe horizon every reader that pages
	// the event log by a global id cursor reads up to, shared through horizon() so one
	// observation in flight serves them all. horizonOnce builds it on first use rather than in
	// register, which must not touch the Store.
	horizonOnce  sync.Once
	eventHorizon *events.Horizon
	// bootMark closes once the server's boot mark has been taken (takeBootMark), which the marks
	// in eventMarks begin with; nil on a server with no Store.
	bootMark chan struct{}
	// eventMarks is the event log marks the relay's generation starts and GET /auth/whoami bound
	// the ids a writer can still hold open by (event_marks.go).
	eventMarks eventMarks
}
