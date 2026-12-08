package api

import (
	"context"
	"time"

	dispatchenvoy "github.com/sjawhar/envoy/internal/dispatch/envoy"
	"github.com/sjawhar/envoy/internal/dispatch/reviewer"
)

// rewrite_define.go is Rewrite and Define for a person:
// the component's Rewrite and Define (internal/dispatch/reviewer) on the server, with the model
// group DISPATCH_REWRITE_DEFINE_MODEL_* names. A person's Rewrite of an ask is ask_rewrite.go, a
// person's Define of words definitions.go, and the `rewrite` every read of an ask carries
// text_rewrites.go. Both are on whenever their model group is set, because a person chooses to
// use them; with it unset their routes answer 503.

// sideQuestionWait is how long a rewrite waits for the asking session's answer to its side
// question, and how long a definition takes the session's answer. It is a
// variable so that a test can shorten the wait; a run reads it as it starts (askRewriteSideQuestion)
// and a read of a run's state reads it too (askRewriteBound), so a test that shortens it lets every
// run it started end before it puts the wait back.
var sideQuestionWait = 60 * time.Second

// RewriteDefineConfig is Rewrite and Define as cmd/dispatch configured them.
type RewriteDefineConfig struct {
	// Model is the model group's model, its share of the deployment's pacer and its bounds
	// (DISPATCH_REWRITE_DEFINE_MODEL_*).
	Model reviewer.Model
	// Rules are the rule sets a rewrite and a definition read (DISPATCH_REVIEWER_RULES).
	Rules []reviewer.RuleSet
}

// RewriteDefine is Rewrite and Define as one server runs them; a nil *RewriteDefine is a
// deployment that sets no model group for them, whose routes answer 503.
type RewriteDefine struct {
	config RewriteDefineConfig
}

// NewRewriteDefine is Rewrite and Define as cfg describes them.
func NewRewriteDefine(cfg RewriteDefineConfig) *RewriteDefine {
	return &RewriteDefine{config: cfg}
}

// sideQuestionSession answers whether writer, the session that asked a question, takes a side
// question now: Envoy holds its record, it has not gone, and its host advertises btw. live asks,
// as a definition does, for a session Envoy reads live; a rewrite also asks an unresponsive one,
// whose delivery path still accepts a side question.
func (s *server) sideQuestionSession(ctx context.Context, writer string, live bool) bool {
	if writer == "" || s.deps.Envoy == nil {
		return false
	}
	// A session the listener holds no record of, or a listener that does not answer, takes no
	// side question: the rewrite or the definition reads the record alone.
	session, err := s.deps.Envoy.Session(ctx, writer)
	switch {
	case err != nil, session.State == dispatchenvoy.StateGone:
		return false
	case live && session.State != dispatchenvoy.StateLive:
		return false
	}
	return hasCapability(session.Capabilities, "btw")
}
