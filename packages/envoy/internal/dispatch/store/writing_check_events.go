package store

import (
	"context"
	"fmt"
	"time"
)

// WritingCheckRewriteRequested is the outcome of the row a person's Rewrite request writes, whose
// reader is the person who asked for it (WritingCheckEvent.Reader). Migrations 20261119050001 and
// 20261119050002 list every outcome writing_check_events admits.
const WritingCheckRewriteRequested = "rewrite_requested"

// WritingCheckEvent is one row of writing_check_events: what the writing check decided for one
// write, or a Rewrite a person asked for. Every string the write did not carry is "", stored as
// null.
type WritingCheckEvent struct {
	Route      string
	Method     string
	ActorKind  string
	ActorID    string
	ActSession string
	TokenID    string
	Outcome    string
	Rules      []string
	Fields     []string
	Detail     string
	// Reader is the login of the person who reads the write's text, as the server decided it from
	// the record; "" where no person reads it. A Rewrite request (rewrite_requested) names the
	// person who asked for it, who reads the text.
	Reader string
	// Project is the project of the text's issue or document, "" where the writer did not record
	// it.
	Project string
	// WriteID is the id of the write the row decides, where more than one row records one write;
	// "" for a row that is its write's only one.
	WriteID string
	// At is when the row was decided: the server's clock, which a test fixes; zero is the
	// database's now().
	At time.Time
}

// InsertWritingCheckEvent records one decision of the writing check. It runs in a transaction of
// its own, never inside the write's own transaction, so the caller logs a failure and lets the
// write go on.
//
// The row is the check's record of a write, and no part of the request's own write, so its
// transaction takes no commit step a keyed request's context carries (WithoutBeforeCommit): that
// step marks the request's Idempotency-Key committed, which only the request's own write does.
func (s *Store) InsertWritingCheckEvent(ctx context.Context, event WritingCheckEvent) error {
	rules, fields := event.Rules, event.Fields
	if rules == nil {
		rules = []string{}
	}
	if fields == nil {
		fields = []string{}
	}
	tx, err := s.Pool.Begin(WithoutBeforeCommit(ctx))
	if err != nil {
		return fmt.Errorf("record writing check event: %w", err)
	}
	defer tx.Rollback(ctx)
	var at *time.Time
	if !event.At.IsZero() {
		at = &event.At
	}
	if _, err := tx.Exec(ctx, `
		insert into writing_check_events (
			route, method, actor_kind, actor_id, act_session, token_id, outcome,
			rules, fields, detail, reader, project, write_id, created_at
		) values ($1, $2, $3, $4, nullif($5, ''), nullif($6, ''), $7, $8, $9, nullif($10, ''), nullif($11, ''), nullif($12, ''), nullif($13, ''),
			coalesce($14::timestamptz, now()))
	`, event.Route, event.Method, event.ActorKind, event.ActorID, event.ActSession, event.TokenID, event.Outcome,
		rules, fields, event.Detail, event.Reader, event.Project, event.WriteID, at); err != nil {
		return fmt.Errorf("record writing check event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("record writing check event: %w", err)
	}
	return nil
}
