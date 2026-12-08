package api

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
)

// fillRecordReread is how long a server keeps an answer that a fill has not recorded itself done
// before it reads the fill's record again (fillRecordRead.done).
const fillRecordReread = time.Second

// fillRecordRead is what a server has read of one fill's record: whether it reads done, which it
// keeps once read for the life of the process, since nothing sets a finished fill's record back;
// and the moment, on the server's clock in nanoseconds, before which it reads the record no more
// after it read it not done. The server keeps one for the fill of priority_members
// (priorityMembersFilled), one for the fill of the fields it stores (priorityMembersFieldsFilled)
// and one for the fill of issue_resolved (issueResolvedFilled).
type fillRecordRead struct {
	filled   atomic.Bool
	rereadAt atomic.Int64
}

// done answers whether a read of the present may take the projection the fill writes: the request
// is of no cut, and read, the fill's record, has said done, now or before. A read at a cut keeps
// the walk, since the projection holds the present and no shadow gives it at a cut (asof). A true
// answer is kept for the life of the process, so a filled deployment pays no read of the record per
// request; a false one is read again at most once a fillRecordReread, by the first request after
// that, on c. A read of the record that fails answers false, since the walk answers right on any
// store, and logs warning unless the request has ended.
func (r *fillRecordRead) done(ctx context.Context, c clock.Clock, read func(context.Context) (bool, error), warning string) bool {
	if _, atCut := asof.CutFrom(ctx); atCut {
		return false
	}
	if r.filled.Load() {
		return true
	}
	now := c.Now().UnixNano()
	at := r.rereadAt.Load()
	if now < at || !r.rereadAt.CompareAndSwap(at, now+int64(fillRecordReread)) {
		return false
	}
	done, err := read(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn(warning, "error", err)
		}
		return false
	}
	if done {
		r.filled.Store(true)
	}
	return done
}
