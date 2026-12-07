package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sjawhar/legion/daemon/internal/ghconfig"
)

var errGhBudgetState = errors.New("the session REST budget state could not be read or safely written. No free allowance can be assumed (" + ghconfig.SessionRESTBudgetVariable + ")")

// ghBudget shares one allowance between relay and direct curl requests. The clock is immutable
// once requests start; tests inject it to exercise hour boundaries without waiting.
type ghBudget struct {
	dir, session string
	uid, limit   int
	now          func() time.Time
	stderr       io.Writer
	told         sync.Once
}

type ghBudgetState struct {
	Hour  time.Time `json:"hour"`
	Count int       `json:"count"`
}

type ghBudgetReservation struct {
	budget *ghBudget
	hour   time.Time
	ctx    context.Context
	done   sync.Once
}

type ghBudgetSpent struct {
	limit, count int
	hour         time.Time
}

func (e *ghBudgetSpent) Error() string {
	return fmt.Sprintf("this session's budget of %d REST calls to api.github.com an hour is spent: %d calls since %s; it renews at %s (%s)",
		e.limit, e.count, e.hour.Format("15:04Z"), e.hour.Add(time.Hour).Format("15:04Z"), ghconfig.SessionRESTBudgetVariable)
}

func newGhBudget(env map[string]string, stderr io.Writer) (*ghBudget, error) {
	limit := ghconfig.DefaultSessionRESTBudget
	if value, set := env[ghconfig.SessionRESTBudgetVariable]; set {
		var err error
		limit, err = strconv.Atoi(value)
		if err != nil || limit <= 0 {
			return nil, fmt.Errorf("%s must be a positive integer", ghconfig.SessionRESTBudgetVariable)
		}
	}
	session := agentSession(env)
	if session == "" {
		return nil, nil
	}
	base := env["XDG_STATE_HOME"]
	if base == "" && env["HOME"] != "" {
		base = filepath.Join(env["HOME"], ".local", "state")
	}
	dir := ""
	if filepath.IsAbs(base) {
		dir = filepath.Join(base, "legion-gh", "budget")
	}
	return &ghBudget{dir: dir, session: session, uid: os.Getuid(), limit: limit, now: time.Now, stderr: stderr}, nil
}

func ghBudgetCounts(request *http.Request) bool {
	return strings.EqualFold(request.URL.Hostname(), "api.github.com") && request.URL.Path != "/graphql" &&
		(request.Method != http.MethodGet || request.URL.Path != "/rate_limit")
}

func ghBudgetRefused(err error) bool {
	var spent *ghBudgetSpent
	return errors.As(err, &spent) || errors.Is(err, errGhBudgetState)
}

func (b *ghBudget) report(err error) {
	if b != nil && ghBudgetRefused(err) && b.stderr != nil {
		b.told.Do(func() { fmt.Fprintln(b.stderr, "legion gh: "+err.Error()) })
	}
}

// reserve persists the charge before any request can leave the process. A crash after this
// point can cost an allowance, never create one. Only a known 304 or no answer refunds it.
func (b *ghBudget) reserve(request *http.Request) (*ghBudgetReservation, error) {
	if b == nil || !ghBudgetCounts(request) {
		return nil, nil
	}
	if err := request.Context().Err(); err != nil {
		return nil, err
	}
	var hour time.Time
	err := b.withLock(request.Context(), func() error {
		if err := request.Context().Err(); err != nil {
			return err
		}
		hour = b.now().UTC().Truncate(time.Hour)
		state, exists, err := b.read()
		if err != nil {
			return err
		}
		if !exists || state.Hour.Before(hour) {
			state = ghBudgetState{Hour: hour}
		} else if state.Hour.After(hour) {
			// A backwards clock must not reopen an hour whose requests were already sent.
			return errGhBudgetState
		}
		if state.Count >= b.limit {
			return &ghBudgetSpent{limit: b.limit, count: state.Count, hour: hour}
		}
		state.Count++
		return b.store(state)
	})
	if err != nil {
		b.report(err)
		return nil, err
	}
	return &ghBudgetReservation{budget: b, hour: hour, ctx: request.Context()}, nil
}

func (r *ghBudgetReservation) finish(status int) {
	if r == nil {
		return
	}
	r.done.Do(func() {
		if status != 0 && status != http.StatusNotModified {
			return
		}
		b := r.budget
		// Even a canceled request refunds when the lock is free. If another writer holds
		// it, wait only for this request's context, then conservatively keep the charge.
		// Never retry a possibly persisted refund, or refund a newer hour's reservation.
		err := b.withLock(r.ctx, func() error {
			state, exists, err := b.read()
			if err != nil {
				return err
			}
			if !exists {
				return errGhBudgetState
			}
			if !state.Hour.Equal(r.hour) {
				return nil
			}
			if state.Count <= 0 {
				return errGhBudgetState
			}
			state.Count--
			return b.store(state)
		})
		if err != nil && b.stderr != nil {
			fmt.Fprintln(b.stderr, "legion gh: could not refund the session REST reservation, keeping its charge: "+err.Error())
		}
	})
}

// Classify storage failures; leave cancellations and spent allowances unchanged.
func (b *ghBudget) withLock(ctx context.Context, work func() error) error {
	err := ghWithDirLock(ctx, b.dir, b.uid, work)
	if err == nil || ghBudgetRefused(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if b.dir == "" {
		return fmt.Errorf("%w: no state directory: XDG_STATE_HOME and HOME are unset or the configured state path is not absolute", errGhBudgetState)
	}
	return fmt.Errorf("%w: %s: %w", errGhBudgetState, b.dir, err)
}

func (b *ghBudget) read() (ghBudgetState, bool, error) {
	name := b.session + ".json"
	if _, err := os.Lstat(filepath.Join(b.dir, name)); os.IsNotExist(err) {
		return ghBudgetState{}, false, nil
	} else if err != nil {
		return ghBudgetState{}, false, errGhBudgetState
	}
	file, _, err := ghOpenPrivate(b.dir, name, b.uid)
	if err != nil {
		return ghBudgetState{}, false, errGhBudgetState
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 4097))
	var stored struct {
		Hour  *time.Time `json:"hour"`
		Count *int       `json:"count"`
	}
	if err != nil {
		return ghBudgetState{}, false, errGhBudgetState
	}
	if len(data) > 4096 || json.Unmarshal(data, &stored) != nil || stored.Hour == nil || stored.Count == nil ||
		stored.Hour.IsZero() || !stored.Hour.Equal(stored.Hour.UTC().Truncate(time.Hour)) || *stored.Count < 0 {
		return ghBudgetState{}, false, fmt.Errorf("%w: malformed JSON state in %q. Stop this session's requests. After the next UTC hour begins, remove only this owned private regular file, then retry",
			errGhBudgetState, filepath.Join(b.dir, name))
	}
	return ghBudgetState{Hour: stored.Hour.UTC(), Count: *stored.Count}, true, nil
}

func (b *ghBudget) store(state ghBudgetState) error {
	data, err := json.Marshal(state)
	if err != nil || ghReplaceFile(filepath.Join(b.dir, b.session+".json"), ".budget-", data) != nil {
		return errGhBudgetState
	}
	// A cleanup failure cannot undo the reservation already persisted above.
	entries, err := os.ReadDir(b.dir)
	if err != nil {
		return errGhBudgetState
	}
	oldest := b.now().Add(-24 * time.Hour)
	for _, entry := range entries {
		session, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || session == b.session || !sessionIDRule.MatchString(session) {
			continue
		}
		file, info, err := ghOpenPrivate(b.dir, entry.Name(), b.uid)
		if err != nil {
			continue
		}
		file.Close()
		if !info.ModTime().After(oldest) {
			if err := os.Remove(filepath.Join(b.dir, entry.Name())); err != nil && !os.IsNotExist(err) {
				return errGhBudgetState
			}
		}
	}
	return nil
}

func ghBudgetResponse(w http.ResponseWriter, err error) {
	status := http.StatusServiceUnavailable
	var spent *ghBudgetSpent
	if errors.As(err, &spent) {
		status = http.StatusTooManyRequests
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(spent.hour.Add(time.Hour).Unix(), 10))
		w.Header().Set("X-RateLimit-Resource", "legion-session")
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Message string `json:"message"`
	}{err.Error()})
}
