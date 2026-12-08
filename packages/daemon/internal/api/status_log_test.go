package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/testport"
)

// The two lines a status write of a route leaves in the daemon's log, one for a write Dispatch
// took and one for a write it refused or that failed before it answered. The production check
// reads the first by its message, so each is held whole.
const (
	statusWrittenLine    = "api: a route wrote an issue status in Dispatch for its caller"
	statusNotWrittenLine = "api: a route did not write an issue status in Dispatch for its caller"
)

// statusCall is one call of a route that writes an issue's status in Dispatch for its caller, as
// it was made: the route, the issue and the status it writes, the caller and the sequence its log
// line names, the grant it was made with and the daemon's answer.
type statusCall struct {
	route, issue, status, caller string
	sequence                     int64
	grant                        string
	answer                       *httptest.ResponseRecorder
}

// statusCaller makes one call of a route that writes a status for its caller, on statusHarness.
type statusCaller func(t *testing.T, h *harness, handlers []intake.Handler, statuses *statusRecorder) statusCall

// statusRoutes is each member of the class of routes that write a status for a caller, by the
// callers the daemon tells apart: set_status under a controller session's grant and under the
// operator's, release_children and rerun_child, each under an architect's grant.
var statusRoutes = []struct {
	name string
	call statusCaller
}{
	{"set_status under a controller session's grant", func(t *testing.T, h *harness, _ []intake.Handler, _ *statusRecorder) statusCall {
		return setStatusCall(h, h.controllerSession(), "controller session "+controllerSession)
	}},
	{"set_status under the operator's grant", func(t *testing.T, h *harness, _ []intake.Handler, _ *statusRecorder) statusCall {
		return setStatusCall(h, controllerGrant(t, h).GrantID, "operator")
	}},
	{"release_children", func(t *testing.T, h *harness, _ []intake.Handler, statuses *statusRecorder) statusCall {
		architect := newLiveClaim(t, h, statusRoot, claim.RoleArchitect)
		statuses.issues[firstReleased] = childOfStatusRoot(firstReleased, "backlog", 6)
		grant := architect.grant(t)
		answer := h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{"grantId": grant, "issues": []string{firstReleased}}, nil)
		return statusCall{route: "release_children", issue: firstReleased, status: "todo", caller: "architect claim " + string(architect.token),
			sequence: 6, grant: grant, answer: answer}
	}},
	{"rerun_child", func(t *testing.T, h *harness, handlers []intake.Handler, statuses *statusRecorder) statusCall {
		architect := newLiveClaim(t, h, statusRoot, claim.RoleArchitect)
		ownersBacklog(t, h, handlers, statuses, architect, statusChild)
		grant := architect.grant(t)
		answer := h.request(http.MethodPost, "/legion/v1/children/rerun", map[string]any{"grantId": grant, "issue": statusChild}, nil)
		return statusCall{route: "rerun_child", issue: statusChild, status: "todo", caller: "architect claim " + string(architect.token),
			sequence: 5, grant: grant, answer: answer}
	}},
}

// setStatusCall is set_status of statusChild to backlog under grant, at the sequence 4 Dispatch
// shows it at, which the route writes for caller.
func setStatusCall(h *harness, grant, caller string) statusCall {
	answer := h.request(http.MethodPost, "/legion/v1/issues/status", map[string]any{
		"grantId": grant, "issue": statusChild, "status": "backlog", "expectedSequence": 4,
	}, nil)
	return statusCall{route: "set_status", issue: statusChild, status: "backlog", caller: caller, sequence: 4, grant: grant, answer: answer}
}

// childOfStatusRoot is an issue under statusRoot that Dispatch shows at status and seq.
func childOfStatusRoot(key, status string, seq int64) dispatch.Issue {
	root := statusRoot
	return dispatch.Issue{Key: key, ResolvedRepo: "acme/widgets", Title: key, Status: status, Parent: &root, Rank: "C", LastSeq: seq}
}

// Each status write that set_status, release_children or rerun_child makes in Dispatch leaves one
// line in the daemon's log, naming the route, the issue, the status written, the sequence it was
// fenced on and the caller: the controller session that minted a controller grant, `operator` for
// one the operator's bearer minted, and the claim an architect's grant was minted for. The caller
// is built from who minted the grant, never from the grant's id, which is the bearer of its calls
// and is never logged (credential.Grant.ID).
func TestStatusWritesLogTheirCaller(t *testing.T) {
	for _, row := range statusRoutes {
		t.Run(row.name, func(t *testing.T) {
			h, handlers, statuses := statusHarness(t)
			call := row.call(t, h, handlers, statuses)
			if call.answer.Code != http.StatusOK {
				t.Fatalf("%s = %d %s, want 200", call.route, call.answer.Code, call.answer.Body)
			}
			call.wantNamedBy(t, oneStatusLine(t, h, statusWrittenLine))
			if lines := statusLines(t, h, statusNotWrittenLine); len(lines) != 0 {
				t.Errorf("the log holds %d lines %q for a write that landed, want none: %v", len(lines), statusNotWrittenLine, lines)
			}
			wantNoGrantID(t, h, call.grant)
		})
	}
}

// A status write of set_status, release_children or rerun_child that Dispatch refuses, or that
// fails before Dispatch answers, leaves one line naming the route, the issue, the status, the
// sequence, the caller, the code and the error, and the route's answer carries the cause beside its
// code: `Dispatch status write of <KEY> to <status> failed: <the error>` for a write that got no
// answer, `Dispatch refused the status write of <KEY> to <status>: <Dispatch's message>` for
// Dispatch's refusal. The Dispatch of the first rows answers each read and fails the status write
// before it answers: the write meets a refused connection, which the architect routes reach only
// after their reads.
func TestFailedStatusWritesRecordTheirCause(t *testing.T) {
	for _, row := range statusRoutes {
		t.Run(row.name+" whose write meets a refused connection", func(t *testing.T) {
			h, handlers, statuses := statusHarnessOver(t, refusingStatusWrites(t))
			call := row.call(t, h, handlers, statuses)
			cause := refused(t, call.answer, http.StatusBadGateway, "DISPATCH_FAILED")
			if prefix := fmt.Sprintf("Dispatch status write of %s to %s failed: ", call.issue, call.status); !strings.HasPrefix(cause, prefix) ||
				!strings.Contains(cause, "connection refused") {
				t.Fatalf("the DISPATCH_FAILED answer says %q, want %q followed by the dial's error (connection refused)", cause, prefix)
			}
			line := oneStatusLine(t, h, statusNotWrittenLine)
			call.wantNamedBy(t, line)
			if line["code"] != "DISPATCH_FAILED" || !strings.Contains(line["error"], "connection refused") {
				t.Errorf("the line of the failed write has code %q and error %q, want DISPATCH_FAILED and the dial's error (connection refused)", line["code"], line["error"])
			}
			if lines := statusLines(t, h, statusWrittenLine); len(lines) != 0 {
				t.Errorf("the log holds %d lines %q for a write that failed, want none: %v", len(lines), statusWrittenLine, lines)
			}
			wantNoGrantID(t, h, call.grant)
		})
		t.Run(row.name+" whose write Dispatch refuses", func(t *testing.T) {
			h, handlers, statuses := statusHarness(t)
			statuses.err = &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "issue not found"}
			call := row.call(t, h, handlers, statuses)
			want := fmt.Sprintf("Dispatch refused the status write of %s to %s: issue not found", call.issue, call.status)
			if cause := refused(t, call.answer, http.StatusBadGateway, "NOT_FOUND"); cause != want {
				t.Fatalf("the NOT_FOUND answer says %q, want %q", cause, want)
			}
			line := oneStatusLine(t, h, statusNotWrittenLine)
			call.wantNamedBy(t, line)
			if line["code"] != "NOT_FOUND" || !strings.Contains(line["error"], "issue not found") {
				t.Errorf("the line of the refused write has code %q and error %q, want NOT_FOUND and Dispatch's message (issue not found)", line["code"], line["error"])
			}
			if lines := statusLines(t, h, statusWrittenLine); len(lines) != 0 {
				t.Errorf("the log holds %d lines %q for a write Dispatch refused, want none: %v", len(lines), statusWrittenLine, lines)
			}
			wantNoGrantID(t, h, call.grant)
		})
	}
}

// wantNamedBy holds line to the route, issue, status, caller and sequence of the call.
func (c statusCall) wantNamedBy(t *testing.T, line map[string]string) {
	t.Helper()
	for key, want := range map[string]string{
		"route": c.route, "issue": c.issue, "status": c.status, "caller": c.caller, "sequence": strconv.FormatInt(c.sequence, 10),
	} {
		if line[key] != want {
			t.Errorf("the line's %s = %q, want %q: %v", key, line[key], want, line)
		}
	}
}

// wantNoGrantID holds the whole of the server's log to never naming grant, the id of the grant a
// call was made with, which is the bearer of every call made with it.
func wantNoGrantID(t *testing.T, h *harness, grant string) {
	t.Helper()
	if grant == "" {
		t.Fatal("the call names no grant id to look for")
	}
	if strings.Contains(h.serverLog.String(), grant) {
		t.Errorf("the log names the grant's id %q, the bearer of its calls:\n%s", grant, h.serverLog)
	}
}

// oneStatusLine is the one line of the server's log whose message is msg; a log with no such line,
// or more than one, fails the test.
func oneStatusLine(t *testing.T, h *harness, msg string) map[string]string {
	t.Helper()
	lines := statusLines(t, h, msg)
	if len(lines) != 1 {
		t.Fatalf("the log holds %d lines %q, want one:\n%s", len(lines), msg, h.serverLog)
	}
	return lines[0]
}

// statusLines is every line of the server's log whose message is msg, each as its attributes by
// key (textLogAttributes).
func statusLines(t *testing.T, h *harness, msg string) []map[string]string {
	t.Helper()
	var found []map[string]string
	for line := range strings.Lines(h.serverLog.String()) {
		attributes, err := textLogAttributes(strings.TrimSuffix(line, "\n"))
		if err != nil {
			t.Fatalf("the log line %q is not in slog's text format: %v", line, err)
		}
		if attributes["msg"] == msg {
			found = append(found, attributes)
		}
	}
	return found
}

// textLogAttributes reads one line of slog's text format (slog.TextHandler, the harness's log) as
// its attributes by key: `key=value` pairs parted by a space, a value quoted as Go quotes a string
// where it holds a space, a quote, an equals sign or a character that does not print.
func textLogAttributes(line string) (map[string]string, error) {
	attributes := map[string]string{}
	for line != "" {
		key, rest, found := strings.Cut(line, "=")
		if !found || key == "" || strings.Contains(key, " ") {
			return nil, fmt.Errorf("%q is no key=value pair", line)
		}
		var value string
		if strings.HasPrefix(rest, `"`) {
			quoted, err := strconv.QuotedPrefix(rest)
			if err != nil {
				return nil, fmt.Errorf("the value of %s: %w", key, err)
			}
			if value, err = strconv.Unquote(quoted); err != nil {
				return nil, fmt.Errorf("the value of %s: %w", key, err)
			}
			rest = strings.TrimPrefix(rest[len(quoted):], " ")
		} else {
			value, rest, _ = strings.Cut(rest, " ")
		}
		attributes[key] = value
		line = rest
	}
	return attributes, nil
}

// refusedStatusWrites is the Dispatch: every read answers from the fake, and every status write
// goes through the real client (dispatch.HTTPClient) to an address that refuses the connection
// (testport.Refused), so the write fails before Dispatch answers, as a Dispatch that is down fails
// it.
type refusedStatusWrites struct {
	*statusRecorder
	client *dispatch.HTTPClient
}

// refusingStatusWrites is statusHarnessOver's Dispatch whose status writes meet a refused
// connection (refusedStatusWrites), over the harness's fake.
func refusingStatusWrites(t *testing.T) func(*statusRecorder) dispatch.Client {
	t.Helper()
	address := testport.Refused(t)
	return func(fake *statusRecorder) dispatch.Client {
		return refusedStatusWrites{statusRecorder: fake, client: dispatch.New("http://"+address, nil)}
	}
}

func (d refusedStatusWrites) SetStatusAt(ctx context.Context, reading dispatch.Issue, status string) (dispatch.Issue, error) {
	return d.client.SetStatusAt(ctx, reading, status)
}

// SetStatusMarked meets the refused connection too, as SetStatusAt does: without it the embedded
// fake's own would take the write.
func (d refusedStatusWrites) SetStatusMarked(ctx context.Context, reading dispatch.Issue, status, _ string, _ int) (dispatch.Issue, error) {
	return d.SetStatusAt(ctx, reading, status)
}
