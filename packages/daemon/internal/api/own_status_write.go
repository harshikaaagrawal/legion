package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// issueOfOwnProject is the project step of every route that writes an issue's status for its
// caller (set_status, release_children, rerun_child). Each route takes it before it reads or writes
// anything of the issue, and the step makes no Dispatch call of its own. A key that is no issue key
// is refused 400 INVALID_ISSUE. An issue of another Dispatch project than the daemon's is refused
// 403 ISSUE_OF_ANOTHER_PROJECT, and the refusal names the issue, its project and the daemon's
// project. This is the rule the Dispatch consumer reads an event's key with (intake's
// projectIssueKey): the consumer drops every event of another project, so no record of this daemon
// follows such an issue, and its status is not this daemon's to write. A server given no Dispatch
// project (a test's) takes every issue key as its own (ownDispatchIssue).
func (s *server) issueOfOwnProject(w http.ResponseWriter, r *http.Request, key string) bool {
	if !claim.IsIssueKey(key) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ISSUE", fmt.Sprintf("%q is not a Dispatch issue key", key))
		return false
	}
	if !s.ownDispatchIssue(key) {
		project, _, _ := strings.Cut(key, "-")
		s.writeFailure(w, r, http.StatusForbidden, "ISSUE_OF_ANOTHER_PROJECT", fmt.Sprintf(
			"%s is an issue of the Dispatch project %s, and this daemon runs the Dispatch project %s, so it does not write the status of %s. Nothing was read or written for any issue of this request.",
			key, project, s.dispatchProject, key))
		return false
	}
	return true
}

// statusWriteLanded and statusWriteNotLanded are the two messages setDispatchStatus logs, one line
// per status write: the first for a write Dispatch took, the second for a write it did not take,
// because Dispatch refused it or it failed before Dispatch answered. The production check reads
// the first by its message. Neither holds an apostrophe, so a log filter quotes it plainly.
const (
	statusWriteLanded    = "api: a route wrote an issue status in Dispatch for its caller"
	statusWriteNotLanded = "api: a route did not write an issue status in Dispatch for its caller"
)

// statusWriteRoute is a route that writes an issue's status in Dispatch for its caller
// (setDispatchStatus): its name, which the write's log line names, and its answer to Dispatch's
// ISSUE_CHANGED, which says what its caller does next.
type statusWriteRoute struct {
	// name is the route's operation: set_status, release_children or rerun_child.
	name string
	// changed is the text of the route's 409 ISSUE_CHANGED for the write at reading, which
	// Dispatch refused because the reading's sequence is not the issue's last_seq.
	changed func(reading dispatch.Issue) string
}

// setStatusRoute is set_status, the controller's and the operator's status write. Its reading is
// the caller's expectedSequence alone, and Dispatch refuses any that is not the issue's last_seq:
// the issue changed after the caller's reading at it, or it is no sequence of the issue, one above
// the last_seq among them. Its text names both causes.
var setStatusRoute = statusWriteRoute{name: "set_status", changed: func(reading dispatch.Issue) string {
	return fmt.Sprintf("Dispatch refused the status write of %[1]s at sequence %[2]d: %[2]d is not %[1]s's last_seq in Dispatch, "+
		"because %[1]s changed after the reading at that sequence or %[2]d is not a sequence of %[1]s, so nothing was written. "+
		"Read %[1]s again (dispatch api --path /api/v1/issues/%[1]s), decide again, and call with its last_seq.", reading.Key, reading.LastSeq)
}}

// rerunChildRoute is rerun_child, whose reading is its own read of the child in the request.
var rerunChildRoute = statusWriteRoute{name: "rerun_child", changed: func(reading dispatch.Issue) string {
	return fmt.Sprintf("%s changed in Dispatch after this rerun read it at sequence %d, so nothing was written. Read it again and call rerun_child again.",
		reading.Key, reading.LastSeq)
}}

// statusWriteCaller is who a status write is made for, as the write's log line names it. Only
// callerOf builds one, from the grant the request was made with, so every status write names the
// identity that minted its grant and never the grant's id, which is the bearer of its calls and is
// never logged (credential.Grant.ID).
type statusWriteCaller struct{ name string }

// callerOf is the caller a grant names: `operator` for a controller grant the operator's bearer
// minted, `controller session <session>` for one a controller session minted (as controllerActor
// tells the two apart), and `<role> claim <token>` for a claim's grant, `architect claim <token>`
// on the architect routes.
func callerOf(grant credential.Grant) statusWriteCaller {
	switch {
	case grant.Operator:
		return statusWriteCaller{operatorCaller}
	case grant.Controller:
		return statusWriteCaller{controllerSessionCaller(grant.Session)}
	default:
		return statusWriteCaller{string(grant.Role) + " claim " + string(grant.Claim)}
	}
}

// setDispatchStatus is the one status write of the routes that write an issue's status in Dispatch
// for a caller (set_status, release_children, rerun_child). It writes as the daemon, fenced on
// reading, the issue as the caller decided the status on it (dispatch.Client.SetStatusAt), so a
// change Dispatch recorded after that reading, a person's move among them, is refused rather than
// written over. It returns the issue as Dispatch answered the write, which applyOwnStatusWrite
// applies to the record.
//
// A reading at no sequence (below 1) is refused 500 STATUS_WRITE_UNFENCED and nothing is written:
// Dispatch takes a write with no expected_sequence as unfenced, so no route may send one. Dispatch's
// ISSUE_CHANGED is answered 409 ISSUE_CHANGED with the route's own text, since its caller reads
// again rather than sending the same request again. Any other refusal of Dispatch is answered 502
// with Dispatch's code and message, and a write that failed before Dispatch answered 502
// DISPATCH_FAILED with the error, each naming the issue and the status. Every write leaves one line
// in the log, naming the route, the issue, the status, the caller and the sequence it was fenced
// on: statusWriteLanded for a write Dispatch took, statusWriteNotLanded with the code and the error
// for one it did not. A test's seam (Options.StatusWriteRead) is told of the write between the
// reading and the write.
func (s *server) setDispatchStatus(w http.ResponseWriter, r *http.Request, route statusWriteRoute, caller statusWriteCaller, reading dispatch.Issue, status string) (dispatch.Issue, bool) {
	named := []any{"route", route.name, "issue", reading.Key, "status", status, "caller", caller.name, "sequence", reading.LastSeq}
	notWritten := func(httpStatus int, code, message string) (dispatch.Issue, bool) {
		s.writeFailure(w, r, httpStatus, code, message)
		return dispatch.Issue{}, false
	}
	if reading.LastSeq < 1 {
		message := fmt.Sprintf("the status write of %s to %s names no Dispatch reading to fence on (sequence %d), so nothing was written", reading.Key, status, reading.LastSeq)
		s.logFailure(statusWriteNotLanded, append(named, "code", "STATUS_WRITE_UNFENCED", "error", message)...)
		return notWritten(http.StatusInternalServerError, "STATUS_WRITE_UNFENCED", message)
	}
	if s.dispatch == nil {
		s.logFailure(statusWriteNotLanded, append(named, "code", "DISPATCH_UNAVAILABLE", "error", "Dispatch is unavailable")...)
		return notWritten(http.StatusInternalServerError, "DISPATCH_UNAVAILABLE", "Dispatch is unavailable")
	}
	if s.statusWriteRead != nil {
		s.statusWriteRead(r.Context(), route.name, reading.Key)
	}
	written, err := s.dispatch.SetStatusAt(r.Context(), reading, status)
	var refusal *dispatch.Error
	switch {
	case errors.As(err, &refusal):
		s.log.Warn(statusWriteNotLanded, append(named, "code", refusal.Code, "error", refusal.Message)...)
		if refusal.Code == "ISSUE_CHANGED" {
			return notWritten(http.StatusConflict, "ISSUE_CHANGED", route.changed(reading))
		}
		return notWritten(http.StatusBadGateway, refusal.Code, fmt.Sprintf("Dispatch refused the status write of %s to %s: %s", reading.Key, status, refusal.Message))
	case err != nil:
		s.logRequestFailure(r, err, statusWriteNotLanded, append(named, "code", "DISPATCH_FAILED")...)
		return notWritten(http.StatusBadGateway, "DISPATCH_FAILED", fmt.Sprintf("Dispatch status write of %s to %s failed: %v", reading.Key, status, err))
	}
	s.log.Info(statusWriteLanded, named...)
	return written, true
}

// applyOwnStatusWrite applies the daemon's own status write to the record in the request that made
// it, as the write's event applies it when the Dispatch consumer delivers it. Without it the record
// moved only on that event, so every route that writes a status waited for the consumer: a consumer
// running half an hour behind left a released child unrecorded, and its tree's architect waiting on
// it, for that half hour.
//
// written is the issue as Dispatch answered the write, the state the write's event carries, at that
// event's sequence (intake.OwnStatusWrite). It applies through the fact path every event takes, under
// the fact lock and with the same handlers, as Dispatch's view of the issue that settles under the
// lock (intake.DispatchIssue.Observed): an issue the workflow still does not record takes the view,
// as the consumer prepares an unrecorded issue's event; one it records takes the event itself, with
// the daemon's own actor. Either way the record stands at the write's sequence, so the event, when
// the consumer delivers it, is at or below the record's sequence and changes nothing, in the
// workflow, in admission and in the Dispatch mirror alike. The event is a status move
// (intake.DispatchIssue.StatusMove): it lands ahead of events the consumer has not delivered, so the
// workflow takes its status even where the record last saw Dispatch at it. A Dispatch that
// answered no sequence gives the event no fence to find, so nothing applies here and the event
// applies the write when the consumer delivers it. No route writes an issue of another Dispatch
// project, since each refuses one before it writes (issueOfOwnProject), and the record would not
// take one either: the consumer records no event of another project, which it decodes to no fact,
// or to a rank input that names no issue (intake's decodeMessage, intake.ForeignIssue), so
// recordOwnStatusWrite keeps its own check of the project.
//
// Once the write has landed, a failure here leaves the record to the event, and the caller is
// answered so (recordOwnStatusWrite says which failure). A route that writes the status again on
// its retry gets the issue back at the sequence of that write's own event, and applies it then.
// requester and person are who asked the route for the write (ownWriteAsker).
func (s *server) applyOwnStatusWrite(w http.ResponseWriter, r *http.Request, written dispatch.Issue, requester claim.Role, person string) bool {
	if failure := s.recordOwnStatusWrite(r.Context(), written, requester, person); failure != nil {
		s.writeFailure(w, r, failure.status, failure.code, failure.message)
		return false
	}
	return true
}

// operatorPerson is the person a write through the operator's grant names (PersonActor): the
// operator's bearer names no one, so the write names the operator.
const operatorPerson = "operator"

// ownWriteAsker is who asked set_status for its write, by the grant it redeemed: a person
// (record.RequesterPerson), named operatorPerson, for the operator's grant (`legion issue status`,
// credential.Grant.Operator), and the controller for a controller session's. A person's request
// ends with no pull request only on that person's word.
func ownWriteAsker(grant credential.Grant) (claim.Role, string) {
	if grant.Operator {
		return record.RequesterPerson, operatorPerson
	}
	return claim.RoleController, ""
}

// ownWriteFailure is why the record did not take the daemon's own status write in the request that
// made it, as a route answers it.
type ownWriteFailure struct {
	status        int
	code, message string
}

// recordOwnStatusWrite is applyOwnStatusWrite's work, answering nothing, for a route that does not
// fail its call when the record does not take a write that landed: release_children, whose write's
// event records the child when the consumer delivers it. It reports why the record did not take the
// write, or nil when it did or when there was nothing to apply. The write's event says who asked
// (intake.OwnStatusWrite): requester, and person where a person asked through the operator's grant.
func (s *server) recordOwnStatusWrite(ctx context.Context, written dispatch.Issue, requester claim.Role, person string) *ownWriteFailure {
	if written.LastSeq <= 0 || !s.ownDispatchIssue(written.Key) {
		return nil
	}
	event := intake.OwnStatusWrite(written, requester, person)
	fact := intake.ObservedIssue(written)
	fact.Delivered = &event
	if s.prepare != nil {
		prepared, err := s.prepare(ctx, fact)
		var later *intake.RetryLater
		switch {
		case errors.As(err, &later):
			return &ownWriteFailure{http.StatusConflict, "STATUS_APPLY_BACKOFF", fmt.Sprintf("%s: Dispatch shows %s; %v; retry after %s", written.Key, written.Status, err, later.After)}
		case err != nil:
			return &ownWriteFailure{http.StatusBadGateway, "REPOSITORY_READ_FAILED", fmt.Sprintf("Dispatch shows %s %s, but its repository could not be read: %v; retry", written.Key, written.Status, err)}
		}
		fact = prepared
	}
	result, err := s.apply(ctx, "api", requestFactID("status/own-write"), fact)
	if err != nil {
		return &ownWriteFailure{http.StatusInternalServerError, "FACT_APPLY_FAILED", fmt.Sprintf("Dispatch shows %s %s, but the record did not take it (%v); retry", written.Key, written.Status, err)}
	}
	if result.Refusal != nil {
		return &ownWriteFailure{result.Refusal.Status, result.Refusal.Code, result.Refusal.Message}
	}
	return nil
}

// ownDispatchIssue says whether key is an issue of the daemon's own Dispatch project, by its key's
// project as intake's projectIssueKey reads it. It is the project half of issueOfOwnProject, and
// recordOwnStatusWrite asks it again before the record takes a write. A server given no Dispatch
// project (a test's) takes every key as its own.
func (s *server) ownDispatchIssue(key string) bool {
	project, _, _ := strings.Cut(key, "-")
	return s.dispatchProject == "" || project == s.dispatchProject
}
