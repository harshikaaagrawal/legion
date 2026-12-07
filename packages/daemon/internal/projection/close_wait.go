// Package projection: this file holds what an issue's close waits for, as the state shows it
// (api.Issue.CloseWait), and the sentence `why` reads for an issue in verifying.
package projection

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// closeWaitView is what issue's close waits for (api.CloseWaitView), read from the stored wait its
// row holds (record.StoredWait), which close-wait.md renders, so the state and the document name
// the same items with the same since. An issue in verifying carries every item of it. One in retro
// or merging, or held from either, carries its reported defects, its nextChanges and its since
// where set, and only where it holds a defect: nothing else of the close is read before the
// merge, and what an earlier entry into
// verifying left in the row is no wait of the change now running. Every other issue, and one with
// no stored wait, carries none.
func closeWaitView(issue record.Issue) (*api.CloseWaitView, error) {
	at := record.StandsAt(issue)
	verifying := at == phase.Verifying
	if len(issue.CloseWait) == 0 || !verifying && !record.AcceptedPhase(at) {
		return nil, nil
	}
	var stored record.StoredWait
	if err := json.Unmarshal(issue.CloseWait, &stored); err != nil {
		return nil, fmt.Errorf("read the stored wait of %s: %w", issue.Key, err)
	}
	if !verifying && len(stored.Defects) == 0 {
		return nil, nil
	}
	view := &api.CloseWaitView{NextChanges: issue.NextChanges}
	if since := issue.CloseWaitSince; since != nil {
		at := since.UTC()
		view.Since = &at
	}
	if n := len(stored.Defects); n > 0 {
		view.Defects = make([]api.CloseWaitDefectView, n)
		for i, defect := range stored.Defects {
			view.Defects[i] = api.CloseWaitDefectView{ID: strconv.FormatInt(defect.ID, 10), Kind: string(defect.Kind),
				Role: string(defect.Role), Text: defect.Text, Head: defect.Head, Check: defect.Check, Since: defect.Since}
		}
	}
	if !verifying {
		return view, nil
	}
	view.Beneath = closeWaitIssues(stored.Beneath)
	view.OpenChildren = closeWaitIssues(stored.OpenChildren)
	if n := len(stored.Checks); n > 0 {
		view.Checks = make([]api.CloseWaitCheckView, n)
		for i, check := range stored.Checks {
			view.Checks[i] = api.CloseWaitCheckView{ID: check.ID, When: check.When, Answer: check.Answer, Reason: check.Reason, Since: check.Since}
		}
	}
	if production := stored.Production; production != nil {
		v := closeWaitProduction(*production)
		view.Production = &v
	}
	for _, production := range stored.ProductionChecks {
		v := closeWaitProduction(production)
		v.OpenedAt = production.OpenedAt
		view.ProductionChecks = append(view.ProductionChecks, v)
	}
	if unapproved := stored.Unapproved; unapproved != nil {
		view.Unapproved = &api.CloseWaitUnapprovedView{Checks: unapproved.Checks, Since: unapproved.Since}
	}
	if unread := stored.Unread; unread != nil {
		view.Unread = &api.CloseWaitUnreadView{Cause: unread.Cause, Since: unread.Since}
	}
	return view, nil
}

func closeWaitProduction(production record.WaitProduction) api.CloseWaitProductionView {
	return api.CloseWaitProductionView{State: production.State, Generation: production.Generation, Merge: production.MergeSHA,
		Outcome: string(production.Outcome), NextLookAt: production.NextLookAt, Since: production.Since}
}

// closeWaitIssues is the issues of a stored wait as the state shows them.
func closeWaitIssues(issues []record.WaitIssue) []api.CloseWaitIssueView {
	if len(issues) == 0 {
		return nil
	}
	views := make([]api.CloseWaitIssueView, len(issues))
	for i, waiting := range issues {
		views[i] = api.CloseWaitIssueView{Key: waiting.Key, Status: waiting.Status, Since: waiting.Since}
	}
	return views
}

// closeWaitReason is the sentence `why` reads for an issue in verifying (api.WhyWaiting): the
// first thing its close waits for, in the order close-wait.md lists the items, or that it waits
// for the next read of its checks where its stored wait names nothing yet. Each item's clause is
// built through closeWaitItem, which leaves the clause off when its value is empty, so every
// sentence reads whole whatever the stored wait holds — a status, a state, a cause or a check
// list the daemon wrote empty.
func closeWaitReason(wait *api.CloseWaitView) string {
	const next = "It waits in verifying for the next read of its checks."
	switch {
	case wait == nil:
		return next
	case wait.Unread != nil:
		return closeWaitItem("a read of its checks that counts", ": ", wait.Unread.Cause)
	case wait.Unapproved != nil:
		return closeWaitItem("a person's approval of its Verification document", ", since these checks changed: ", strings.Join(wait.Unapproved.Checks, ", "))
	case len(wait.Checks) > 0:
		check := wait.Checks[0]
		if check.Answer == "" {
			return closeWaitItem(fmt.Sprintf("check %s, which has no answer yet", check.ID), ": ", check.Reason)
		}
		answer := check.Answer
		if check.Reason != "" {
			answer += ", " + check.Reason
		}
		return closeWaitItem(fmt.Sprintf("check %s, which Dispatch answers", check.ID), " ", answer)
	case wait.Production != nil:
		return closeWaitItem(fmt.Sprintf("its production check of generation %d", wait.Production.Generation), ", which is ", wait.Production.State)
	case len(wait.Beneath) > 0:
		return closeWaitItem(fmt.Sprintf("%s beneath it", wait.Beneath[0].Key), ", which is ", wait.Beneath[0].Status)
	case len(wait.OpenChildren) > 0:
		return closeWaitItem(fmt.Sprintf("its open child %s", wait.OpenChildren[0].Key), ", which is ", wait.OpenChildren[0].Status)
	case len(wait.Defects) > 0:
		defect := wait.Defects[0]
		if defect.Role == "" {
			return closeWaitPrefix + fmt.Sprintf("defect %s, which its next change carries.", defect.ID)
		}
		return closeWaitPrefix + fmt.Sprintf("defect %s, which the %s reported and its next change carries.", defect.ID, defect.Role)
	}
	return next
}

// closeWaitPrefix leads every sentence closeWaitReason writes for an issue whose close waits on a
// named item.
const closeWaitPrefix = "It waits in verifying, and its close waits for "

// closeWaitItem renders the sentence "<closeWaitPrefix><subject>" with its trailing clause,
// leaving the clause off when value is empty so the sentence reads whole whatever the stored wait
// holds. connector joins the subject to value (", which is ", ": "), and a trailing period on
// value is dropped so a cause or a reason that ends in one is not doubled.
func closeWaitItem(subject, connector, value string) string {
	if value == "" {
		return closeWaitPrefix + subject + "."
	}
	return closeWaitPrefix + subject + connector + strings.TrimSuffix(value, ".") + "."
}
