package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DISPATCH_PROJECT_OWNER_FALLBACK": func(t *testing.T) {
		if boot := resolveWith(t, map[string]string{"DISPATCH_PROJECT_OWNER_FALLBACK": " operator@example.com "}); boot.ProjectOwnerFallback != "operator@example.com" {
			t.Errorf("ProjectOwnerFallback = %q", boot.ProjectOwnerFallback)
		}
		if boot := resolveWith(t, nil); boot.ProjectOwnerFallback != "" {
			t.Errorf("unset: ProjectOwnerFallback = %q", boot.ProjectOwnerFallback)
		}
		for _, value := range []string{"Operator@example.com", "operator", "operator@", "@example.com", "operator@example.com,carol@example.com", "op erator@example.com"} {
			refusedWith(t, map[string]string{"DISPATCH_PROJECT_OWNER_FALLBACK": value}, "DISPATCH_PROJECT_OWNER_FALLBACK must be a lowercase email")
		}
		// Its reader, the boot's owner check (store.EnsureProjectOwners), is
		// TestTheOwnerFallbackGrantsAnOwnerAtBoot, whose two process boots run beside the
		// package's other tests.
	},
	"DISPATCH_NEW_ISSUE_LABEL": func(t *testing.T) {
		// The label an issue the bar files from a person's typed words carries, trimmed as
		// every other name of the table is, and empty when nothing names one.
		if boot := resolveWith(t, map[string]string{"DISPATCH_NEW_ISSUE_LABEL": " from-the-bar "}); boot.NewIssueLabel != "from-the-bar" {
			t.Errorf("NewIssueLabel = %q", boot.NewIssueLabel)
		}
		if boot := resolveWith(t, map[string]string{}); boot.NewIssueLabel != "" {
			t.Errorf("unset: NewIssueLabel = %q, want the issue to carry no label", boot.NewIssueLabel)
		}
	},
	"DISPATCH_NEW_ISSUE_SESSION": func(t *testing.T) {
		// The session that issue is routed to, and that its first message goes to; unset, the
		// issue is still made and no conversation is started on it.
		if boot := resolveWith(t, map[string]string{"DISPATCH_NEW_ISSUE_SESSION": " 0199e2a0-1111-7000-8000-000000000001 "}); boot.NewIssueSession != "0199e2a0-1111-7000-8000-000000000001" {
			t.Errorf("NewIssueSession = %q", boot.NewIssueSession)
		}
		if boot := resolveWith(t, map[string]string{}); boot.NewIssueSession != "" {
			t.Errorf("unset: NewIssueSession = %q, want no conversation started", boot.NewIssueSession)
		}
	},
	"DISPATCH_SPEC_ROOTS": func(t *testing.T) {
		// The issue keys of the roots of The Spec, trimmed, and empty when nothing names one.
		if boot := resolveWith(t, map[string]string{"DISPATCH_SPEC_ROOTS": " ACME-1 "}); boot.SpecRoots != "ACME-1" {
			t.Errorf("SpecRoots = %q", boot.SpecRoots)
		}
		if boot := resolveWith(t, map[string]string{}); boot.SpecRoots != "" {
			t.Errorf("unset: SpecRoots = %q, want no root named", boot.SpecRoots)
		}
		// Its readers: main builds the form of The Spec from it (api.NewSpecForm) before the boot's
		// restoration, and each backfill command builds one for the service it writes through
		// (gatedDocumentService), so a value that is no issue key refuses each of them.
		documents := docs.New(docs.Deps{Events: events.NewBroker()})
		t.Cleanup(func() { _ = documents.Shutdown(context.Background()) })
		refused := map[string]string{"DISPATCH_SPEC_ROOTS": "acme-1"}
		if _, err := api.NewSpecForm(resolveWith(t, refused).SpecRoots, text.Origins{}, documents); err == nil || !strings.Contains(err.Error(), "DISPATCH_SPEC_ROOTS") {
			t.Errorf("DISPATCH_SPEC_ROOTS=acme-1: build the form of The Spec = %v, want a refusal naming DISPATCH_SPEC_ROOTS", err)
		}
		refused["DATABASE_URL"] = storetest.Open(t).Pool.Config().ConnString()
		refused["XDG_CONFIG_HOME"] = t.TempDir()
		for _, backfill := range []string{"backfill-block-ids", "backfill-anchor-blocks"} {
			var stdout, stderr bytes.Buffer
			if code := runSubcommand(context.Background(), []string{backfill}, envGetter(refused), &stdout, &stderr); code != 1 ||
				!strings.Contains(stdout.String(), backfill+": invalid DISPATCH_SPEC_ROOTS") {
				t.Errorf("%s with DISPATCH_SPEC_ROOTS=acme-1: exit %d, stdout %q, want exit 1 and a refusal naming DISPATCH_SPEC_ROOTS", backfill, code, stdout.String())
			}
		}
	},
	"DISPATCH_PARENT_STATUS_RULE": func(t *testing.T) {
		// Its reader: R25's fix at boot (api.RunParentStatusFixAtBoot), whose answer is the rule
		// main builds the server with (TestTheServerAnswersOnlyAfterTheParentStatusFix boots the
		// binary with it). Unset or off, the fix answers the rule off and reads nothing, so it is
		// given no database.
		for _, overrides := range []map[string]string{{}, {"DISPATCH_PARENT_STATUS_RULE": "off"}} {
			boot := resolveWith(t, overrides)
			if boot.ParentStatusRule {
				t.Errorf("%v: ParentStatusRule true, want the rule off", overrides)
			}
			if rule, err := api.RunParentStatusFixAtBoot(t.Context(), api.Deps{}, nil, boot.ParentStatusRule); err != nil || rule.On() {
				t.Errorf("%v: the boot's fix answered the rule on=%t and %v, want the rule off and no error", overrides, rule.On(), err)
			}
		}
		// On, the fix runs over the database, which holds no issue, and answers the rule on once
		// its record is there.
		boot := resolveWith(t, map[string]string{"DISPATCH_PARENT_STATUS_RULE": "on"})
		if !boot.ParentStatusRule {
			t.Error("DISPATCH_PARENT_STATUS_RULE=on: ParentStatusRule false, want the rule on")
		}
		database := storetest.Open(t)
		rule, err := api.RunParentStatusFixAtBoot(t.Context(), api.Deps{Store: database}, storetest.Leases(t, database.Pool), boot.ParentStatusRule)
		if err != nil || !rule.On() {
			t.Errorf("DISPATCH_PARENT_STATUS_RULE=on: the boot's fix answered the rule on=%t and %v, want the rule on and no error", rule.On(), err)
		}
		var recorded bool
		if err := database.Pool.QueryRow(t.Context(), `select exists (select 1 from parent_status_fix)`).Scan(&recorded); err != nil || !recorded {
			t.Errorf("DISPATCH_PARENT_STATUS_RULE=on: the record of the fix is there=%t (%v), want it written", recorded, err)
		}
		refusedWith(t, map[string]string{"DISPATCH_PARENT_STATUS_RULE": "yes"}, `DISPATCH_PARENT_STATUS_RULE="yes"`)
	},
})
