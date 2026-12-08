// Package mergegroupcanceltest is what the tests of mergegroupcancel and of the merge-group cancel
// worker share of .github/merge-group-cancels.cases.json, the table the bash decision and
// mergegroupcancel answer alike: one case's schema (Case), the table's decoder (ReadCases) and the
// parser of a removal case's ls-remote reads (ParseRead). No production code imports it.
package mergegroupcanceltest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/mergegroupcancel"
)

// Case is one case of .github/merge-group-cancels.cases.json, the table the bash decision
// and mergegroupcancel answer alike.
type Case struct {
	Name   string `json:"name"`
	Mode   string `json:"mode"`
	Asking struct {
		ID         int64  `json:"id"`
		HeadBranch string `json:"headBranch"`
		HeadSha    string `json:"headSha"`
	} `json:"asking"`
	Removed struct {
		Ref     string `json:"ref"`
		HeadSha string `json:"headSha"`
		Reason  string `json:"reason"`
	} `json:"removed"`
	Runs []struct {
		ID           int64     `json:"databaseId"`
		Event        string    `json:"event"`
		HeadBranch   string    `json:"headBranch"`
		HeadSha      string    `json:"headSha"`
		Status       string    `json:"status"`
		CreatedAt    time.Time `json:"createdAt"`
		DisplayTitle string    `json:"displayTitle"`
		Actor        string    `json:"actor"`
	} `json:"runs"`
	Reads   []string `json:"reads"`
	Merged  []string `json:"merged"`
	Unknown bool     `json:"unknown"`
	Cancels []int64  `json:"cancels"`
}

// ReadCases decodes the table at path, which the calling test names relative to its own package
// directory, and fails t where the file cannot be read or does not decode, a field no Case names
// among the causes.
func ReadCases(t testing.TB, path string) []Case {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var table struct {
		Cases []Case `json:"cases"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&table); err != nil {
		t.Fatal(err)
	}
	return table.Cases
}

// queueBranch is the queue branch pattern of mergegroupcancel's DecideStarted, whose first group
// is the branch's base.
var queueBranch = regexp.MustCompile(`^gh-readonly-queue/(.+)/pr-([0-9]+)-[0-9a-f]{7,40}$`)

// ParseRead reads git ls-remote's <sha>\t<ref> lines for removedRef and its base,
// using the first line naming each exact refs/heads/ ref, as the bash decision
// does. A missing ref leaves its tip empty. A non-queue removedRef is an error.
func ParseRead(removedRef, lines string) (mergegroupcancel.Read, error) {
	branch := queueBranch.FindStringSubmatch(removedRef)
	if branch == nil {
		return mergegroupcancel.Read{}, fmt.Errorf("not a gh-readonly-queue/<base>/pr-<n>-<parent sha> branch: %q", removedRef)
	}
	removedName, baseName := "refs/heads/"+removedRef, "refs/heads/"+branch[1]
	var read mergegroupcancel.Read
	var branchFound, baseFound bool
	for line := range strings.SplitSeq(lines, "\n") {
		// IFS=TAB read -r sha ref discards outer tabs and collapses those
		// between the two fields, but does not strip spaces from either.
		sha, ref, ok := strings.Cut(strings.Trim(line, "\t"), "\t")
		if !ok {
			continue
		}
		ref = strings.TrimLeft(ref, "\t")
		switch {
		case ref == removedName && !branchFound:
			read.BranchTip, branchFound = sha, true
		case ref == baseName && !baseFound:
			read.BaseTip, baseFound = sha, true
		}
	}
	return read, nil
}
