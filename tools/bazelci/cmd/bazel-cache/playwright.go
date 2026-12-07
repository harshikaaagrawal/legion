package main

import (
	"encoding/json"
	"fmt"
	"strings"
)

// playwrightReport is the reference name of a browser target's Playwright JSON report in its
// TestResult: the target writes it as playwright-report.json at the top of its undeclared outputs
// ($TEST_UNDECLARED_OUTPUTS_DIR), which the build events name test.outputs/<path>, as
// tools/bazelci/testdata/capture-ws's reports_test and browser_retry_test do. A browser target's
// Playwright configuration retries a failed row once on CI inside the one Bazel action
// (packages/dispatch/e2e/playwright.config.ts, retries), so the target exits 0 and Bazel records a
// pass: the report is where the retry shows.
const playwrightReport = "test.outputs/playwright-report.json"

// The parts of Playwright's JSON reporter's output (--reporter=json) the upload reads: suites
// hold suites and specs, a spec's tests hold the results of each try, retries included.
type pwSuite struct {
	Title  string    `json:"title"`
	Suites []pwSuite `json:"suites"`
	Specs  []pwSpec  `json:"specs"`
}

type pwSpec struct {
	Title string   `json:"title"`
	Tests []pwTest `json:"tests"`
}

type pwTest struct {
	ProjectName string     `json:"projectName"`
	Results     []pwResult `json:"results"`
}

type pwResult struct {
	Status string `json:"status"`
	Retry  int    `json:"retry"`
}

// retriedRows reads a Playwright JSON report and names each row whose results hold a try that
// neither passed nor was skipped: a row that failed (or timed out, or was interrupted) on a try,
// whatever its last try did. A target whose report names one failed for its digest.
func retriedRows(report []byte) ([]string, error) {
	var r struct {
		Suites []pwSuite `json:"suites"`
	}
	if err := json.Unmarshal(report, &r); err != nil {
		return nil, fmt.Errorf("the Playwright report is no JSON report: %w", err)
	}
	if r.Suites == nil {
		return nil, fmt.Errorf("the Playwright report holds no suites")
	}
	var rows []string
	var walk func(path []string, s pwSuite)
	walk = func(path []string, s pwSuite) {
		path = append(path, s.Title)
		for _, spec := range s.Specs {
			for _, test := range spec.Tests {
				for _, res := range test.Results {
					if res.Status != "passed" && res.Status != "skipped" {
						rows = append(rows, fmt.Sprintf("%s (%s on try %d)", strings.Join(append(path, spec.Title), " > "), res.Status, res.Retry+1))
						break
					}
				}
			}
		}
		for _, child := range s.Suites {
			walk(path, child)
		}
	}
	for _, s := range r.Suites {
		walk(nil, s)
	}
	return rows, nil
}
