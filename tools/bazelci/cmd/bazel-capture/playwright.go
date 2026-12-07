package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"
)

// playwrightVersion is the @playwright/test that packages/dispatch/package.json and bun.lock pin.
const playwrightVersion = "1.64.1"

// playwrightCapture is one capture of Playwright's --reporter=json report: the testdata directory
// of its configuration and spec, the files copied from it, the fixture directory it writes, and
// the check its report must pass.
type playwrightCapture struct {
	source string
	files  []string
	out    string
	header string
	check  func(path string) error
}

// The two captures. capture-playwright's one row fails on its first try and passes on its retry;
// capture-playwright-projects has the shape packages/dispatch/e2e/playwright.config.ts gives a
// report: named projects, and a file suite per spec file with a describe suite inside it.
var (
	retriedRowCapture = playwrightCapture{
		source: "capture-playwright",
		files:  []string{"playwright.config.ts", "marker.spec.ts"},
		out:    "playwright",
		header: "Playwright " + playwrightVersion + "'s --reporter=json report of capture-playwright/marker.spec.ts with retries: 1: the one row fails on its first try and passes on its retry.",
		check:  requireRetriedPass,
	}
	projectsCapture = playwrightCapture{
		source: "capture-playwright-projects",
		files:  []string{"playwright.config.ts", "projects.e2e.ts"},
		out:    "playwright-projects",
		header: "Playwright " + playwrightVersion + "'s --reporter=json report of capture-playwright-projects/projects.e2e.ts with retries: 1 in the projects chromium and firefox: a file suite with a describe suite inside it, whose one row fails on its first try in chromium and passes on its retry, beside rows that pass and a skipped row.",
		check:  requireProjectsReport,
	}
)

func newPlaywright(opts *options, _, stderr io.Writer) *cobra.Command {
	return newPlaywrightCommand(opts, stderr, "playwright", "Capture Playwright's JSON report of one row that fails on its first try and passes on its retry", retriedRowCapture)
}

func newPlaywrightProjects(opts *options, _, stderr io.Writer) *cobra.Command {
	return newPlaywrightCommand(opts, stderr, "playwright-projects", "Capture Playwright's JSON report of two named projects and a describe suite, whose one row fails on its first try in one project and passes on its retry", projectsCapture)
}

func newPlaywrightCommand(opts *options, stderr io.Writer, use, short string, c playwrightCapture) *cobra.Command {
	var bun, bunx string
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := opts.resolve(); err != nil {
				return err
			}
			return opts.capturePlaywright(cmd.Context(), stderr, bun, bunx, c)
		},
	}
	cmd.Flags().StringVar(&bun, "bun", "bun", "the bun binary, which installs @playwright/test")
	cmd.Flags().StringVar(&bunx, "bunx", "bunx", "the bunx binary, which runs playwright")
	return cmd
}

// capturePlaywright installs @playwright/test into a scratch directory (never into the
// repository), copies the capture's config and spec there, and runs them with the JSON reporter
// writing to PLAYWRIGHT_JSON_OUTPUT_FILE. No row opens a page, so no browser runs.
func (o *options) capturePlaywright(ctx context.Context, stderr io.Writer, bun, bunx string, c playwrightCapture) error {
	out := filepath.Join(o.testdata, c.out)
	if err := freshDir(out); err != nil {
		return err
	}
	work := filepath.Join(o.scratch, c.out)
	if err := freshDir(work); err != nil {
		return err
	}
	r := &recorder{stderr: stderr}
	manifest := map[string]any{"name": "bazel-capture-" + c.out, "private": true}
	data, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(work, "package.json"), data, 0o644); err != nil {
		return err
	}
	r.note("write %s/package.json: %s", work, data)
	if err := r.expect(ctx, command{dir: work, args: []string{bun, "add", "--exact", "@playwright/test@" + playwrightVersion}}, 0); err != nil {
		return err
	}
	var copied []string
	for _, name := range c.files {
		if err := copyFile(filepath.Join(o.testdata, c.source, name), filepath.Join(work, name)); err != nil {
			return err
		}
		copied = append(copied, c.source+"/"+name)
	}
	r.note("copy %s into %s", strings.Join(copied, " and "), work)
	markers := filepath.Join(work, "markers")
	if err := freshDir(markers); err != nil {
		return err
	}
	report := filepath.Join(out, "report.json")
	run := command{
		dir:  work,
		env:  []string{"PLAYWRIGHT_JSON_OUTPUT_FILE=" + report, "CAPTURE_MARKER_DIR=" + markers},
		args: []string{bunx, "playwright", "test", "--reporter=json"},
	}
	if err := r.expect(ctx, run, 0); err != nil {
		return err
	}
	if err := c.check(report); err != nil {
		return err
	}
	return r.write(out, c.header)
}

// The parts of Playwright's JSON report the checks read.
type (
	pwReport struct {
		Config struct {
			Projects []struct {
				Name string `json:"name"`
			} `json:"projects"`
		} `json:"config"`
		Suites []pwSuite `json:"suites"`
	}
	pwSuite struct {
		Title  string    `json:"title"`
		Suites []pwSuite `json:"suites"`
		Specs  []pwSpec  `json:"specs"`
	}
	pwSpec struct {
		Title string   `json:"title"`
		Tests []pwTest `json:"tests"`
	}
	pwTest struct {
		ProjectName string `json:"projectName"`
		Status      string `json:"status"`
		Results     []struct {
			Status string `json:"status"`
		} `json:"results"`
	}
)

func readReport(path string) (*pwReport, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var report pwReport
	if err := json.Unmarshal(data, &report); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &report, nil
}

// flaky says a test failed on its first try and passed on its retry.
func (t pwTest) flaky() bool {
	return t.Status == "flaky" && len(t.Results) == 2 && t.Results[0].Status == "failed" && t.Results[1].Status == "passed"
}

// requireRetriedPass fails unless the report's one test has two results: failed, then passed.
func requireRetriedPass(path string) error {
	report, err := readReport(path)
	if err != nil {
		return err
	}
	for _, suite := range report.Suites {
		for _, spec := range suite.Specs {
			for _, t := range spec.Tests {
				if t.flaky() {
					return nil
				}
				return fmt.Errorf("%s: the test's status is %q with %d results, and the capture needs a flaky row: failed, then passed", path, t.Status, len(t.Results))
			}
		}
	}
	return fmt.Errorf("%s has no test", path)
}

// requireProjectsReport fails unless the report names the projects chromium and firefox and holds
// one file suite with one describe suite inside it, whose tests are each of one of those projects,
// and of which exactly one, in chromium, failed on its first try and passed on its retry, at least
// one passed in firefox, and at least one was skipped.
func requireProjectsReport(path string) error {
	report, err := readReport(path)
	if err != nil {
		return err
	}
	var projects []string
	for _, p := range report.Config.Projects {
		projects = append(projects, p.Name)
	}
	if !slices.Equal(projects, []string{"chromium", "firefox"}) {
		return fmt.Errorf("%s names the projects %v, and the capture needs chromium and firefox", path, projects)
	}
	if len(report.Suites) != 1 || len(report.Suites[0].Specs) != 0 || len(report.Suites[0].Suites) != 1 {
		return fmt.Errorf("%s: the capture needs one file suite that holds one describe suite and no spec of its own", path)
	}
	var flaky, firefoxPassed, skipped int
	for _, spec := range report.Suites[0].Suites[0].Specs {
		for _, t := range spec.Tests {
			if !slices.Contains(projects, t.ProjectName) {
				return fmt.Errorf("%s: %q has a test of the project %q", path, spec.Title, t.ProjectName)
			}
			switch {
			case t.flaky() && t.ProjectName == "chromium":
				flaky++
			case t.Status == "expected" && t.ProjectName == "firefox" && len(t.Results) == 1 && t.Results[0].Status == "passed":
				firefoxPassed++
			case t.Status == "skipped":
				skipped++
			case t.Status != "expected":
				return fmt.Errorf("%s: %q in %s is %s, and the capture needs one flaky row in chromium alone", path, spec.Title, t.ProjectName, t.Status)
			}
		}
	}
	if flaky != 1 || firefoxPassed == 0 || skipped == 0 {
		return fmt.Errorf("%s holds %d flaky tests in chromium, %d passed in firefox and %d skipped, and the capture needs one, some and some", path, flaky, firefoxPassed, skipped)
	}
	return nil
}
