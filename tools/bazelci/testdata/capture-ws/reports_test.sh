#!/usr/bin/env bash
set -euo pipefail
cat > "$XML_OUTPUT_FILE" <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<testsuites>
  <testsuite name="reports_test" tests="1" failures="0" errors="0">
    <testcase name="writes_reports" classname="reports_test" time="0"/>
  </testsuite>
</testsuites>
XML
cat > "$TEST_UNDECLARED_OUTPUTS_DIR/playwright-report.json" <<'JSON'
{"suites":[{"title":"reports.spec.ts","specs":[{"title":"writes reports","ok":true,"tests":[{"results":[{"retry":0,"status":"passed"}],"status":"expected"}]}]}],"stats":{"expected":1,"unexpected":0,"flaky":0,"skipped":0}}
JSON
mkdir -p "$TEST_UNDECLARED_OUTPUTS_DIR/screens"
echo "reports_test: a nested undeclared output" > "$TEST_UNDECLARED_OUTPUTS_DIR/screens/note.txt"
echo "reports_test: wrote test.xml and playwright-report.json"
