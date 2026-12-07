#!/usr/bin/env bash
set -euo pipefail
cp playwright-retry-report.json "$TEST_UNDECLARED_OUTPUTS_DIR/playwright-report.json"
echo "browser_retry_test: one row failed and passed on its retry"
