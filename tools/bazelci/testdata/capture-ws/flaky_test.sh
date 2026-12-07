#!/usr/bin/env bash
echo "flaky_test: try" > "$TEST_UNDECLARED_OUTPUTS_DIR/try.txt"
marker="$CAPTURE_MARKER_DIR/flaky_test.tried"
if [ ! -e "$marker" ]; then
  touch "$marker"
  echo "flaky_test: first try fails"
  exit 1
fi
echo "flaky_test: second try passes"
