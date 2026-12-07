# The dispatch_modules_mode_test filter's gate: what job test reads.
GATE = harness("dispatch_modules_mode_test", "Test the Dispatch lint's choice of check or check --exact (fixture git remotes; no GitHub)",
        f"{SCRIPTS}/dispatch-modules-mode.test.sh", [
    (DISPATCH_MODULES_MODE, "the script under test"),
    (f"{SCRIPTS}/fetch-depth-if-shallow.sh", "the script under test fetches the first parent through it"),
])
