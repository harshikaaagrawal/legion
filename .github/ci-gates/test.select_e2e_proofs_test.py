# The select_e2e_proofs_test filter's gate: what job test reads.
GATE = harness("select_e2e_proofs_test", "Test the e2e proof selector", f"{SCRIPTS}/select-e2e-proofs.test.sh", [
    (f"{SCRIPTS}/select-e2e-proofs.sh", "the script under test"),
    (".github/e2e-scripts.json", "its real-data cases run the selector over this repository's own list, and its last case reads "
                                 "the head_worker_image of the kind proofs' rows"),
    ("scripts/e2e/*.sh", "the real-data cases: the selector names one row per scripts/e2e/*.sh (`.github/scripts/select-e2e-proofs.sh#present` "
                         "globs them), and the last case reads each for a call of kind_sandbox_worker_image or an exec of a script that makes one"),
])
