# The dispatch_worker_image_test filter's gate: what job test reads.
GATE = harness("dispatch_worker_image_test", "Test the worker-image dispatch (a stand-in gh)",
        f"{SCRIPTS}/dispatch-worker-image.test.sh", [
    (f"{SCRIPTS}/dispatch-worker-image.sh", "the script under test"),
    (f"{SCRIPTS}/gh-read.sh", "the script sources it: it dispatches through gh_wait_reset and reads the run through gh_read, "
                              "and the harness answers the calls those make with a stand-in gh"),
    (f"{SCRIPTS}/testdata/dispatch-worker-image/**", "GitHub's captured answers, which the harness's stand-in gh answers with"),
])
