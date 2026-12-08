# The check_ci_images_test filter's gate: what job test reads.
GATE = harness("check_ci_images_test", "Test the CI image check", f"{SCRIPTS}/check-ci-images.test.sh", [
    (f"{SCRIPTS}/check-ci-images.sh", "the script under test"),
    (f"{SCRIPTS}/workflow_paths.py", "`.github/scripts/check-ci-images.test.sh#fixture` symlinks in the path model its sweep walks the tree with"),
    (f"{SCRIPTS}/ci_images.py", "`.github/scripts/check-ci-images.test.sh#fixture` symlinks in the reference grammar it reads a reference with"),
    (".github/ci-images.yaml", "its last case runs the package mode over this repository's own rows"),
    (".github/workflows/ci-image-build.yaml", "the real-tree case hashes the shared publishing workflow"),
    (".github/docker/**", "the real-tree case hashes the browser build context"),
    (".github/pgvector-textsearch/**", "the real-tree case hashes this context when the pgvector-textsearch row is present"),
])
