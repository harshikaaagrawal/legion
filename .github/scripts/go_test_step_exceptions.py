"""The (package, function) pairs two steps of ci.yaml's router may both run, each with the
requirement that makes it run twice: the EXCEPTIONS go-test-step-expansion.py's duplicate verdict
reads (match_exception there). Which duplicate runs are allowed is a decision of its own, apart
from how that tool reads a step and runs `go test -list`, so it is declared here.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Exception_:
    """A pair two steps may run, and the requirement that makes it run twice.

    `steps` must be exactly the steps that run it, each named as `Step.key` names it - the
    repository-relative workflow file that holds the step, and the step's `name:` - `package` its
    import path, `functions` the function names (None: every function of that package those steps
    share). An entry whose `requirement` is empty is refused: a duplicate with no requirement
    written beside it is a duplicate, not an exception.

    Nothing here declares an unrun pair. Both fields above ask after the steps that run the
    pair, and no step runs that one; the answer to a function a step compiles and none runs is a
    change to the step, not a line here.
    """

    steps: frozenset[tuple[str, str]]
    package: str
    functions: tuple[str, ...] | None
    requirement: str


ENVOY_GO = ".github/workflows/ci-job-envoy-go.yaml"
ENVOY_GO_RACE = ".github/workflows/ci-job-envoy-go-race.yaml"
ENVOY_UNIT_STEP = "Unit test envoy Go package"
ENVOY_RACE_STEP = ("Race-test delivery, the store, the bus, the listener, the registry store, the session cache, "
                   "kvwatch, the NATS credentials, the NATS auth service, the sign-in code flow and the test NATS servers")
MODELS_WORKFLOW = ".github/workflows/ci-job-formal-models.yaml"
MODELS_STEP = "Run the formal models"


EXCEPTIONS = (
    Exception_(
        steps=frozenset({
            (".github/workflows/ci-job-envoy-smoke.yaml", "Live tests of envoy-infra's host:Listener"),
            (".github/workflows/ci-job-envoy-infra-go.yaml", "Unit test envoy-infra"),
        }),
        package="github.com/sjawhar/envoy/infra/host",
        functions=None,
        requirement=(
            "R3 (dispatch://INFRA-1408/spec): envoy-smoke's pulumilive step over infra/host keeps "
            "running the whole package, untagged tests included, because envoy-smoke runs on a "
            "Dispatch-only change where envoy-infra-build does not, and in such a run those untagged "
            "tests would otherwise run nowhere. A -run of the tagged tests alone would make "
            "check-ci-filters.sh's rule 15 hold envoy_infra_build's filter to every file envoy-smoke "
            "reads, the listener image's inputs among them, and so start envoy-infra-build on each "
            "change to the image to spare the twenty untagged tests' 0.17 s in envoy-smoke (job "
            "137289139653)."
        ),
    ),
    Exception_(
        steps=frozenset({
            (".github/workflows/ci-job-envoy-go.yaml", "Test what the race build cannot run at all or at full size"),
            (".github/workflows/ci-job-envoy-go-race-docs.yaml", "Race-test the document service"),
        }),
        package="github.com/sjawhar/envoy/internal/dispatch/docs",
        functions=(
            "TestRenderReuseARandomisedEditStorm",
            "TestRenderReuseAReplicaReplaysTheRoomsFormattingExactly",
        ),
        requirement=(
            "R2 (dispatch://INFRA-1408/spec): the two render-reuse storms run fewer seeds and "
            "fewer edits under the race detector (raceEnabled), so envoy-go's plain step is their "
            "full-size run and envoy-go-race-docs is the detector's run of the shrunk one."
        ),
    ),
    Exception_(
        steps=frozenset({
            (".github/workflows/ci-job-envoy-go.yaml",
             "Test the xid window rows, the API's issue-list bound and the auth service's storm, alone"),
            (ENVOY_GO_RACE, ENVOY_RACE_STEP),
            (ENVOY_GO, ENVOY_UNIT_STEP),
        }),
        package="github.com/sjawhar/envoy/internal/cipher/natscallout",
        functions=("TestACalloutStormAfterAServerRestartAdmitsEveryConnection",),
        requirement=(
            "c-callout-available (the NATS auth service's verification): five hundred "
            "connections reconnect at once after a server restart and every one is admitted. The "
            "restart storm opens two hundred under the race detector (raceEnabled), whose cost per "
            "in-process connect fails the setup at five hundred on a loaded runner, so envoy-go-alone's "
            "plain step is its full-size run, on a runner nothing else loads, and envoy-go-race the "
            "detector's run of the smaller one. The unit legs run the package whole, for the reason the "
            "next entry gives."
        ),
    ),
    Exception_(
        steps=frozenset({
            (ENVOY_GO_RACE, ENVOY_RACE_STEP),
            (ENVOY_GO, ENVOY_UNIT_STEP),
        }),
        package="github.com/sjawhar/envoy/internal/cipher/natscallout",
        functions=None,
        requirement=(
            "The writer hold's rows of the NATS auth service read the broker's hold row from "
            "Postgres and skip without BROKER_TEST_DATABASE_URL, and envoy-go-race's step runs "
            "without -v, where a skip prints nothing. envoy-go's step \"Unit test envoy Go package\" "
            "runs the package through packages/envoy/scripts/database-skips.sh, "
            "which counts that run's skips and fails on any, so a hold row that stopped running "
            "fails the pull request; envoy-go-race keeps the package's race run. The count takes "
            "the package whole, since go test -json of a -run would leave a skip it did not select "
            "uncounted."
        ),
    ),
    Exception_(
        steps=frozenset({
            (ENVOY_GO_RACE, ENVOY_RACE_STEP),
            (ENVOY_GO, ENVOY_UNIT_STEP),
        }),
        package="github.com/sjawhar/envoy/internal/testnats",
        functions=None,
        requirement=(
            "The test NATS servers' reload tests (Server.Reload) fail only under the race detector, "
            "so envoy-go-race runs the package. envoy-go-natslive's step \"Test the container-backed "
            "NATS matrix (natslive)\" runs the package's natslive tests alone, with a -run that leans "
            "on an untagged run of the package, and check-ci-filters.sh's TAG_RUNS holds that run to "
            "envoy-go, whose filter covers what the natslive step reads. An untagged run in "
            "envoy-go-race alone would hold envoy_go_race's filter to everything that step reads. So "
            "envoy-go's step \"Unit test envoy Go package\" keeps the package's plain run."
        ),
    ),
    Exception_(
        steps=frozenset({
            (".github/workflows/ci-job-dispatch-two-builds.yaml", "Two-build tests of the Dispatch server"),
            (".github/workflows/ci-job-dispatch-two-builds.yaml", "Two-build tests of the Dispatch server against its own build"),
        }),
        package="github.com/sjawhar/envoy/cmd/dispatch",
        functions=None,
        requirement=(
            "R1 (dispatch://INFRA-4330/spec): in a merge-group run, the twobuild suite runs twice "
            "on purpose, against the newest release's build (dispatch-two-builds) and against the "
            "tree's own build (dispatch-two-builds-same), so a row whose assertion holds only "
            "across a version boundary fails in the merge group of the change that breaks it. The "
            "two runs answer different questions, and the second runs in no pull-request or "
            "dispatched run."
        ),
    ),
    Exception_(
        steps=frozenset({(MODELS_WORKFLOW, MODELS_STEP), (ENVOY_GO, ENVOY_UNIT_STEP)}),
        package="github.com/sjawhar/envoy/internal/cipher/proxyrules",
        functions=("FuzzAirlock", "TestModelAgreesOnHostShapes", "TestTheModelRefusesAHostlessEntry"),
        requirement=(
            "R4 (dispatch://INFRA-6551/spec): formal-models runs the airlock's seed comparisons "
            "and fuzzing with AIRLOCK_MODEL set. The ordinary Envoy legs list the same tests, "
            "but the tests skip there without the model, as EXPECTED_SKIPS records."
        ),
    ),
    Exception_(
        steps=frozenset({
            (ENVOY_GO, ENVOY_UNIT_STEP),
            (".github/workflows/ci-job-envoy-go-build.yaml", "Test pmdoc's tables in a build without inlining"),
        }),
        package="github.com/sjawhar/envoy/internal/dispatch/pmdoc",
        functions=None,
        requirement=(
            "pmdoc's readers must read a table in every build, whatever its inlining. "
            "envoy-go-build runs pmdoc's table tests and its display fixture test in a build made "
            "with -gcflags=all=-l, a mode no other step builds pmdoc in: goldmark builds pmdoc's "
            "readers through an interface Go's initialization order does not look through, so a "
            "reader that copied a variable of pmdoc was handed nil in that build alone, and each "
            "table failed to read there while it passed in envoy-go's unit step. The two runs "
            "answer different questions."
        ),
    ),
)
