package pmdoc

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/sjawhar/envoy/internal/testwait"
)

// The parent selects the input and operation through the child's environment.
const (
	countedModeEnv  = "PMDOC_COUNTED_MODE"
	countedRowEnv   = "PMDOC_COUNTED_ROW"
	countedShapeEnv = "PMDOC_COUNTED_SHAPE"
	countedOpEnv    = "PMDOC_COUNTED_OP"
	countedSizeEnv  = "PMDOC_COUNTED_SIZE"
)

// countedMark begins the line that proves the requested child operation ran and reports its result.
const countedMark = "pmdoc counted run: "

// countedShape pairs a verdict with the operation that builds its readings. prepare reports the
// actual input units and body length. The operation returns its outcome, including any refusal,
// encoded length, or failed result check that the parent must judge.
type countedShape struct {
	countedLeaf
	shape, operation string
	sizes            [2]int
	prepare          func(t *testing.T, size int) (units, characters int, run func() countedResult)
	// prepareWalks prepares the ygo comparison using the same input as prepare.
	prepareWalks func(t *testing.T, size int) (units, characters int, run func() countedResult)
}

// countedResult holds the answer until the allocation measurement ends.
type countedResult struct {
	tree     *Node
	text     string
	rendered bool
	blocks   int
}

func (r countedResult) outcome(t *testing.T) string {
	switch {
	case r.tree != nil:
		return countedTreeDigest(t, r.tree)
	case r.rendered:
		return fmt.Sprintf("%d bytes rendered; sha256 %x", len(r.text), sha256.Sum256([]byte(r.text)))
	case r.blocks != 0:
		return fmt.Sprintf("wrote %d blocks", r.blocks)
	default:
		return r.text
	}
}

var countedMintedBlockID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// countedTreeDigest walks the tree in test code so its digest calls no covered code.
// The fixtures supply no UUIDs, so it numbers UUIDs by first appearance to compare
// the tree without comparing the random bytes the parser assigns to block IDs.
func countedTreeDigest(t *testing.T, tree *Node) string {
	t.Helper()
	digest := sha256.New()
	encode := json.NewEncoder(digest)
	ids := make(map[string]int)
	var walk func(*Node)
	walk = func(node *Node) {
		if node == nil {
			if err := encode.Encode(nil); err != nil {
				t.Fatal(err)
			}
			return
		}
		attrs := node.Attrs
		number := 0
		if id := attrs.BlockID.value; attrs.BlockID.state == attrHeld && countedMintedBlockID.MatchString(id) {
			var seen bool
			number, seen = ids[id]
			if !seen {
				number = len(ids) + 1
				ids[id] = number
			}
			attrs.BlockID = Attr[string]{}
		}
		// Go-syntax formatting retains the typed values and sorts map keys without calling
		// the production encoders. A separate slot keeps generated IDs distinct from literal IDs.
		// The child count makes the walk unambiguous.
		if err := encode.Encode([6]any{node.Type, node.Text, fmt.Sprintf("%#v", attrs), fmt.Sprintf("%#v", node.Marks), len(node.Children), number}); err != nil {
			t.Fatal(err)
		}
		for _, child := range node.Children {
			walk(child)
		}
	}
	walk(tree)
	return fmt.Sprintf("tree; sha256 %x", digest.Sum(nil))
}

// countedRows lets the child find the same shape and operation that the parent selected.
var countedRows = map[string]func() []countedShape{
	"TestParseAndRenderAreLinearOnDelimiterAndOpenerHeavyText":                           delimiterAndOpenerShapes,
	"TestRenderIsLinearOnRunsFootnoteLabelsAndLineFeeds":                                 runsAndLabelsShapes,
	"TestParseIsLinearInATableOfEscapedPipes":                                            escapedPipeTableShapes,
	"TestParseIsLinearInFootnoteReferences":                                              footnoteReferenceShapes,
	"TestBareURLShapesParseAndRenderLinearly":                                            bareURLShapes,
	"TestUnclosedRawHTMLShapesParseAndRenderLinearly":                                    unclosedRawHTMLShapes,
	"TestDisplayBodyIsLinearInItsComments":                                               displayBodyCommentShapes,
	"TestUpdateIsLinearInTheBlockCount":                                                  updateShapes,
	"TestSearchSnippetIsLinearInItsSource":                                               searchSnippetShapes,
	"TestHeavyBodiesAtTheBlockCapAreStoredOrRefusedWithinTheirStepsAndBytesPerCharacter": heavyBodyCapShapes,
	"TestHeavyBodiesAtTheBlockCapParseInWorkProportionalToTheirLength":                   heavyBodyParseShapes,
	"TestHeavyBodiesAtTheBodyCapParseAndEncodeInWorkProportionalToTheirLength":           heavyBodyWriteShapes,
	"TestParseForWriteRefusesDeeplyNestedBareDirectivesQuickly":                          nestedDirectiveShapes,
}

// countedStages keeps the four independent readings around the operation, not its preparation.
type countedStages struct {
	Parse, Render, Update, Scan uint64
}

// readCountedStages reads the process counters in the isolated child.
func readCountedStages() countedStages {
	return countedStages{Parse: ParseWork(), Render: RenderWork(), Update: UpdateWork(), Scan: ScanWork()}
}

// countedMeasurement is what one child's operation reports apart from the coverage snapshots.
type countedMeasurement struct {
	Size, Units, Characters int
	Bytes                   uint64
	Stages                  countedStages
	Outcome                 string
}

// countedBuild keeps the covered binary and the startup baseline for the life of this test binary.
var countedBuild struct {
	buildOnce, noneOnce sync.Once
	dir, binary         string
	modules             map[string]string
	buildErr            error
	none                countedStatementRun
	noneErr             error
}

// TestMain removes the shared build directory after all tests that use it have ended.
func TestMain(m *testing.M) {
	code := m.Run()
	if countedBuild.dir != "" {
		if err := os.RemoveAll(countedBuild.dir); err != nil {
			fmt.Fprintf(os.Stderr, "remove the counted build: %v\n", err)
			code = 1
		}
	}
	os.Exit(code)
}

// Go writes module-download diagnostics to standard error, not to its package-data stream.
func countedCommand(t *testing.T, what string, env []string, binary string, args ...string) ([]byte, error) {
	t.Helper()
	ctx := testwait.Context(t)
	// A subprocess of go can inherit these descriptors. Files let the wait end
	// when go exits, even if such a subprocess still holds them.
	scratch := t.TempDir()
	stdout, err := os.Create(filepath.Join(scratch, "stdout"))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	defer stdout.Close()
	stderr, err := os.Create(filepath.Join(scratch, "stderr"))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	defer stderr.Close()
	cmd := exec.CommandContext(ctx, binary, args...)
	if len(env) != 0 {
		cmd.Env = append(cmd.Environ(), env...)
	}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	runErr := cmd.Run()
	out, err := os.ReadFile(stdout.Name())
	if err != nil {
		return nil, fmt.Errorf("%s: read the command's standard output: %w", what, err)
	}
	diagnostics, err := os.ReadFile(stderr.Name())
	if err != nil {
		return nil, fmt.Errorf("%s: read the command's standard error: %w", what, err)
	}
	if len(diagnostics) != 0 {
		_, _ = os.Stderr.Write(diagnostics)
	}
	if ctx.Err() != nil {
		return nil, fmt.Errorf("testwait: %s: gave up waiting for %s at the test's deadline: %w\n%s%s", t.Name(), what, ctx.Err(), out, diagnostics)
	}
	if runErr != nil {
		return nil, fmt.Errorf("%s: %w\n%s%s", what, runErr, out, diagnostics)
	}
	return out, nil
}

// buildCounted instruments every non-standard dependency in count mode. The command-line
// -race=false overrides GOFLAGS, including when cgo is disabled.
func buildCounted(t *testing.T) error {
	t.Helper()
	listed, err := countedCommand(t, "list the packages to count", nil, "go", "list", "-race=false", "-deps",
		"-f", "{{if not .Standard}}{{.ImportPath}} {{with .Module}}{{.Path}}{{end}}{{end}}", ".")
	if err != nil {
		return err
	}
	var packages []string
	modules := make(map[string]string)
	for _, line := range strings.Split(string(listed), "\n") {
		if line == "" {
			continue
		}
		pkg, module, ok := strings.Cut(line, " ")
		if !ok || pkg == "" || module == "" || strings.ContainsAny(module, " \t") {
			return fmt.Errorf("go list did not name a package and its module in %q", line)
		}
		packages = append(packages, pkg)
		modules[pkg] = module
	}
	if len(packages) < 2 {
		return fmt.Errorf("go list named %d packages to count, want pmdoc and its non-standard dependencies", len(packages))
	}
	if _, ok := modules["github.com/yuin/goldmark/extension"]; !ok {
		return fmt.Errorf("go list did not name github.com/yuin/goldmark/extension among the counted packages")
	}
	dir, err := os.MkdirTemp("", "pmdoc-counted-")
	if err != nil {
		return err
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return err
	}
	countedBuild.dir = dir
	countedBuild.binary = filepath.Join(dir, "pmdoc.test")
	if _, err := countedCommand(t, "build the counted pmdoc test binary", nil, "go", "test", "-c", "-race=false",
		"-cover", "-covermode=count", "-coverpkg="+strings.Join(packages, ","), "-o", countedBuild.binary, "."); err != nil {
		return err
	}
	countedBuild.modules = modules
	return nil
}

// readCountedProfile reads the text file that testing writes when the child finishes.
func readCountedProfile(profile, what string) (countedProfile, error) {
	file, err := os.Open(profile)
	if err != nil {
		return countedProfile{}, fmt.Errorf("read %s: %w", what, err)
	}
	defer file.Close()
	result, err := parseCountedProfile(file, countedBuild.modules)
	if err != nil {
		return countedProfile{}, fmt.Errorf("read %s: %w", what, err)
	}
	return result, nil
}

// runCountedChild requires exactly one measurement, so a child that skipped does not look like a
// child that measured no work. The log identifies the operation if the shared wait has to kill it.
func runCountedChild(t *testing.T, binary, what, profile string, env ...string) (countedMeasurement, error) {
	t.Helper()
	t.Logf("starting %s", what)
	args := []string{"-test.run=^TestHeavyBodiesCountedHelper$", "-test.v", "-test.count=1", "-test.timeout=0"}
	if profile != "" {
		args = append(args, "-test.coverprofile="+profile)
	}
	output, err := countedCommand(t, what, env, binary, args...)
	if err != nil {
		return countedMeasurement{}, err
	}
	out := string(output)
	var result countedMeasurement
	found := false
	for _, line := range strings.Split(out, "\n") {
		if encoded, ok := strings.CutPrefix(line, countedMark); ok {
			if found {
				return countedMeasurement{}, fmt.Errorf("%s reported two measurements:\n%s", what, out)
			}
			if err := json.Unmarshal([]byte(encoded), &result); err != nil {
				return countedMeasurement{}, fmt.Errorf("%s reported an invalid measurement %q: %w", what, encoded, err)
			}
			found = true
		}
	}
	if !found {
		return countedMeasurement{}, fmt.Errorf("%s wrote no %q line:\n%s", what, countedMark, out)
	}
	return result, nil
}

func runProfiledCountedChild(t *testing.T, what string, env ...string) (countedMeasurement, countedProfile, error) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "profile.txt")
	measured, err := runCountedChild(t, countedBuild.binary, what, file, env...)
	if err != nil {
		return countedMeasurement{}, countedProfile{}, err
	}
	profile, err := readCountedProfile(file, what)
	return measured, profile, err
}

// readCountedNone measures startup once in a child that builds no input.
func readCountedNone(t *testing.T) (countedStatementRun, error) {
	t.Helper()
	_, profile, err := runProfiledCountedChild(t, "the counted none baseline", countedModeEnv+"=none")
	return countedStatementRun{statements: profile.total}, err
}

func countedBuildReady(t *testing.T) error {
	t.Helper()
	countedBuild.buildOnce.Do(func() { countedBuild.buildErr = buildCounted(t) })
	return countedBuild.buildErr
}

// runCountedLeaf counts and judges one shape and operation in isolation.
func runCountedLeaf(t *testing.T, row string, leaf countedShape) {
	t.Helper()
	t.Parallel()
	if err := countedBuildReady(t); err != nil {
		t.Fatal(err)
	}
	var none *countedStatementRun
	if leaf.heavyBody {
		countedBuild.noneOnce.Do(func() { countedBuild.none, countedBuild.noneErr = readCountedNone(t) })
		if countedBuild.noneErr != nil {
			t.Fatal(countedBuild.noneErr)
		}
		none = &countedBuild.none
	}
	var samples [2]countedSample
	for i, size := range leaf.sizes {
		if leaf.fixedSize && i == 1 {
			break
		}
		samples[i] = readCountedSample(t, row, leaf, size, none, false)
		if leaf.prepareWalks != nil {
			walks := readCountedSample(t, row, leaf, size, nil, true)
			if walks.units != samples[i].units || walks.characters != samples[i].characters {
				t.Fatalf("%s at %d: Update and its ygo comparison built different inputs", leaf.name, size)
			}
			samples[i].walks = &walks
		}
	}
	failures, readings := countedVerdict(leaf.countedLeaf, samples)
	t.Log(readings)
	for _, failure := range failures {
		t.Error(failure)
	}
}

// readCountedSample subtracts the prepare-only child's statement total from the whole child's
// total. It checks that the difference agrees with the sum of statements times the count change
// in each block. For heavy bodies it also subtracts the startup-only child from the whole child,
// so that reading includes the work of preparing the input.
func readCountedSample(t *testing.T, row string, leaf countedShape, size int, none *countedStatementRun, walks bool) countedSample {
	t.Helper()
	what := fmt.Sprintf("%s at %d", leaf.name, size)
	suffix := ""
	if walks {
		what += " (ygo Delete and Insert)"
		suffix = "-walks"
	}
	env := func(mode string) []string {
		return []string{countedModeEnv + "=" + mode, countedRowEnv + "=" + row, countedShapeEnv + "=" + leaf.shape,
			countedOpEnv + "=" + leaf.operation, countedSizeEnv + "=" + strconv.Itoa(size)}
	}
	preparation, prepared, err := runProfiledCountedChild(t, "the prepare-only run of "+what, env("prepare"+suffix)...)
	if err != nil {
		t.Fatal(err)
	}
	measured, whole, err := runProfiledCountedChild(t, "the whole run of "+what, env("whole"+suffix)...)
	if err != nil {
		t.Fatal(err)
	}
	if preparation.Size != size || measured.Size != size {
		t.Fatalf("%s: the prepare-only and whole children built sizes %d and %d, want both to build %d", what, preparation.Size, measured.Size, size)
	}
	if preparation.Units != size || measured.Units != size {
		t.Fatalf("%s: the prepare-only and whole children built %d and %d units, want %d", what, preparation.Units, measured.Units, size)
	}
	if preparation.Characters != measured.Characters {
		t.Fatalf("%s: the prepare-only and whole children built %d and %d characters", what, preparation.Characters, measured.Characters)
	}
	op, err := countedWorkBetween(prepared, whole)
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	operation, withPreparation, err := countedStatementDifferences(leaf.name, size, none,
		countedStatementRun{units: preparation.Units, statements: prepared.total},
		countedStatementRun{units: measured.Units, statements: whole.total})
	if err != nil {
		t.Fatal(err)
	}
	if op.total != operation {
		t.Fatalf("%s: the blocks count %d operation-only statements, but the profile totals differ by %d", what, op.total, operation)
	}
	var plain countedMeasurement
	if none != nil {
		plain, err = runCountedChild(t, os.Args[0], "the invoking build's run of "+what, "", env("plain")...)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		prepare := leaf.prepare
		if walks {
			prepare = leaf.prepareWalks
		}
		units, characters, run := prepare(t, size)
		plain = countedMeasurement{Units: units, Characters: characters, Outcome: run().outcome(t)}
	}
	if err := compareCountedAnswers(what, measured, plain); err != nil {
		t.Fatalf("%v", err)
	}
	return countedSample{
		units: measured.Units, characters: measured.Characters, operation: operation, withPreparation: withPreparation,
		operationByModule: op.byModule, countedBytes: measured.Bytes, invokingBytes: plain.Bytes,
		searchedBytes: measured.Stages.Parse + measured.Stages.Render, scanBytes: measured.Stages.Scan,
		updateItems: measured.Stages.Update, busiest: op.busiest, busiestBlock: op.busiestBlock,
	}
}

func compareCountedAnswers(what string, measured, plain countedMeasurement) error {
	if measured.Outcome == plain.Outcome && measured.Units == plain.Units && measured.Characters == plain.Characters {
		return nil
	}
	return fmt.Errorf("%s: the counted build answered %q (%d units, %d characters), the invoking build answered %q (%d units, %d characters): a counter changed what it reads, so its count is of another path",
		what, measured.Outcome, measured.Units, measured.Characters, plain.Outcome, plain.Units, plain.Characters)
}

func TestCountedAnswersRefuseDifferentResults(t *testing.T) {
	t.Parallel()
	plain := countedMeasurement{Units: 3, Characters: 12, Outcome: "invoking answer"}
	if err := compareCountedAnswers("synthetic leaf at 3", plain, plain); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name     string
		measured countedMeasurement
		want     string
	}{
		{"outcome", countedMeasurement{Units: 3, Characters: 12, Outcome: "counted answer"}, `"counted answer" (3 units, 12 characters)`},
		{"units", countedMeasurement{Units: 4, Characters: 12, Outcome: "invoking answer"}, `"invoking answer" (4 units, 12 characters)`},
		{"characters", countedMeasurement{Units: 3, Characters: 13, Outcome: "invoking answer"}, `"invoking answer" (3 units, 13 characters)`},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := compareCountedAnswers("synthetic leaf at 3", test.measured, plain)
			want := "synthetic leaf at 3: the counted build answered " + test.want +
				`, the invoking build answered "invoking answer" (3 units, 12 characters): a counter changed what it reads, so its count is of another path`
			if err == nil || err.Error() != want {
				t.Fatalf("compareCountedAnswers = %v, want %q", err, want)
			}
		})
	}
}

func TestHeavyBodiesCountedHelper(t *testing.T) {
	t.Parallel()
	mode := os.Getenv(countedModeEnv)
	if mode == "" {
		t.Skip("the child process the counted rows run to measure work")
	}
	if mode == "census" {
		writeCensus(t)
		return
	}
	if mode == "none" {
		printCountedMeasurement(t, countedMeasurement{})
		return
	}
	if mode == timedMode {
		runTimedRowChild(t)
		return
	}
	walks := mode == "prepare-walks" || mode == "whole-walks"
	if !walks && mode != "prepare" && mode != "whole" && mode != "plain" {
		t.Fatalf("%s = %q, want prepare, whole, prepare-walks, whole-walks, plain, none, census, or timed", countedModeEnv, mode)
	}
	row, shape, operation := os.Getenv(countedRowEnv), os.Getenv(countedShapeEnv), os.Getenv(countedOpEnv)
	shapes, ok := countedRows[row]
	if !ok {
		t.Fatalf("%s = %q names no counted row", countedRowEnv, row)
	}
	size, err := strconv.Atoi(os.Getenv(countedSizeEnv))
	if err != nil || size <= 0 {
		t.Fatalf("%s = %q, want a positive size", countedSizeEnv, os.Getenv(countedSizeEnv))
	}
	for _, leaf := range shapes() {
		if leaf.shape != shape || leaf.operation != operation {
			continue
		}
		prepare := leaf.prepare
		if walks {
			prepare = leaf.prepareWalks
			if prepare == nil {
				t.Fatalf("%s has no ygo comparison", leaf.name)
			}
		}
		units, characters, run := prepare(t, size)
		measured := countedMeasurement{Size: size, Units: units, Characters: characters}
		if mode != "prepare" && mode != "prepare-walks" {
			measured = measureCountedOperation(t, measured, run)
		}
		printCountedMeasurement(t, measured)
		return
	}
	t.Fatalf("%s has no counted shape %q with operation %q", row, shape, operation)
}

// countedWindowMemoryLimit bounds a counted window's memory while its collector is off.
const countedWindowMemoryLimit = 256 << 20

// measureCountedOperation measures allocation and stage counters only around the operation.
// A collection inside the window empties pools the operation reads, so the window starts
// with empty pools and runs without collection up to countedWindowMemoryLimit.
// The window runs on one P because a pool keeps a private object on the P that puts it.
func measureCountedOperation(t *testing.T, measured countedMeasurement, run func() countedResult) countedMeasurement {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	runtime.GC()
	runtime.GC()
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(min(debug.SetMemoryLimit(-1), countedWindowMemoryLimit)))

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := readCountedStages()
	result := run()
	end := readCountedStages()
	runtime.ReadMemStats(&after)
	measured.Bytes = after.TotalAlloc - before.TotalAlloc
	measured.Stages = countedStages{Parse: end.Parse - start.Parse, Render: end.Render - start.Render,
		Update: end.Update - start.Update, Scan: end.Scan - start.Scan}
	measured.Outcome = result.outcome(t)
	return measured
}

// printCountedMeasurement reports the result before testing writes the coverage profile.
func printCountedMeasurement(t *testing.T, result countedMeasurement) {
	t.Helper()
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("%s%s\n", countedMark, encoded)
}

// countedProfile keeps the weighted statement total and the blocks in the producer's order.
type countedProfile struct {
	total  uint64
	blocks []countedProfileBlock
}

type countedProfileBlock struct {
	position, module  string
	statements, count uint64
}

// countedProfileDifference keeps the work after subtracting preparation, in all and by module.
// It also keeps the block whose operation count is nearest to wrapping.
type countedProfileDifference struct {
	total, busiest uint64
	byModule       map[string]uint64
	busiestBlock   string
}

// countedWorkBetween compares profiles from the same binary. The testing package emits every
// block in source order, including blocks that never ran, so the positions must match.
func countedWorkBetween(prepared, whole countedProfile) (countedProfileDifference, error) {
	if len(prepared.blocks) != len(whole.blocks) {
		return countedProfileDifference{}, fmt.Errorf("the prepare-only and whole profiles have %d and %d blocks", len(prepared.blocks), len(whole.blocks))
	}
	op := countedProfileDifference{byModule: make(map[string]uint64)}
	for i, after := range whole.blocks {
		before := prepared.blocks[i]
		if before.position != after.position || before.statements != after.statements {
			return countedProfileDifference{}, fmt.Errorf("the prepare-only profile has %s (%d statements), but the whole profile has %s (%d statements) at block %d",
				before.position, before.statements, after.position, after.statements, i+1)
		}
		if after.count < before.count {
			return countedProfileDifference{}, fmt.Errorf("the block %s has whole count %d below its prepare-only count %d", after.position, after.count, before.count)
		}
		count := after.count - before.count
		// Neither the product nor the sum can exceed the checked total of the whole profile.
		work := after.statements * count
		op.total += work
		op.byModule[after.module] += work
		if count > op.busiest {
			op.busiest, op.busiestBlock = count, after.position
		}
	}
	return op, nil
}

// countedPosition matches the start and end positions after a file name in a coverage profile.
var countedPosition = regexp.MustCompile(`^[0-9]+\.[0-9]+,[0-9]+\.[0-9]+$`)

// parseCountedProfile reads a count-mode coverage profile and sums statements times executions.
// It refuses unknown packages and counts outside the nonnegative signed 64-bit range.
func parseCountedProfile(r io.Reader, modules map[string]string) (countedProfile, error) {
	lines := bufio.NewScanner(r)
	if !lines.Scan() && lines.Err() != nil {
		return countedProfile{}, lines.Err()
	}
	if lines.Text() != "mode: count" {
		return countedProfile{}, fmt.Errorf("coverage mode: got %q, want mode: count", lines.Text())
	}
	var result countedProfile
	for lines.Scan() {
		line := lines.Text()
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return countedProfile{}, fmt.Errorf("profile line %q: want a block position, statements and count", line)
		}
		block := fields[0]
		file, pos, _ := strings.Cut(block, ":")
		if file == "" || !countedPosition.MatchString(pos) {
			return countedProfile{}, fmt.Errorf("profile line %q: invalid block position", line)
		}
		pkg := path.Dir(file)
		module, ok := modules[pkg]
		if !ok {
			return countedProfile{}, fmt.Errorf("profile line %q: package %q is not counted", line, pkg)
		}
		readNumber := func(field, raw string) (uint64, error) {
			n, err := strconv.ParseUint(raw, 10, 63)
			if err != nil {
				return 0, fmt.Errorf("profile line %q: %s %q is not a decimal integer from 0 to %d", line, field, raw, int64(math.MaxInt64))
			}
			return n, nil
		}
		statements, err := readNumber("statements", fields[1])
		if err != nil {
			return countedProfile{}, err
		}
		count, err := readNumber("count", fields[2])
		if err != nil {
			return countedProfile{}, err
		}
		hi, work := bits.Mul64(statements, count)
		if hi != 0 || work > math.MaxUint64-result.total {
			return countedProfile{}, fmt.Errorf("profile line %q: statement total overflows uint64", line)
		}
		result.total += work
		result.blocks = append(result.blocks, countedProfileBlock{position: block, module: module, statements: statements, count: count})
	}
	if err := lines.Err(); err != nil {
		return countedProfile{}, err
	}
	return result, nil
}

// In profile order the total is 1*1 + 1*2 + 2*1 + 1*2047 + 1*1024 + 1*1 + 1*0 + 1*0 = 3077.
func TestTheCountedProfileReaderRefusesWhatItCannotCount(t *testing.T) {
	t.Parallel()
	const module = "github.com/sjawhar/envoy"
	const pkg = module + "/internal/fold"
	data, err := os.ReadFile("testdata/counted-profile.txt")
	if err != nil {
		t.Fatal(err)
	}
	profile := string(data)
	modules := map[string]string{pkg: module}
	got, err := parseCountedProfile(strings.NewReader(profile), modules)
	if err != nil {
		t.Fatal(err)
	}
	if got.total != 3077 {
		t.Fatalf("profile counted %d statements, want 3077", got.total)
	}

	mode, blocks, _ := strings.Cut(profile, "\n")
	line, _, _ := strings.Cut(blocks, "\n")
	fields := strings.Fields(line)
	if len(fields) != 3 {
		t.Fatalf("first fixture block has %d fields, want 3: %q", len(fields), line)
	}
	block, statements, count := fields[0], fields[1], fields[2]
	t.Run("operation-only counts", func(t *testing.T) {
		const prior = pkg + "/fold.go:25.5,25.35 1 "
		const busiest = pkg + "/fold.go:26.6,27.1"
		preparation := strings.NewReplacer(
			prior+"2047", prior+"2046",
			busiest+" 1 1024", busiest+" 1 0",
		).Replace(profile)
		prepared, err := parseCountedProfile(strings.NewReader(preparation), modules)
		if err != nil {
			t.Fatal(err)
		}
		op, err := countedWorkBetween(prepared, got)
		if err != nil {
			t.Fatal(err)
		}
		if op.total != 1025 || op.byModule[module] != 1025 || op.busiest != 1024 || op.busiestBlock != busiest {
			t.Fatalf("operation-only work = %+v, want 1025 statements, all in %s, and 1024 runs of %s", op, module, busiest)
		}
	})
	t.Run("a block count shrank", func(t *testing.T) {
		const shrank = pkg + "/fold.go:32.2,32.10"
		preparation := strings.Replace(profile, line, block+" "+statements+" 0", 1)
		preparation = strings.Replace(preparation, shrank+" 1 0", shrank+" 1 1", 1)
		prepared, err := parseCountedProfile(strings.NewReader(preparation), modules)
		if err != nil {
			t.Fatal(err)
		}
		_, err = countedWorkBetween(prepared, got)
		if want := "the block " + shrank + " has whole count 0 below its prepare-only count 1"; err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error = %v, want %q", err, want)
		}
	})

	for _, tc := range []struct {
		name, from, to, want string
	}{
		{"set mode", mode, "mode: set", "want mode: count"},
		{"atomic mode", mode, "mode: atomic", "want mode: count"},
		{"unknown package", line, strings.Replace(line, pkg, "example.com/uncounted", 1), `package "example.com/uncounted" is not counted`},
		{"bad position", line, pkg + "/fold.go:bad " + statements + " " + count, "invalid block position"},
		{"missing field", line, block + " " + statements, "want a block position, statements and count"},
		{"non-integer statements", line, block + " many " + count, `statements "many" is not a decimal integer`},
		{"non-integer count", line, block + " " + statements + " many", `count "many" is not a decimal integer`},
		{"negative statements", line, block + " -1 " + count, `statements "-1" is not a decimal integer`},
		{"negative count", line, block + " " + statements + " -1", `count "-1" is not a decimal integer`},
		{"statements above the range", line, block + " 9223372036854775808 " + count, `statements "9223372036854775808" is not a decimal integer`},
		{"count above the range", line, block + " " + statements + " 9223372036854775808", `count "9223372036854775808" is not a decimal integer`},
		{"product overflows", line, block + " 9223372036854775807 3", "statement total overflows uint64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := strings.Replace(profile, tc.from, tc.to, 1)
			_, err := parseCountedProfile(strings.NewReader(changed), modules)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want %q", err, tc.want)
			}
		})
	}
}
