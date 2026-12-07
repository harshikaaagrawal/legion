package pmdoc

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/reearth/ygo/crdt"

	"github.com/sjawhar/envoy/internal/dispatch/pmdoc/heavybodies"
)

// These rows cover eleven bodies with long runs of list items, brackets or other Markdown
// markers, deep lists, and lazy continuations. Two bodies exercise footnote resolution and
// parsing bangs before carets. Six bodies share bytes with the browser suite, as
// shared-bodies.json records. The API checks the write verdicts on the same Go fixtures.
//
// The verdicts count statements, allocated bytes and bytes searched because elapsed time
// varies with machine load. The coverage build counts statements in pmdoc and its non-standard
// dependencies, including Goldmark's extensions. Each leaf counts the operation alone and with
// preparation. The invoking build checks the same outcome and measures allocation, including
// under -race. Fixed budgets use both the builder size and the body length because a prefix
// or rounding can make them differ.
//
// The counted build reads sources from disk. Go's coverage build does not apply -overlay to the
// packages it instruments (Go 1.27.3). Apply changes to those sources before counting them.

// TestHeavyBodiesAtTheBlockCapAreStoredOrRefusedWithinTheirStepsAndBytesPerCharacter checks
// the write's parse at the cap and the growth of refused parses and rendering reads.
// The larger rendering read can exceed the cap for the footnote and 100-nested-item bodies.
func TestHeavyBodiesAtTheBlockCapAreStoredOrRefusedWithinTheirStepsAndBytesPerCharacter(t *testing.T) {
	if heavybodies.MaxNesting != maxNesting {
		t.Fatalf("heavybodies.MaxNesting = %d, want pmdoc's maxNesting %d", heavybodies.MaxNesting, maxNesting)
	}
	for _, shape := range heavybodies.Shapes() {
		if characters := len(shape.Grow()); characters > heavybodies.BlockCap {
			t.Errorf("%s is %d characters, past the %d one block may hold", shape.Name, characters, heavybodies.BlockCap)
		}
	}
	runLinearRow(t)
}

// TestHeavyBodiesAtTheBlockCapParseInWorkProportionalToTheirLength counts the parser's work on
// each stored body at two sizes an eighth-to-whole step apart in builder units.
func TestHeavyBodiesAtTheBlockCapParseInWorkProportionalToTheirLength(t *testing.T) {
	runLinearRow(t)
}

// TestHeavyBodiesAtTheBodyCapParseAndEncodeInWorkProportionalToTheirLength counts the parse,
// update and encode that precede a durable API write. Whole write also counts the read-back
// that detects a mismatch (documentMisread). It removes the element limit so that the
// footnote body can complete the write at the larger size above the cap.
func TestHeavyBodiesAtTheBodyCapParseAndEncodeInWorkProportionalToTheirLength(t *testing.T) {
	runLinearRow(t)
}

// statementsPerCharacter allows 200 statements per character for each permitted nesting level.
// This leaves about twice the cost of parsing the most expensive bodies at the cap.
const statementsPerCharacter = 200 * maxNesting

// bytesPerCharacter leaves room for the plain list's allocation even when the race detector
// causes sync.Pool to drop regexp backtrackers. Copying a list's events for each item exceeds
// this budget on the plain list.
const bytesPerCharacter = 64 << 10

// growthStep is the usual ratio of the full builder size to the small one.
const growthStep = 8

// linearSlack lets counts grow up to three times faster than the input. At an eightfold step a
// quadratic count grows 64 times, past the 24 times allowed for linear work.
const linearSlack = 3

// checkLength is the usual ratio between the sizes of a read or whole write. With a divisor
// of eight, the pair is Grown/8 and Grown. At this step, quadratic work per character grows
// eightfold and linear work per character stays constant.
const checkLength = 8

func checkLengthOf(shape heavybodies.Shape) int {
	if shape.ID == "footnote-references-then-definitions" {
		return footnoteCheckLength
	}
	return checkLength
}

// footnoteCheckLength gives the footnote body a longer step. A resolver that walks every
// definition for each reference can still contribute little to the total work at eight times
// the small size. A 32-fold step makes that quadratic cost stand out.
const footnoteCheckLength = 32

// growthPerCharacter bounds growth in work per body character between the two read or whole
// write sizes, whether the larger size is inside or above the cap.
const growthPerCharacter = 2.5

// heavyBodyCapShapes checks all the stored and refused bodies at the cap and in a rendering read.
// A separate growth leaf counts each refused parse at two sizes an eighth-to-whole step apart.
func heavyBodyCapShapes() []countedShape {
	var leaves []countedShape
	for _, shape := range heavybodies.Shapes() {
		leaves = append(leaves,
			heavyBodyLeaf(shape, "parse at the cap", heavyCapReadings[shape.ID]),
			heavyBodyLeaf(shape, "read", heavyReadReadings[shape.ID]),
		)
		if shape.Refusal != "" {
			leaves = append(leaves, heavyBodyLeaf(shape, "parse growth", heavyParseReadings[shape.ID]))
		}
	}
	return leaves
}

// heavyBodyParseShapes checks the growth of the write's parse on each stored body.
func heavyBodyParseShapes() []countedShape {
	var leaves []countedShape
	for _, shape := range heavybodies.Shapes() {
		if shape.Refusal == "" {
			leaves = append(leaves, heavyBodyLeaf(shape, "parse", heavyParseReadings[shape.ID]))
		}
	}
	return leaves
}

// heavyBodyWriteShapes counts the write steps on each stored body at both pairs of sizes.
func heavyBodyWriteShapes() []countedShape {
	var leaves []countedShape
	for _, shape := range heavybodies.Shapes() {
		if shape.Refusal == "" {
			leaves = append(leaves,
				heavyBodyLeaf(shape, "write", heavyWriteReadings[shape.ID]),
				heavyBodyLeaf(shape, "whole write", heavyWholeWriteReadings[shape.ID]),
			)
		}
	}
	return leaves
}

// Parse at the cap uses the full builder size because the cap is the claim. The bracket run
// also needs the full builder size for parse and write to expose repeated bracket scans.
// Read and whole write start at Grown divided by the operation's divisor and grow by
// checkLengthOf. Most use Grown/8 and Grown. The read of 100 nested items uses Grown/4 and
// 2*Grown, and the footnote read and whole write use Grown/8 and 4*Grown.
var heavyBodySizeDivisors = map[string]struct {
	parse, write, read, wholeWrite int
}{
	"plain-list":                           {parse: 1, write: 4, read: 8, wholeWrite: 8},
	"lazy-quote":                           {parse: 2, write: 2, read: 8, wholeWrite: 8},
	"lazy-list-item":                       {parse: 2, write: 2, read: 8, wholeWrite: 8},
	"bracket-run":                          {parse: 1, write: 1, read: 8, wholeWrite: 8},
	"nested-49-items-then-blank-lines":     {parse: 4, write: 4, read: 8, wholeWrite: 8},
	"markers-49-then-blank-lines":          {parse: 8, write: 8, read: 8, wholeWrite: 8},
	"nested-100-items-then-blank-lines":    {parse: 4, read: 4},
	"marker-chain":                         {parse: 8, read: 8},
	"callout-bracket-run":                  {parse: 8, read: 8},
	"footnote-references-then-definitions": {parse: 1, write: 1, read: 8, wholeWrite: 8},
	"bangs-before-carets":                  {parse: 8, write: 8, read: 8, wholeWrite: 8},
}

// heavyBodyLeaf gives the parent and child the same sizes and operation. A body that is meant
// to stay within the cap is checked by its actual length, not by the builder's size.
func heavyBodyLeaf(shape heavybodies.Shape, operation string, reading countedReading) countedShape {
	leaf := linearShape(shape.Name, operation, "repeated character")
	leaf.reading = reading
	leaf.heavyBody = true
	leaf.fixedSize = operation == "parse at the cap"
	leaf.perCharacterGrowth = operation == "read" || operation == "whole write"
	divisors := heavyBodySizeDivisors[shape.ID]
	switch operation {
	case "parse at the cap":
		leaf.sizes = [2]int{shape.Grown}
	case "read":
		leaf.sizes = [2]int{shape.Grown / divisors.read, checkLengthOf(shape) * shape.Grown / divisors.read}
	case "whole write":
		leaf.sizes = [2]int{shape.Grown / divisors.wholeWrite, checkLengthOf(shape) * shape.Grown / divisors.wholeWrite}
	case "parse", "parse growth":
		whole := shape.Grown / divisors.parse
		leaf.sizes = [2]int{whole / growthStep, whole}
	case "write":
		whole := shape.Grown / divisors.write
		leaf.sizes = [2]int{whole / growthStep, whole}
	}
	name, pastCap, small := leaf.name, leaf.perCharacterGrowth, leaf.sizes[0]
	leaf.prepare = func(t *testing.T, size int) (int, int, func() countedResult) {
		body := shape.Body(size)
		bounded := !pastCap || (operation == "read" && size == small)
		if bounded && len(body) > heavybodies.BlockCap {
			t.Fatalf("%s at builder size %d is %d characters, past the %d one block may hold", name, size, len(body), heavybodies.BlockCap)
		}
		switch operation {
		case "read":
			return size, len(body), func() countedResult {
				_, err := ParseRendering(body)
				return countedResult{text: expectVerdict(t, name, shape.Refusal, len(body), err)}
			}
		case "parse at the cap", "parse growth", "parse":
			return size, len(body), func() countedResult {
				_, err := ParseForWrite(body, nil)
				return countedResult{text: expectVerdict(t, name, shape.Refusal, len(body), err)}
			}
		case "write", "whole write":
			return size, len(body), prepareHeavyWrite(t, name, body, operation == "whole write")
		default:
			t.Fatalf("unknown heavy body operation %q", operation)
			return 0, 0, nil
		}
	}
	return leaf
}

// expectVerdict checks the intended outcome before reporting it for the build comparison.
func expectVerdict(t *testing.T, what, refusal string, characters int, err error) string {
	t.Helper()
	if refusal == "" {
		if err != nil {
			t.Fatalf("%s at %d characters: %v, want it stored", what, characters, err)
		}
		return "stored"
	}
	if !errors.Is(err, ErrSchema) || !strings.Contains(err.Error(), refusal) {
		t.Fatalf("%s at %d characters: %v, want ErrSchema saying %q", what, characters, err, refusal)
	}
	return err.Error()
}

// heavyClientID fixes the encoded client ID's length so the statement count does not vary
// with the one to five bytes ygo uses for a random ID.
const heavyClientID = crdt.ClientID(math.MaxUint32)

// wholeWriteBudget removes the element limit so the footnote write above the cap runs every step.
func wholeWriteBudget() *WriteBudget {
	budget := NewWriteBudget()
	budget.elements = newElementCount(0)
	return budget
}

// prepareHeavyWrite builds a fresh document before the operation-only count starts. The
// operation checks that the parse, update and encode succeed and reports the encoded length.
func prepareHeavyWrite(t *testing.T, what, body string, whole bool) func() countedResult {
	// The document service writes to the same fragment (internal/dispatch/docs/tree.go).
	doc := crdt.New(crdt.WithClientID(heavyClientID))
	fragment := doc.GetXmlFragment("prosemirror")
	return func() countedResult {
		var tree *Node
		var err error
		if whole {
			// Use ParseWritten's steps, but do not count elements against the write budget.
			tree, err = parseForWrite(body, nil, true, "", wholeWriteBudget())
			if err == nil {
				_, misread, refused, readErr := documentMisread(tree)
				err = refuseMisread(misread, refused, readErr)
			}
		} else {
			tree, err = ParseForWrite(body, nil)
		}
		expectVerdict(t, what, "", len(body), err)
		if err := doc.TransactE(func(txn *crdt.Transaction) error { return Update(txn, fragment, tree) }); err != nil {
			t.Fatalf("%s at %d characters: update: %v", what, len(body), err)
		}
		encoded := len(crdt.EncodeStateAsUpdateV1(doc, nil))
		if encoded == 0 {
			t.Fatalf("%s at %d characters encoded no update", what, len(body))
		}
		return countedResult{text: fmt.Sprintf("stored; %d bytes encoded", encoded)}
	}
}

// heavyCapReadings records the parse at the cap for each body by fixture ID (Go 1.27.3).
var heavyCapReadings = map[string]countedReading{
	"plain-list":                           {most: 1563.1380625, scanMost: 2},
	"lazy-quote":                           {most: 578.7509376172021, scanMost: 2.000250031253907},
	"lazy-list-item":                       {most: 617.3309476184523, scanMost: 2.000250031253907},
	"bracket-run":                          {most: 2462.482233333333, searchedMost: 0.5, scanMost: 2.0000333333333336},
	"nested-49-items-then-blank-lines":     {most: 9621.696658970528, scanMost: 1.1730272986554393},
	"markers-49-then-blank-lines":          {most: 9543.809780564263, scanMost: 1.006269592476489},
	"nested-100-items-then-blank-lines":    {most: 8449.694838709678, scanMost: 1.4746543778801844},
	"marker-chain":                         {most: 672.7853682927591, scanMost: 1},
	"callout-bracket-run":                  {most: 1.0928340391476874, scanMost: 1.0003668011604254},
	"footnote-references-then-definitions": {most: 622.9147134195887, searchedMost: 0.11091318207387962, scanMost: 2.0467216701043816},
	"bangs-before-carets":                  {most: 302.9734375, scanMost: 1.9999375},
}

// Parse growth readings (Go 1.27.3).
var heavyParseReadings = map[string]countedReading{
	"plain-list":                           {past: 1595.0078571428571, most: 1596.07325, scanMost: 2, pastMost: 6380.0314285714285, bytesPastMost: 8535.059228571428, targetC: 0.159503109375, bytesTargetC: 0.2122681875},
	"lazy-quote":                           {past: 580.542967354811, most: 584.3046523261631, scanMost: 2.003001500750375, pastMost: 1524.8029240822164, bytesPastMost: 1655.565661359091, targetC: 0.05829736787781948, bytesTargetC: 0.06107172117763052},
	"lazy-list-item":                       {past: 619.0457175512537, most: 624.0885442721361, scanMost: 2.003001500750375, pastMost: 1627.1850455670635, bytesPastMost: 1698.0177126186388, targetC: 0.06224119624973358, bytesTargetC: 0.06398704952260165},
	"bracket-run":                          {past: 2527, most: 2464.4866333333334, searchedMost: 0.5, scanMost: 2.0002666666666666, pastMost: 8385.177310000001, bytesPastMost: 8093.845333333333, targetC: 0.19286180444444445, bytesTargetC: 0.19886293333333332},
	"nested-49-items-then-blank-lines":     {past: 9533, most: 12381.71847826087, scanMost: 6.539130434782609, pastMost: 12129.14059616914, bytesPastMost: 48472.788452584195, targetC: 0.34825554296875, bytesTargetC: 7.278819989555705},
	"markers-49-then-blank-lines":          {past: 9533, most: 10238.893574297188, scanMost: 1.4016064257028114, pastMost: 10855.686887196289, bytesPastMost: 20092.437443365438, targetC: 0.327681626953125, bytesTargetC: 1.5106846585447886},
	"nested-100-items-then-blank-lines":    {past: 8173, most: 17028.870206489675, scanMost: 16.19174041297935, pastMost: 10919.35, bytesPastMost: 15348.734021487257, targetC: 0.5, bytesTargetC: 0.5},
	"marker-chain":                         {past: 672, most: 722.3667334669339, scanMost: 1, pastMost: 2688, bytesPastMost: 8.246857142857143, targetC: 0.5, bytesTargetC: 0.5},
	"callout-bracket-run":                  {past: 1, most: 6.952991452991453, scanMost: 1.0235042735042734, pastMost: 4, bytesPastMost: 13.229268292682926, targetC: 0.5, bytesTargetC: 0.5},
	"footnote-references-then-definitions": {past: 416.4174791956856, most: 416.7966991747937, searchedMost: 0.11091318207387962, scanMost: 2.0467216701043816, pastMost: 1665.6699167827423, bytesPastMost: 2117.1670782918222, targetC: 0.04127310775271885, bytesTargetC: 0.05319576846626443},
	"bangs-before-carets":                  {past: 304.7537142857143, most: 323.912, scanMost: 2, pastMost: 429.6617009034434, bytesPastMost: 19.195558376571228, targetC: 0.030841478177217066, bytesTargetC: 0.0019168614538094683},
}

// Write growth readings within the cap (Go 1.27.3).
var heavyWriteReadings = map[string]countedReading{
	"plain-list":                           {past: 2132.2191428571427, most: 2136.759, scanMost: 2, pastMost: 3840.559628638393, bytesPastMost: 6977.72422857143, targetC: 0.2109062328125, bytesTargetC: 0.388089},
	"lazy-quote":                           {past: 582.5431102221587, most: 587.1885942971486, scanMost: 2.003001500750375, pastMost: 1531.0591589924081, bytesPastMost: 1682.3296195454266, targetC: 0.058560133403113446, bytesTargetC: 0.06279092340099929},
	"lazy-list-item":                       {past: 621.0458604186014, most: 627.631315657829, scanMost: 2.003001500750375, pastMost: 1634.1758422762887, bytesPastMost: 1684.522104724485, targetC: 0.06254931265443545, bytesTargetC: 0.06292887588815176},
	"bracket-run":                          {past: 2529.000076190476, most: 2466.5287333333335, searchedMost: 0.5, scanMost: 2.0002666666666666, pastMost: 8395.218472190476, bytesPastMost: 8065.679274666667, targetC: 0.19312653155555556, bytesTargetC: 0.19773883733333333},
	"nested-49-items-then-blank-lines":     {past: 9533, most: 12533.833695652174, scanMost: 6.539130434782609, pastMost: 12128.162210474024, bytesPastMost: 48472.81825236691, targetC: 0.348124298828125, bytesTargetC: 7.397420412690171},
	"markers-49-then-blank-lines":          {past: 9533, most: 10466.425702811244, scanMost: 1.4016064257028114, pastMost: 10855.258328364747, bytesPastMost: 20133.990337241426, targetC: 0.3275754560546875, bytesTargetC: 1.5222676498039338},
	"footnote-references-then-definitions": {past: 529.8500303582271, most: 529.9022255563891, searchedMost: 0.11091318207387962, scanMost: 2.0467216701043816, pastMost: 2119.4001214329082, bytesPastMost: 3578.6815831996755, targetC: 0.05211998515891774, bytesTargetC: 0.08876311842056622},
	"bangs-before-carets":                  {past: 306.7542857142857, most: 331.872, scanMost: 2, pastMost: 432.8967118109422, bytesPastMost: 30.37629910177864, targetC: 0.031146278048557158, bytesTargetC: 0.0038004005441448596},
}

// Rendering read growth readings (Go 1.27.3).
var heavyReadReadings = map[string]countedReading{
	"plain-list":                           {past: 641.0039285714286, most: 641.68875, scanMost: 1, pastMost: 2564.0157142857142, bytesPastMost: 4102.173714285715, targetC: 0.5, bytesTargetC: 0.5},
	"lazy-quote":                           {past: 419.0149658892024, most: 419.6399300349825, scanMost: 1, pastMost: 1676.0598635568097, bytesPastMost: 3229.3460013572885, targetC: 0.5000178590563275, bytesTargetC: 0.5000178590563275},
	"lazy-list-item":                       {past: 457.0163231774833, most: 457.8743128435782, scanMost: 1, pastMost: 1828.0652927099331, bytesPastMost: 3229.3425724184735, targetC: 0.5000178590563275, bytesTargetC: 0.5000178590563275},
	"bracket-run":                          {past: 1237, most: 1205.7552, scanMost: 1, pastMost: 4948, bytesPastMost: 5442.353980952381, targetC: 0.5, bytesTargetC: 0.5},
	"nested-49-items-then-blank-lines":     {past: 9484, most: 8768.56928125, scanMost: 1, pastMost: 24393.85, bytesPastMost: 28185.784998641884, targetC: 0.5, bytesTargetC: 0.5},
	"markers-49-then-blank-lines":          {past: 9484, most: 9459.09103125, scanMost: 1, pastMost: 25633.15, bytesPastMost: 27732.235890087057, targetC: 0.5, bytesTargetC: 0.5},
	"nested-100-items-then-blank-lines":    {past: 8123, most: 6676.630260707635, scanMost: 1, pastMost: 30094.25, bytesPastMost: 31604.692508229098, targetC: 0.5, bytesTargetC: 0.5},
	"marker-chain":                         {past: 664, most: 670.2553138284571, scanMost: 1, pastMost: 2656, bytesPastMost: 3.7702857142857145, targetC: 0.5, bytesTargetC: 0.5},
	"callout-bracket-run":                  {past: 1, most: 1.7235967012503326, scanMost: 1, pastMost: 4, bytesPastMost: 13.111695438436035, targetC: 0.5, bytesTargetC: 0.5},
	"footnote-references-then-definitions": {past: 157.19568040131298, most: 157.96718436873746, scanMost: 1, pastMost: 628.7827216052519, bytesPastMost: 919.6715298444267, targetC: 0.49996370762865644, bytesTargetC: 0.49996370762865644},
	"bangs-before-carets":                  {past: 135.66182142857141, most: 136.88925, scanMost: 1, pastMost: 542.6472857142857, bytesPastMost: 16.037714285714287, targetC: 0.4999821428571429, bytesTargetC: 0.4999821428571429},
}

// Whole write growth readings (Go 1.27.3).
var heavyWholeWriteReadings = map[string]countedReading{
	"plain-list":                           {past: 2106.480285714286, most: 2106.13840625, scanMost: 2, pastMost: 8425.921142857143, bytesPastMost: 15535.254914285715, targetC: 0.2109062328125, bytesTargetC: 0.388089},
	"lazy-quote":                           {past: 550.0197163981856, most: 551.907796101949, scanMost: 2, pastMost: 2200.078865592742, bytesPastMost: 2623.220773338783, targetC: 0.0585559507605346, bytesTargetC: 0.0627864385753249},
	"lazy-list-item":                       {past: 588.0210736864664, most: 590.8418290854572, scanMost: 2, pastMost: 2352.0842947458655, bytesPastMost: 2628.530255563269, targetC: 0.06254484508574694, bytesTargetC: 0.06292438120925618},
	"bracket-run":                          {past: 2509.000076190476, most: 2446.5245333333332, searchedMost: 0.5, scanMost: 2.0002666666666666, pastMost: 8375.218472190476, bytesPastMost: 8065.679274666667, targetC: 0.19312653155555556, bytesTargetC: 0.19773883733333333},
	"nested-49-items-then-blank-lines":     {past: 9484, most: 8814.8493125, scanMost: 1.4090544228608124, pastMost: 19864.962153765042, bytesPastMost: 59727.41950254161, targetC: 0.348124298828125, bytesTargetC: 7.397420412690171},
	"markers-49-then-blank-lines":          {past: 9484, most: 9468.78753125, scanMost: 1.0244678248103745, pastMost: 20064.13035229112, bytesPastMost: 53504.40010031168, targetC: 0.3275754560546875, bytesTargetC: 1.5222676498039338},
	"footnote-references-then-definitions": {past: 520.8530965457727, most: 521.1515531062124, searchedMost: 0.11109114208914171, scanMost: 2.0476026755016568, pastMost: 2083.412386183091, bytesPastMost: 4160.091876154299, targetC: 0.05213476107501855, bytesTargetC: 0.08878828259485809},
	"bangs-before-carets":                  {past: 300.32310714285717, most: 303.5145, scanMost: 2, pastMost: 1201.2924285714287, bytesPastMost: 56.12, targetC: 0.031126264376432157, bytesTargetC: 0.003797958519761862},
}
