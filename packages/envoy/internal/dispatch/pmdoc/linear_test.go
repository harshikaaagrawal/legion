package pmdoc

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/reearth/ygo/crdt"
	"github.com/yuin/goldmark/extension"
	"github.com/yuin/goldmark/parser"
)

// runLinearRow uses the same shape registry as the counted child. A URL slash must not
// turn one shape name into another level of the subtest path.
func runLinearRow(t *testing.T) {
	t.Helper()
	t.Parallel()
	row := t.Name()
	shapes, ok := countedRows[row]
	if !ok {
		t.Fatalf("no counted shapes for %q", row)
	}
	for _, leaf := range shapes() {
		name := strings.ReplaceAll(leaf.shape, "/", "∕")
		// Go changes spaces to underscores, which would merge two URL spellings.
		if strings.TrimSpace(name) != name {
			name = strings.ReplaceAll(name, " ", "␠")
		}
		t.Run(name+"/"+leaf.operation, func(t *testing.T) {
			if leaf.sizes[0] <= 0 {
				t.Fatalf("%s: no builder size is recorded", leaf.name)
			}
			runCountedLeaf(t, row, leaf)
		})
	}
	runTimedRow(t, row)
}

// linearReading records each leaf's own builder size and its measured bounds.
type linearReading struct {
	small int
	countedReading
}

func withLinearReadings(shapes []countedShape, readings map[string]linearReading) []countedShape {
	for i := range shapes {
		shape := &shapes[i]
		if reading, ok := readings[shape.name]; ok {
			shape.reading = reading.countedReading
			if shape.sizes == [2]int{} {
				shape.sizes = [2]int{reading.small, reading.small * growthStep}
			}
		}
	}
	return shapes
}

// linearShape labels one operation on one fixture for both the parent and the child.
func linearShape(shape, operation, unit string) countedShape {
	return countedShape{
		countedLeaf: countedLeaf{name: shape + "/" + operation, unit: unit},
		shape:       shape, operation: operation,
	}
}

// parseGrowthShape counts a markdown operation but not the building of its input.
func parseGrowthShape(shape, operation, unit string, body func(int) string, allowMarksRefusal bool) countedShape {
	leaf := linearShape(shape, operation, unit)
	leaf.prepare = func(t *testing.T, size int) (int, int, func() countedResult) {
		markdown := body(size)
		return size, len(markdown), func() countedResult {
			var doc *Node
			var err error
			switch operation {
			case "Parse":
				doc, err = Parse(markdown)
			case "ParseForWrite":
				doc, err = ParseForWrite(markdown, nil)
			case "ParseRendering":
				doc, err = ParseRendering(markdown)
			case "ParseRendering+Render":
				doc, err = ParseRendering(markdown)
				if err != nil {
					t.Fatalf("ParseRendering at %d bytes: %v", len(markdown), err)
				}
				rendered, err := Render(doc)
				if err != nil {
					t.Fatalf("%s at %d bytes: %v", operation, len(markdown), err)
				}
				return countedResult{text: rendered, rendered: true}
			default:
				t.Fatalf("unknown markdown operation %q", operation)
			}
			if err != nil {
				if !(allowMarksRefusal && refusedForItsMarks(err)) {
					t.Fatalf("%s at %d bytes: %v", operation, len(markdown), err)
				}
				return countedResult{text: err.Error()}
			}
			return countedResult{tree: doc}
		}
	}
	return leaf
}

// renderGrowthShape builds the render tree outside the operation it counts.
func renderGrowthShape(shape, unit string, body func(int) string, label string) countedShape {
	leaf := linearShape(shape, "Render", unit)
	leaf.prepare = func(t *testing.T, size int) (int, int, func() countedResult) {
		text := body(size)
		doc := &Node{Type: "doc", Children: []*Node{paragraph(text)}}
		characters := len(text)
		if label != "" {
			doc.Children = append(doc.Children, footnoteDefinition(label, paragraph("x")))
			characters++
		}
		return size, characters, func() countedResult {
			rendered, err := Render(doc)
			if err != nil {
				t.Fatalf("Render at %d bytes: %v", len(text), err)
			}
			return countedResult{text: rendered, rendered: true}
		}
	}
	return leaf
}

// TestParseAndRenderAreLinearOnDelimiterAndOpenerHeavyText counts work in Goldmark and the
// bytes read by standard-library searches. A reader that walks back over a delimiter run for
// each closer is quadratic, as is a renderer that searches the remaining text from each opener.
// ParseRendering exercises shapes that the write's element limit would reject at large sizes.
// Each shape runs at two sizes.
func TestParseAndRenderAreLinearOnDelimiterAndOpenerHeavyText(t *testing.T) {
	runLinearRow(t)
}

// delimiterAndOpenerShapes keeps the different reasons for a repeated scan in separate leaves.
func delimiterAndOpenerShapes() []countedShape {
	var shapes []countedShape
	for _, repeat := range []string{"a_", "a_b*", "a~b_"} {
		shapes = append(shapes, parseGrowthShape(repeat, "ParseRendering", "repeat",
			func(n int) string { return strings.Repeat(repeat, n) }, false))
	}

	// A scan that walks a typed block and its enclosing list for each item is quadratic.
	// Each item adds 200 blank lines so both grow without hitting MaxDocumentElements.
	// Refusing the write would stop the operation before the repeated scans this shape checks.
	spacedItem := "  - p\n" + strings.Repeat("\n", 200)
	shapes = append(shapes, parseGrowthShape("a typed block of spaced items in a list item", "ParseForWrite", "item",
		func(n int) string {
			return "- a\n  :::callout{#c1 kind=\"note\" title=\"T\"}\n" + strings.Repeat(spacedItem, n) + "  :::\n"
		}, false))

	// A typed block ending on a bare quote marker inserts its exits before events already read.
	// Moving the event stream and walking each line's marks once per block is quadratic.
	// Each block adds 200 blank lines. The write must succeed to exercise all the exits.
	bareExit := "> :::callout{#c%d kind=\"note\" title=\"T\"}\n>\nb\n" + strings.Repeat("\n", 200)
	shapes = append(shapes, parseGrowthShape("quoted typed blocks ending on a bare line", "ParseForWrite", "block",
		func(n int) string {
			var text strings.Builder
			for index := range n {
				fmt.Fprintf(&text, bareExit, index)
			}
			return text.String()
		}, false))

	// Searching a run of incompatible openers for each closer is quadratic. The pairs
	// exercise different delimiter characters, unequal tilde run lengths, and the rule of
	// three, which prevents the `*` of `a*a` from closing `**`. Either reader may refuse
	// the resulting marks for their element count or nesting depth, but not take quadratic work.
	// The table also puts delimiters inside a link and interleaves delimiter runs.
	for _, part := range []struct{ before, open, close, after string }{
		{"", "~~a ", "a~ ", ""},
		{"", "~a ", "a~~ ", ""},
		{"", "~~a ", "a* ", ""},
		{"", "*a ", "a~ ", ""},
		{"~a [", "~~a ", "a~ ", "](u)"},
		{"", "*~a", "~*", ""},
		{"", "**a ", "a*a", ""},
		{"", "a**a*a ", "a*a**a", ""},
	} {
		name := part.before + part.open + "…" + part.close + "…" + part.after
		for _, operation := range []string{"ParseRendering", "Parse"} {
			shapes = append(shapes, parseGrowthShape(name, operation, "pair",
				func(n int) string {
					return part.before + strings.Repeat(part.open, n) + strings.Repeat(part.close, n) + part.after
				}, true))
		}
	}
	for _, repeat := range []string{"[a", "a_b&", "<a", "[^a"} {
		shapes = append(shapes, renderGrowthShape(repeat, "repeat",
			func(n int) string { return strings.Repeat(repeat, n) }, ""))
	}
	return withLinearReadings(shapes, delimiterAndOpenerReadings)
}

// Delimiter and opener readings (Go 1.27.3).
var delimiterAndOpenerReadings = map[string]linearReading{
	"**a …a*a…/Parse":          {292, countedReading{past: 1709.5308219178082, most: 1722.5445205479452, scanMost: 7, pastMost: 3185.6364192427864, bytesPastMost: 2889.3481455712868, targetC: 0.6240933524966081, bytesTargetC: 0.6080283444462758}},
	"**a …a*a…/ParseRendering": {292, countedReading{past: 1517.0308219178082, most: 1529.7739726027398, scanMost: 7, pastMost: 2827.11562203779, bytesPastMost: 2889.2817823662863, targetC: 0.5539002199052858, bytesTargetC: 0.6079967789948867}},
	"*a …a~ …/Parse":           {682, countedReading{past: 1522.0312107247591, most: 1526.9853372434018, scanMost: 7, pastMost: 4149.145542774319, bytesPastMost: 3508.500193701888, targetC: 0.47556466674804687, bytesTargetC: 0.43078271484375}},
	"*a …a~ …/ParseRendering":  {341, countedReading{past: 1344.0314201927106, most: 1353.873900293255, scanMost: 7, pastMost: 2503.9254476890483, bytesPastMost: 2457.743337853968, targetC: 0.41993194580078125, bytesTargetC: 0.43076025390625}},
	"*~a…~*…/Parse":            {819, countedReading{past: 1770.060003488575, most: 1779.3040293040292, scanMost: 7, pastMost: 4833.261562669789, bytesPastMost: 4661.767632100392, targetC: 0.4617497338189019, bytesTargetC: 0.4859283447265625}},
	"*~a…~*…/ParseRendering":   {819, countedReading{past: 1654.060003488575, most: 1663.2942612942613, scanMost: 7, pastMost: 4516.849565828358, bytesPastMost: 4661.677632931866, targetC: 0.4315394507514106, bytesTargetC: 0.48591189914279515}},
	"<a/Render":                {16, countedReading{past: 989, most: 1273.75, searchedMost: 1.9921875, scanMost: 4.0625, pastMost: 1118.6, bytesPastMost: 192.9142857142857, targetC: 1, bytesTargetC: 1}},
	"[^a/Render":               {2, countedReading{past: 86, most: 329, searchedMost: 2.9375, pastMost: 110.3, bytesPastMost: 18.285714285714285, targetC: 1.5, bytesTargetC: 1.5}},
	"[a/Render":                {4, countedReading{past: 61, most: 182.5, searchedMost: 1.96875, pastMost: 93.4, bytesPastMost: 29.714285714285715, targetC: 1, bytesTargetC: 1}},
	"a typed block of spaced items in a list item/ParseForWrite": {4, countedReading{past: 124607, most: 128204.5, scanMost: 238, pastMost: 167711.0806441906, bytesPastMost: 237113.6548546411, targetC: 1330.3728593885983, bytesTargetC: 1720.9602380083707}},
	"a**a*a …a*a**a…/Parse":                                      {19, countedReading{past: 3473.7894736842104, most: 3679.157894736842, scanMost: 13, pastMost: 3835.8168155986937, bytesPastMost: 3724.829779567475, targetC: 2.352354398404699, bytesTargetC: 2.427689876141789}},
	"a**a*a …a*a**a…/ParseRendering":                             {19, countedReading{past: 3098.1954887218044, most: 3297.2631578947367, scanMost: 13, pastMost: 3421.1275987646986, bytesPastMost: 3724.8040678204734, targetC: 2.098324301773192, bytesTargetC: 2.4275019247748157}},
	"a_/ParseRendering":                                          {256, countedReading{past: 515, most: 528.27734375, scanMost: 2, pastMost: 626.2975472656251, bytesPastMost: 436.29569285714285, targetC: 0.05367358567979601, bytesTargetC: 0.040385498046875}},
	"a_b&/Render":                                                {32, countedReading{past: 129, most: 143.78125, pastMost: 516, bytesPastMost: 66, targetC: 2, bytesTargetC: 2}},
	"a_b*/ParseRendering":                                        {1024, countedReading{past: 1267.015625, most: 1270.1650390625, scanMost: 4, pastMost: 3457.9782687500006, bytesPastMost: 3433.7459553571434, targetC: 0.26414962429470484, bytesTargetC: 0.28503499348958333}},
	"a~b_/ParseRendering":                                        {1024, countedReading{past: 1247.515625, most: 1250.826171875, scanMost: 5, pastMost: 3401.5397375000002, bytesPastMost: 2963.307555357143, targetC: 0.2596961941189236, bytesTargetC: 0.2467268337673611}},
	"quoted typed blocks ending on a bare line/ParseForWrite":    {32, countedReading{past: 27126.959821428572, most: 27205.71875, scanMost: 300.13671875, pastMost: 49468.98218640209, bytesPastMost: 121101.38390655423, targetC: 86.19607393894104, bytesTargetC: 213.3811925507685}},
	"~a [~~a …a~ …](u)/Parse":                                    {292, countedReading{past: 1422.0313111545988, most: 1440.2705479452054, scanMost: 10.030821917808218, pastMost: 2650.4539390311747, bytesPastMost: 2407.732138541605, targetC: 0.5193736799748756, bytesTargetC: 0.5099857201635929}},
	"~a [~~a …a~ …](u)/ParseRendering":                           {292, countedReading{past: 1243.0313111545988, most: 1260.3219178082193, scanMost: 10.030821917808218, pastMost: 2316.832037380108, bytesPastMost: 2407.6175746929725, targetC: 0.45399996880835003, bytesTargetC: 0.509931228226458}},
	"~a …a~~ …/Parse":                                            {292, countedReading{past: 1520.0308219178082, most: 1531.0684931506848, scanMost: 10, pastMost: 2828.8412192867613, bytesPastMost: 2480.339287127954, targetC: 0.5533614059567703, bytesTargetC: 0.5169540427586851}},
	"~a …a~~ …/ParseRendering":                                   {292, countedReading{past: 1341.0308219178082, most: 1351.9931506849316, scanMost: 10, pastMost: 2495.507391794902, bytesPastMost: 2480.315669924084, targetC: 0.48810949174576945, bytesTargetC: 0.5169483942042259}},
	"~~a …a* …/Parse":                                            {585, countedReading{past: 1526.0312576312576, most: 1531.531623931624, scanMost: 9, pastMost: 4161.939562424682, bytesPastMost: 3609.3669177836746, targetC: 0.556274834819758, bytesTargetC: 0.516978962851887}},
	"~~a …a* …/ParseRendering":                                   {585, countedReading{past: 1347.0312576312576, most: 1352.4940170940172, scanMost: 9, pastMost: 3673.743366935854, bytesPastMost: 3609.2264410280045, targetC: 0.4910229206087572, bytesTargetC: 0.5169483942042259}},
	"~~a …a~ …/Parse":                                            {292, countedReading{past: 1520.0308219178082, most: 1531.054794520548, scanMost: 10, pastMost: 2828.836700476421, bytesPastMost: 2480.418492089742, targetC: 0.5533594954162915, bytesTargetC: 0.5170028861413609}},
	"~~a …a~ …/ParseRendering":                                   {292, countedReading{past: 1341.0308219178082, most: 1351.9794520547946, scanMost: 10, pastMost: 2495.5028729845617, bytesPastMost: 2480.315669924084, targetC: 0.48810758120529063, bytesTargetC: 0.5169483942042259}},
}

// refusedForItsMarks reports whether err refuses markdown for the inline marks it makes: more
// elements than a write may make, or marks nested past maxInlineNesting.
func refusedForItsMarks(err error) bool {
	nesting := nestingError{}
	return errors.Is(err, ErrTooManyElements) || errors.As(err, &nesting) && nesting.inline
}

// TestRenderIsLinearOnRunsFootnoteLabelsAndLineFeeds guards against scanning a whole delimiter
// run from each character and case-folding a footnote label from each `[^` before one `]`.
// It also guards against joining the remaining text at each line feed to check for whitespace
// and against Goldmark's strikethrough parser rescanning a run from each `~`.
func TestRenderIsLinearOnRunsFootnoteLabelsAndLineFeeds(t *testing.T) {
	runLinearRow(t)
}

// runsAndLabelsShapes separates the scans that the run, footnote and line-feed inputs exercise.
func runsAndLabelsShapes() []countedShape {
	var shapes []countedShape
	for _, delimiter := range []string{"*", "_", "~"} {
		shapes = append(shapes, renderGrowthShape("a run of "+delimiter, "byte",
			func(n int) string { return strings.Repeat(delimiter, n) }, ""))
	}
	for _, footnote := range []struct{ description, label string }{
		{"no footnote", ""}, {"a short label defined", "a"}, {"a long label defined", strings.Repeat("b", 1000)},
	} {
		shapes = append(shapes, renderGrowthShape("[^a before one ] with "+footnote.description, "byte",
			func(n int) string { return strings.Repeat("[^a", (n-1)/3) + "]" + strings.Repeat("x", (n-1)%3) }, footnote.label))
	}
	shapes = append(shapes, renderGrowthShape("line feeds", "repeat",
		func(n int) string { return strings.Repeat("a\n", n) }, ""))

	// A run after an escaped `~` may open or close, so its run is scanned rather than
	// refused. The repeated escapes are read as a rendering so no element limit stops them.
	shapes = append(shapes,
		parseGrowthShape("a run of ~", "Parse", "byte", func(n int) string { return "a" + strings.Repeat("~", n-1) }, false),
		parseGrowthShape(`\~ and a run of ~`, "Parse", "byte", func(n int) string { return `\~` + strings.Repeat("~", n-2) }, false),
		parseGrowthShape(`a\~~ repeated`, "ParseRendering", "repeat", func(n int) string { return strings.Repeat(`a\~~`, n) }, false),
	)
	return withLinearReadings(shapes, runsAndLabelsReadings)
}

// Run, footnote label and line feed readings (Go 1.27.3).
var runsAndLabelsReadings = map[string]linearReading{
	"[^a before one ] with a long label defined/Render":  {512, countedReading{past: 32.335379464285715, most: 46.060546875, searchedMost: 0.999755859375, pastMost: 129.34151785714286, bytesPastMost: 14, targetC: 0.5, bytesTargetC: 0.5}},
	"[^a before one ] with a short label defined/Render": {32, countedReading{past: 32.36607142857143, most: 64.90625, searchedMost: 0.99609375, pastMost: 129.46428571428572, bytesPastMost: 16.857142857142858, targetC: 0.5, bytesTargetC: 0.5}},
	"[^a before one ] with no footnote/Render":           {8, countedReading{past: 29.071428571428573, most: 88.75, searchedMost: 0.984375, pastMost: 61.47142857142857, bytesPastMost: 14.857142857142858, targetC: 0.5, bytesTargetC: 0.5}},
	"\\~ and a run of ~/Parse":                           {512, countedReading{past: 225, most: 231.734375, scanMost: 1.99951171875, pastMost: 273.73859296875, bytesPastMost: 8.505700000000001, targetC: 0.011752168443467883, bytesTargetC: 0.0009509819878472223}},
	"a run of */Render":                                  {256, countedReading{past: 58, most: 75.54296875, scanMost: 2.00390625, pastMost: 64.35429970703125, bytesPastMost: 9.63555625, targetC: 0.003064380645751953, bytesTargetC: 0.0006838955349392361}},
	"a run of _/Render":                                  {256, countedReading{past: 46, most: 63.734375, scanMost: 2.00390625, pastMost: 51.059290234375, bytesPastMost: 9.635518750000001, targetC: 0.00243985833062066, bytesTargetC: 0.0006838751898871528}},
	"a run of ~/Parse":                                   {512, countedReading{past: 222, most: 229.216796875, scanMost: 1.999755859375, pastMost: 270.1005791015625, bytesPastMost: 8.505700000000001, targetC: 0.011598326365152995, bytesTargetC: 0.0009509819878472223}},
	"a run of ~/Render":                                  {512, countedReading{past: 631, most: 649.517578125, scanMost: 6.001953125, pastMost: 767.677413671875, bytesPastMost: 29.586339285714285, targetC: 0.03295655229356554, bytesTargetC: 0.0020143296983506946}},
	"a\\~~ repeated/ParseRendering":                      {128, countedReading{past: 756.015625, most: 783.3515625, scanMost: 5, pastMost: 919.2302664062499, bytesPastMost: 812.4658285714286, targetC: 0.15742152913411459, bytesTargetC: 0.15077788628472222}},
	"line feeds/Render":                                  {256, countedReading{past: 286, most: 287.15234375, pastMost: 347.799206640625, bytesPastMost: 704.2229107142857, targetC: 0.029802858140733506, bytesTargetC: 0.060497300889756946}},
}

// TestParseIsLinearInATableOfEscapedPipes guards against comparing every code span with every
// escaped pipe in the document. Each table row holds an escaped pipe in a code span.
// ParseRendering lets the parser reach the escaped pipes without a write element limit.
func TestParseIsLinearInATableOfEscapedPipes(t *testing.T) {
	runLinearRow(t)
}

// escapedPipeTableShapes keeps one growing code-span cell per row.
func escapedPipeTableShapes() []countedShape {
	const header, row = "| a |\n| --- |\n", "`\\|`\n"
	return withLinearReadings([]countedShape{
		parseGrowthShape(`a table of \| cells`, "ParseRendering", "row",
			func(n int) string { return header + strings.Repeat(row, n) }, false),
	}, escapedPipeTableReadings)
}

// Escaped pipe table readings (Go 1.27.3).
var escapedPipeTableReadings = map[string]linearReading{
	"a table of \\| cells/ParseRendering": {409, countedReading{past: 2010.03108627314, most: 2022.9388753056235, scanMost: 5.034229828850855, pastMost: 8040.12434509256, bytesPastMost: 11338.192804750262, targetC: 2.5, bytesTargetC: 2.5}},
}

// TestNoReaderRegistersGoldmarksTableASTTransformer checks the display and inline readers as
// well as the document reader. Goldmark's transformer compares every escaped pipe with every
// code span; pmdoc's unescapeTablePipes does the same job in one walk of the cells.
func TestNoReaderRegistersGoldmarksTableASTTransformer(t *testing.T) {
	t.Parallel()
	const table = "| a | b |\n| --- | --- |\n| `\\|` | x |\n"
	tree, err := ParseRendering(table)
	if err != nil {
		t.Fatalf("parse the table: %v", err)
	}
	if _, err := Render(tree); err != nil {
		t.Fatalf("render the table: %v", err)
	}
	_ = ReadForDisplay(table, DisplayLatest)
	const inline = "`\\|` a"
	if _, err := ParseInline(inline, NewWriteBudget()); err != nil {
		t.Fatalf("parse the inline markdown: %v", err)
	}

	goldmarks := reflect.TypeOf(extension.NewTableASTTransformer())
	check := func(name string, p parser.Parser) {
		t.Run(name, func(t *testing.T) {
			for _, registered := range astTransformerTypes(t, p) {
				if registered == goldmarks {
					t.Errorf("registers goldmark's table AST transformer (%s), whose work in a table of escaped pipes is quadratic", registered)
				}
			}
		})
	}
	check("blockReader", blockReader.md.Parser())
	check("displayReader", displayReader.md.Parser())
	for _, entry := range []struct {
		name string
		read inlineReader
	}{
		{"inlineMarkdown", inlineMarkdown},
		{"storedMarkdown", storedMarkdown},
		{"flankingMarkdown", flankingMarkdown},
	} {
		// Build both parsers even if rendering the table does not use this reader.
		for _, labels := range [][]string{nil, {"note"}} {
			if _, _, err := parseInlineWithDefinitions(inline, labels, entry.read); err != nil {
				t.Fatalf("build %s with definitions %v: %v", entry.name, labels, err)
			}
		}
		check(entry.name+".run", entry.read.run)
		check(entry.name+".withDefinitions", entry.read.withDefinitions)
	}
}

// astTransformerTypes reads the built list because Goldmark exposes no accessor for it. A
// parser that has not been built or whose fields have changed fails instead of appearing empty.
func astTransformerTypes(t *testing.T, p parser.Parser) []reflect.Type {
	t.Helper()
	value := reflect.ValueOf(p)
	if value.Kind() != reflect.Pointer || value.Elem().Kind() != reflect.Struct {
		t.Fatalf("goldmark parser %T is not a pointer to a struct", p)
	}
	built := value.Elem().FieldByName("astTransformers")
	config := value.Elem().FieldByName("config")
	if built.Kind() != reflect.Slice || config.Kind() != reflect.Pointer || !config.IsNil() {
		t.Fatalf("goldmark parser %T does not have a built astTransformers slice and a cleared config", p)
	}
	types := make([]reflect.Type, 0, built.Len())
	for i := range built.Len() {
		slot := built.Index(i)
		if slot.Kind() != reflect.Interface || slot.IsNil() {
			t.Fatalf("goldmark parser %T has an unreadable AST transformer at %d", p, i)
		}
		types = append(types, slot.Elem().Type())
	}
	return types
}

// TestParseIsLinearInFootnoteReferences counts one paragraph referring to each definition,
// many paragraphs with their own definitions, and references that match only up to case.
// Walking every definition for each reference is quadratic. pmdoc's footnoteReferenceParser
// looks up definitions in a map it builds once per parse.
// The number of definitions grows with the number of references.
func TestParseIsLinearInFootnoteReferences(t *testing.T) {
	runLinearRow(t)
}

// footnoteReferenceShapes grows references and definitions together, one of each per unit.
func footnoteReferenceShapes() []countedShape {
	var shapes []countedShape
	for _, shape := range []struct {
		name string
		each func(int) (string, string)
	}{
		{"one paragraph that refers to each definition", func(index int) (string, string) {
			return fmt.Sprintf("x[^%d]", index), fmt.Sprintf("[^%d]: Note %[1]d.\n\n", index)
		}},
		{"many paragraphs that each refer to their own definition", func(index int) (string, string) {
			return fmt.Sprintf("Text %d[^%[1]d].\n\n", index), fmt.Sprintf("[^%d]: Note %[1]d.\n\n", index)
		}},
		{"references that match their definitions up to case", func(index int) (string, string) {
			return fmt.Sprintf("x[^N%d]", index), fmt.Sprintf("[^n%d]: Note %[1]d.\n\n", index)
		}},
	} {
		shapes = append(shapes, parseGrowthShape(shape.name, "ParseRendering", "reference",
			func(n int) string {
				var markdown, definitions strings.Builder
				for index := 1; index <= n; index++ {
					reference, definition := shape.each(index)
					markdown.WriteString(reference)
					definitions.WriteString(definition)
				}
				return markdown.String() + "\n\n" + definitions.String()
			}, false))
	}
	return withLinearReadings(shapes, footnoteReferenceReadings)
}

// Footnote reference readings (Go 1.27.3).
var footnoteReferenceReadings = map[string]linearReading{
	"many paragraphs that each refer to their own definition/ParseRendering": {3616, countedReading{past: 6110.562618520859, most: 6097.872580199115, scanMost: 42.46439435840708, pastMost: 24442.250474083437, bytesPastMost: 32473.26422250316, targetC: 21.495654235145384, bytesTargetC: 21.495654235145384}},
	"one paragraph that refers to each definition/ParseRendering":            {2512, countedReading{past: 4186.617208826206, most: 4178.927199442675, scanMost: 30.342157643312103, pastMost: 16746.468835304822, bytesPastMost: 24089.68516833485, targetC: 15.36132279344859, bytesTargetC: 15.36132279344859}},
	"references that match their definitions up to case/ParseRendering":      {1168, countedReading{past: 4197.015655577299, most: 4189.929794520548, scanMost: 30.644798801369863, pastMost: 16788.062622309197, bytesPastMost: 25449.21722113503, targetC: 15.5, bytesTargetC: 15.5}},
}

// TestBareURLShapesParseAndRenderLinearly counts a read and its render as one operation.
// The tokenizer reads markdown and the transform reads decoded text. A line can try an
// address after whitespace, punctuation, an escape, a character reference or a letter outside
// ASCII, and refuse it only at the domain, its `@` or its previous character. Nothing scanned
// on a refused read may be scanned again from the next opening.
//
// A text `<` before each address can open a comment, a processing instruction, a declaration,
// a CDATA section or a tag. The renderer searches to the closer at the end of the run, past the
// next `<` in a quoted attribute value. It escapes each such `<`, so the readers do not repeat
// those searches. A paragraph that reads back in no spelling is written in every spelling
// runSpellings lists; unreadableRun needs all the families. Each writing includes the plain
// text after the prefix and is read back once (TestRenderReadsEachWritingBackUnderAReaderOnce).
func TestBareURLShapesParseAndRenderLinearly(t *testing.T) {
	runLinearRow(t)
}

// bareURLShapes keeps the rejected address spellings and the escaped opener/closer pairs apart.
func bareURLShapes() []countedShape {
	var shapes []countedShape
	for _, repeat := range []string{
		"_www.a", "-www.x_", `(https://-a.b\`, ".www.a&", ".www", "www.", `www\.`, `www\.a `, "HTTP://a ", ` "'https://-a.b`, `(""www.a_`, ` ".www.a`,
		";https://-a.b", "x;www.a_", `\*https://-a`, "&amp;https://-a.", "éhttps://-a.", `http\://-a.`, `www\.a_`, `x"www.a_`, ";;", `\*`, ";a_a@", "é+a@b-", `www\.a@`,
	} {
		shapes = append(shapes, readAndRenderShape(repeat, "", repeat, ""))
	}
	for _, html := range []struct{ opener, closer string }{
		{"&lt;!-- a@b.cc ", "-->"}, {"&lt;?x;https://a.bc/ ", "?>"}, {"&lt;!X a@b.cc ", ">"}, {"&lt;![CDATA[ a@b.cc ", "]]>"},
		{`&lt;a b="x;a@b.cc `, `">`}, {`&lt;a b='&lt;a c="x;a@b.cc `, `'>`},
	} {
		shapes = append(shapes, readAndRenderShape(html.opener+"…"+html.closer, "", html.opener, html.closer))
	}
	shapes = append(shapes, readAndRenderShape("unreadableRun before repeated lorem ipsum", unreadableRun, "lorem ipsum ", ""))
	return withLinearReadings(shapes, bareURLReadings)
}

// Bare URL readings (Go 1.27.3).
var bareURLReadings = map[string]linearReading{
	" \"'https://-a.b/ParseRendering+Render":                          {16, countedReading{past: 5194, most: 5568.375, scanMost: 30.25, pastMost: 5721.184315032959, bytesPastMost: 5523.70810546875, targetC: 4.067780208587647, bytesTargetC: 4.016563415527344}},
	" \".www.a/ParseRendering+Render":                                 {32, countedReading{past: 3789, most: 3969.84375, scanMost: 16.125, pastMost: 4198.7124703125, bytesPastMost: 5263.463535714285, targetC: 1.5806808268229167, bytesTargetC: 1.997609592013889}},
	"&amp;https://-a./ParseRendering+Render":                          {16, countedReading{past: 2896, most: 3475.625, scanMost: 28.3125, pastMost: 3211.7588265625, bytesPastMost: 726.1645857142857, targetC: 2.436410698784722, bytesTargetC: 1.0151935763888889}},
	"&lt;!-- a@b.cc …-->/ParseRendering+Render":                       {32, countedReading{past: 6353, most: 6633.5, searchedMost: 65.8125, scanMost: 45.34375, pastMost: 8297, bytesPastMost: 6089.464285714285, targetC: 7.5, bytesTargetC: 7.5}},
	"&lt;!X a@b.cc …>/ParseRendering+Render":                          {16, countedReading{past: 5754, most: 6270.8125, searchedMost: 33.8046875, scanMost: 43.4375, pastMost: 6661.2, bytesPastMost: 5075.828571428571, targetC: 7, bytesTargetC: 7}},
	"&lt;![CDATA[ a@b.cc …]]>/ParseRendering+Render":                  {24, countedReading{past: 14200.886904761905, most: 13471.75, searchedMost: 165.57291666666666, scanMost: 73.08333333333333, pastMost: 16144.886904761903, bytesPastMost: 22728.333333333336, targetC: 10, bytesTargetC: 10}},
	"&lt;?x;https://a.bc/ …?>/ParseRendering+Render":                  {6, countedReading{past: 4982, most: 6430, searchedMost: 41.416666666666664, scanMost: 41.5, pastMost: 5492.3, bytesPastMost: 4661.409523809523, targetC: 10.5, bytesTargetC: 10.5}},
	"&lt;a b=\"x;a@b.cc …\">/ParseRendering+Render":                   {908, countedReading{past: 20823, most: 20832.35682819383, searchedMost: 14, scanMost: 178.03303964757708, pastMost: 83292, bytesPastMost: 32150.907488986784, targetC: 9, bytesTargetC: 9}},
	"&lt;a b='&lt;a c=\"x;a@b.cc …'>/ParseRendering+Render":           {604, countedReading{past: 31926, most: 31932.688741721853, searchedMost: 26, scanMost: 217.0496688741722, pastMost: 97973.40000000001, bytesPastMost: 33592.310312204354, targetC: 13.5, bytesTargetC: 13.5}},
	"(\"\"www.a_/ParseRendering+Render":                               {28, countedReading{past: 2771.015306122449, most: 3045.6785714285716, scanMost: 19.178571428571427, pastMost: 3066.717274860242, bytesPastMost: 1104.8784725386638, targetC: 1.3038005676269528, bytesTargetC: 0.5524219665527342}},
	"(https://-a.b\\/ParseRendering+Render":                           {32, countedReading{past: 2658, most: 2947.28125, scanMost: 27.15625, pastMost: 3164.181048925781, bytesPastMost: 662.8236776785715, targetC: 1.9528589850531688, bytesTargetC: 0.6093537597656251}},
	"-www.x_/ParseRendering+Render":                                   {36, countedReading{past: 3556.0158730158732, most: 3878.5555555555557, scanMost: 31.27777777777778, pastMost: 3935.499469086735, bytesPastMost: 1179.8425186709449, targetC: 1.3013840743170848, bytesTargetC: 0.4616205342610678}},
	".www.a&/ParseRendering+Render":                                   {64, countedReading{past: 1318, most: 1409.125, scanMost: 7.046875, pastMost: 1568.4951059570312, bytesPastMost: 364.51008861607147, targetC: 0.4832081519232857, bytesTargetC: 0.14069339667426217}},
	".www/ParseRendering+Render":                                      {64, countedReading{past: 811, most: 931.390625, scanMost: 8.078125, pastMost: 899.209, bytesPastMost: 85.62677142857143, targetC: 0.17015625, bytesTargetC: 0.029455729166666667}},
	";;/ParseRendering+Render":                                        {128, countedReading{past: 334, most: 368.8515625, scanMost: 2.0234375, pastMost: 370.25166953125, bytesPastMost: 17.4221, targetC: 0.03496495903862847, bytesTargetC: 0.004255750868055555}},
	";a_a@/ParseRendering+Render":                                     {50, countedReading{past: 2018, most: 2171.68, scanMost: 10.1, pastMost: 2231.3809838294983, bytesPastMost: 1056.2506365094866, targetC: 0.5268666267395019, bytesTargetC: 0.29275970458984374}},
	";https://-a.b/ParseRendering+Render":                             {32, countedReading{past: 2572, most: 2859.59375, scanMost: 26.15625, pastMost: 3026.4302394531255, bytesPastMost: 552.3180497767858, targetC: 1.7532030843098965, bytesTargetC: 0.4778809204101564}},
	"HTTP://a /ParseRendering+Render":                                 {56, countedReading{past: 2204, most: 2332.4464285714284, scanMost: 18.089285714285715, pastMost: 2674.0919169006347, bytesPastMost: 4036.397856377551, targetC: 1.036357841491699, bytesTargetC: 1.7377558593749998}},
	"\\*/ParseRendering+Render":                                       {128, countedReading{past: 216, most: 284.0078125, scanMost: 4.0625, pastMost: 239.67852539062503, bytesPastMost: 20.585121428571433, targetC: 0.022838083902994792, bytesTargetC: 0.005188313802083334}},
	"\\*https://-a/ParseRendering+Render":                             {20, countedReading{past: 2706, most: 3091.8, scanMost: 24.25, pastMost: 2981.731564086914, bytesPastMost: 365.00260267857146, targetC: 1.7020466918945312, bytesTargetC: 0.341486328125}},
	"_www.a/ParseRendering+Render":                                    {42, countedReading{past: 5082, most: 5622.238095238095, scanMost: 40.26190476190476, pastMost: 5624.981412460327, bytesPastMost: 2967.008275273703, targetC: 1.5960652923583984, bytesTargetC: 0.903929931640625}},
	"http\\://-a./ParseRendering+Render":                              {40, countedReading{past: 2074, most: 2295.375, scanMost: 21.125, pastMost: 2462.226240112305, bytesPastMost: 508.00103250558044, targetC: 1.1982291361490889, bytesTargetC: 0.36786072794596364}},
	"unreadableRun before repeated lorem ipsum/ParseRendering+Render": {160, countedReading{past: 165728, most: 197302.975, scanMost: 886.58125, pastMost: 184368.56322265626, bytesPastMost: 13575.803339285714, targetC: 14.383150634765625, bytesTargetC: 7.2700673828125}},
	"www./ParseRendering+Render":                                      {64, countedReading{past: 420, most: 562.015625, scanMost: 8.078125, pastMost: 466.09274765624997, bytesPastMost: 193.59205357142858, targetC: 0.08891347927517361, bytesTargetC: 0.046702745225694446}},
	"www\\./ParseRendering+Render":                                    {50, countedReading{past: 1008, most: 1215.24, scanMost: 14.14, pastMost: 1115.3319282531738, bytesPastMost: 213.4150451660156, targetC: 0.2650171067979601, bytesTargetC: 0.07504179212782118}},
	"www\\.a /ParseRendering+Render":                                  {73, countedReading{past: 2885, most: 2984.876712328767, scanMost: 13.068493150684931, pastMost: 3508.017211088181, bytesPastMost: 5178.648440299208, targetC: 1.0536397955152725, bytesTargetC: 1.5634479539659292}},
	"www\\.a@/ParseRendering+Render":                                  {36, countedReading{past: 639, most: 790.3611111111111, scanMost: 7.083333333333333, pastMost: 707.6776111221315, bytesPastMost: 227.9793958612351, targetC: 0.23551992840237093, bytesTargetC: 0.10941492377387155}},
	"www\\.a_/ParseRendering+Render":                                  {36, countedReading{past: 3313, most: 3580.0833333333335, scanMost: 20.25, pastMost: 3666.1632139953613, bytesPastMost: 1803.605547059462, targetC: 1.2111221330430775, bytesTargetC: 0.6637731153700088}},
	"x\"www.a_/ParseRendering+Render":                                 {32, countedReading{past: 2529, most: 2768.71875, scanMost: 16.1875, pastMost: 2803.15266328125, bytesPastMost: 1171.5008285714287, targetC: 1.057687744140625, bytesTargetC: 0.4836345486111111}},
	"x;www.a_/ParseRendering+Render":                                  {256, countedReading{past: 2529, most: 2558.96484375, scanMost: 16.0234375, pastMost: 4722.22130625, bytesPastMost: 2023.8661714285713, targetC: 1.057687744140625, bytesTargetC: 0.4836358506944444}},
	"é+a@b-/ParseRendering+Render":                                    {36, countedReading{past: 1515, most: 1735.388888888889, scanMost: 14.13888888888889, pastMost: 1677.13495814209, bytesPastMost: 137.35021178075397, targetC: 0.5560183749728734, bytesTargetC: 0.09020817057291669}},
	"éhttps://-a./ParseRendering+Render":                              {32, countedReading{past: 2548, most: 2795.46875, scanMost: 26.15625, pastMost: 2997.6789340087894, bytesPastMost: 286.8156254464286, targetC: 1.7348724305894645, bytesTargetC: 0.3113897433810765}},
}

// TestUnclosedRawHTMLShapesParseAndRenderLinearly counts a read and its render as one operation.
// A declaration opens at `<!` and an ASCII letter and closes at `>`, possibly on a later line.
// Comments close at `-->`, processing instructions at `?>`, and CDATA sections at `]]>`.
// Walking to the end of the block from each opener without a closer is quadratic.
// unclosedRawHTML records a missing closer by kind so later openers do not repeat the walk.
// inlineRawHTMLParser handles declarations itself so Goldmark does not repeat the walk for `<!A`.
//
// Each `[` in the CDATA shape can open a link. ParseRendering avoids a write refusal that
// would stop the parser before it reaches all the openers.
func TestUnclosedRawHTMLShapesParseAndRenderLinearly(t *testing.T) {
	runLinearRow(t)
}

// unclosedRawHTMLShapes uses a leading word so each opener belongs to a paragraph.
func unclosedRawHTMLShapes() []countedShape {
	var shapes []countedShape
	for _, repeat := range []string{"<!a", "<!A", "<!--", "<?", "<![CDATA["} {
		shapes = append(shapes, readAndRenderShape("p "+repeat, "p ", repeat, ""))
	}
	shapes = append(shapes, readAndRenderShape("x <!a and a line feed", "", "x <!a\n", ""))
	return withLinearReadings(shapes, unclosedRawHTMLReadings)
}

// Unclosed raw HTML readings (Go 1.27.3).
var unclosedRawHTMLReadings = map[string]linearReading{
	"p <!--/ParseRendering+Render":                {8, countedReading{past: 920, most: 1551.25, searchedMost: 21.125, scanMost: 4.625, pastMost: 1049.6, bytesPastMost: 195.9142857142857, targetC: 2, bytesTargetC: 2}},
	"p <!A/ParseRendering+Render":                 {10, countedReading{past: 625, most: 1126.4, searchedMost: 9.5, scanMost: 3.5, pastMost: 746.4999999999999, bytesPastMost: 222.85714285714286, targetC: 1.5, bytesTargetC: 1.5}},
	"p <![CDATA[/ParseRendering+Render":           {6, countedReading{past: 1716, most: 2552.6666666666665, searchedMost: 55.333333333333336, scanMost: 9.833333333333334, pastMost: 1934.7, bytesPastMost: 2324.876190476191, targetC: 4.5, bytesTargetC: 4.5}},
	"p <!a/ParseRendering+Render":                 {10, countedReading{past: 625, most: 1126.4, searchedMost: 9.5, scanMost: 3.5, pastMost: 746.4999999999999, bytesPastMost: 222.51428571428573, targetC: 1.5, bytesTargetC: 1.5}},
	"p <?/ParseRendering+Render":                  {8, countedReading{past: 480, most: 1111.5, searchedMost: 11.125, scanMost: 2.625, pastMost: 544.8, bytesPastMost: 125.02857142857142, targetC: 1, bytesTargetC: 1}},
	"x <!a and a line feed/ParseRendering+Render": {64, countedReading{past: 1792, most: 1864.25, searchedMost: 17.998046875, scanMost: 6.046875, pastMost: 2082.6618080078124, bytesPastMost: 2071.872875, targetC: 0.5606902160644531, bytesTargetC: 0.55392333984375}},
}

func readAndRenderShape(name, head, repeat, tail string) countedShape {
	return parseGrowthShape(name, "ParseRendering+Render", "repeat",
		func(n int) string { return head + strings.Repeat(repeat, n) + tail + "._\n" }, false)
}

// A cut fragment of many `<!--` that no `-->` closes is balanced (balanceCutMarkdown), and its tags
// read (headlineTags), in time linear in its length. A comment runs to the first `-->` past its
// `<!--`, and the reader searches for that `-->` once over any byte: where a search finds none, a
// search from a later `<!--` reads nothing (headlineTagReader). Each `<!--` below opens no tag, and
// each `*` pairs with the next, so the text holds no tag and the balancer keeps every byte of it.
// The search is one call into the standard library, which no counter sees, so each reader is a
// timed row (unclosedCommentCutRows), held by its CPU time in a process of its own (runTimedRow).
func TestBalanceCutMarkdownAndHeadlineTagsAreLinearInUnclosedComments(t *testing.T) {
	t.Parallel()
	runTimedRow(t, t.Name())
}

// commentCloserScan is the call the rows of unclosedCommentCutRows would repeat from each `<!--`
// were a failed search for a comment's end not remembered (headlineTagReader).
const commentCloserScan = "headlineTagReader's strings.Index for the `-->` that ends a comment, over the rest of the text"

// unclosedCommentCutRows are TestBalanceCutMarkdownAndHeadlineTagsAreLinearInUnclosedComments's
// timed rows, one for each reader, each up to timedCommentTarget bytes.
func unclosedCommentCutRows() []timedRow {
	const shape = "<!--*"
	var rows []timedRow
	for _, reader := range []struct {
		name string
		read func(text string) bool
	}{
		{"balanceCutMarkdown", func(text string) bool { balanced, _ := balanceCutMarkdown(text); return balanced == text }},
		{"headlineTags", func(text string) bool { return len(headlineTags(text)) == 0 }},
	} {
		rows = append(rows, timedRow{
			shape: shape, operation: reader.name, name: fmt.Sprintf("%s of %q", reader.name, shape),
			full: timedCommentTarget, walk: commentCloserScan,
			input: func(size int) func() (string, error) {
				// An even count of them, so that every `*` has another to pair with.
				text := strings.Repeat(shape, size/len(shape)/2*2)
				return func() (string, error) {
					if !reader.read(text) {
						return "", fmt.Errorf("%s of %d bytes of %q read a tag or took a byte out", reader.name, size, shape)
					}
					return "no tag, every byte kept", nil
				}
			},
		})
	}
	return rows
}

// A search hit's snippet is answered in work linear in its source, up to the most characters a
// source holds (searchSnippetWindow), on the shapes of searchSnippetCostRows: a source of many
// lines whose cut draws code, and a cut of many code spans the balancer takes leftovers from
// between. SearchSnippet reads a hit three times at most, each read one display parse of a text no
// longer than the source (TestASearchSnippetReadsAHitThreeTimesAtMost), and the rest of its work
// is walks of the source, so its work grows with the source alone. Each shape is a counted leaf
// (searchSnippetShapes): the display parse is goldmark's, which the counted build counts, and the
// calls into the standard library and its regular expressions are made once a hit, not once a
// line.
func TestSearchSnippetIsLinearInItsSource(t *testing.T) {
	runLinearRow(t)
}

// searchSnippetWindow is the most characters of a body a search hit's source holds: api/search.go
// hands ts_headline the 4000 characters around the query's first term, and SearchSnippet is given
// the text ts_headline read.
const searchSnippetWindow = 4_000

// searchSnippetShapes are TestSearchSnippetIsLinearInItsSource's leaves, one for each shape of
// searchSnippetCostRows, each counted at its shape's size (searchSnippetCostRow.full) and at a
// growthStep-th of it, a count of the source's characters. A snippet that marks no zqai fails its
// leaf.
func searchSnippetShapes() []countedShape {
	var shapes []countedShape
	for _, row := range searchSnippetCostRows() {
		leaf := linearShape(row.name, "SearchSnippet", "character")
		leaf.sizes = [2]int{row.full / growthStep, row.full}
		leaf.prepare = func(t *testing.T, size int) (int, int, func() countedResult) {
			headline, source := row.build(size)
			return size, len(source), func() countedResult {
				snippet := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayLatest)
				if !strings.Contains(snippet, snippetStart+"zqai"+snippetStop) {
					t.Fatalf("the snippet %q of a source of %d characters marks no zqai", snippet, size)
				}
				return countedResult{text: snippet}
			}
		}
		shapes = append(shapes, leaf)
	}
	return withLinearReadings(shapes, searchSnippetReadings)
}

// Search snippet readings (Go 1.27.3).
var searchSnippetReadings = map[string]linearReading{
	"a comment over blank-line paragraphs/SearchSnippet":                         {500, countedReading{past: 152.2462857142857, most: 151.1905, scanMost: 1.312, pastMost: 605.9341707142856, bytesPastMost: 1343.6287085714284, targetC: 0.1120217, bytesTargetC: 0.2614448}},
	"a fenced code block under a block of HTML, in lines of \"c\"/SearchSnippet": {500, countedReading{past: 164.00714285714287, most: 163.42475, scanMost: 1.19, pastMost: 656.0285714285715, bytesPastMost: 1271.1758171428573, targetC: 0.1257856, bytesTargetC: 0.2532936}},
	"a fenced code block under a block of HTML, in lines of \"€\"/SearchSnippet": {500, countedReading{past: 167.49971428571428, most: 166.80675, scanMost: 1.8695, pastMost: 669.9988571428571, bytesPastMost: 1288.73504, targetC: 0.1275624, bytesTargetC: 0.2542664}},
	"a fenced code block under a block of HTML, in lines of \"😀\"/SearchSnippet": {500, countedReading{past: 169.68257142857144, most: 168.9205, scanMost: 2.29225, pastMost: 678.7302857142857, bytesPastMost: 1314.1782400000002, targetC: 0.1286729, bytesTargetC: 0.2613784}},
	"a token of code spans with a leftover after each/SearchSnippet":             {2000, countedReading{past: 590.2031428571429, most: 587.1616875, scanMost: 1.7954375, pastMost: 2360.8125714285716, bytesPastMost: 2740.5133142857144, targetC: 0.1108575, bytesTargetC: 0.13455025}},
}

// searchSnippetCostRow is a shape of a search hit: its name, the display reads SearchSnippet makes
// of it, the larger size its leaf of TestSearchSnippetIsLinearInItsSource is counted at, and the
// hit with a source of size characters, its headline the window ts_headline answers for zqai there
// with headlineOptions.
type searchSnippetCostRow struct {
	name  string
	reads int
	full  int
	build func(size int) (headline, source string)
}

// searchSnippetCostRows are hits whose cut draws code. In the first a comment runs over blank-line
// paragraphs to the line of the match, so the source is one block of HTML that draws no code, the
// cut draws the code span `y`, and the run of blocks that holds the cut is the whole source. In the
// next three a block of HTML ends in a line that text.CodeRanges reads as a fence's opening line,
// so it reads the cut as prose, where the display read opens a fenced code block under the block of
// HTML and holds the cut's code span in it: 1,491 characters of a source of 3,941 stand above the
// match, in lines of `c`, `€` or `😀`, and the rest below it, in lines of `m`, `€` or `😀`. In the
// last the cut is one token of code spans with a `_` after each, which opens nothing the cut
// closes, so the balancer takes every `_` out and the answer draws every code span: each byte it
// draws as code is checked against the ranges the balancer took out, which grow with the spans,
// so a check that read every range taken out for each span it read would read pairs of them
// (drawsCodeOutside). Each is read twice, the answer and the source. Each is counted up to the
// window, but the last up to four windows: such pairs are a few statements each, so a check that
// read them would stay under its leaf's growth bound (countedVerdict) at one window and pass it at
// four.
func searchSnippetCostRows() []searchSnippetCostRow {
	const words = " end one two three four five six seven eight nine ten eleven twelve thirteen fourteen " +
		"fifteen sixteen seventeen eighteen nineteen twenty"
	rows := []searchSnippetCostRow{{
		name:  "a comment over blank-line paragraphs",
		reads: 2,
		full:  searchSnippetWindow,
		build: func(size int) (string, string) {
			head, tail := "<!-- note\n", "--> zqai `y`"+words
			return snippetStart + "zqai" + snippetStop + " `y`" + words,
				head + strings.Repeat("w\n\n", (size-len(head)-len(tail))/3) + tail
		},
	}}
	var match strings.Builder
	match.WriteString("`y-z` zqai")
	for index := range 21 {
		fmt.Fprintf(&match, " w%d", index)
	}
	for _, lines := range [][2]string{{"c", "m"}, {"€", "€"}, {"😀", "😀"}} {
		rows = append(rows, searchSnippetCostRow{
			name:  fmt.Sprintf("a fenced code block under a block of HTML, in lines of %q", lines[0]),
			reads: 2,
			full:  searchSnippetWindow,
			build: func(size int) (string, string) {
				head, line, tail := "<!-- a note\n\n```--> closes it\n\n```\n\n", match.String()+"\n\n", "\n```"
				// Each line above is three characters and each below two, split as the 1,455 and
				// 2,360 characters of the source of 3,941.
				room := size - len(head) - len(line) - len(tail)
				above := room * 1_455 / 3_815 / 3
				below := (room - 3*above) / 2
				source := head + strings.Repeat(lines[0]+"\n\n", above) + line + strings.Repeat(lines[1]+"\n", below) + tail
				return strings.Replace(match.String(), "zqai", snippetStart+"zqai"+snippetStop, 1), source
			},
		})
	}
	var before strings.Builder
	before.WriteString("Before")
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&before, " w%d", index)
	}
	rows = append(rows, searchSnippetCostRow{
		name:  "a token of code spans with a leftover after each",
		reads: 2,
		full:  4 * searchSnippetWindow,
		build: func(size int) (string, string) {
			head, tail := before.String()+" ", "zqai After."
			return snippetStart + "zqai" + snippetStop, head + strings.Repeat("`a`_b", (size-len(head)-len(tail))/5) + tail
		},
	})
	return rows
}

// TestUpdateIsLinearInTheBlockCount counts the work of seeding or replacing contiguous blocks.
// Inserting contiguous children one at a time is quadratic if ygo walks to each index.
// A rebuild writes the stored rendering whole, whatever its block count.
//
// Replacing every other block requires a separate delete and insert at each index. Those walks
// already grow quadratically. An extra traversal of the live fragment for each replaced block
// adds work to that baseline. The test counts the items reached and compares Update's statement
// count with ygo's count for the same edits.
func TestUpdateIsLinearInTheBlockCount(t *testing.T) {
	runLinearRow(t)
}

// updateShapes builds a fresh document outside each measured Update.
func updateShapes() []countedShape {
	var shapes []countedShape
	for _, test := range []struct{ name, from, to string }{
		{"seeding paragraphs", "", "a\n\n"},
		{"seeding a quote of rules", "", "> ***\n"},
		{"replacing headings with paragraphs", "#\n", "a\n\n"},
		{"replacing a quote of headings with a quote of rules", "> #\n", "> ***\n"},
	} {
		leaf := linearShape(test.name, "Update", "block")
		leaf.prepare = func(t *testing.T, blocks int) (int, int, func() countedResult) {
			doc := crdt.New(crdt.WithClientID(1))
			fragment := doc.GetXmlFragment("prosemirror")
			if test.from != "" {
				writeUpdate(t, doc, fragment, repeatedBlocks(t, test.from, blocks))
			}
			want := repeatedBlocks(t, test.to, blocks)
			return blocks, len(test.to) * blocks, func() countedResult {
				return countedUpdate(t, doc, fragment, want, blocks)
			}
		}
		shapes = append(shapes, leaf)
	}
	return withLinearReadings(append(shapes, alternatingShape()), updateReadings)
}

// Update readings (Go 1.27.3).
var updateReadings = map[string]linearReading{
	"replacing a quote of headings with a quote of rules/Update": {128, countedReading{past: 774.875, most: 773.443359375, pastMost: 1016.4742062500001, bytesPastMost: 3441.3816089285715, targetC: 0.23302392578125, bytesTargetC: 0.7756380615234375}},
	"replacing every other block/Update":                         {512, countedReading{past: 15522.466145833334, most: 12576.9443359375, pastMost: 16792, bytesPastMost: 6951, targetC: 0.5508, bytesTargetC: 2.0466}},
	"replacing headings with paragraphs/Update":                  {128, countedReading{past: 1178.205357142857, most: 1176.337890625, pastMost: 1361.8663154436383, bytesPastMost: 4652.445022767857, targetC: 0.17714212799072265, bytesTargetC: 0.6324486389160157}},
	"seeding a quote of rules/Update":                            {128, countedReading{past: 337, most: 341.53125, pastMost: 440.5528521484375, bytesPastMost: 2235.7545124999997, targetC: 0.09987736511230469, bytesTargetC: 0.5150059814453125}},
	"seeding paragraphs/Update":                                  {128, countedReading{past: 769, most: 770.78125, pastMost: 887.4410120605468, bytesPastMost: 3911.47883125, targetC: 0.11423708724975586, bytesTargetC: 0.49578594970703127}},
}

// alternatingBlocks uses a fourfold step for the index walks this shape cannot avoid.
var alternatingBlocks = [2]int{512, 2048}

// alternatingAllowance gives Update room to reach items outside ygo's index walks.
const alternatingAllowance = 4

// alternatingStatementRatio allows for building and comparing blocks, which takes
// linear work beside ygo's quadratic index walks. At the two measured sizes, Update
// uses 1.04 to 1.17 times ygo's statements; one more walk to each replaced index
// raises that to 1.49 to 1.59.
const alternatingStatementRatio = 1.25

// alternatingFloor and alternatingCeiling bound statements per allowed item. The readings
// are 14.386073 at 512 blocks and 12.234382 at 2,048 blocks.
// The bounds are a quarter of the lower reading and four times the higher reading.
const (
	alternatingFloor   = 12.234382 / countedMargin
	alternatingCeiling = 14.386073 * countedMargin
)

// alternatingShape replaces each heading between two kept paragraphs as a run of its own.
func alternatingShape() countedShape {
	leaf := linearShape("replacing every other block", "Update", "block")
	leaf.sizes = alternatingBlocks
	seed := func(t *testing.T, blocks int) (*crdt.Doc, *crdt.YXmlFragment, *Node) {
		doc, fragment := writeTree(t, repeatedBlocks(t, "#\n\na\n\n", blocks/2), crdt.WithClientID(1))
		return doc, fragment, repeatedBlocks(t, "a\n\n", blocks)
	}
	leaf.prepare = func(t *testing.T, blocks int) (int, int, func() countedResult) {
		doc, fragment, want := seed(t, blocks)
		return 2 * (blocks / 2), len("a\n\n") * blocks, func() countedResult {
			return countedUpdate(t, doc, fragment, want, blocks)
		}
	}
	leaf.prepareWalks = func(t *testing.T, blocks int) (int, int, func() countedResult) {
		doc, fragment, _ := seed(t, blocks)
		return 2 * (blocks / 2), len("a\n\n") * blocks, func() countedResult {
			doc.Transact(func(txn *crdt.Transaction) {
				for index := 0; index < blocks; index += 2 {
					fragment.Delete(txn, index, 1)
					fragment.InsertElement(txn, index, crdt.NewYXmlElement("paragraph"))
				}
			})
			return countedResult{blocks: blocks / 2}
		}
	}
	return leaf
}

// ygoWalks counts the items ygo's Delete and Insert walk over, and the item each edits.
func ygoWalks(blocks int) uint64 {
	var walked uint64
	for index := 0; index < blocks; index += 2 {
		walked += 2 * (uint64(index) + 1)
	}
	return walked
}

// countedUpdate reads back only in the invoking build so the count covers the write alone.
func countedUpdate(t *testing.T, doc *crdt.Doc, fragment *crdt.YXmlFragment, want *Node, blocks int) countedResult {
	t.Helper()
	writeUpdate(t, doc, fragment, want)
	if os.Getenv(countedModeEnv) == "" {
		requireUpdateReadBack(t, fragment, want)
	}
	return countedResult{blocks: blocks}
}

func requireUpdateReadBack(t *testing.T, fragment *crdt.YXmlFragment, want *Node) {
	t.Helper()
	if got, err := Read(fragment); err != nil || !got.Equal(want) {
		t.Fatalf("%d blocks read back otherwise (%v)", len(want.Children), err)
	}
}

// repeatedBlocks is the tree of unit written blocks times, read as a stored rendering is, which no
// element limit stops.
func repeatedBlocks(t *testing.T, unit string, blocks int) *Node {
	t.Helper()
	tree, err := ParseRendering(strings.Repeat(unit, blocks))
	if err != nil {
		t.Fatalf("parse %d of %q: %v", blocks, unit, err)
	}
	return tree
}

func writeUpdate(t *testing.T, doc *crdt.Doc, fragment *crdt.YXmlFragment, tree *Node) {
	t.Helper()
	if err := doc.TransactE(func(txn *crdt.Transaction) error { return Update(txn, fragment, tree) }); err != nil {
		t.Fatalf("update: %v", err)
	}
}
