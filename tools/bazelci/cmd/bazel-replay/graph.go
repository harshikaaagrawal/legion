package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
)

// The Bazel graph is one dump of `bazel query 'deps(<required targets>)'
// --output=streamed_jsonproto`: one JSON blaze_query.Target a line (RULE, SOURCE_FILE,
// GENERATED_FILE, PACKAGE_GROUP or ENVIRONMENT_GROUP). A rule's ruleInput lists every label its
// attributes name, data, tools and implicit dependencies included, so a target's transitive
// ruleInput closure holds every file its actions can read: its sources, its data, and each
// aggregate it holds (a filegroup such as //:tree, and the files under it).

type nodeKind uint8

const (
	kindRule nodeKind = iota + 1
	kindSource
	kindGenerated
	kindOther
)

type node struct {
	label string
	kind  nodeKind
	class string
	tags  []string
	// inputs are the labels the node depends on: a rule's ruleInput, a generated file's
	// generating rule.
	inputs []string
	deps   []int32
	// file is the repository path the node stands for: a main-repository source file's own
	// path, or the BUILD file that declares a main-repository rule. A BUILD file is read as an
	// input of each rule it declares, since an edit there can change the rule's actions.
	file string
}

// Graph is a read dump.
type Graph struct {
	nodes   []node
	byLabel map[string]int32
	// Rules, SourceFiles, GeneratedFiles and Others count the dump's targets by type.
	Rules, SourceFiles, GeneratedFiles, Others int
}

type queryTarget struct {
	Type string `json:"type"`
	Rule *struct {
		Name      string   `json:"name"`
		RuleClass string   `json:"ruleClass"`
		Location  string   `json:"location"`
		RuleInput []string `json:"ruleInput"`
		Attribute []struct {
			Name            string   `json:"name"`
			StringListValue []string `json:"stringListValue"`
		} `json:"attribute"`
	} `json:"rule"`
	SourceFile *struct {
		Name string `json:"name"`
	} `json:"sourceFile"`
	GeneratedFile *struct {
		Name           string `json:"name"`
		GeneratingRule string `json:"generatingRule"`
	} `json:"generatedFile"`
	PackageGroup *struct {
		Name string `json:"name"`
	} `json:"packageGroup"`
	EnvironmentGroup *struct {
		Name string `json:"name"`
	} `json:"environmentGroup"`
}

// ReadGraphFile reads the dump at path.
func ReadGraphFile(path string) (*Graph, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	g, err := ReadGraph(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return g, nil
}

// ReadGraph reads a streamed_jsonproto dump.
func ReadGraph(r io.Reader) (*Graph, error) {
	g := &Graph{byLabel: map[string]int32{}}
	dec := json.NewDecoder(r)
	for n := 0; ; n++ {
		var t queryTarget
		if err := dec.Decode(&t); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("target %d: %w", n, err)
		}
		var nd node
		switch {
		case t.Rule != nil:
			g.Rules++
			nd = node{label: mainLabel(t.Rule.Name), kind: kindRule, class: t.Rule.RuleClass, inputs: t.Rule.RuleInput}
			for _, a := range t.Rule.Attribute {
				if a.Name == "tags" {
					nd.tags = a.StringListValue
				}
			}
			if pkg, _, ok := mainPackage(nd.label); ok {
				file, _, _ := strings.Cut(t.Rule.Location, ":")
				if base := path.Base(file); strings.HasPrefix(base, "BUILD") {
					nd.file = path.Join(pkg, base)
				}
			}
		case t.SourceFile != nil:
			g.SourceFiles++
			nd = node{label: mainLabel(t.SourceFile.Name), kind: kindSource}
			if pkg, name, ok := mainPackage(nd.label); ok {
				nd.file = path.Join(pkg, name)
			}
		case t.GeneratedFile != nil:
			g.GeneratedFiles++
			nd = node{label: mainLabel(t.GeneratedFile.Name), kind: kindGenerated}
			if t.GeneratedFile.GeneratingRule != "" {
				nd.inputs = []string{t.GeneratedFile.GeneratingRule}
			}
		case t.PackageGroup != nil:
			g.Others++
			nd = node{label: mainLabel(t.PackageGroup.Name), kind: kindOther}
		case t.EnvironmentGroup != nil:
			g.Others++
			nd = node{label: mainLabel(t.EnvironmentGroup.Name), kind: kindOther}
		default:
			return nil, fmt.Errorf("target %d: type %q with no payload this reader knows", n, t.Type)
		}
		if _, dup := g.byLabel[nd.label]; dup {
			return nil, fmt.Errorf("target %d: %s a second time", n, nd.label)
		}
		g.byLabel[nd.label] = int32(len(g.nodes))
		g.nodes = append(g.nodes, nd)
	}
	for i := range g.nodes {
		nd := &g.nodes[i]
		for _, in := range nd.inputs {
			if j, ok := g.byLabel[mainLabel(in)]; ok {
				nd.deps = append(nd.deps, j)
			}
		}
		nd.inputs = nil
	}
	return g, nil
}

// mainLabel writes a main-repository label as //pkg:name, whichever form the dump gives.
func mainLabel(l string) string {
	for _, p := range []string{"@@//", "@//"} {
		if strings.HasPrefix(l, p) {
			return l[len(p)-2:]
		}
	}
	return l
}

// mainPackage splits a main-repository label into its package and name.
func mainPackage(l string) (pkg, name string, ok bool) {
	if !strings.HasPrefix(l, "//") {
		return "", "", false
	}
	pkg, name, ok = strings.Cut(l[2:], ":")
	if !ok {
		name = path.Base(pkg)
	}
	return pkg, name, true
}

// Rule says the graph holds label as a rule, and returns its class and tags.
func (g *Graph) Rule(label string) (class string, tags []string, ok bool) {
	i, found := g.byLabel[mainLabel(label)]
	if !found || g.nodes[i].kind != kindRule {
		return "", nil, false
	}
	return g.nodes[i].class, g.nodes[i].tags, true
}

// walk calls visit for each node of label's transitive closure, label's own node included.
func (g *Graph) walk(start int32, seen []uint32, stamp uint32, visit func(int32)) {
	stack := []int32{start}
	seen[start] = stamp
	for len(stack) > 0 {
		i := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		visit(i)
		for _, d := range g.nodes[i].deps {
			if seen[d] != stamp {
				seen[d] = stamp
				stack = append(stack, d)
			}
		}
	}
}

// Files returns the repository files label reads, sorted.
func (g *Graph) Files(label string) ([]string, error) {
	i, ok := g.byLabel[mainLabel(label)]
	if !ok {
		return nil, fmt.Errorf("the graph holds no %s", label)
	}
	var files []string
	g.walk(i, make([]uint32, len(g.nodes)), 1, func(j int32) {
		if f := g.nodes[j].file; f != "" {
			files = append(files, f)
		}
	})
	slices.Sort(files)
	return slices.Compact(files), nil
}

// globalFile says a change to path, which no target reads in the graph, can change every
// target's actions: Bazel's own configuration, a Starlark file that defines rules and macros,
// and the files the module extensions read (Go modules and the Go workspace). The graph holds no
// edge to them, so each requested target reads them.
func globalFile(p string) bool {
	base := path.Base(p)
	switch base {
	case "MODULE.bazel", "MODULE.bazel.lock", "WORKSPACE", "WORKSPACE.bazel", "WORKSPACE.bzlmod",
		".bazelversion", ".bazelrc", "go.work", "go.work.sum", "go.mod", "go.sum":
		return true
	}
	return strings.HasSuffix(base, ".bzl")
}

// readIndex says which requested targets read each repository file.
type readIndex struct {
	targets []string
	byFile  map[string][]int32
}

// index builds the read index of the requested targets, each a rule of the graph.
func (g *Graph) index(targets []string) (*readIndex, error) {
	return g.indexLabels(targets, nil)
}

// indexLabels is index over the requested targets, each a rule of the graph, and then the extra
// labels (the build spawns' targets): an extra label the graph does not hold as a rule reads no
// file of it, and only a global file changes its key.
func (g *Graph) indexLabels(targets, extra []string) (*readIndex, error) {
	all := append(slices.Clip(targets), extra...)
	x := &readIndex{targets: all, byFile: map[string][]int32{}}
	seen := make([]uint32, len(g.nodes))
	for t, label := range all {
		i, ok := g.byLabel[mainLabel(label)]
		if !ok || g.nodes[i].kind != kindRule {
			if t < len(targets) {
				return nil, fmt.Errorf("the graph holds no rule %s: dump deps() of every required target", label)
			}
			continue
		}
		g.walk(i, seen, uint32(t+1), func(j int32) {
			if f := g.nodes[j].file; f != "" {
				x.byFile[f] = append(x.byFile[f], int32(t))
			}
		})
	}
	return x, nil
}

// readers returns the requested targets that read path, and whether path is a global file
// that every requested target reads.
func (x *readIndex) readers(p string) (targets []int32, global bool) {
	if t, ok := x.byFile[p]; ok {
		return t, false
	}
	return nil, globalFile(p)
}

// reach returns the requested targets a change to the given files reaches, sorted.
func (x *readIndex) reach(files []string) []string {
	hit := make([]bool, len(x.targets))
	for _, f := range files {
		ts, global := x.readers(f)
		if global {
			for i := range hit {
				hit[i] = true
			}
		}
		for _, t := range ts {
			hit[t] = true
		}
	}
	var out []string
	for i, h := range hit {
		if h {
			out = append(out, x.targets[i])
		}
	}
	slices.Sort(out)
	return out
}

// aggregates finds the aggregate each target holds: the filegroup in its closure (the target
// excluded) that holds the most repository source files. It keeps each filegroup's count.
type aggregates struct {
	g             *Graph
	counts        map[int32]int
	seen, inner   []uint32
	stamp, istamp uint32
}

func (g *Graph) aggregates() *aggregates {
	return &aggregates{g: g, counts: map[int32]int{}, seen: make([]uint32, len(g.nodes)), inner: make([]uint32, len(g.nodes))}
}

// of returns label's aggregate and its count of files; "" where label holds no filegroup that
// holds a file.
func (a *aggregates) of(label string) (string, int) {
	g := a.g
	i, ok := g.byLabel[mainLabel(label)]
	if !ok {
		return "", 0
	}
	best, bestN := "", 0
	a.stamp++
	g.walk(i, a.seen, a.stamp, func(j int32) {
		if j == i || g.nodes[j].kind != kindRule || g.nodes[j].class != "filegroup" {
			return
		}
		n, ok := a.counts[j]
		if !ok {
			a.istamp++
			g.walk(j, a.inner, a.istamp, func(k int32) {
				if g.nodes[k].kind == kindSource && g.nodes[k].file != "" {
					n++
				}
			})
			a.counts[j] = n
		}
		if n > bestN || n == bestN && n > 0 && g.nodes[j].label < best {
			best, bestN = g.nodes[j].label, n
		}
	})
	return best, bestN
}
