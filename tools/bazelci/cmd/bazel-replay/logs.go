package main

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// Logs is what the invocation artifacts' compact execution logs give the replay: each spawn a
// requested configured target needs, with the sizes of its outputs and the inputs that other
// spawns make. A spawn is one cache entry, its ActionResult and the blobs of its outputs.
type Logs struct {
	spawns []spawnRec
	byID   map[string]int32
	// setup is invocation start to first action, not analysis added to that interval.
	setup map[profile]float64
	// streams holds profiles with at least one execution log that is not cut short.
	streams map[profile]bool
	// tests holds each configured target's test spawns (the test and, where the test writes
	// none, the spawn that writes its test.xml).
	tests map[Configured][]int32
	// needs holds the build spawns each configured target needs: those that make an input of
	// one of its spawns, and theirs, to the end.
	needs map[Configured][]int32
	// Unkeyed counts the spawns that have no input key: a spawn of a log whose digests are not
	// SHA-256 or that holds what the reader does not know, or one whose inputs the key refuses.
	Unkeyed int
}

type profile struct{ arch, configuration string }

type spawnRec struct {
	// key is the spawn's input key (execlog.InputKey), "" where it has none.
	key   string
	label string
	test  bool
	// shard is a test spawn's shard (1 where the test has one).
	shard int32
	// seconds keeps the longest executed observation. Hit-only logs supply no duration.
	seconds float64
	timed   bool
	// outs are the outputs with their sizes; a test spawn's also hold the files under its
	// testlogs directory it reads (test.log, which the test spawn lists by path alone, read by
	// the spawn that writes test.xml).
	outs []blob
	// deps are the inputs another spawn makes, matched by original artifact path and digest.
	deps []dep
}

type blob struct {
	path, hash string
	size       int64
}

type artifact struct{ path, hash string }

type dep struct {
	producer int32
	blob     blob
}

// NewLogs is an empty Logs.
func NewLogs() *Logs {
	return &Logs{byID: map[string]int32{}, tests: map[Configured][]int32{}, needs: map[Configured][]int32{},
		setup: map[profile]float64{}, streams: map[profile]bool{}}
}

var shardPath = regexp.MustCompile(`/shard_(\d+)_of_\d+/`)

// Add reads one invocation's log, whose spawns ran in configuration on arch. A spawn's entry is
// named by its input key (execlog.InputKey: its arguments, environment, platform and inputs):
// spawns with one key are one entry, kept once, whichever log or configuration ran them, and
// spawns with different keys are different entries. A spawn with no key is named by its
// configuration and architecture, target, mnemonic and first output, so it shares an entry with
// no spawn of another configuration.
func (l *Logs) Add(log *execlog.Log, arch, configuration string) {
	p := profile{arch, configuration}
	l.streams[p] = l.streams[p] || log.Cut == nil
	keyed := log.KeyError() == nil
	// The spawn that made each artifact path and digest, by its place in the log (the last,
	// where several did). Identical content at a different path is not this artifact.
	producer := map[artifact]int{}
	outputHashes := map[string]bool{}
	for i := range log.Spawns {
		for _, o := range log.Spawns[i].OutputFiles {
			if o.Digest != nil {
				producer[artifact{o.Path, o.Digest.Hash}] = i
				outputHashes[o.Digest.Hash] = true
			}
		}
	}
	// Each spawn this log adds, at its first place in the log: its outputs, the files under its
	// testlogs directory a test spawn reads (outputs too), and the inputs another spawn of the
	// log makes, by that spawn's place until every place has its entry.
	type input struct {
		rec  int32
		from int
		blob blob
	}
	var made []input
	local := make([]int32, len(log.Spawns))
	for i := range log.Spawns {
		s := &log.Spawns[i]
		parts := log.KeyParts(s)
		key := ""
		if keyed {
			if k, err := execlog.InputKey(parts); err == nil {
				key = k
			}
		}
		id := key
		if key == "" {
			first := strconv.Itoa(s.Entry)
			if len(s.Outputs) > 0 {
				first = s.Outputs[0]
			}
			id = strings.Join([]string{"s", arch, configuration, s.TargetLabel, s.Mnemonic, first}, "\x00")
		}
		if idx, ok := l.byID[id]; ok {
			l.spawns[idx].measure(s)
			local[i] = idx
			continue
		}
		if key == "" {
			l.Unkeyed++
		}
		idx := int32(len(l.spawns))
		rec := spawnRec{key: key, label: s.TargetLabel, test: s.Mnemonic == execlog.TestRunnerMnemonic, shard: 1, deps: []dep{}}
		rec.measure(s)
		if rec.test {
			for _, o := range s.Outputs {
				if m := shardPath.FindStringSubmatch(o); m != nil {
					// Parsed to 32 bits, so a number past an int32 is refused rather than cut short.
					if n, err := strconv.ParseInt(m[1], 10, 32); err == nil {
						rec.shard = int32(n)
					}
				}
			}
		}
		seen := map[string]bool{}
		for _, o := range s.OutputFiles {
			if o.Digest != nil && !seen[o.Path] {
				seen[o.Path] = true
				rec.outs = append(rec.outs, blob{o.Path, o.Digest.Hash, o.Digest.SizeBytes})
			}
		}
		if rec.test {
			for _, in := range parts.Inputs {
				if in.Digest != nil && strings.Contains(in.Path, "/testlogs/") && !seen[in.Path] {
					seen[in.Path] = true
					rec.outs = append(rec.outs, blob{in.Path, in.Digest.Hash, in.Digest.SizeBytes})
				}
			}
		}
		var taken map[artifact]bool
		for _, in := range parts.Inputs {
			if in.Digest == nil || !outputHashes[in.Digest.Hash] {
				continue
			}
			a := artifact{cmp.Or(in.Source, in.Path), in.Digest.Hash}
			if taken[a] {
				continue
			}
			if p, ok := producer[a]; ok && p != i && log.Spawns[p].Mnemonic != execlog.TestRunnerMnemonic {
				if taken == nil {
					taken = map[artifact]bool{}
				}
				taken[a] = true
				made = append(made, input{idx, p, blob{in.Path, in.Digest.Hash, in.Digest.SizeBytes}})
			}
		}
		l.byID[id] = idx
		l.spawns = append(l.spawns, rec)
		local[i] = idx
	}
	for _, in := range made {
		if p := local[in.from]; p != in.rec {
			l.spawns[in.rec].deps = append(l.spawns[in.rec].deps, dep{p, in.blob})
		}
	}
	// Each configured target's test spawns, and its needs: from its own spawns, through the
	// makers of their inputs. A test spawn another configuration ran with the same key is this
	// configuration's too.
	roots := map[Configured][]int32{}
	for i := range log.Spawns {
		c, idx := Configured{arch, configuration, log.Spawns[i].TargetLabel}, local[i]
		roots[c] = append(roots[c], idx)
		if l.spawns[idx].test && !slices.Contains(l.tests[c], idx) {
			l.tests[c] = append(l.tests[c], idx)
		}
	}
	// Generation stamps let every target reuse the same traversal and closure markers.
	seen, needed := make([]int, len(l.spawns)), make([]int, len(l.spawns))
	generation := 0
	for c, start := range roots {
		generation++
		for _, n := range l.needs[c] {
			needed[n] = generation
		}
		stack := start
		for len(stack) > 0 {
			s := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if seen[s] == generation {
				continue
			}
			seen[s] = generation
			if !l.spawns[s].test {
				needed[s] = generation
			}
			for _, d := range l.spawns[s].deps {
				stack = append(stack, d.producer)
			}
		}
		need := l.needs[c][:0]
		for i, stamp := range needed {
			if stamp == generation {
				need = append(need, int32(i))
			}
		}
		l.needs[c] = need
	}
}

func (r *spawnRec) measure(s *execlog.Spawn) {
	if duration, ok := s.ExecutedDuration(); ok {
		r.seconds = max(r.seconds, duration.Seconds())
		r.timed = true
	}
}

// testSpawns returns the configured target's test spawns of shard (from 1).
func (l *Logs) testSpawns(c Configured, shard int32) []int32 {
	if l == nil {
		return nil
	}
	var out []int32
	for _, s := range l.tests[c] {
		if l.spawns[s].shard == shard {
			out = append(out, s)
		}
	}
	return out
}

// builds returns the build spawns the configured targets need.
func (l *Logs) builds(targets []Configured) []int32 {
	var out []int32
	seen := make([]bool, len(l.spawns))
	for _, c := range targets {
		for _, n := range l.needs[c] {
			if !seen[n] {
				seen[n] = true
				out = append(out, n)
			}
		}
	}
	slices.Sort(out)
	return out
}

// entryName names the cache entry of a configured target's test shard whose test spawns are
// spawns: their input keys, sorted, where each has one, so that configured targets whose test
// actions have the same keys share one entry; otherwise the configured target and its shard,
// so that it shares no entry with another configuration's.
func (l *Logs) entryName(c Configured, shard int32, spawns []int32) string {
	keys := make([]string, 0, len(spawns))
	for _, s := range spawns {
		if l.spawns[s].key != "" {
			keys = append(keys, l.spawns[s].key)
		}
	}
	if len(keys) > 0 && len(keys) == len(spawns) {
		slices.Sort(keys)
		return "k" + strings.Join(keys, ",")
	}
	return strings.Join([]string{"c", c.Arch, c.Configuration, c.Label, strconv.Itoa(int(shard))}, "\x00")
}
