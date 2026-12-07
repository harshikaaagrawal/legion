package main

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bytehours"
)

// writePath is how a run's results reach the cache.
type writePath int

const (
	// pathCold is a cache no lookup hits: every run executes every target it requests, and the
	// upload job still writes each run's results at its end, which the cache's cost counts.
	pathCold writePath = iota
	// pathUpload is the upload job: a run's results become readable when the run and its
	// upload end. The cache starts warm, with main's head at the window's start.
	pathUpload
	// pathPerTest is writes as each action ends: a test becomes readable at its end,
	// and a build spawn at that spawn's completion.
	pathPerTest
)

var pathNames = [...]string{pathCold: "cold", pathUpload: "upload job", pathPerTest: "writes as each test ends"}

func (p writePath) String() string { return pathNames[p] }

// Replay is what one replay reads.
type Replay struct {
	// Runs are the recorded runs, ordered by start; only the mapped ones are replayed.
	Runs  []Run
	Graph *Graph
	// Jobs are the shard, browser and lint jobs of the plan, each with its groups, fixed cost
	// and cores.
	Jobs []Job
	// HeldBack are the labels a pull-request run does not request, in any configuration.
	HeldBack map[string]bool
	// Times are the configured test targets' times; a test target with none runs 0 s.
	Times Times
	// Sizes are the test shards' outputs as the manifests record them; Logs, what the compact
	// execution logs give. A test takes its sizes from the logs first, then from Sizes; with
	// neither it has one ActionResult and no blob.
	Sizes Sizes
	Logs  *Logs
	// Changes is the changes job's seconds; Upload, the seconds from a run's end to its
	// upload's end.
	Changes, Upload float64
	// Since and Until are the window, over which storage counts; zero takes the first run's
	// start and the last write.
	Since, Until time.Time
}

// RunResult is one run under one write path.
type RunResult struct {
	Run *Run
	// Wall is from the run's start to its last job's end; Runner, the runner-seconds of its
	// jobs, the changes job's included.
	Wall, Runner float64
	// TestSeconds is the seconds of the tests the run requests, what a cold run executes.
	TestSeconds float64
	// Executed is the seconds of the targets the run executed.
	Executed float64
	// RanAgain is, for a merge-group build, the seconds it executed of a target and shard that a
	// build ahead had begun to execute with the same key.
	RanAgain float64
	// BuildExecuted is executed build-action seconds, separate from test seconds.
	// BuildRepeatedPR is the part a completed build action of the same PR already executed
	// with the same inputs. A PR never writes build entries to the shared cache.
	BuildExecuted, BuildRepeatedPR float64
	// Longest is the job that ended last.
	Longest string
}

// PathResult is the replay under one write path.
type PathResult struct {
	// Runs has one entry per replayed run, in start order.
	Runs []RunResult
	// Executed is each configured target's executed seconds over every run.
	Executed []float64
	// Cost is what the runs cost the bucket; Jobs, what each job read from it; Storage, the
	// byte-hours of what the upload job wrote over the window [Since, Until).
	Cost         CacheCost
	Jobs         map[string]*JobCost
	Storage      bytehours.Reading
	Since, Until time.Time
}

// sizeSource is where a test target's sizes come from.
type sizeSource int

const (
	fromLogs sizeSource = iota
	fromManifest
	fromNothing
)

// JobSizes says where a job's sizes come from: its test targets sized from execution logs (and
// how many of their files only a manifest gave), from a manifest alone, or from nothing, and the
// build spawns the logs give its targets.
type JobSizes struct {
	Name                              string
	FromLogs, ManifestFiles, Manifest int
	None, Builds                      int
}

// Result is a replay.
type Result struct {
	// Targets are the configured targets of the plan, in its order.
	Targets []Target
	Paths   [3]PathResult
	// Merged counts the merge-group builds whose head main took.
	Merged int
	// Skipped counts the runs with no tree, which no path replays.
	Skipped int
	// Untimed counts test targets with missing shard times, listed once each in Missing.
	// Builds counts targets of build groups, which run actions but no tests.
	Untimed int
	Builds  int
	// Sizes are the jobs, in the plan's order, and where their test targets' sizes come from.
	Sizes []JobSizes
	// Missing lists measurement gaps. Predictions exclude unmeasured work and are incomplete
	// while it is nonempty; costs also depend on those predicted schedules.
	Missing []string
}

// Target is one configured target of the plan, the job that runs it, and whether its group
// builds it and runs no test.
type Target struct {
	Configured
	Job   string
	Build bool
}

// Path returns the result under p.
func (r *Result) Path(p writePath) *PathResult { return &r.Paths[p] }

// Run returns run id's result, or nil.
func (p *PathResult) Run(id int64) *RunResult {
	for i := range p.Runs {
		if p.Runs[i].Run.ID == id {
			return &p.Runs[i]
		}
	}
	return nil
}

// unit is one test shard the scheduler runs.
type unit struct {
	// target is its configured target's place in Result.Targets, label its label's place in
	// the keys, and entry its cache entry (cacheKey).
	target, label, entry int32
	seconds              float64
	exclusive            bool
	// acs is its cache entries' count, one ActionResult each (its test spawns); blobs and bytes
	// are their outputs; deps, the inputs that build spawns make.
	acs   int32
	blobs int32
	bytes int64
	deps  []dep
}

type key [2]uint64

// cacheKey names an entry with its key: a test shard's (entry >= 0, one for each name
// Logs.entryName gives, so configured targets share an entry exactly where their test spawns'
// input keys agree), or a build spawn's (entry is -1 less its index in Logs). The key is the
// content of the files its label reads.
type cacheKey struct {
	entry int32
	key   key
}

// Run replays the runs under each write path.
func (rp *Replay) Run() (*Result, error) {
	res := &Result{}
	logs := rp.Logs
	if logs == nil {
		logs = NewLogs()
	}
	// The configured targets, by job and group, and the labels they build, each once: a
	// configured target's key is its label's, since it reads its label's files. The build
	// spawns' targets get keys too; one the graph does not hold reads no file of it.
	var labels []string
	labelIdx := map[string]int32{}
	labelOf := func(l string) int32 {
		i, ok := labelIdx[l]
		if !ok {
			i = int32(len(labels))
			labelIdx[l] = i
			labels = append(labels, l)
		}
		return i
	}
	groups := make([][][]int32, len(rp.Jobs))
	var targetLabel []int32
	for ji, j := range rp.Jobs {
		groups[ji] = make([][]int32, len(j.Groups))
		for gi, g := range j.Groups {
			for _, l := range g.Labels {
				groups[ji][gi] = append(groups[ji][gi], int32(len(res.Targets)))
				res.Targets = append(res.Targets, Target{Configured{j.Arch, g.Configuration, l}, j.Name, g.Command == "build"})
				targetLabel = append(targetLabel, labelOf(l))
			}
		}
	}
	planned := len(labels)
	spawnLabel := make([]int32, len(logs.spawns))
	for i, sp := range logs.spawns {
		spawnLabel[i] = labelOf(sp.label)
	}
	x, err := rp.Graph.indexLabels(labels[:planned], labels[planned:])
	if err != nil {
		return nil, err
	}
	entries := map[string]int32{}
	units := make([][]unit, len(res.Targets))
	src := make([]sizeSource, len(res.Targets))
	manifestFiles := make([]int, len(res.Targets))
	for i, t := range res.Targets {
		_, tags, _ := rp.Graph.Rule(t.Label)
		exclusive := slices.Contains(tags, "exclusive")
		src[i] = fromNothing
		if t.Build {
			res.Builds++
			continue
		}
		shards := rp.Times[t.Configured]
		noTimes := len(shards) == 0
		if noTimes {
			shards = []float64{math.NaN()}
		}
		var missingShards []int
		for s, secs := range shards {
			if math.IsNaN(secs) {
				missingShards = append(missingShards, s+1)
				secs = 0
			}
			sp := logs.testSpawns(t.Configured, int32(s+1))
			name := logs.entryName(t.Configured, int32(s+1), sp)
			entry, ok := entries[name]
			if !ok {
				entry = int32(len(entries))
				entries[name] = entry
			}
			u := unit{target: int32(i), label: targetLabel[i], entry: entry, seconds: secs, exclusive: exclusive, acs: 1}
			var man *Size
			if sz := rp.Sizes[t.Configured]; s < len(sz) {
				man = &sz[s]
			}
			switch {
			case len(sp) > 0:
				src[i] = fromLogs
				u.acs = int32(len(sp))
				seen := map[string]bool{}
				for _, si := range sp {
					for _, b := range logs.spawns[si].outs {
						if !seen[b.path] {
							seen[b.path] = true
							u.blobs++
							u.bytes += b.size
						}
					}
					u.deps = append(u.deps, logs.spawns[si].deps...)
				}
				if man != nil {
					for _, f := range man.Files {
						if !seen[f.Path] {
							seen[f.Path] = true
							u.blobs++
							u.bytes += f.Bytes
							manifestFiles[i]++
						}
					}
				}
			case man != nil:
				src[i] = min(src[i], fromManifest)
				u.blobs, u.bytes = int32(man.Blobs), man.Bytes
			}
			units[i] = append(units[i], u)
		}
		if len(missingShards) > 0 {
			res.Untimed++
			gap := fmt.Sprintf("test duration: %s in job %s", t.Configured, t.Job)
			if !noTimes {
				gap += fmt.Sprintf(" shards %v", missingShards)
			}
			res.Missing = append(res.Missing, gap)
		}
		if src[i] == fromNothing {
			res.Missing = append(res.Missing, "test output sizes: "+t.Configured.String())
		}
	}
	for ji, j := range rp.Jobs {
		js := JobSizes{Name: j.Name}
		var all []Configured
		for _, g := range groups[ji] {
			for _, i := range g {
				all = append(all, res.Targets[i].Configured)
				if res.Targets[i].Build {
					continue
				}
				switch src[i] {
				case fromLogs:
					js.FromLogs++
					js.ManifestFiles += manifestFiles[i]
				case fromManifest:
					js.Manifest++
				default:
					js.None++
				}
			}
		}
		js.Builds = len(logs.builds(all))
		res.Sizes = append(res.Sizes, js)
	}
	seenBuilds := map[int32]bool{}
	for ji, j := range rp.Jobs {
		for _, g := range selectGroups(&j, groups[ji], res.Targets, nil, logs) {
			if !logs.streams[g.profile] {
				res.Missing = append(res.Missing, fmt.Sprintf("complete execution log: job %s group %s (%s)", j.Name, g.profile.configuration, j.Arch))
			}
			if _, ok := logs.setup[g.profile]; g.later && !ok {
				res.Missing = append(res.Missing, fmt.Sprintf("invocation setup: job %s group %s (%s)", j.Name, g.profile.configuration, j.Arch))
			}
			for _, b := range g.builds {
				if !seenBuilds[b] && !logs.spawns[b].timed {
					res.Missing = append(res.Missing, fmt.Sprintf("executed build duration: %s action %d", logs.spawns[b].label, b))
				}
				seenBuilds[b] = true
			}
		}
	}
	var runs []*Run
	for i := range rp.Runs {
		r := &rp.Runs[i]
		if r.Event == eventMergeGroup && r.Merged {
			res.Merged++
		}
		if !r.Mapped {
			res.Skipped++
			continue
		}
		runs = append(runs, r)
	}
	k := &keyer{index: x, n: len(labels), bases: map[*Tree][]key{}}
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		s := &sim{rp: rp, path: p, keyer: k, logs: logs, spawnLabel: spawnLabel, targets: res.Targets, groups: groups, units: units,
			cache: map[cacheKey]float64{}, firstMG: map[cacheKey]float64{}, prBuilt: map[prBuildKey]bool{}, stored: map[cacheKey]bool{}}
		res.Paths[p] = s.run(runs, len(res.Targets))
	}
	return res, nil
}

type sim struct {
	rp         *Replay
	path       writePath
	keyer      *keyer
	logs       *Logs
	spawnLabel []int32
	// targets are the configured targets, groups each job's groups of them (by their places in
	// targets), and units each configured target's units.
	targets []Target
	groups  [][][]int32
	units   [][]unit
	// cache holds each written entry and the time it becomes readable.
	cache map[cacheKey]float64
	// firstMG holds, for each result a merge-group build began to execute, the earliest start of
	// such a build.
	firstMG map[cacheKey]float64
	// prBuilt records completed PR build actions, not tests or cache hits.
	prBuilt map[prBuildKey]bool
	// stored holds each entry the upload job has written; records, each write, for the storage
	// meter.
	stored  map[cacheKey]bool
	records []bytehours.Write
	events  eventQueue
	seq     int
	out     PathResult
}

type prBuildKey struct {
	pr int
	ck cacheKey
}

type jobRun struct {
	job *Job
	// groups are the requested invocations. next counts taken test units of this group.
	groups      []groupUnits
	group, next int
	taken       []bool
	ready       float64
	// Cursors skip actions already taken; blocked dependencies may require a later scan.
	firstUnit, firstBuild, buildsLeft int
	// slot is the plan's immutable lookup from build spawn to dense per-run state.
	slot map[int32]int32
	// builds holds each build spawn's state across groups.
	builds []buildState
	// busy counts the workers that run a unit, parked those that wait for them to end (for an
	// exclusive unit's turn, or for the next group), and active those not retired.
	busy, parked, active int
	start, end           float64
	// served says which build spawns were served, fetched which blobs a spawn on the runner read.
	served  map[int32]bool
	fetched map[string]bool
}

type buildState uint8

const (
	buildPending buildState = iota
	buildRunning
	buildComplete
)

type runState struct {
	run        *Run
	res        *RunResult
	start, cut float64
	// left counts the jobs not ended; lastEnd is the latest end so far.
	left    int
	lastEnd float64
	// keys are the targets' keys while the run runs.
	keys []key
	// pending are the entries the upload job writes at the run's end.
	pending []pending
}

// pending is an executed entry the upload job writes: a unit's, or a build spawn's (build >= 0).
type pending struct {
	ck    cacheKey
	u     unit
	build int32
}

type event struct {
	pending
	t     float64
	done  bool
	seq   int
	run   *runState
	job   *jobRun
	began float64
	cut   bool
	again bool
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	a, b := q[i], q[j]
	if a.t != b.t {
		return a.t < b.t
	}
	if a.done != b.done {
		return a.done
	}
	return a.seq < b.seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

func (s *sim) push(e *event) {
	s.seq++
	e.seq = s.seq
	heap.Push(&s.events, e)
}

func seconds(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 }

func fromSeconds(t float64) time.Time { return time.UnixMilli(int64(math.Round(t * 1000))).UTC() }

// groupUnits is a group's requested units for one kind of run: those of plain targets in the
// plan's order, then those tagged exclusive, which Bazel runs one at a time after the others; and
// the build spawns they need that no earlier group of the job needs, since the job's earlier
// invocations ran or looked up those already.
type groupUnits struct {
	units  []unit
	builds []int32
	setup  float64
}

// jobUnits is a job's requested groups for one kind of run, in the plan's order: a group with no
// requested target runs no invocation. The runs of one event share them.
type jobUnits struct {
	job    *Job
	groups []groupUnits
	slot   map[int32]int32
}

// selectedGroup is a requested invocation, its profile and targets, and the builds no earlier
// requested group of the job needs. Only later invocations add setup beyond the job's fixed cost.
type selectedGroup struct {
	profile profile
	later   bool
	targets []int32
	builds  []int32
}

func selectGroups(job *Job, groups [][]int32, targets []Target, held map[string]bool, logs *Logs) []selectedGroup {
	var selected []selectedGroup
	seenBuilds := map[int32]bool{}
	for gi, group := range groups {
		g := selectedGroup{profile: profile{job.Arch, job.Groups[gi].Configuration}, later: len(selected) > 0}
		var configured []Configured
		for _, t := range group {
			c := targets[t].Configured
			if held[c.Label] {
				continue
			}
			g.targets = append(g.targets, t)
			configured = append(configured, c)
		}
		if len(g.targets) == 0 {
			continue
		}
		for _, b := range logs.builds(configured) {
			if !seenBuilds[b] {
				seenBuilds[b] = true
				g.builds = append(g.builds, b)
			}
		}
		selected = append(selected, g)
	}
	return selected
}

// plan returns the jobs a run of event starts, and the seconds of the tests it requests.
func (s *sim) plan(event string) (jobs []jobUnits, testSeconds float64) {
	var held map[string]bool
	if event == eventPullRequest {
		held = s.rp.HeldBack
	}
	for ji := range s.rp.Jobs {
		var groups []groupUnits
		slot := map[int32]int32{}
		for _, selected := range selectGroups(&s.rp.Jobs[ji], s.groups[ji], s.targets, held, s.logs) {
			var plain, exclusive []unit
			for _, t := range selected.targets {
				for _, u := range s.units[t] {
					testSeconds += u.seconds
					if u.exclusive {
						exclusive = append(exclusive, u)
					} else {
						plain = append(plain, u)
					}
				}
			}
			g := groupUnits{units: append(plain, exclusive...), builds: selected.builds}
			if selected.later {
				g.setup = s.logs.setup[selected.profile]
			}
			for _, b := range g.builds {
				slot[b] = int32(len(slot))
			}
			groups = append(groups, g)
		}
		if len(groups) > 0 {
			jobs = append(jobs, jobUnits{&s.rp.Jobs[ji], groups, slot})
		}
	}
	return jobs, testSeconds
}

func (s *sim) run(runs []*Run, targets int) PathResult {
	s.out = PathResult{Runs: make([]RunResult, len(runs)), Executed: make([]float64, targets), Jobs: map[string]*JobCost{}}
	for _, j := range s.rp.Jobs {
		s.out.Jobs[j.Name] = &JobCost{}
	}
	type eventPlan struct {
		jobs        []jobUnits
		testSeconds float64
	}
	plans := map[string]eventPlan{}
	for _, ev := range []string{eventMergeGroup, eventPullRequest} {
		jobs, secs := s.plan(ev)
		plans[ev] = eventPlan{jobs, secs}
	}
	first := math.Inf(1)
	for i, r := range runs {
		rs := &runState{run: r, res: &s.out.Runs[i], start: seconds(r.Start), cut: math.Inf(1)}
		first = min(first, rs.start)
		rs.res.Run = r
		if r.Cancelled() {
			rs.cut = seconds(r.End)
		}
		rs.res.Runner = max(0, min(s.rp.Changes, rs.cut-rs.start))
		rs.lastEnd = rs.start + s.rp.Changes
		p := plans[r.Event]
		rs.res.TestSeconds = p.testSeconds
		for _, ju := range p.jobs {
			jr := &jobRun{job: ju.job, groups: ju.groups, start: rs.start + s.rp.Changes, active: max(ju.job.Cores, 1),
				served: map[int32]bool{}, fetched: map[string]bool{}, slot: ju.slot, builds: make([]buildState, len(ju.slot))}
			jr.enterGroup(0)
			rs.left++
			for range jr.active {
				s.push(&event{t: jr.start + ju.job.Fixed, run: rs, job: jr})
			}
		}
		if rs.left == 0 {
			s.runEnded(rs)
		}
	}
	for s.events.Len() > 0 {
		e := heap.Pop(&s.events).(*event)
		if e.done {
			s.done(e)
		} else {
			s.pick(e)
		}
	}
	since, until := s.rp.Since, s.rp.Until
	if since.IsZero() && !math.IsInf(first, 1) {
		since = fromSeconds(first)
	}
	if until.IsZero() {
		for _, w := range s.records {
			if w.Time.After(until) {
				until = w.Time
			}
		}
	}
	// The bucket starts empty in the replay and keeps every object it writes, so the writes are
	// the end listing too; the lifecycle rules expire what they would expire in the bucket.
	end := make([]bytehours.Object, len(s.records))
	for i, w := range s.records {
		end[i] = bytehours.Object{Key: w.Key, Size: w.Size, Created: w.Time, Tags: w.Tags}
	}
	s.out.Storage = bytehours.Compute(since, until, bytehours.SpecRules(), nil, s.records, end)
	s.out.Since, s.out.Until = since, until
	return s.out
}

// keyer computes the targets' keys in a run's tree. A target's key is the sum, over the files it
// reads whose content differs from the window's base, of a hash of the path and the content (each
// half modulo 2^64). Two trees that hold the same content in every file a target reads give it
// one key; the window's base gives it 0. It keeps each main commit's keys; a run's are its main
// commit's, with the difference of each of its own files added.
type keyer struct {
	index *readIndex
	n     int
	bases map[*Tree][]key
}

func fileHash(p, blob string) key {
	h := fnv.New128a()
	h.Write([]byte(p))
	h.Write([]byte{0})
	h.Write([]byte(blob))
	var sum [16]byte
	h.Sum(sum[:0])
	return key{binary.BigEndian.Uint64(sum[:8]), binary.BigEndian.Uint64(sum[8:])}
}

// spread adds d to the key of each target that reads p.
func (k *keyer) spread(keys []key, p string, d key) {
	readers, global := k.index.readers(p)
	if global {
		for t := range keys {
			keys[t][0] += d[0]
			keys[t][1] += d[1]
		}
		return
	}
	for _, t := range readers {
		keys[t][0] += d[0]
		keys[t][1] += d[1]
	}
}

func (k *keyer) baseKeys(t *Tree) []key {
	if keys, ok := k.bases[t]; ok {
		return keys
	}
	keys := make([]key, k.n)
	for p, blob := range t.Files {
		k.spread(keys, p, fileHash(p, blob))
	}
	k.bases[t] = keys
	return keys
}

func (k *keyer) keys(r *Run) []key {
	keys := make([]key, k.n)
	if r.Base != nil {
		copy(keys, k.baseKeys(r.Base))
	}
	for p, blob := range r.Tree {
		if readers, global := k.index.readers(p); len(readers) == 0 && !global {
			continue
		}
		d := fileHash(p, blob)
		if r.Base != nil {
			if old, ok := r.Base.Files[p]; ok {
				o := fileHash(p, old)
				d[0] -= o[0]
				d[1] -= o[1]
			}
		}
		k.spread(keys, p, d)
	}
	return keys
}

func (s *sim) hit(ck cacheKey, t float64) bool {
	if s.path == pathCold {
		return false
	}
	if ck.key == (key{}) {
		return true
	}
	at, ok := s.cache[ck]
	return ok && at <= t
}

func (s *sim) runKeys(rs *runState) []key {
	if rs.keys == nil {
		rs.keys = s.keyer.keys(rs.run)
	}
	return rs.keys
}

// pick gives a free core a ready build action, then a test whose build inputs are complete.
// Groups stay sequential; exclusive tests wait for all other work in their invocation.
func (s *sim) pick(e *event) {
	rs, j, t := e.run, e.job, e.t
	for {
		if t >= rs.cut {
			s.retire(rs, j, rs.cut)
			return
		}
		if t < j.ready {
			e.t = j.ready
			s.push(e)
			return
		}
		g := &j.groups[j.group]
		if s.build(e) {
			return
		}
		buildsDone := j.buildsLeft == 0
		if j.next == len(g.units) && buildsDone {
			switch {
			case j.busy > 0:
				j.parked++
				return
			case j.group == len(j.groups)-1:
				s.retire(rs, j, t)
				return
			}
			j.enterGroup(j.group + 1)
			j.ready = t + j.groups[j.group].setup
			e.t = j.ready
			s.wake(rs, j, j.ready)
			s.push(e)
			return
		}
		selected := -1
		for j.firstUnit < len(g.units) && j.taken[j.firstUnit] {
			j.firstUnit++
		}
		for i := j.firstUnit; i < len(g.units); i++ {
			if j.taken[i] {
				continue
			}
			u := &g.units[i]
			if u.exclusive && (j.busy > 0 || !buildsDone) {
				break
			}
			if j.depsReady(u.deps) {
				selected = i
				break
			}
		}
		if selected < 0 {
			j.parked++
			return
		}
		u := &g.units[selected]
		j.taken[selected], j.next = true, j.next+1
		ck := cacheKey{entry: u.entry, key: s.runKeys(rs)[u.label]}
		// A fork has no remote cache.
		if !rs.run.Fork && s.lookup(j.job.Name, ck, *u, t) {
			continue
		}
		s.fetch(j, u.deps)
		*e = event{pending: pending{ck: ck, u: *u, build: -1}, done: true, run: rs, job: j, began: t, t: t + u.seconds}
		if rs.run.Event == eventMergeGroup && s.path != pathCold {
			first, ok := s.firstMG[ck]
			e.again = ok && first < rs.start
			if !ok || rs.start < first {
				s.firstMG[ck] = rs.start
			}
		}
		s.start(e)
		return
	}
}

func (j *jobRun) enterGroup(group int) {
	j.group, j.next = group, 0
	g := &j.groups[group]
	j.taken = slices.Grow(j.taken[:0], len(g.units))[:len(g.units)]
	clear(j.taken)
	j.firstUnit, j.firstBuild, j.buildsLeft = 0, 0, len(g.builds)
}

func (j *jobRun) depsReady(deps []dep) bool {
	for _, d := range deps {
		if slot, needed := j.slot[d.producer]; needed && j.builds[slot] != buildComplete {
			return false
		}
	}
	return true
}

// build takes the first ready build action, looking up its ActionResult once. A served action
// downloads no outputs under --remote_download_minimal; an executing consumer fetches them.
func (s *sim) build(e *event) bool {
	rs, j, t := e.run, e.job, e.t
	if j.buildsLeft == 0 {
		return false
	}
	jc, c := s.out.Jobs[j.job.Name], &s.out.Cost
	builds := j.groups[j.group].builds
	for {
		for j.firstBuild < len(builds) && j.builds[j.slot[builds[j.firstBuild]]] != buildPending {
			j.firstBuild++
		}
		progress := false
		for _, b := range builds[j.firstBuild:] {
			slot := j.slot[b]
			sp := &s.logs.spawns[b]
			if j.builds[slot] != buildPending || !j.depsReady(sp.deps) {
				continue
			}
			ck := cacheKey{entry: -1 - b, key: s.runKeys(rs)[s.spawnLabel[b]]}
			if !rs.run.Fork {
				jc.Reads++
				c.Reads++
				if s.hit(ck, t) {
					j.served[b], j.builds[slot] = true, buildComplete
					j.buildsLeft--
					progress = true
					jc.Downloaded += actionResultBytes
					c.Downloaded += actionResultBytes
					continue
				}
				jc.Misses++
				c.Misses++
			}
			s.fetch(j, sp.deps)
			j.builds[slot] = buildRunning
			*e = event{pending: pending{ck: ck, build: b}, done: true, run: rs, job: j, began: t, t: t + sp.seconds,
				again: rs.run.Event == eventMergeGroup && rs.run.PR > 0 && s.prBuilt[prBuildKey{rs.run.PR, ck}]}
			s.start(e)
			return true
		}
		// A hit may have made an earlier-listed consumer ready. Retry only after progress.
		if !progress {
			return false
		}
	}
}

func (s *sim) start(e *event) {
	if e.t > e.run.cut {
		e.t, e.cut = e.run.cut, true
	}
	e.job.busy++
	s.push(e)
}

func (s *sim) wake(rs *runState, j *jobRun, t float64) {
	for ; j.parked > 0; j.parked-- {
		s.push(&event{t: t, run: rs, job: j})
	}
}

// fetch is a spawn on the runner reading the inputs that spawns its job's bazel-remote served
// made: one request and the bytes of each blob, once a job.
func (s *sim) fetch(j *jobRun, deps []dep) {
	jc, c := s.out.Jobs[j.job.Name], &s.out.Cost
	for _, d := range deps {
		if !j.served[d.producer] || j.fetched[d.blob.hash] {
			continue
		}
		j.fetched[d.blob.hash] = true
		jc.Reads++
		c.Reads++
		jc.Downloaded += d.blob.size
		c.Downloaded += d.blob.size
	}
}

// done ends done event e's unit; e becomes its worker's next pick event.
func (s *sim) done(e *event) {
	rs, j := e.run, e.job
	j.busy--
	secs := e.t - e.began
	if e.build >= 0 {
		rs.res.BuildExecuted += secs
		if e.again {
			rs.res.BuildRepeatedPR += secs
		}
		if !e.cut {
			j.builds[j.slot[e.build]] = buildComplete
			j.buildsLeft--
			if rs.run.Event == eventPullRequest && rs.run.PR > 0 {
				s.prBuilt[prBuildKey{rs.run.PR, e.ck}] = true
			}
			if !rs.run.Fork && rs.run.Event != eventPullRequest {
				s.publish(rs, e.pending, e.t)
			}
		}
	} else {
		rs.res.Executed += secs
		s.out.Executed[e.u.target] += secs
		if e.again {
			rs.res.RanAgain += secs
		}
		if !e.cut && !rs.run.Fork {
			s.publish(rs, e.pending, e.t)
		}
	}
	s.wake(rs, j, e.t)
	*e = event{t: e.t, run: rs, job: j}
	s.push(e)
}

// publish writes a completed entry immediately or queues it for the run's upload.
// Callers decide whether the run may publish the entry.
func (s *sim) publish(rs *runState, p pending, at float64) {
	switch s.path {
	case pathPerTest:
		s.storePending(p, at)
		s.write(p.ck, at)
	case pathUpload, pathCold:
		rs.pending = append(rs.pending, p)
	}
}

func (s *sim) storePending(p pending, at float64) {
	if p.build >= 0 {
		s.storeBuild(p.ck, p.build, at)
	} else {
		s.store(p.ck, p.u, at)
	}
}

// lookup is a job's bazel-remote reading a test's entries from the bucket at time t: one request
// for each ActionResult, answered 404 on a miss; on a hit, one more for each blob of its outputs
// (all under testlogs, which CI's --remote_download_regex downloads), and the bytes of all of
// them. It says whether the test was served.
func (s *sim) lookup(job string, ck cacheKey, u unit, t float64) bool {
	jc, c := s.out.Jobs[job], &s.out.Cost
	acs := int64(u.acs)
	jc.Reads += acs
	c.Reads += acs
	if !s.hit(ck, t) {
		jc.Misses += acs
		c.Misses += acs
		return false
	}
	bytes := acs*actionResultBytes + u.bytes
	jc.Reads += int64(u.blobs)
	c.Reads += int64(u.blobs)
	jc.Downloaded += bytes
	c.Downloaded += bytes
	return true
}

// store is the upload job writing an executed test at time at: where the bucket does not hold
// it, each blob of its outputs, its ActionResults and its index row, and the bucket gains them;
// where it does, the index row alone, its other conditional creates refused (412). A result is
// one key's test, so two runs that execute it write the same blobs.
func (s *sim) store(ck cacheKey, u unit, at float64) {
	c := &s.out.Cost
	objects := int64(u.blobs) + int64(u.acs)
	if s.stored[ck] {
		c.Writes++
		c.Refused += objects
		return
	}
	s.stored[ck] = true
	acBytes := int64(u.acs) * actionResultBytes
	c.Writes += objects + 1
	c.StoredObjects += objects
	c.StoredBytes += acBytes + u.bytes
	s.record(ck, acBytes, u.bytes, at)
}

// storeBuild is store for a build spawn's entry, which has no index row.
func (s *sim) storeBuild(ck cacheKey, b int32, at float64) {
	c := &s.out.Cost
	outs := s.logs.spawns[b].outs
	objects := int64(len(outs)) + 1
	if s.stored[ck] {
		c.Refused += objects
		return
	}
	s.stored[ck] = true
	blobBytes := int64(0)
	for _, o := range outs {
		blobBytes += o.size
	}
	c.Writes += objects
	c.StoredObjects += objects
	c.StoredBytes += actionResultBytes + blobBytes
	s.record(ck, actionResultBytes, blobBytes, at)
}

// passTags are the tags the upload sets on each object of a pass (the bucket's lifecycle rules
// expire an object only where it carries them).
var passTags = map[string]string{"legion-expire": "yes"}

// record is one entry's write for the storage meter: the replay's simulated writes stand in for
// the upload jobs' write records. An entry is two objects, its ActionResults under ac/ and its
// blobs under cas/, each tagged as the upload tags a pass, so the bucket's rules expire them as
// they would expire them in the bucket.
func (s *sim) record(ck cacheKey, acBytes, blobBytes int64, at float64) {
	when := fromSeconds(at)
	name := fmt.Sprintf("%d/%016x%016x", ck.entry, ck.key[0], ck.key[1])
	s.records = append(s.records,
		bytehours.Write{Op: bytehours.Put, Key: "ac/" + name, Time: when, Size: acBytes, Tags: passTags},
		bytehours.Write{Op: bytehours.Put, Key: "cas/" + name, Time: when, Size: blobBytes, Tags: passTags})
}

func (s *sim) write(ck cacheKey, at float64) {
	if old, ok := s.cache[ck]; !ok || at < old {
		s.cache[ck] = at
	}
}

// retire stops a worker of job j at time t, and with it each worker that waits where no unit
// runs (no unit's end can wake it); the job ends with its last worker.
func (s *sim) retire(rs *runState, j *jobRun, t float64) {
	j.active--
	j.end = max(j.end, t)
	if j.busy == 0 && j.active == j.parked {
		j.active, j.parked = 0, 0
	}
	if j.active > 0 {
		return
	}
	rs.res.Runner += max(0, j.end-j.start)
	if j.end > rs.lastEnd || rs.res.Longest == "" {
		rs.res.Longest = j.job.Name
	}
	rs.lastEnd = max(rs.lastEnd, j.end)
	rs.left--
	if rs.left == 0 {
		s.runEnded(rs)
	}
}

func (s *sim) runEnded(rs *runState) {
	end := min(rs.lastEnd, max(rs.cut, rs.start))
	rs.res.Wall = end - rs.start
	// The upload job writes after the run ends. Under the cold path no run reads what it writes.
	for _, p := range rs.pending {
		s.storePending(p, end)
		if s.path == pathUpload {
			s.write(p.ck, end+s.rp.Upload)
		}
	}
	rs.keys, rs.pending = nil, nil
}
