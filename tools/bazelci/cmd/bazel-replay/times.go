package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// Times holds each configured test target's seconds by shard (index 0 is shard 1): the sum of
// its attempts' testAttemptDuration over Bazel's runs of that shard. NaN marks a shard that no
// stream measured.
type Times map[Configured][]float64

// resultsRead says what ReadResults read.
type resultsRead struct {
	Streams, Manifests, Logs int
	// Several counts the shards that more than one stream executed; each keeps its longest.
	Several int
	// Unused names each stream the replay does not read, and why: no configuration of the plan
	// is the stream's, so none of its times, sizes and spawns is a planned target's.
	Unused []string
}

// manifestArchitectures maps a manifest's architecture names (bazel-cache bundle's
// --architecture) to the replay's.
var manifestArchitectures = map[string]string{"x64": archX86, "arm64": archArm}

// ReadResults reads every bep.json under dir (the downloaded bazel-results-* artifacts) with
// tools/bazelci/bep, and the manifest.json and execution-log.binpb.zst beside each
// (the latter with tools/bazelci/execlog), each as the measurements of one configuration of jobs
// on one architecture (streamContext).
//
// Times: a shard that a stream executed (neither cachedLocally nor cachedRemotely) takes its
// time from there; one that only a cache served takes the time the served result records, which
// is its executed attempt's. Where several streams of one configured target executed one shard,
// it keeps the longest.
//
// Sizes: the build events reference each test's outputs (testActionOutput) with no size, and the
// manifest records each reference's copy with its bytes: a file is one blob, a directory's files
// are one blob each, a symlink none. A shard's outputs are those of its last attempt in each of
// Bazel's runs, summed over the runs; where several manifests hold one shard of a configured
// target, it keeps the largest. The replay takes a test's sizes from the logs first, and from
// these only where a log has none.
//
// Logs: every spawn of each log, with its outputs' sizes (logs.go).
func ReadResults(dir string, jobs []Job) (Times, Sizes, *Logs, resultsRead, error) {
	var read resultsRead
	planned := map[string][]string{}
	for _, j := range jobs {
		for _, g := range j.Groups {
			if !slices.Contains(planned[g.Configuration], j.Arch) {
				planned[g.Configuration] = append(planned[g.Configuration], j.Arch)
			}
		}
	}
	type shardOf struct {
		target Configured
		shard  int32
	}
	executed, served := map[shardOf]float64{}, map[shardOf]float64{}
	streams := map[shardOf]int{}
	sizes := map[shardOf]Size{}
	logs := NewLogs()
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || d.Name() != "bep.json" {
			return nil
		}
		read.Streams++
		inv := filepath.Dir(p)
		m, err := readManifest(filepath.Join(inv, "manifest.json"))
		if err != nil {
			return err
		}
		arch, configuration, err := streamContext(inv, m, planned)
		if err != nil {
			rel, _ := filepath.Rel(dir, inv)
			read.Unused = append(read.Unused, fmt.Sprintf("%s: %v", filepath.ToSlash(rel), err))
			return nil
		}
		target := func(label string) Configured { return Configured{arch, configuration, label} }
		s, err := bep.ReadFile(p)
		if err != nil {
			return err
		}
		if s.ActionsStart != nil {
			k := profile{arch, configuration}
			logs.setup[k] = max(logs.setup[k], s.ActionsStart.Seconds())
		}
		switch l, err := execlog.ReadFile(filepath.Join(inv, "execution-log.binpb.zst")); {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			return err
		default:
			logs.Add(l, arch, configuration)
			read.Logs++
		}
		ex, sv := map[shardOf]float64{}, map[shardOf]float64{}
		for _, r := range s.TestResults {
			k := shardOf{target(r.ID.Label), max(r.ID.Shard, 1)}
			if r.CachedLocally || r.ExecutionInfo.CachedRemotely {
				sv[k] += r.Duration.Seconds()
			} else {
				ex[k] += r.Duration.Seconds()
			}
		}
		for k, v := range ex {
			streams[k]++
			executed[k] = max(executed[k], v)
		}
		for k, v := range sv {
			served[k] = max(served[k], v)
		}
		if m == nil {
			return nil
		}
		read.Manifests++
		type run struct {
			label      string
			run, shard int32
		}
		type last struct {
			attempt int32
			size    Size
		}
		latest := map[run]last{}
		for _, rr := range m.Results {
			id := rr.Result
			k := run{id.Label, id.Run, max(id.Shard, 1)}
			if cur, ok := latest[k]; ok && cur.attempt >= id.Attempt {
				continue
			}
			var sz Size
			for _, rep := range rr.Reports {
				ref := execPath(rep.Reference.URI)
				switch {
				case rep.SymlinkTarget != "":
				case rep.SHA256 != "":
					sz.Blobs++
					sz.Bytes += rep.Bytes
					sz.Files = append(sz.Files, File{ref, rep.Bytes})
				default:
					for _, mem := range rep.Members {
						if mem.SymlinkTarget == "" {
							sz.Blobs++
							sz.Bytes += mem.Bytes
							sz.Files = append(sz.Files, File{ref + "/" + strings.TrimPrefix(mem.Path, rep.Path+"/"), mem.Bytes})
						}
					}
				}
			}
			latest[k] = last{id.Attempt, sz}
		}
		inStream := map[shardOf]Size{}
		for k, l := range latest {
			sk := shardOf{target(k.label), k.shard}
			sum := inStream[sk]
			sum.Blobs += l.size.Blobs
			sum.Bytes += l.size.Bytes
			sum.Files = append(sum.Files, l.size.Files...)
			inStream[sk] = sum
		}
		for k, sz := range inStream {
			if sz.Bytes > sizes[k].Bytes || sz.Blobs > sizes[k].Blobs && sz.Bytes == sizes[k].Bytes {
				sizes[k] = sz
			}
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, read, err
	}
	for _, n := range streams {
		if n > 1 {
			read.Several++
		}
	}
	for k, v := range served {
		if _, ok := executed[k]; !ok {
			executed[k] = v
		}
	}
	times := Times{}
	for k, v := range executed {
		shards := times[k.target]
		for int32(len(shards)) < k.shard {
			shards = append(shards, math.NaN())
		}
		shards[k.shard-1] = v
		times[k.target] = shards
	}
	out := Sizes{}
	for k, sz := range sizes {
		shards := out[k.target]
		for int32(len(shards)) < k.shard {
			shards = append(shards, Size{})
		}
		shards[k.shard-1] = sz
		out[k.target] = shards
	}
	return times, out, logs, read, nil
}

// streamContext returns the architecture and the configuration of the plan whose tests the
// stream of the invocation directory dir ran. An invocation's provenance names its configuration
// as its invocation token, <configuration>-<ordinal>: a results artifact's manifest (m) records
// that token and the runner's architecture. A native invocation directory must use that token
// as its name. Bazel's configuration id in the build events is a hash of
// its options, which no name of the plan matches, so it is not read. The architecture is the
// manifest's, or else the one architecture the plan runs that configuration on. It refuses a
// directory whose provenance names no planned configuration, or no architecture where the plan
// runs that configuration on both.
func streamContext(dir string, m *bep.Manifest, planned map[string][]string) (arch, configuration string, err error) {
	invocation := filepath.Base(dir)
	if m != nil {
		invocation = m.Origin.Invocation
		var ok bool
		if arch, ok = manifestArchitectures[m.Origin.Architecture]; !ok {
			return "", "", fmt.Errorf("its manifest names the architecture %q, and the replay knows x64 and arm64", m.Origin.Architecture)
		}
	}
	// A configuration's name holds dashes: the ordinal is what follows the last one.
	i := strings.LastIndexByte(invocation, '-')
	if i <= 0 || i == len(invocation)-1 || strings.Trim(invocation[i+1:], "0123456789") != "" {
		return "", "", fmt.Errorf("the invocation %q is no <configuration>-<ordinal>", invocation)
	}
	configuration = invocation[:i]
	archs := planned[configuration]
	switch {
	case len(archs) == 0:
		return "", "", fmt.Errorf("the plan has no configuration %s", configuration)
	case arch != "" && !slices.Contains(archs, arch):
		return "", "", fmt.Errorf("the plan runs %s on %s, and the manifest names %s", configuration, strings.Join(archs, " and "), arch)
	case arch == "" && len(archs) > 1:
		return "", "", fmt.Errorf("the plan runs %s on %s, and no manifest names the architecture of this stream", configuration, strings.Join(archs, " and "))
	case arch == "":
		arch = archs[0]
	}
	return arch, configuration, nil
}

// readManifest reads an invocation artifact's manifest.json, or returns nil where there is none.
func readManifest(path string) (*bep.Manifest, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var m bep.Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if m.SchemaVersion != bep.SchemaVersion {
		return nil, fmt.Errorf("%s: schema version %d, and this reader reads %d", path, m.SchemaVersion, bep.SchemaVersion)
	}
	return &m, nil
}

// execPath is a report reference's exec path (bazel-out/...), the path the logs give the same
// file: a file:// URI holds it after the output base.
func execPath(uri string) string {
	if i := strings.Index(uri, "/bazel-out/"); i >= 0 {
		return uri[i+1:]
	}
	return uri
}
