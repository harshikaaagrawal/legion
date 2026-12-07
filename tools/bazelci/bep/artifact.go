package bep

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// The invocation's two directories. One invocation, one bazel build, test or run command, makes
// a results directory and a cache directory, which Bundle writes at the paths its caller gives:
//
//   - results: manifest.json; bep.json and execution-log.binpb.zst, the invocation's two native
//     files unchanged; and testlogs/d000001/, testlogs/d000002/, ..., the reports the build events
//     reference and the testlogs directories that hold them;
//   - cache: invocation-id.txt, the manifest's Bazel UUID and a newline, and bazel-new/ac/ and
//     bazel-new/cas/, the job's disk cache. It holds no result metadata and no report; the results
//     hold no cache blob.
//
// Bundle writes one invocation and uploads nothing. Its caller places the two directories at
// <invocation>/ under the job's two transport roots, which the job uploads as
// bazel-results-<job>-<attempt> and bazel-cache-<job>-<attempt>. Every path a manifest names is
// relative to the invocation's results directory.

// SchemaVersion is the version of manifest.json this package writes and reads.
const SchemaVersion = 1

// Manifest is results/manifest.json.
type Manifest struct {
	SchemaVersion int    `json:"schema_version"`
	Origin        Origin `json:"origin"`
	// Directories are the copied directories, testlogs/d000001 first, in the order of the first
	// reference that needed each.
	Directories []Directory `json:"directories"`
	// Results has one entry per TestResult event, in the stream's order.
	Results []ResultReports `json:"results"`
}

// Origin says where the invocation ran. The uploader checks the repository, run and attempt
// against GitHub's API rather than taking them from here; BazelUUID is the invocation's
// BuildStarted.uuid.
type Origin struct {
	Repository string `json:"repository"`
	HeadSHA    string `json:"head_sha"`
	Event      string `json:"event"`
	RunID      int64  `json:"run_id"`
	// Attempt is GitHub's run_attempt, not a Bazel retry.
	Attempt int `json:"attempt"`
	// Job is the producer's artifact token. A nonmatrix job uses its literal workflow job ID
	// (changes, browser-report). A planned matrix entry uses matrix + "-" + entry
	// (lint-lint, shard-x86-64-1).
	Job string `json:"job"`
	// Invocation is the invocation token: the configuration group and the command's ordinal
	// within the job (ci-0000). It names the artifact and never stands for BazelUUID.
	Invocation   string `json:"invocation"`
	Architecture string `json:"architecture"`
	Command      string `json:"command"`
	BazelUUID    string `json:"bazel_uuid"`
}

// OutputRef names one testActionOutput reference: the ordinal of its event in bep.json and its
// ordinal among the event's references, each from 0.
type OutputRef struct {
	Event  int `json:"bep_event"`
	Output int `json:"output"`
}

// Member is one file or symlink of a copied directory; Path is artifact-relative.
type Member struct {
	Path          string `json:"path"`
	SHA256        string `json:"sha256,omitempty"`
	Bytes         int64  `json:"bytes"`
	SymlinkTarget string `json:"symlink_target,omitempty"`
}

// Directory is one testlogs/dNNNNNN directory: the copy of Source, a testlogs directory that a
// test.log names (or the directory of references that lie in no such directory), with paths
// kept within it. Origins are the references it was copied for; its other members keep their
// association to it.
type Directory struct {
	Path string `json:"path"`
	// Source is the directory it copies; empty for a directory of a reference with inline
	// contents or a symlink reference, which has no source on disk.
	Source  string      `json:"source"`
	Origins []OutputRef `json:"origins"`
	Members []Member    `json:"members"`
}

// ResultReports is one TestResult and the association of each of its references.
type ResultReports struct {
	Result ResultID `json:"result"`
	// Event is the ordinal of the TestResult event in bep.json.
	Event int `json:"bep_event"`
	// Reports has one entry per testActionOutput reference, in order; an empty list for a result
	// that names none.
	Reports []Report `json:"reports"`
}

// Report associates one reference with its copy.
type Report struct {
	// Output is the reference's ordinal in the event's testActionOutput.
	Output int `json:"output"`
	// Reference is the reference as the build events give it.
	Reference File `json:"reference"`
	// Path is the copy's artifact-relative path, inside Directory.
	Path      string `json:"path"`
	Directory string `json:"directory"`
	// SHA256 and Bytes are the copied file's; a symlink has its target in their place, and a
	// directory has its members.
	SHA256        string   `json:"sha256,omitempty"`
	Bytes         int64    `json:"bytes"`
	SymlinkTarget string   `json:"symlink_target,omitempty"`
	Members       []Member `json:"members,omitempty"`
}

// Artifact is an invocation directory that ReadArtifact or ReadInvocation validated: a results
// directory, or, from ReadInvocation alone, the invocation's two native files as Bazel left them
// on the runner.
type Artifact struct {
	Dir string
	// Manifest is the results directory's manifest.json, which names the copy of each report; nil
	// for a directory of the native files, which has none.
	Manifest *Manifest
	Stream   *Stream
	Log      *execlog.Log
}

// ReadArtifact reads the results directory dir and validates it: the schema and origin; a compact
// log that is whole and whose every action digest is a lower-case hex SHA-256; one Bazel UUID
// across bep.json's BuildStarted, the compact log's Invocation and the manifest; one association
// per reference of each TestResult, each naming that exact event, result identity, reference
// ordinal and reference; and each copy inside the artifact, with the digest and length the
// manifest records, every file of a copied directory listed.
func ReadArtifact(dir string) (*Artifact, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(root, "manifest.json"))
	if err != nil {
		return nil, err
	}
	m := &Manifest{}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(m); err != nil {
		return nil, fmt.Errorf("manifest.json: %w", err)
	}
	a := &Artifact{Dir: root, Manifest: m}
	if m.SchemaVersion != SchemaVersion {
		return nil, fmt.Errorf("manifest.json: schema version %d, and this reader reads %d", m.SchemaVersion, SchemaVersion)
	}
	if err := m.Origin.validate(); err != nil {
		return nil, fmt.Errorf("manifest.json: %w", err)
	}
	if a.Stream, a.Log, err = readPair(root, m.Origin.BazelUUID); err != nil {
		return nil, err
	}
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	v := &validator{root: root, realRoot: realRoot, hashIsSHA256: a.Log.Invocation.HashFunctionName == "SHA-256", dirs: map[string]*Directory{}, inDir: map[string]string{}}
	for i := range m.Directories {
		if err := v.directory(i, &m.Directories[i]); err != nil {
			return nil, err
		}
	}
	if err := v.results(m, a.Stream); err != nil {
		return nil, err
	}
	return a, nil
}

// ReadInvocation reads the invocation directory dir: a results directory, which ReadArtifact
// validates, where dir holds manifest.json, and otherwise the invocation's two native files alone,
// bep.json and execution-log.binpb.zst, as Bazel left them on the runner. Either way the compact
// log must be whole, its action digests lower-case hex SHA-256, and its invocation the one the
// build events start. A program that reads a run's artifacts with a credential reads them with
// ReadArtifact alone: a directory of the native files alone names its reports by their paths on
// the runner that made them.
func ReadInvocation(dir string) (*Artifact, error) {
	if _, err := os.Lstat(filepath.Join(dir, "manifest.json")); err == nil {
		return ReadArtifact(dir)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	a := &Artifact{Dir: root}
	if a.Stream, a.Log, err = readPair(root, ""); err != nil {
		return nil, err
	}
	return a, nil
}

// readPair reads the two native files of the invocation directory root and holds them to one
// invocation, and to the manifest's UUID where one is given.
func readPair(root, manifestUUID string) (*Stream, *execlog.Log, error) {
	stream, err := ReadFile(filepath.Join(root, "bep.json"))
	if err != nil {
		return nil, nil, err
	}
	log, err := readWholeLog(filepath.Join(root, "execution-log.binpb.zst"))
	if err != nil {
		return nil, nil, err
	}
	if err := sameInvocation(stream, log, manifestUUID); err != nil {
		return nil, nil, err
	}
	return stream, log, nil
}

// ReadReport reads the reference output of the TestResult r: in a results directory the copy the
// manifest associates with it, and otherwise the file its file:// URI names, or its inline
// contents. A symlink reference names no bytes to read.
func (a *Artifact) ReadReport(r TestResult, output int) ([]byte, error) {
	if output < 0 || output >= len(r.Outputs) {
		return nil, fmt.Errorf("%s has no reference %d", describe(r), output)
	}
	ref := r.Outputs[output]
	if a.Manifest != nil {
		for _, rr := range a.Manifest.Results {
			if rr.Event != r.Event {
				continue
			}
			rep := rr.Reports[output]
			if rep.SymlinkTarget != "" || len(rep.Members) > 0 {
				return nil, fmt.Errorf("%s: the copy of %s is no file", describe(r), ref.Name)
			}
			return os.ReadFile(filepath.Join(a.Dir, filepath.FromSlash(rep.Path)))
		}
		return nil, fmt.Errorf("%s: the manifest associates no report with it", describe(r))
	}
	switch ref.Kind {
	case FileContents:
		return ref.Contents, nil
	case FileURI:
		source, err := sourcePath(ref.URI)
		if err != nil {
			return nil, err
		}
		return os.ReadFile(source)
	}
	return nil, fmt.Errorf("%s: the reference %s names no file", describe(r), ref.Name)
}

// readWholeLog reads the compact log at path and refuses one cut short, and one whose spawn names
// an action digest that is not a lower-case hex SHA-256: a pair whose log misses the spawns after
// its cut would let a failed test after the cut go unrecorded, unsaid, and a reader takes each
// digest as a name, of a file and of an object.
func readWholeLog(path string) (*execlog.Log, error) {
	log, err := execlog.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if log.Cut != nil {
		return nil, fmt.Errorf("%s: %w, so the pair misses each spawn after it", path, log.Cut)
	}
	for i := range log.Spawns {
		if d := log.Spawns[i].Digest; d != nil && !execlog.IsSHA256Hex(d.Hash) {
			return nil, fmt.Errorf("%s: the spawn of %q names the action digest %q, which is no lower-case hex SHA-256", path, log.Spawns[i].TargetLabel, d.Hash)
		}
	}
	return log, nil
}

func (o Origin) validate() error {
	missing := []string{}
	for name, value := range map[string]string{
		"repository": o.Repository, "event": o.Event, "job": o.Job, "invocation": o.Invocation,
		"architecture": o.Architecture, "command": o.Command, "bazel_uuid": o.BazelUUID,
	} {
		if value == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return fmt.Errorf("the origin has no %s", strings.Join(missing, ", "))
	}
	if len(o.HeadSHA) != 40 || strings.Trim(o.HeadSHA, "0123456789abcdef") != "" {
		return fmt.Errorf("the origin's head_sha %q is no 40-digit lower-case hex commit", o.HeadSHA)
	}
	if o.RunID <= 0 || o.Attempt < 1 {
		return fmt.Errorf("the origin's run_id %d and attempt %d, and both start at 1", o.RunID, o.Attempt)
	}
	return nil
}

// sameInvocation fails unless the stream's BuildStarted.uuid, the log's Invocation.id and the
// manifest's UUID (when given) are one value, byte for byte.
func sameInvocation(s *Stream, log *execlog.Log, manifestUUID string) error {
	if s.Started == nil || s.Started.UUID == "" {
		return errors.New("bep.json has no BuildStarted.uuid, so the pair is incomplete")
	}
	if log.Invocation == nil || log.Invocation.ID == "" {
		return errors.New("the compact execution log has no Invocation.id, so the pair is incomplete")
	}
	if s.Started.UUID != log.Invocation.ID {
		return fmt.Errorf("bep.json's BuildStarted.uuid %s and the compact log's Invocation.id %s differ: they are two invocations", s.Started.UUID, log.Invocation.ID)
	}
	if manifestUUID != "" && manifestUUID != s.Started.UUID {
		return fmt.Errorf("manifest.json's bazel_uuid %s is not the invocation's %s", manifestUUID, s.Started.UUID)
	}
	return nil
}

type validator struct {
	root string
	// realRoot is root with every symlink on its way resolved.
	realRoot     string
	hashIsSHA256 bool
	dirs         map[string]*Directory
	// inDir maps each member path to its directory's path.
	inDir   map[string]string
	members map[string]Member
}

// directoryPath is the path of the n-th copied directory, from 1.
func directoryPath(n int) string { return fmt.Sprintf("testlogs/d%06d", n) }

func (v *validator) directory(i int, d *Directory) error {
	if want := directoryPath(i + 1); d.Path != want {
		return fmt.Errorf("directory %d is %q, want %q", i, d.Path, want)
	}
	if d.Source != "" && !filepath.IsAbs(d.Source) {
		return fmt.Errorf("%s: source %q is not absolute", d.Path, d.Source)
	}
	if len(d.Origins) == 0 {
		return fmt.Errorf("%s: no reference it was copied for", d.Path)
	}
	v.dirs[d.Path] = d
	if v.members == nil {
		v.members = map[string]Member{}
	}
	listed := map[string]bool{}
	for _, mem := range d.Members {
		if !within(mem.Path, d.Path) {
			return fmt.Errorf("%s: member %q is outside it", d.Path, mem.Path)
		}
		if listed[mem.Path] {
			return fmt.Errorf("%s: member %q is listed twice", d.Path, mem.Path)
		}
		listed[mem.Path] = true
		if err := v.check(mem.Path, mem.SHA256, mem.Bytes, mem.SymlinkTarget); err != nil {
			return err
		}
		v.inDir[mem.Path] = d.Path
		v.members[mem.Path] = mem
	}
	// Every file and symlink on disk is listed.
	full, err := v.resolve(d.Path)
	if err != nil {
		return err
	}
	return filepath.WalkDir(full, func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		rel, err := filepath.Rel(v.root, p)
		if err != nil {
			return err
		}
		if !listed[filepath.ToSlash(rel)] {
			return fmt.Errorf("%s holds %s, which its members do not list", d.Path, filepath.ToSlash(rel))
		}
		return nil
	})
}

// within says rel is a clean artifact-relative path inside dir.
func within(rel, dir string) bool {
	return rel == path.Clean(rel) && !path.IsAbs(rel) && strings.HasPrefix(rel, dir+"/")
}

// resolve returns the absolute path of the artifact-relative rel, refusing a path that leaves the
// artifact, by its own text or through a symlinked directory on the way.
func (v *validator) resolve(rel string) (string, error) {
	if rel == "" || rel != path.Clean(rel) || path.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, "../") || !strings.HasPrefix(rel, "testlogs/") {
		return "", fmt.Errorf("the path %q is not a clean path inside the artifact's testlogs/", rel)
	}
	full := filepath.Join(v.root, filepath.FromSlash(rel))
	parent, err := filepath.EvalSymlinks(filepath.Dir(full))
	if err != nil {
		return "", err
	}
	if parent != v.realRoot && !strings.HasPrefix(parent, v.realRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("the path %q leaves the artifact through a symlink", rel)
	}
	return full, nil
}

// check fails unless rel is a regular file with the digest and length given, or, for a symlink
// target given, a symlink to it.
func (v *validator) check(rel, sha string, size int64, symlink string) error {
	full, err := v.resolve(rel)
	if err != nil {
		return err
	}
	info, err := os.Lstat(full)
	if err != nil {
		return err
	}
	if symlink != "" {
		if info.Mode()&fs.ModeSymlink == 0 {
			return fmt.Errorf("%s is no symlink", rel)
		}
		target, err := os.Readlink(full)
		if err != nil {
			return err
		}
		if target != symlink {
			return fmt.Errorf("%s points at %q, and the manifest says %q", rel, target, symlink)
		}
		return nil
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", rel)
	}
	gotSHA, gotSize, err := FileDigest(full)
	if err != nil {
		return err
	}
	if gotSHA != sha || gotSize != size {
		return fmt.Errorf("%s has SHA-256 %s and %d bytes, and the manifest says %s and %d", rel, gotSHA, gotSize, sha, size)
	}
	return nil
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// FileDigest is the lower-case hex SHA-256 of the file at path, and its length.
func FileDigest(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func (v *validator) results(m *Manifest, s *Stream) error {
	if len(m.Results) != len(s.TestResults) {
		return fmt.Errorf("manifest.json has %d results, and bep.json %d TestResult events", len(m.Results), len(s.TestResults))
	}
	origins := map[OutputRef]string{}
	for _, d := range m.Directories {
		for _, o := range d.Origins {
			origins[o] = d.Path
		}
	}
	for i, r := range m.Results {
		tr := s.TestResults[i]
		if r.Event != tr.Event {
			return fmt.Errorf("result %d names event %d, and bep.json's TestResult %d is event %d", i, r.Event, i, tr.Event)
		}
		if r.Result != tr.ID {
			return fmt.Errorf("result %d is %+v, and event %d reports %+v", i, r.Result, tr.Event, tr.ID)
		}
		if r.Reports == nil {
			return fmt.Errorf("%s: no report list (a result with no report has an empty one)", describe(tr))
		}
		if len(r.Reports) != len(tr.Outputs) {
			return fmt.Errorf("%s: %d reports for its %d references", describe(tr), len(r.Reports), len(tr.Outputs))
		}
		for j, rep := range r.Reports {
			if rep.Output != j {
				return fmt.Errorf("%s: report %d names reference %d", describe(tr), j, rep.Output)
			}
			if !rep.Reference.Equal(tr.Outputs[j]) {
				return fmt.Errorf("%s: report %d is for %+v, and the event's reference %d is %+v", describe(tr), j, rep.Reference, j, tr.Outputs[j])
			}
			if err := v.report(tr, rep); err != nil {
				return fmt.Errorf("%s %s: %w", describe(tr), rep.Reference.Name, err)
			}
			if d, ok := origins[OutputRef{tr.Event, j}]; ok && d != rep.Directory {
				return fmt.Errorf("%s %s: copied for %s but associated with %s", describe(tr), rep.Reference.Name, d, rep.Directory)
			}
			delete(origins, OutputRef{tr.Event, j})
		}
	}
	if len(origins) > 0 {
		o := slices.MinFunc(slices.Collect(maps.Keys(origins)), func(a, b OutputRef) int {
			return cmp.Or(cmp.Compare(a.Event, b.Event), cmp.Compare(a.Output, b.Output))
		})
		return fmt.Errorf("%s names the origin %+v, which is no reference's", origins[o], o)
	}
	return nil
}

func describe(r TestResult) string {
	return fmt.Sprintf("%s (run %d, shard %d, attempt %d)", r.ID.Label, r.ID.Run, r.ID.Shard, r.ID.Attempt)
}

func (v *validator) report(tr TestResult, rep Report) error {
	d, ok := v.dirs[rep.Directory]
	if !ok {
		return fmt.Errorf("the directory %q is not in the manifest", rep.Directory)
	}
	if !within(rep.Path, d.Path) {
		return fmt.Errorf("the path %q is not inside %s", rep.Path, d.Path)
	}
	ref := rep.Reference
	switch ref.Kind {
	case FileURI:
		source, err := sourcePath(ref.URI)
		if err != nil {
			return err
		}
		rel, ok := strings.CutPrefix(source, d.Source+"/")
		if d.Source == "" || !ok || rep.Path != d.Path+"/"+filepath.ToSlash(rel) {
			return fmt.Errorf("%s is no copy of %s: %s copies %q", rep.Path, ref.URI, d.Path, d.Source)
		}
	case FileContents:
		full, err := v.resolve(rep.Path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(full)
		if err != nil {
			return err
		}
		if !bytes.Equal(data, ref.Contents) {
			return fmt.Errorf("%s does not hold the reference's inline contents", rep.Path)
		}
	case FileSymlink:
		if rep.SymlinkTarget != ref.SymlinkTargetPath {
			return fmt.Errorf("the symlink target %q is not the reference's %q", rep.SymlinkTarget, ref.SymlinkTargetPath)
		}
	default:
		return errors.New("the reference names no URI, contents or symlink")
	}
	if len(rep.Members) > 0 {
		for _, mem := range rep.Members {
			if !strings.HasPrefix(mem.Path, rep.Path+"/") || v.members[mem.Path] != mem || v.inDir[mem.Path] != d.Path {
				return fmt.Errorf("the member %q of %s is not that directory's member as its directory lists it", mem.Path, rep.Path)
			}
		}
		return nil
	}
	// directory checked each member's file against the digest, length and target it lists, so a
	// report that is that member as listed needs no second read.
	if mem, ok := v.members[rep.Path]; !ok || v.inDir[rep.Path] != d.Path || mem.SHA256 != rep.SHA256 || mem.Bytes != rep.Bytes || mem.SymlinkTarget != rep.SymlinkTarget {
		return fmt.Errorf("%s is not listed in %s as the report says", rep.Path, d.Path)
	}
	if rep.SymlinkTarget == "" && v.hashIsSHA256 {
		if ref.Digest != "" && ref.Digest != rep.SHA256 {
			return fmt.Errorf("the copy's SHA-256 %s is not the reference's digest %s", rep.SHA256, ref.Digest)
		}
		if ref.Length != 0 && ref.Length != rep.Bytes {
			return fmt.Errorf("the copy's %d bytes are not the reference's length %d", rep.Bytes, ref.Length)
		}
	}
	return nil
}

// sourcePath is the local path of a file:// reference. Any other URI (a bytestream:// one, which
// Bazel writes when a remote cache is on and --nobuild_event_json_file_path_conversion is not
// given) names no file on the runner.
func sourcePath(uri string) (string, error) {
	u, err := url.Parse(uri)
	if err != nil {
		return "", err
	}
	if u.Scheme != "file" || (u.Host != "" && u.Host != "localhost") || !path.IsAbs(u.Path) {
		return "", fmt.Errorf("the reference %s is no file:// URI of a local path: run Bazel with --nobuild_event_json_file_path_conversion", uri)
	}
	return filepath.FromSlash(path.Clean(u.Path)), nil
}
