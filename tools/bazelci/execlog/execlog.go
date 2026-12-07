// Package execlog reads the compact execution log (--execution_log_compact_file) of Bazel 8.9.0
// and of Bazel 9.3.3, and computes the input key of a spawn.
//
// # The log
//
// The log is a zstd stream of ExecLogEntry messages, each preceded by its length as a varint.
// The reader decodes each message with google.golang.org/protobuf/encoding/protowire against the
// field numbers of src/main/protobuf/spawn.proto at Bazel's tags 8.9.0 and 9.3.3
// (https://github.com/bazelbuild/bazel/blob/8.9.0/src/main/protobuf/spawn.proto,
// https://github.com/bazelbuild/bazel/blob/9.3.3/src/main/protobuf/spawn.proto), with no
// generated code. The two differ in two fields: 9.3.3 adds SpawnMetrics.measured_memory_peak_bytes
// (21) and drops RunfilesTree.legacy_external_runfiles (7, reserved), which an 8.9.0 log may set
// and a 9.3.3 log never does; the reader takes both.
//
// The reader is strict: a field number that neither spawn.proto names for its message, an entry
// of no case either names, and a reserved field are recorded in Log.Unknown, and a log that holds
// any of them gives no spawn a key (Log.InputKey refuses, naming them). A field of a known number
// with another wire type is an error.
//
// Log.Inputs expands a spawn's inputs into typed inputs as Bazel's own
// src/main/java/com/google/devtools/build/lib/exec/SpawnLogReconstructor.java (at both tags)
// expands them for the expanded log, and keeps what that expansion drops: nested input sets are
// walked in postorder; a file is a file, an unresolved symlink a symlink with its target, and a
// directory a directory record beside its files, so an empty directory stays; a runfiles tree is
// a runfiles_tree record, its files, symlinks and directories at their runfiles paths, and its
// mappings: runfiles_artifact (the exec path an artifact at a runfiles path came from),
// runfiles_symlink and runfiles_root_symlink (the exec path a symlink entry points at, empty for
// none). Files, symlinks and directories are kept once per path, the last for a path winning as in
// the reconstructor; a mapping is kept once per kind and path, the last winning. The inputs are
// sorted by path, then kind, then value.
//
// The log keeps the entries a spawn refers to and expands a spawn's inputs only when asked: most
// readers never ask. Read checks each reference an entry holds when it reads that entry, so a
// reference to an entry the log does not hold before it, or to an entry of another kind, is an
// error of Read, and no expansion meets one.
//
// A log cut short, by a runner that stopped or a write that never finished, is read up to its
// last whole entry, and Log.Cut says where it ends and why: the zstd stream ended inside a frame,
// or the last entry is not whole. A log whose whole entries do not parse is an error.
//
// # The input key
//
// InputKey is a key of a spawn's inputs that runs of different kinds compute alike, encoded as
// legion-input-key/v1. It is the lower-case hex SHA-256 of these bytes, where "a length" is an
// unsigned 64-bit big-endian integer and "a string" is its length then its UTF-8 bytes:
//
//  1. the string "legion-input-key/v1";
//  2. four sections, in this order: arguments, environment variables, platform properties,
//     typed inputs; each section starts with its item count as a length, the count of an empty
//     section (zero) included;
//  3. each argument, in the spawn's order, as a string;
//  4. each environment variable as two strings, its name and the lower-case hex SHA-256 of its
//     value's bytes, sorted by name and then by that digest: the environment's values enter the
//     key as their SHA-256, so the key's form needs no raw value;
//  5. each platform property as two strings, its name and its value, sorted by name and then by
//     value (no "=" joins a name and a value);
//  6. each typed input as three strings, its kind, its path and its value, sorted by path, then
//     kind, then value. The kinds and their values: "file", the lower-case hex SHA-256 of its
//     content, or the empty file's (EmptySHA256) where the log gives none (an empty file of a
//     runfiles tree, its .runfile, a symlink entry with no target); "directory", the empty
//     string; "symlink" (an unresolved symlink), its target path; "runfiles_tree", the empty
//     string; "runfiles_artifact", "runfiles_symlink" and "runfiles_root_symlink", the exec path
//     the runfiles path maps to.
//
// No NUL or other separator is written: the lengths and counts are the only boundaries, so no
// item can move between sections or fields without changing the bytes. TestInputKeyGolden holds
// the encoding to the keys of real logs and to five controls of its boundaries.
package execlog

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/encoding/protowire"
)

// KeyTag is the tag the input key's encoding starts with.
const KeyTag = "legion-input-key/v1"

// EmptySHA256 is the SHA-256 of the empty file, the digest of a file the log gives none.
const EmptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// TestRunnerMnemonic is the mnemonic of a test's own spawn.
const TestRunnerMnemonic = "TestRunner"

// Digest is the digest of a file or of an action-cache entry.
type Digest struct {
	Hash      string
	SizeBytes int64
}

// Invocation is the log's first entry: the invocation's settings and its ID, which equals the
// build-event stream's BuildStarted.uuid.
type Invocation struct {
	HashFunctionName           string
	WorkspaceRunfilesDirectory string
	SiblingRepositoryLayout    bool
	ID                         string
}

// Property is a name and a value: an environment variable or a platform property.
type Property struct {
	Name  string
	Value string
}

// InputKind is the kind of a typed input.
type InputKind string

// The kinds of typed input (the package documentation says what each one's value is).
const (
	InputFile                InputKind = "file"
	InputDirectory           InputKind = "directory"
	InputSymlink             InputKind = "symlink"
	InputRunfilesTree        InputKind = "runfiles_tree"
	InputRunfilesArtifact    InputKind = "runfiles_artifact"
	InputRunfilesSymlink     InputKind = "runfiles_symlink"
	InputRunfilesRootSymlink InputKind = "runfiles_root_symlink"
)

// materialized says the kind is a file, symlink or directory at its path, as opposed to a tree
// or a mapping record.
func (k InputKind) materialized() bool {
	return k == InputFile || k == InputSymlink || k == InputDirectory
}

// Input is one typed input of a spawn.
type Input struct {
	Kind InputKind
	Path string
	// Source is the original exec path of a materialized runfiles input. It is empty for inputs
	// already at their exec paths and for synthetic empty files, and never enters the input key.
	Source string
	// Digest is a file's; nil where the log gives none (an empty file).
	Digest *Digest
	// Target is a symlink's target, or the exec path a runfiles mapping points at.
	Target string
	// IsTool says a file or symlink is also in the spawn's tool set.
	IsTool bool
}

// Spawn is one executed spawn of the log.
type Spawn struct {
	// Entry is the spawn's ordinal among the log's entries, from 0.
	Entry int
	Args  []string
	Env   []Property
	// Platform is the execution platform's properties, in the log's order.
	Platform []Property
	// Outputs are the paths of the listed outputs, sorted.
	Outputs []string
	// OutputFiles are the files of the outputs the spawn made, sorted by path: a file or an
	// unresolved symlink output itself, and each file of a directory output, each with the digest
	// the log gives (nil for an empty file). An output listed by path alone, which the spawn did
	// not make, has none.
	OutputFiles     []Input
	TargetLabel     string
	Mnemonic        string
	ExitCode        int32
	Status          string
	Runner          string
	CacheHit        bool
	Remotable       bool
	Cacheable       bool
	RemoteCacheable bool
	// Digest is the action-cache digest, nil where the log has none: Bazel writes it only where a
	// remote or disk cache was on for the spawn.
	Digest        *Digest
	TimeoutMillis int64
	// Metrics are not inputs. Keep presence separately: an executed zero is a measurement,
	// while a cache hit's total time measures its lookup, not the original execution.
	totalTime, executionWallTime       time.Duration
	hasTotalTime, hasExecutionWallTime bool
	// inputSet and toolSet are the spawn's input set and tool set, 0 for none; Log.Inputs
	// expands them.
	inputSet, toolSet uint32
}

// ExecutedDuration returns the spawn's measured occupancy (SpawnMetrics.total_time, or
// execution_wall_time where total_time is absent). A cache hit records lookup time only.
func (s *Spawn) ExecutedDuration() (time.Duration, bool) {
	if s.CacheHit {
		return 0, false
	}
	if s.hasTotalTime {
		return s.totalTime, true
	}
	return s.executionWallTime, s.hasExecutionWallTime
}

// Cut says where a log cut short ends.
type Cut struct {
	// Offset is the byte offset, in the decompressed stream, of the end of the last whole entry.
	Offset int64
	// Err is why the next entry could not be read whole.
	Err error
}

func (c *Cut) Error() string {
	return fmt.Sprintf("the log is cut after %d decompressed bytes: %v", c.Offset, c.Err)
}

func (c *Cut) Unwrap() error { return c.Err }

// Log is what a compact execution log holds.
type Log struct {
	// Invocation is the log's first entry, nil where the log has none.
	Invocation *Invocation
	Spawns     []Spawn
	// Entries is the count of whole entries read.
	Entries int
	// Cut is nil for a whole log.
	Cut *Cut
	// Unknown names, sorted, each entry case, field number and reserved field of the log that
	// spawn.proto at 8.9.0 and 9.3.3 does not name ("Spawn field 30"). A log with any gives no key.
	Unknown []string
	// entries are the entries the spawns refer to, for Inputs.
	entries entries
}

// ReadFile reads the log at path.
func ReadFile(path string) (*Log, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	log, err := Read(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return log, nil
}

// Read reads a log from r. A log cut short is no error: it returns the whole entries and Cut.
func Read(r io.Reader) (*Log, error) {
	dec, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	in := &countingReader{r: bufio.NewReader(dec)}
	rd := &reader{entries: entries{}, unknown: map[string]bool{}}
	log := &Log{entries: rd.entries}
	defer func() {
		for u := range rd.unknown {
			log.Unknown = append(log.Unknown, u)
		}
		slices.Sort(log.Unknown)
	}()
	for {
		start := in.n
		size, err := binary.ReadUvarint(in)
		if errors.Is(err, io.EOF) && in.n == start {
			return log, nil
		}
		if err != nil {
			if !isCut(err) {
				return nil, err
			}
			log.Cut = &Cut{Offset: start, Err: cutReason(err, "the length of the next entry")}
			return log, nil
		}
		if size > 1<<30 {
			return nil, fmt.Errorf("entry %d at %d: a length of %d bytes", log.Entries, start, size)
		}
		msg := make([]byte, size)
		if _, err := io.ReadFull(in, msg); err != nil {
			if !isCut(err) {
				return nil, err
			}
			log.Cut = &Cut{Offset: start, Err: cutReason(err, fmt.Sprintf("an entry of %d bytes", size))}
			return log, nil
		}
		if err := rd.entry(log, msg); err != nil {
			return nil, fmt.Errorf("entry %d at %d: %w", log.Entries, start, err)
		}
		log.Entries++
	}
}

func isCut(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func cutReason(err error, what string) error {
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return fmt.Errorf("%s ends early: %w", what, err)
}

type countingReader struct {
	r *bufio.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (c *countingReader) ReadByte() (byte, error) {
	b, err := c.r.ReadByte()
	if err == nil {
		c.n++
	}
	return b, err
}

// The entries a spawn refers to by ID.
type (
	// fileInput is a file or an unresolved symlink.
	fileInput Input
	// dirInput is a directory or a runfiles tree: files are the files, symlinks and directories it
	// materializes (whole paths), and records its typed inputs (files and its own records).
	dirInput struct {
		path    string
		files   []Input
		records []Input
	}
	inputSet struct {
		inputs     []uint32
		transitive []uint32
	}
	symlinkEntry struct {
		path string
		id   uint32
	}
	symlinkEntrySet struct {
		direct     []symlinkEntry
		transitive []uint32
	}
	// unknownEntry is an entry of no case the reader knows.
	unknownEntry struct{}
)

// entries are a log's entries by ID. Read checks each reference an entry holds when it reads that
// entry (the check functions), so every reference of a log that read names an entry of its kind,
// or one of no known case, and a walk of them meets no missing entry.
type entries map[uint32]any

// checkInput fails unless id names an input (a file, an unresolved symlink, a directory or a
// runfiles tree) or an entry of no known case, whose case is in Unknown, so no key is computed
// from it.
func (e entries) checkInput(id uint32) error {
	switch v := e[id].(type) {
	case fileInput, dirInput, unknownEntry:
		return nil
	case nil:
		return fmt.Errorf("the input %d it refers to is missing", id)
	default:
		return fmt.Errorf("entry %d, which it refers to as an input, is a %T", id, v)
	}
}

// checkInputSet fails unless id names an input set or an entry of no known case.
func (e entries) checkInputSet(id uint32) error {
	switch v := e[id].(type) {
	case inputSet, unknownEntry:
		return nil
	case nil:
		return fmt.Errorf("the input set %d it refers to is missing", id)
	default:
		return fmt.Errorf("entry %d, which it refers to as an input set, is a %T", id, v)
	}
}

// checkSymlinkEntrySet fails unless id names a symlink entry set or an entry of no known case.
func (e entries) checkSymlinkEntrySet(id uint32) error {
	switch v := e[id].(type) {
	case symlinkEntrySet, unknownEntry:
		return nil
	case nil:
		return fmt.Errorf("the symlink entry set %d it refers to is missing", id)
	default:
		return fmt.Errorf("entry %d, which it refers to as a symlink entry set, is a %T", id, v)
	}
}

// input is the input id, nil for an entry of no known case.
func (e entries) input(id uint32) any {
	switch v := e[id].(type) {
	case fileInput, dirInput:
		return v
	}
	return nil
}

type reader struct {
	inv     Invocation
	entries entries
	unknown map[string]bool
}

// wire is the wire type a field must have: 'v' a varint, 'b' length-delimited, 'p' a repeated
// scalar packed or not, 'a' any (SpawnMetrics fields the reader does not use).
type wire byte

// The fields of each message of spawn.proto at 8.9.0 and 9.3.3 (reserved numbers left out).
var (
	execLogEntryFields    = map[protowire.Number]wire{1: 'v', 2: 'b', 3: 'b', 4: 'b', 5: 'b', 6: 'b', 7: 'b', 8: 'b', 9: 'b', 10: 'b'}
	invocationFields      = map[protowire.Number]wire{1: 'b', 2: 'b', 3: 'v', 4: 'b'}
	fileFields            = map[protowire.Number]wire{1: 'b', 2: 'b'}
	digestFields          = map[protowire.Number]wire{1: 'b', 2: 'v', 3: 'b'}
	directoryFields       = map[protowire.Number]wire{1: 'b', 2: 'b'}
	unresolvedFields      = map[protowire.Number]wire{1: 'b', 2: 'b'}
	inputSetFields        = map[protowire.Number]wire{4: 'p', 5: 'p'}
	symlinkEntrySetFields = map[protowire.Number]wire{1: 'b', 2: 'p'}
	mapEntryFields        = map[protowire.Number]wire{1: 'b', 2: 'v'}
	// 7, legacy_external_runfiles, is 8.9.0's; 9.3.3 reserves it.
	runfilesTreeFields   = map[protowire.Number]wire{1: 'b', 2: 'v', 3: 'v', 4: 'v', 5: 'b', 6: 'b', 7: 'v'}
	outputFields         = map[protowire.Number]wire{4: 'b', 5: 'v'}
	symlinkActionFields  = map[protowire.Number]wire{1: 'b', 2: 'b', 3: 'b', 4: 'b'}
	propertyFields       = map[protowire.Number]wire{1: 'b', 2: 'b'}
	platformFields       = map[protowire.Number]wire{1: 'b'}
	spawnMetricsFields   = map[protowire.Number]wire{}
	spawnFields          = map[protowire.Number]wire{1: 'b', 2: 'b', 3: 'b', 4: 'v', 5: 'v', 6: 'b', 7: 'b', 8: 'b', 9: 'v', 10: 'b', 11: 'b', 12: 'v', 13: 'v', 14: 'v', 15: 'v', 16: 'b', 17: 'v', 18: 'b'}
	durationFields       = map[protowire.Number]wire{1: 'v', 2: 'v'}
	errWrongWireType     = errors.New("a field of another wire type than spawn.proto's")
	lastSpawnMetricField = protowire.Number(21) // SpawnMetrics.measured_memory_peak_bytes, 9.3.3's
)

func init() {
	for n := protowire.Number(1); n <= lastSpawnMetricField; n++ {
		spawnMetricsFields[n] = 'a'
	}
	spawnMetricsFields[1], spawnMetricsFields[8] = 'b', 'b'
}

// field is one field's value: v for a varint, b for a length-delimited field.
type field struct {
	typ protowire.Type
	v   uint64
	b   []byte
}

// fields calls fn for each field of msg that schema names, in order; it records each other
// field number as unknown, and fails on a known number of another wire type.
func (rd *reader) fields(name string, schema map[protowire.Number]wire, msg []byte, fn func(protowire.Number, field) error) error {
	for len(msg) > 0 {
		num, typ, n := protowire.ConsumeTag(msg)
		if n < 0 {
			return protowire.ParseError(n)
		}
		msg = msg[n:]
		var f field
		f.typ = typ
		switch typ {
		case protowire.VarintType:
			f.v, n = protowire.ConsumeVarint(msg)
		case protowire.BytesType:
			f.b, n = protowire.ConsumeBytes(msg)
		default:
			n = protowire.ConsumeFieldValue(num, typ, msg)
		}
		if n < 0 {
			return fmt.Errorf("%s field %d: %w", name, num, protowire.ParseError(n))
		}
		msg = msg[n:]
		want, ok := schema[num]
		if !ok {
			rd.unknown[fmt.Sprintf("%s field %d", name, num)] = true
			continue
		}
		switch {
		case want == 'v' && typ != protowire.VarintType,
			want == 'b' && typ != protowire.BytesType,
			want == 'p' && typ != protowire.VarintType && typ != protowire.BytesType:
			return fmt.Errorf("%s field %d: %w", name, num, errWrongWireType)
		}
		if err := fn(num, f); err != nil {
			return err
		}
	}
	return nil
}

// uint32s reads a repeated uint32 field, packed or not.
func uint32s(dst []uint32, f field) ([]uint32, error) {
	if f.typ == protowire.VarintType {
		return append(dst, uint32(f.v)), nil
	}
	b := f.b
	for len(b) > 0 {
		v, n := protowire.ConsumeVarint(b)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		dst = append(dst, uint32(v))
		b = b[n:]
	}
	return dst, nil
}

func (rd *reader) entry(log *Log, msg []byte) error {
	var id uint32
	var kind protowire.Number
	var payload []byte
	err := rd.fields("ExecLogEntry", execLogEntryFields, msg, func(num protowire.Number, f field) error {
		if num == 1 {
			id = uint32(f.v)
		} else {
			kind, payload = num, f.b
		}
		return nil
	})
	if err != nil {
		return err
	}
	var value any
	switch kind {
	case 2:
		if log.Invocation != nil {
			return errors.New("a second Invocation entry")
		}
		inv, err := rd.parseInvocation(payload)
		if err != nil {
			return err
		}
		rd.inv = inv
		log.Invocation = &inv
		return nil
	case 3:
		f, err := rd.parseFile("File", payload)
		if err != nil {
			return err
		}
		value = fileInput(f)
	case 4:
		d, err := rd.parseDirectory(payload)
		if err != nil {
			return err
		}
		value = d
	case 5:
		s := Input{Kind: InputSymlink}
		err := rd.fields("UnresolvedSymlink", unresolvedFields, payload, func(num protowire.Number, f field) error {
			if num == 1 {
				s.Path = string(f.b)
			} else {
				s.Target = string(f.b)
			}
			return nil
		})
		if err != nil {
			return err
		}
		value = fileInput(s)
	case 6:
		s, err := rd.parseInputSet(payload)
		if err != nil {
			return err
		}
		value = s
	case 7:
		s, err := rd.spawn(payload)
		if err != nil {
			return err
		}
		s.Entry = log.Entries
		log.Spawns = append(log.Spawns, s)
		return nil
	case 8:
		// A symlink action is no spawn, and the expanded log leaves it out too.
		return rd.fields("SymlinkAction", symlinkActionFields, payload, func(protowire.Number, field) error { return nil })
	case 9:
		s, err := rd.parseSymlinkEntrySet(payload)
		if err != nil {
			return err
		}
		value = s
	case 10:
		d, err := rd.runfilesTree(payload)
		if err != nil {
			return err
		}
		value = d
	default:
		// An unknown case's field number is in Unknown already; an entry may also have no case.
		rd.unknown["ExecLogEntry of no known case"] = true
		value = unknownEntry{}
	}
	if id == 0 {
		return nil
	}
	if _, ok := rd.entries[id]; ok {
		return fmt.Errorf("a second entry with ID %d", id)
	}
	rd.entries[id] = value
	return nil
}

func (rd *reader) parseInvocation(b []byte) (Invocation, error) {
	var inv Invocation
	err := rd.fields("Invocation", invocationFields, b, func(num protowire.Number, f field) error {
		switch num {
		case 1:
			inv.HashFunctionName = string(f.b)
		case 2:
			inv.WorkspaceRunfilesDirectory = string(f.b)
		case 3:
			inv.SiblingRepositoryLayout = f.v != 0
		case 4:
			inv.ID = string(f.b)
		}
		return nil
	})
	return inv, err
}

func (rd *reader) parseDigest(b []byte) (*Digest, error) {
	d := &Digest{}
	err := rd.fields("Digest", digestFields, b, func(num protowire.Number, f field) error {
		switch num {
		case 1:
			d.Hash = string(f.b)
		case 2:
			d.SizeBytes = int64(f.v)
		}
		return nil
	})
	return d, err
}

func (rd *reader) parseFile(name string, b []byte) (Input, error) {
	in := Input{Kind: InputFile}
	err := rd.fields(name, fileFields, b, func(num protowire.Number, f field) error {
		if num == 1 {
			in.Path = string(f.b)
			return nil
		}
		d, err := rd.parseDigest(f.b)
		in.Digest = d
		return err
	})
	return in, err
}

func (rd *reader) parseDirectory(b []byte) (dirInput, error) {
	var d dirInput
	var files [][]byte
	err := rd.fields("Directory", directoryFields, b, func(num protowire.Number, f field) error {
		if num == 1 {
			d.path = string(f.b)
		} else {
			files = append(files, f.b)
		}
		return nil
	})
	if err != nil {
		return d, err
	}
	d.records = []Input{{Kind: InputDirectory, Path: d.path}}
	for _, fb := range files {
		in, err := rd.parseFile("File", fb)
		if err != nil {
			return d, err
		}
		in.Path = d.path + "/" + in.Path
		d.files = append(d.files, in)
		d.records = append(d.records, in)
	}
	return d, nil
}

// parseInputSet reads an input set and checks each entry it refers to.
func (rd *reader) parseInputSet(b []byte) (inputSet, error) {
	var s inputSet
	err := rd.fields("InputSet", inputSetFields, b, func(num protowire.Number, f field) error {
		var err error
		if num == 5 {
			s.inputs, err = uint32s(s.inputs, f)
		} else {
			s.transitive, err = uint32s(s.transitive, f)
		}
		return err
	})
	if err != nil {
		return s, err
	}
	for _, id := range s.inputs {
		if err := rd.entries.checkInput(id); err != nil {
			return s, err
		}
	}
	for _, id := range s.transitive {
		if err := rd.entries.checkInputSet(id); err != nil {
			return s, err
		}
	}
	return s, nil
}

// parseSymlinkEntrySet reads a symlink entry set and checks each entry it refers to.
func (rd *reader) parseSymlinkEntrySet(b []byte) (symlinkEntrySet, error) {
	var s symlinkEntrySet
	err := rd.fields("SymlinkEntrySet", symlinkEntrySetFields, b, func(num protowire.Number, f field) error {
		if num == 2 {
			var err error
			s.transitive, err = uint32s(s.transitive, f)
			return err
		}
		var e symlinkEntry
		err := rd.fields("SymlinkEntrySet.DirectEntriesEntry", mapEntryFields, f.b, func(num protowire.Number, f field) error {
			if num == 1 {
				e.path = string(f.b)
			} else {
				e.id = uint32(f.v)
			}
			return nil
		})
		if err != nil {
			return err
		}
		// A map entry whose key came before keeps its place and takes the new value, as the
		// parsed map of protobuf-java does.
		if i := slices.IndexFunc(s.direct, func(d symlinkEntry) bool { return d.path == e.path }); i >= 0 {
			s.direct[i].id = e.id
		} else {
			s.direct = append(s.direct, e)
		}
		return nil
	})
	if err != nil {
		return s, err
	}
	for _, e := range s.direct {
		if e.id == 0 {
			continue
		}
		if err := rd.entries.checkInput(e.id); err != nil {
			return s, err
		}
	}
	for _, id := range s.transitive {
		if err := rd.entries.checkSymlinkEntrySet(id); err != nil {
			return s, err
		}
	}
	return s, nil
}

func (rd *reader) parseProperty(name string, b []byte) (Property, error) {
	var p Property
	err := rd.fields(name, propertyFields, b, func(num protowire.Number, f field) error {
		if num == 1 {
			p.Name = string(f.b)
		} else {
			p.Value = string(f.b)
		}
		return nil
	})
	return p, err
}

func (rd *reader) spawn(b []byte) (Spawn, error) {
	var s Spawn
	var inputSetID, toolSetID uint32
	var outputs []string
	var outputFiles []Input
	err := rd.fields("Spawn", spawnFields, b, func(num protowire.Number, f field) error {
		switch num {
		case 1:
			s.Args = append(s.Args, string(f.b))
		case 2:
			p, err := rd.parseProperty("EnvironmentVariable", f.b)
			s.Env = append(s.Env, p)
			return err
		case 3:
			return rd.fields("Platform", platformFields, f.b, func(_ protowire.Number, f field) error {
				p, err := rd.parseProperty("Platform.Property", f.b)
				s.Platform = append(s.Platform, p)
				return err
			})
		case 4:
			inputSetID = uint32(f.v)
		case 5:
			toolSetID = uint32(f.v)
		case 6:
			return rd.fields("Output", outputFields, f.b, func(num protowire.Number, f field) error {
				if num == 4 {
					outputs = append(outputs, string(f.b))
					return nil
				}
				id := uint32(f.v)
				if err := rd.entries.checkInput(id); err != nil {
					return err
				}
				in := rd.entries.input(id)
				if in != nil {
					outputs = append(outputs, inputPath(in))
					switch v := in.(type) {
					case fileInput:
						outputFiles = append(outputFiles, Input(v))
					case dirInput:
						outputFiles = append(outputFiles, v.files...)
					}
				}
				return nil
			})
		case 7:
			s.TargetLabel = string(f.b)
		case 8:
			s.Mnemonic = string(f.b)
		case 9:
			s.ExitCode = int32(f.v)
		case 10:
			s.Status = string(f.b)
		case 11:
			s.Runner = string(f.b)
		case 12:
			s.CacheHit = f.v != 0
		case 13:
			s.Remotable = f.v != 0
		case 14:
			s.Cacheable = f.v != 0
		case 15:
			s.RemoteCacheable = f.v != 0
		case 16:
			d, err := rd.parseDigest(f.b)
			s.Digest = d
			return err
		case 17:
			s.TimeoutMillis = int64(f.v)
		case 18:
			return rd.fields("SpawnMetrics", spawnMetricsFields, f.b, func(num protowire.Number, f field) error {
				if num != 1 && num != 8 {
					return nil
				}
				d, err := rd.duration(f.b)
				if err != nil {
					return err
				}
				if num == 1 {
					s.totalTime, s.hasTotalTime = d, true
				} else {
					s.executionWallTime, s.hasExecutionWallTime = d, true
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return s, err
	}
	for _, id := range []uint32{inputSetID, toolSetID} {
		if id == 0 {
			continue
		}
		if err := rd.entries.checkInputSet(id); err != nil {
			return s, err
		}
	}
	s.inputSet, s.toolSet = inputSetID, toolSetID
	slices.Sort(outputs)
	s.Outputs = slices.Compact(outputs)
	slices.SortFunc(outputFiles, compareInputs)
	s.OutputFiles = slices.CompactFunc(outputFiles, func(a, b Input) bool { return compareInputs(a, b) == 0 })
	return s, nil
}

func (rd *reader) duration(b []byte) (time.Duration, error) {
	var seconds int64
	var nanos int32
	err := rd.fields("Duration", durationFields, b, func(num protowire.Number, f field) error {
		if num == 1 {
			seconds = int64(f.v)
		} else {
			nanos = int32(f.v)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	const maxDuration = int64(1<<63 - 1)
	if seconds < 0 || nanos < 0 || nanos >= 1e9 || seconds > (maxDuration-int64(nanos))/1e9 {
		return 0, errors.New("SpawnMetrics duration is negative, invalid, or exceeds time.Duration")
	}
	return time.Duration(seconds)*time.Second + time.Duration(nanos), nil
}

// Inputs are the spawn's typed inputs, sorted by path, then kind, then value: its input set
// expanded (the package documentation says how), each file or symlink also in its tool set
// marked IsTool. The spawn is one of the log's.
func (l *Log) Inputs(s *Spawn) []Input {
	inputs := map[recordKey]Input{}
	l.entries.visitInputSet(s.inputSet, func(in Input) { inputs[keyOf(in)] = in }, nil)
	tools := map[string]bool{}
	l.entries.visitInputSet(s.toolSet, func(in Input) {
		if in.Kind == InputFile || in.Kind == InputSymlink {
			tools[in.Path] = true
		}
	}, nil)
	out := make([]Input, 0, len(inputs))
	for _, in := range inputs {
		in.IsTool = (in.Kind == InputFile || in.Kind == InputSymlink) && tools[in.Path]
		out = append(out, in)
	}
	slices.SortFunc(out, compareInputs)
	return out
}

// recordKey keeps one file, symlink or directory per path (kind empty), and one mapping per kind
// and path.
type recordKey struct {
	kind InputKind
	path string
}

func keyOf(in Input) recordKey {
	if in.Kind.materialized() {
		return recordKey{path: in.Path}
	}
	return recordKey{kind: in.Kind, path: in.Path}
}

// value is a typed input's value in the key (the package documentation).
func (in Input) value() string {
	switch in.Kind {
	case InputFile:
		if in.Digest == nil {
			return EmptySHA256
		}
		return in.Digest.Hash
	case InputDirectory, InputRunfilesTree:
		return ""
	}
	return in.Target
}

func compareInputs(a, b Input) int {
	return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.sortValue(), b.sortValue()))
}

// sortValue is value, with a file's omitted digest kept apart from the empty file's own.
func (in Input) sortValue() string {
	if in.Kind == InputFile && in.Digest == nil {
		return ""
	}
	return in.value()
}

func inputPath(in any) string {
	switch v := in.(type) {
	case fileInput:
		return v.Path
	case dirInput:
		return v.path
	}
	return ""
}

// postorder calls direct for each set of the nested set id (none for 0) in SpawnLogReconstructor's
// postorder: a set's transitive sets, which transitive answers, left to right, before the set
// itself. A set that two sets name before its first turn comes to direct twice, so a caller keeps
// its own record of the entries it took.
func postorder(id uint32, transitive func(set uint32) []uint32, direct func(set uint32)) {
	if id == 0 {
		return
	}
	stack := []uint32{id}
	expanded := map[uint32]bool{}
	for len(stack) > 0 {
		current := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if expanded[current] {
			direct(current)
			continue
		}
		expanded[current] = true
		stack = append(stack, current)
		t := transitive(current)
		for i := len(t) - 1; i >= 0; i-- {
			if !expanded[t[i]] {
				stack = append(stack, t[i])
			}
		}
	}
}

// visitInputSet calls visit for each typed input of the set and visitInput (when not nil) for
// each input entry, in SpawnLogReconstructor's postorder: transitive sets before direct entries,
// each left to right, each input once.
func (e entries) visitInputSet(id uint32, visit func(Input), visitInput func(any)) {
	// An entry of no known case stands for an empty set.
	set := func(id uint32) inputSet {
		s, _ := e[id].(inputSet)
		return s
	}
	seen := map[uint32]bool{}
	postorder(id, func(id uint32) []uint32 { return set(id).transitive }, func(id uint32) {
		for _, inputID := range set(id).inputs {
			if seen[inputID] {
				continue
			}
			seen[inputID] = true
			in := e.input(inputID)
			if in == nil {
				continue
			}
			if visitInput != nil {
				visitInput(in)
			}
			switch v := in.(type) {
			case fileInput:
				visit(Input(v))
			case dirInput:
				for _, r := range v.records {
					visit(r)
				}
			}
		}
	})
}

// orderedInputs is a map from key to typed input that keeps its first insertion order, as a Java
// LinkedHashMap does.
type orderedInputs struct {
	index  map[string]int
	inputs []Input
}

func (o *orderedInputs) put(key string, in Input) {
	if o.index == nil {
		o.index = map[string]int{}
	}
	if i, ok := o.index[key]; ok {
		o.inputs[i] = in
		return
	}
	o.index[key] = len(o.inputs)
	o.inputs = append(o.inputs, in)
}

// atRunfilesPath places an input at a runfiles path and keeps its original exec path.
func (in Input) atRunfilesPath(path string) Input {
	if in.Source == "" {
		in.Source = in.Path
	}
	in.Path = path
	return in
}

// runfilesTree reconstructs a runfiles tree as SpawnLogReconstructor.reconstructRunfilesDir does,
// later sources overriding earlier ones: symlinks, artifacts at their canonical locations, empty
// files, root symlinks, the repo mapping manifest, and <workspace>/.runfile where the tree would
// have no workspace directory otherwise; and it keeps the tree's mappings beside its files.
func (rd *reader) runfilesTree(b []byte) (dirInput, error) {
	var tree struct {
		path                       string
		inputSetID                 uint32
		symlinksID, rootSymlinksID uint32
		emptyFiles                 []string
		repoMapping                *Input
		legacyExternal             bool
	}
	err := rd.fields("RunfilesTree", runfilesTreeFields, b, func(num protowire.Number, f field) error {
		switch num {
		case 1:
			tree.path = string(f.b)
		case 2:
			tree.inputSetID = uint32(f.v)
		case 3:
			tree.symlinksID = uint32(f.v)
		case 4:
			tree.rootSymlinksID = uint32(f.v)
		case 5:
			tree.emptyFiles = append(tree.emptyFiles, string(f.b))
		case 6:
			in, err := rd.parseFile("RunfilesTree.File", f.b)
			tree.repoMapping = &in
			return err
		case 7:
			tree.legacyExternal = f.v != 0
		}
		return nil
	})
	if err != nil {
		return dirInput{}, err
	}
	if rd.inv.SiblingRepositoryLayout {
		return dirInput{}, errors.New("a runfiles tree of a log with --experimental_sibling_repository_layout, which this reader does not expand")
	}
	// The walks below meet no missing entry once the tree's own references are checked.
	if tree.symlinksID != 0 {
		if err := rd.entries.checkSymlinkEntrySet(tree.symlinksID); err != nil {
			return dirInput{}, err
		}
	}
	if tree.inputSetID != 0 {
		if err := rd.entries.checkInputSet(tree.inputSetID); err != nil {
			return dirInput{}, err
		}
	}
	ws := rd.inv.WorkspaceRunfilesDirectory
	var runfiles, mappings orderedInputs
	hasWorkspaceDir := tree.legacyExternal
	addSymlinks := func(root bool) {
		kind, id := InputRunfilesSymlink, tree.symlinksID
		if root {
			kind, id = InputRunfilesRootSymlink, tree.rootSymlinksID
		}
		rd.visitSymlinkEntries(tree.path, tree.legacyExternal, root, id, func(rel, target string, files []Input) {
			if strings.HasPrefix(rel, ws+"/") {
				hasWorkspaceDir = true
			}
			for _, f := range files {
				runfiles.put(f.Path, f)
			}
			path := tree.path + "/" + rel
			mappings.put(string(kind)+"\x00"+path, Input{Kind: kind, Path: path, Target: target})
		})
	}
	addSymlinks(false)
	var artifacts []Input
	var pathErr error
	rd.entries.visitInputSet(tree.inputSetID, func(in Input) {
		if in.Kind.materialized() {
			artifacts = append(artifacts, in)
		}
	}, func(in any) {
		repo, _, ok := runfilesPathOf(inputPath(in))
		if !ok {
			pathErr = fmt.Errorf("the runfiles input %q has no runfiles path", inputPath(in))
		}
		if repo == "" {
			hasWorkspaceDir = true
		}
	})
	if pathErr != nil {
		return dirInput{}, pathErr
	}
	for _, a := range artifacts {
		repo, path, ok := runfilesPathOf(a.Path)
		if !ok {
			return dirInput{}, fmt.Errorf("the runfiles input %q has no runfiles path", a.Path)
		}
		var rels []string
		if repo == "" {
			rels = []string{ws + "/" + path}
		} else {
			rels = []string{repo + "/" + path}
			if tree.legacyExternal {
				rels = append(rels, ws+"/external/"+repo+"/"+path)
			}
		}
		for _, rel := range rels {
			placed := a.atRunfilesPath(tree.path + "/" + rel)
			runfiles.put(placed.Path, placed)
			mappings.put(string(InputRunfilesArtifact)+"\x00"+placed.Path, Input{Kind: InputRunfilesArtifact, Path: placed.Path, Target: a.Path})
		}
	}
	for _, empty := range tree.emptyFiles {
		var p string
		if rest, ok := strings.CutPrefix(empty, "../"); ok {
			p = tree.path + "/" + rest
		} else {
			p = tree.path + "/" + ws + "/" + empty
		}
		runfiles.put(p, Input{Kind: InputFile, Path: p})
	}
	if tree.rootSymlinksID != 0 {
		if err := rd.entries.checkSymlinkEntrySet(tree.rootSymlinksID); err != nil {
			return dirInput{}, err
		}
	}
	addSymlinks(true)
	if tree.repoMapping != nil {
		// SpawnLogReconstructor keys this one by the bare name "_repo_mapping", not by its path.
		runfiles.put("_repo_mapping", tree.repoMapping.atRunfilesPath(tree.path+"/_repo_mapping"))
	}
	if !tree.legacyExternal && !hasWorkspaceDir {
		p := tree.path + "/" + ws + "/.runfile"
		runfiles.put(p, Input{Kind: InputFile, Path: p})
	}
	records := append([]Input{{Kind: InputRunfilesTree, Path: tree.path}}, mappings.inputs...)
	records = append(records, runfiles.inputs...)
	return dirInput{path: tree.path, files: runfiles.inputs, records: records}, nil
}

// The runfiles path of an exec path, SpawnLogReconstructor's patterns for the default layout.
var (
	generatedRunfilesPath = regexp.MustCompile(`^(?:bazel|blaze)-out/[^/]+/[^/]+/(?:external/([^/]+)/)?(.+)$`)
	sourceRunfilesPath    = regexp.MustCompile(`^(?:external/([^/]+)/)?(.+)$`)
)

// runfilesPathOf returns the repository ("" for the main one) and the repository-relative path
// of an exec path.
func runfilesPathOf(execPath string) (repo, path string, ok bool) {
	m := generatedRunfilesPath.FindStringSubmatch(execPath)
	if m == nil {
		m = sourceRunfilesPath.FindStringSubmatch(execPath)
	}
	if m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// visitSymlinkEntries calls fn with the tree-relative path, the target's exec path ("" for none)
// and the materialized inputs of each entry of the symlink entry set id, the tree's symlinks (or,
// with root, its root symlinks), in postorder, as SpawnLogReconstructor does.
func (rd *reader) visitSymlinkEntries(treePath string, legacyExternal, root bool, id uint32, fn func(rel, target string, files []Input)) {
	ws := rd.inv.WorkspaceRunfilesDirectory
	// An entry of no known case stands for an empty set.
	set := func(id uint32) symlinkEntrySet {
		s, _ := rd.entries[id].(symlinkEntrySet)
		return s
	}
	postorder(id, func(id uint32) []uint32 { return set(id).transitive }, func(id uint32) {
		for _, e := range set(id).direct {
			var rel string
			switch rest, ok := strings.CutPrefix(e.path, "../"); {
			case root:
				rel = e.path
			case ok:
				rel = rest
			default:
				rel = ws + "/" + e.path
			}
			target, files := rd.entries.symlinkTarget(treePath+"/"+rel, e.id)
			fn(rel, target, files)
			if legacyExternal && !root && !strings.HasPrefix(rel, ws+"/") {
				legacy := ws + "/external/" + rel
				target, files := rd.entries.symlinkTarget(treePath+"/"+legacy, e.id)
				fn(legacy, target, files)
			}
		}
	})
}

// symlinkTarget is a runfiles symlink's target exec path and its materialized inputs at its path:
// an empty file for no target, the target file or symlink, or the target directory and each of
// its files under the symlink's path; nothing for a target of no known case.
func (e entries) symlinkTarget(path string, id uint32) (string, []Input) {
	if id == 0 {
		return "", []Input{{Kind: InputFile, Path: path}}
	}
	switch v := e.input(id).(type) {
	case fileInput:
		f := Input(v).atRunfilesPath(path)
		return v.Path, []Input{f}
	case dirInput:
		files := []Input{{Kind: InputDirectory, Path: path, Source: v.path}}
		for _, f := range v.files {
			files = append(files, f.atRunfilesPath(path+f.Path[len(v.path):]))
		}
		return v.path, files
	}
	return "", nil
}

// TestSpawns returns the target's own test spawns, in log order: its TestRunner spawns that do not
// generate test.xml (IsTestXMLGeneration).
func (l *Log) TestSpawns(label string) []*Spawn {
	var spawns []*Spawn
	for i := range l.Spawns {
		if s := &l.Spawns[i]; s.Mnemonic == TestRunnerMnemonic && s.TargetLabel == label && !s.IsTestXMLGeneration() {
			spawns = append(spawns, s)
		}
	}
	return spawns
}

// IsTestXMLGeneration says the spawn is the second TestRunner spawn Bazel runs for a test that
// wrote no test.xml of its own (EXPERIMENTAL_SPLIT_XML_GENERATION): it runs
// @bazel_tools//tools/test:generate-xml.sh on the test's test.log, and test.xml is its one output.
func (s *Spawn) IsTestXMLGeneration() bool {
	return s.Mnemonic == TestRunnerMnemonic && len(s.Args) > 0 && strings.HasSuffix(s.Args[0], "/tools/test/generate-xml.sh") &&
		len(s.Outputs) == 1 && strings.HasSuffix(s.Outputs[0], "/test.xml")
}

// KeyParts are the four sections the input key encodes.
type KeyParts struct {
	Args     []string
	Env      []Property
	Platform []Property
	// Inputs are read for their Kind, Path, Digest (a file's; nil is the empty file's) and Target.
	Inputs []Input
}

// KeyParts returns the spawn's arguments, environment, platform and typed inputs (Inputs).
func (l *Log) KeyParts(s *Spawn) KeyParts {
	return KeyParts{Args: s.Args, Env: s.Env, Platform: s.Platform, Inputs: l.Inputs(s)}
}

// InputKey is the spawn's input key. The log's digests must be SHA-256, and the log must hold
// nothing the reader does not know.
func (l *Log) InputKey(s *Spawn) (string, error) {
	if err := l.KeyError(); err != nil {
		return "", err
	}
	return InputKey(l.KeyParts(s))
}

// KeyError reports why the log cannot supply input keys, before expanding any spawn's inputs.
// Individual inputs must also satisfy InputKeyBytes.
func (l *Log) KeyError() error {
	if len(l.Unknown) > 0 {
		return fmt.Errorf("the log holds what spawn.proto of Bazel 8.9.0 and 9.3.3 does not name (%s), so no spawn of it has a key", strings.Join(l.Unknown, ", "))
	}
	if l.Invocation == nil {
		return errors.New("the log has no Invocation entry, so its digest function is unknown")
	}
	if l.Invocation.HashFunctionName != "SHA-256" {
		return fmt.Errorf("the log's digests are %s, and the input key takes SHA-256", l.Invocation.HashFunctionName)
	}
	return nil
}

// InputRecord is one canonical input's kind, path and encoded value.
type InputRecord struct {
	Kind        InputKind
	Path, Value string
}

// KeyRecords holds the canonical key's records in encoded order. Env values are SHA-256
// digests, not raw environment values. Input records hold kind, path and value.
type KeyRecords struct {
	Args          []string
	Env, Platform []Property
	Inputs        []InputRecord
}

// Records builds the sorted records shared by key encoding and diagnostics. It hashes environment
// values before returning them. Args retains the spawn's order and shares its slice.
func (p KeyParts) Records() (KeyRecords, error) {
	r := KeyRecords{
		Args: p.Args, Env: make([]Property, 0, len(p.Env)),
		Platform: make([]Property, 0, len(p.Platform)), Inputs: make([]InputRecord, 0, len(p.Inputs)),
	}
	for _, e := range p.Env {
		sum := sha256.Sum256([]byte(e.Value))
		r.Env = append(r.Env, Property{Name: e.Name, Value: hex.EncodeToString(sum[:])})
	}
	r.Platform = append(r.Platform, p.Platform...)
	for _, section := range [][]Property{r.Env, r.Platform} {
		slices.SortFunc(section, func(a, b Property) int {
			return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Value, b.Value))
		})
	}
	for _, in := range p.Inputs {
		value := in.value()
		switch in.Kind {
		case InputFile:
			if !IsSHA256Hex(value) {
				return KeyRecords{}, fmt.Errorf("input %q: digest %q is not lower-case hex SHA-256", in.Path, value)
			}
		case InputDirectory, InputSymlink, InputRunfilesTree, InputRunfilesArtifact, InputRunfilesSymlink, InputRunfilesRootSymlink:
		default:
			return KeyRecords{}, fmt.Errorf("input %q: the kind %q is none the input key names", in.Path, in.Kind)
		}
		r.Inputs = append(r.Inputs, InputRecord{Kind: in.Kind, Path: in.Path, Value: value})
	}
	slices.SortFunc(r.Inputs, func(a, b InputRecord) int {
		return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Value, b.Value))
	})
	return r, nil
}

// InputKeyBytes returns the bytes the input key hashes (legion-input-key/v1, in the package
// documentation). A file digest that is not lower-case hex SHA-256 and an input of no kind the
// package names are errors.
func InputKeyBytes(p KeyParts) ([]byte, error) {
	r, err := p.Records()
	if err != nil {
		return nil, err
	}
	var b []byte
	putString := func(s string) {
		b = binary.BigEndian.AppendUint64(b, uint64(len(s)))
		b = append(b, s...)
	}
	putCount := func(n int) { b = binary.BigEndian.AppendUint64(b, uint64(n)) }
	putString(KeyTag)
	putCount(len(r.Args))
	for _, arg := range r.Args {
		putString(arg)
	}
	for _, section := range [][]Property{r.Env, r.Platform} {
		putCount(len(section))
		for _, prop := range section {
			putString(prop.Name)
			putString(prop.Value)
		}
	}
	putCount(len(r.Inputs))
	for _, in := range r.Inputs {
		putString(string(in.Kind))
		putString(in.Path)
		putString(in.Value)
	}
	return b, nil
}

// InputKey is the lower-case hex SHA-256 of InputKeyBytes.
func InputKey(p KeyParts) (string, error) {
	b, err := InputKeyBytes(p)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// IsSHA256Hex says s is a SHA-256 digest in lower-case hex.
func IsSHA256Hex(s string) bool {
	if len(s) != 2*sha256.Size {
		return false
	}
	for _, c := range []byte(s) {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
