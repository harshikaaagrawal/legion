package bucket

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// The action-cache entry is the Remote Execution API's ActionResult, read and written with
// google.golang.org/protobuf/encoding/protowire against the field numbers of
// build/bazel/remote/execution/v2/remote_execution.proto
// (https://github.com/bazelbuild/remote-apis/blob/main/build/bazel/remote/execution/v2/remote_execution.proto),
// with no generated code, as tools/bazelci/execlog reads Bazel's own spawn.proto. A field the
// reader does not name is skipped: the upload writes an entry's bytes as the artifact holds them,
// and only the fields below name a blob. A field it names with another wire type is an error.

// Digest is the Remote Execution API's Digest: the lower-case hex SHA-256 of a blob and its size,
// the compact log's digest of a file.
type Digest = execlog.Digest

// OutputFile is an output file of an ActionResult: its path, relative to the action's working
// directory, and the digest of its bytes.
type OutputFile struct {
	Path   string
	Digest Digest
	// Inline says the entry holds the file's bytes itself (contents), so no blob is needed for it.
	Inline bool
}

// OutputDirectory is an output directory of an ActionResult: its path and the digest of the Tree
// message that holds its whole content, and the digest of its root Directory where the entry
// names one.
type OutputDirectory struct {
	Path       string
	TreeDigest Digest
	RootDigest *Digest
}

// ActionResult is what an action-cache entry holds, as far as the upload reads it.
type ActionResult struct {
	ExitCode    int32
	Files       []OutputFile
	Directories []OutputDirectory
	// Symlinks are the paths of output symlinks (output_symlinks and the deprecated
	// output_file_symlinks and output_directory_symlinks); a symlink names no blob.
	Symlinks     []string
	StdoutDigest *Digest
	StderrDigest *Digest
}

// Paths are the paths of every output the entry names: its files, directories and symlinks.
func (a *ActionResult) Paths() []string {
	paths := make([]string, 0, len(a.Files)+len(a.Directories)+len(a.Symlinks))
	for _, f := range a.Files {
		paths = append(paths, f.Path)
	}
	for _, d := range a.Directories {
		paths = append(paths, d.Path)
	}
	return append(paths, a.Symlinks...)
}

// The field numbers of remote_execution.proto that the reader reads.
const (
	digestHash protowire.Number = 1
	digestSize protowire.Number = 2

	resultOutputFiles             protowire.Number = 2
	resultOutputDirectories       protowire.Number = 3
	resultExitCode                protowire.Number = 4
	resultStdoutDigest            protowire.Number = 6
	resultStderrDigest            protowire.Number = 8
	resultOutputFileSymlinks      protowire.Number = 10
	resultOutputDirectorySymlinks protowire.Number = 11
	resultOutputSymlinks          protowire.Number = 12

	outputFilePath     protowire.Number = 1
	outputFileDigest   protowire.Number = 2
	outputFileContents protowire.Number = 5

	outputDirectoryPath       protowire.Number = 1
	outputDirectoryTreeDigest protowire.Number = 3
	outputDirectoryRootDigest protowire.Number = 5

	outputSymlinkPath protowire.Number = 1

	treeRoot     protowire.Number = 1
	treeChildren protowire.Number = 2

	directoryFiles protowire.Number = 1

	fileNodeDigest protowire.Number = 2
)

// field is one field of a message: its bytes for a length-delimited field, its value for a varint.
type field struct {
	typ    protowire.Type
	bytes  []byte
	varint uint64
}

// fields calls fn with each field of msg whose number wants names, after checking that its wire
// type is the one wants gives it; every other field is skipped.
func fields(name string, msg []byte, wants map[protowire.Number]protowire.Type, fn func(protowire.Number, field) error) error {
	for len(msg) > 0 {
		num, typ, n := protowire.ConsumeTag(msg)
		if n < 0 {
			return fmt.Errorf("%s: %w", name, protowire.ParseError(n))
		}
		msg = msg[n:]
		f := field{typ: typ}
		switch typ {
		case protowire.BytesType:
			f.bytes, n = protowire.ConsumeBytes(msg)
		case protowire.VarintType:
			f.varint, n = protowire.ConsumeVarint(msg)
		default:
			n = protowire.ConsumeFieldValue(num, typ, msg)
		}
		if n < 0 {
			return fmt.Errorf("%s field %d: %w", name, num, protowire.ParseError(n))
		}
		msg = msg[n:]
		want, ok := wants[num]
		if !ok {
			continue
		}
		if typ != want {
			return fmt.Errorf("%s field %d has wire type %d, and remote_execution.proto gives it %d", name, num, typ, want)
		}
		if err := fn(num, f); err != nil {
			return err
		}
	}
	return nil
}

func parseDigest(name string, b []byte) (Digest, error) {
	var d Digest
	err := fields(name, b, map[protowire.Number]protowire.Type{digestHash: protowire.BytesType, digestSize: protowire.VarintType}, func(num protowire.Number, f field) error {
		if num == digestHash {
			d.Hash = string(f.bytes)
		} else {
			d.SizeBytes = int64(f.varint)
		}
		return nil
	})
	if err != nil {
		return Digest{}, err
	}
	if !execlog.IsSHA256Hex(d.Hash) || d.SizeBytes < 0 {
		return Digest{}, fmt.Errorf("%s: %q/%d is no SHA-256 digest", name, d.Hash, d.SizeBytes)
	}
	return d, nil
}

// ParseActionResult reads an action-cache entry.
func ParseActionResult(b []byte) (*ActionResult, error) {
	a := &ActionResult{}
	wants := map[protowire.Number]protowire.Type{
		resultOutputFiles: protowire.BytesType, resultOutputDirectories: protowire.BytesType, resultExitCode: protowire.VarintType,
		resultStdoutDigest: protowire.BytesType, resultStderrDigest: protowire.BytesType, resultOutputFileSymlinks: protowire.BytesType,
		resultOutputDirectorySymlinks: protowire.BytesType, resultOutputSymlinks: protowire.BytesType,
	}
	err := fields("ActionResult", b, wants, func(num protowire.Number, f field) error {
		switch num {
		case resultExitCode:
			a.ExitCode = int32(f.varint)
		case resultOutputFiles:
			file, err := parseOutputFile(f.bytes)
			a.Files = append(a.Files, file)
			return err
		case resultOutputDirectories:
			dir, err := parseOutputDirectory(f.bytes)
			a.Directories = append(a.Directories, dir)
			return err
		case resultOutputSymlinks, resultOutputFileSymlinks, resultOutputDirectorySymlinks:
			path, err := parseOutputSymlink(f.bytes)
			a.Symlinks = append(a.Symlinks, path)
			return err
		case resultStdoutDigest, resultStderrDigest:
			d, err := parseDigest("ActionResult's std digest", f.bytes)
			if num == resultStdoutDigest {
				a.StdoutDigest = &d
			} else {
				a.StderrDigest = &d
			}
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return a, nil
}

func parseOutputFile(b []byte) (OutputFile, error) {
	var file OutputFile
	var digest bool
	wants := map[protowire.Number]protowire.Type{outputFilePath: protowire.BytesType, outputFileDigest: protowire.BytesType, outputFileContents: protowire.BytesType}
	err := fields("OutputFile", b, wants, func(num protowire.Number, f field) error {
		var err error
		switch num {
		case outputFilePath:
			file.Path = string(f.bytes)
		case outputFileDigest:
			file.Digest, err = parseDigest("OutputFile.digest", f.bytes)
			digest = true
		case outputFileContents:
			file.Inline = true
		}
		return err
	})
	if err == nil && (file.Path == "" || !digest) {
		err = fmt.Errorf("OutputFile %q has no path or no digest", file.Path)
	}
	return file, err
}

func parseOutputDirectory(b []byte) (OutputDirectory, error) {
	var dir OutputDirectory
	var tree bool
	wants := map[protowire.Number]protowire.Type{outputDirectoryPath: protowire.BytesType, outputDirectoryTreeDigest: protowire.BytesType, outputDirectoryRootDigest: protowire.BytesType}
	err := fields("OutputDirectory", b, wants, func(num protowire.Number, f field) error {
		var err error
		switch num {
		case outputDirectoryPath:
			dir.Path = string(f.bytes)
		case outputDirectoryTreeDigest:
			dir.TreeDigest, err = parseDigest("OutputDirectory.tree_digest", f.bytes)
			tree = true
		case outputDirectoryRootDigest:
			var root Digest
			root, err = parseDigest("OutputDirectory.root_directory_digest", f.bytes)
			dir.RootDigest = &root
		}
		return err
	})
	if err == nil && (dir.Path == "" || !tree) {
		err = fmt.Errorf("OutputDirectory %q has no path or no tree digest", dir.Path)
	}
	return dir, err
}

func parseOutputSymlink(b []byte) (string, error) {
	var path string
	err := fields("OutputSymlink", b, map[protowire.Number]protowire.Type{outputSymlinkPath: protowire.BytesType}, func(_ protowire.Number, f field) error {
		path = string(f.bytes)
		return nil
	})
	if err == nil && path == "" {
		err = errors.New("OutputSymlink has no path")
	}
	return path, err
}

// TreeFiles reads a Tree message (an output directory's root Directory and every Directory below
// it) and returns the digest of each file in it.
func TreeFiles(b []byte) ([]Digest, error) {
	var files []Digest
	directory := func(b []byte) error {
		return fields("Directory", b, map[protowire.Number]protowire.Type{directoryFiles: protowire.BytesType}, func(_ protowire.Number, f field) error {
			var found bool
			err := fields("FileNode", f.bytes, map[protowire.Number]protowire.Type{fileNodeDigest: protowire.BytesType}, func(_ protowire.Number, f field) error {
				d, err := parseDigest("FileNode.digest", f.bytes)
				files = append(files, d)
				found = true
				return err
			})
			if err == nil && !found {
				err = errors.New("a FileNode of the Tree has no digest")
			}
			return err
		})
	}
	err := fields("Tree", b, map[protowire.Number]protowire.Type{treeRoot: protowire.BytesType, treeChildren: protowire.BytesType}, func(_ protowire.Number, f field) error {
		return directory(f.bytes)
	})
	if err != nil {
		return nil, err
	}
	return files, nil
}

// FailureEntry is the action-cache entry the upload writes for a failed digest: an ActionResult
// with the failure's exit code and no output. Bazel takes a cached result with a non-zero exit
// code as a miss, so the target runs again, and a reader of the entry (the daily comparison) reads
// it as a failure. An exit code of 0 (a Playwright row that failed and passed on its retry inside
// a target that exited 0) is written as 1, so the entry never reads as a pass.
func FailureEntry(exitCode int32) []byte {
	if exitCode == 0 {
		exitCode = 1
	}
	b := protowire.AppendTag(nil, resultExitCode, protowire.VarintType)
	return protowire.AppendVarint(b, uint64(int64(exitCode)))
}
