package main

import (
	"archive/zip"
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestIsLocalClassifiesCauses(t *testing.T) {
	if isLocal(nil) || isLocal(zip.ErrFormat) {
		t.Fatal("success and ZIP format errors are not environment failures")
	}
	for _, c := range []struct {
		cause error
		local bool
	}{
		{syscall.ENOSPC, true}, {syscall.EDQUOT, true}, {syscall.EIO, true},
		{syscall.EROFS, true}, {syscall.EMFILE, true}, {syscall.ENFILE, true},
		{syscall.ENOMEM, true}, {syscall.EACCES, true}, {syscall.EPERM, true},
		{syscall.ENOTDIR, false}, {syscall.ENAMETOOLONG, false}, {syscall.EINVAL, false},
		{syscall.EEXIST, false}, {syscall.ELOOP, false}, {syscall.ENOENT, false},
		{syscall.EISDIR, false}, {errors.New("negative offset"), false},
	} {
		t.Run(c.cause.Error(), func(t *testing.T) {
			pathErr := &fs.PathError{Op: "read", Path: "artifact", Err: c.cause}
			for _, err := range []error{
				c.cause,
				fmt.Errorf("reading artifact: %w", pathErr),
				errors.Join(zip.ErrChecksum, fmt.Errorf("closing artifact: %w", pathErr)),
				errors.Join(&fs.PathError{Op: "open", Path: "member", Err: syscall.ENOTDIR}, pathErr),
			} {
				if got := isLocal(err); got != c.local {
					t.Errorf("classifying %v gave local %v, want %v", err, got, c.local)
				}
			}
		})
	}
}

// The reader's content error and the output's environment error must both survive extraction.
func TestExtractPreservesWriteAndCloseErrors(t *testing.T) {
	for _, c := range []struct {
		name               string
		checksum           uint32
		writeErr, closeErr error
	}{
		{name: "write", checksum: crc32.ChecksumIEEE([]byte("bytes")), writeErr: syscall.ENOSPC},
		{name: "close", checksum: crc32.ChecksumIEEE([]byte("bytes")), closeErr: syscall.EIO},
		{name: "checksum and close", checksum: 1, closeErr: syscall.EDQUOT},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := filepath.Join(t.TempDir(), "archive.zip")
			if err := os.WriteFile(src, memberArchive(t, []string{"file"}, c.checksum, false), 0o644); err != nil {
				t.Fatal(err)
			}
			create := createArtifactFile
			t.Cleanup(func() { createArtifactFile = create })
			createArtifactFile = func(dst string) (io.WriteCloser, error) {
				out, err := create(dst)
				return failedOutput{WriteCloser: out, writeErr: c.writeErr, closeErr: c.closeErr}, err
			}
			_, err := extractArchive(src, t.TempDir(), maxResultsFiles, extraction{maxBytes: maxResultsBytes, maxFiles: maxResultsFiles})
			if !isLocal(err) {
				t.Fatalf("extract returned %v, want an environment failure", err)
			}
			for _, want := range []error{c.writeErr, c.closeErr} {
				if want != nil && !errors.Is(err, want) {
					t.Errorf("extract lost %v: %v", want, err)
				}
			}
			if c.checksum == 1 && !errors.Is(err, zip.ErrChecksum) {
				t.Errorf("extract lost the checksum refusal: %v", err)
			}
		})
	}
}

type failedOutput struct {
	io.WriteCloser
	writeErr, closeErr error
}

func (w failedOutput) Write(p []byte) (int, error) {
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return w.WriteCloser.Write(p)
}

func (w failedOutput) Close() error {
	return errors.Join(w.WriteCloser.Close(), w.closeErr)
}

// Archive-controlled paths and offsets must not become retriable environment failures.
func TestExtractKeepsArchiveRefusals(t *testing.T) {
	for _, c := range []struct {
		name           string
		names          []string
		checksum       uint32
		negativeOffset bool
		want           error
	}{
		{name: "format", want: zip.ErrFormat},
		{name: "checksum", names: []string{"file"}, checksum: 1, want: zip.ErrChecksum},
		{name: "duplicate", names: []string{"file", "file"}},
		{name: "path", names: []string{"../escape"}},
		{name: "parent file", names: []string{"x", "x/y"}},
		{name: "child file first", names: []string{"x/y", "x"}},
		{name: "payload parent file", names: []string{"bazel-new/ac/ab", "bazel-new/ac/ab/h"}},
		{name: "long component", names: []string{strings.Repeat("x", 300)}},
		{name: "nul", names: []string{"x\x00y"}},
		{name: "negative zip64 offset", names: []string{"file"}, negativeOffset: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			checksum := c.checksum
			if checksum == 0 {
				checksum = crc32.ChecksumIEEE([]byte("bytes"))
			}
			src := filepath.Join(t.TempDir(), "archive.zip")
			if err := os.WriteFile(src, memberArchive(t, c.names, checksum, c.negativeOffset), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := extractArchive(src, t.TempDir(), maxResultsFiles, extraction{maxBytes: maxResultsBytes, maxFiles: maxResultsFiles})
			if err == nil || isLocal(err) {
				t.Fatalf("extract returned %v, want a content refusal", err)
			}
			if c.want != nil && !errors.Is(err, c.want) {
				t.Errorf("extract returned %v, want %v", err, c.want)
			}
		})
	}
}

// memberArchive writes ordered members, including paths a local filesystem cannot create.
// The ZIP64 case places an archive-controlled offset outside int64's positive range.
func memberArchive(t *testing.T, names []string, checksum uint32, negativeOffset bool) []byte {
	t.Helper()
	if len(names) == 0 {
		return nil
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, name := range names {
		header := &zip.FileHeader{Name: name, Method: zip.Store, CRC32: checksum, CompressedSize64: 5, UncompressedSize64: 5}
		if negativeOffset {
			header.Extra = binary.LittleEndian.AppendUint16(nil, 1)
			header.Extra = binary.LittleEndian.AppendUint16(header.Extra, 8)
			header.Extra = binary.LittleEndian.AppendUint64(header.Extra, 1<<63)
		}
		w, err := zw.CreateRaw(header)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(w, "bytes"); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if negativeOffset {
		central := bytes.Index(buf.Bytes(), []byte{'P', 'K', 1, 2})
		if central < 0 {
			t.Fatal("the fixture has no central directory")
		}
		binary.LittleEndian.PutUint32(buf.Bytes()[central+42:], ^uint32(0))
	}
	return buf.Bytes()
}

// A skipped member may be irrelevant rather than refused. Only non-empty refusal text reaches
// the caller.
func TestExtractCollectsOnlyRefusals(t *testing.T) {
	src := filepath.Join(t.TempDir(), "archive.zip")
	if err := os.WriteFile(src, zipWith(t, t.TempDir(), map[string]uint64{"keep": 11, "silent": 11, "named": 11}), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	plan, err := extractArchive(src, dst, maxResultsFiles, extraction{maxBytes: maxResultsBytes, maxFiles: maxResultsFiles, skip: func(name string, _ uint64) (bool, string) {
		switch name {
		case "silent":
			return true, ""
		case "named":
			return true, "skipped named"
		default:
			return false, ""
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.refusals) != 1 || plan.refusals[0] != "skipped named" {
		t.Errorf("extract returned refusals %q, want only %q", plan.refusals, "skipped named")
	}
	for _, name := range []string{"silent", "named"} {
		if _, err := os.Stat(filepath.Join(dst, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the skipped member %s was written (%v)", name, err)
		}
	}
	if data, err := os.ReadFile(filepath.Join(dst, "keep")); err != nil || string(data) != "a few bytes" {
		t.Errorf("the kept member holds %q (%v), want its bytes", data, err)
	}
}

func TestPayloadSkipSeparatesIgnoredAndRefusedMembers(t *testing.T) {
	for _, c := range []struct {
		name          string
		size          uint64
		skip, refusal bool
	}{
		{name: "ci-0000/README", skip: true},
		{name: "ci-0000/invocation-id.txt", size: maxInvocationIDBytes},
		{name: "ci-0000/invocation-id.txt", size: maxInvocationIDBytes + 1, skip: true, refusal: true},
		{name: "ci-0000/bazel-new/ac/ab/" + strings.Repeat("ab", 32), size: maxBlobBytes},
		{name: "ci-0000/bazel-new/cas/ab/" + strings.Repeat("ab", 32), size: maxBlobBytes + 1, skip: true, refusal: true},
		{name: "ci-0000/bazel-new/ac/ab/hash", skip: true},
		{name: "ci-0000/bazel-new/cas/ab/" + strings.Repeat("ab", 32) + "/more", skip: true},
		{name: "ci-0000/bazel-new/ac/ab/extra/" + strings.Repeat("ab", 32), skip: true},
		{name: "ci-0000/bazel-new/ac/zz/" + strings.Repeat("ab", 32), skip: true},
		{name: "ci-0000/bazel-new/ac/cd/" + strings.Repeat("ab", 32), skip: true},
		{name: "ci-0000/bazel-new/ac/AB/" + strings.Repeat("AB", 32), skip: true},
		{name: "ci-0000/bazel-new/ac/ab/" + strings.Repeat("ag", 32), skip: true},
		{name: "ci-0000/bazel-new/other/ab/" + strings.Repeat("ab", 32), skip: true},
		// A single invocation's layout at the archive's root is no member of a job's artifact.
		{name: "invocation-id.txt", skip: true},
		{name: "bazel-new/ac/ab/" + strings.Repeat("ab", 32), skip: true},
	} {
		skip, refusal := payloadSkip(c.name, c.size)
		if skip != c.skip || (refusal != "") != c.refusal {
			t.Errorf("payloadSkip(%q, %d) = (%v, %q), want skip %v and refusal %v", c.name, c.size, skip, refusal, c.skip, c.refusal)
		}
	}
}

func TestExtractReportsCorruptDeflateOnce(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.CreateRaw(&zip.FileHeader{Name: "file", Method: zip.Deflate, CompressedSize64: 1, UncompressedSize64: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte{7}); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(t.TempDir(), "archive.zip")
	if err := os.WriteFile(src, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = extractArchive(src, t.TempDir(), maxResultsFiles, extraction{maxBytes: maxResultsBytes, maxFiles: maxResultsFiles})
	var corrupt flate.CorruptInputError
	if !errors.As(err, &corrupt) || err.Error() != corrupt.Error() || isLocal(err) {
		t.Fatalf("extract returned %v, want the single decompression refusal", err)
	}
}

func TestPayloadExtractionCountsOnlyReadableObjects(t *testing.T) {
	hash := strings.Repeat("ab", 32)
	claims := map[string]uint64{
		"ci-0000/bazel-new/ac/ab/" + hash:      11,
		"ci-0000/bazel-new/cas/ab/" + hash:     11,
		"ci-0000/bazel-new/ac/ab/hash":         11,
		"ci-0000/bazel-new/cas/cd/" + hash:     11,
		"ci-0000/bazel-new/ac/ab/x/" + hash:    11,
		"ci-0000/bazel-new/ac/AB/" + hash:      11,
		"ci-0000/bazel-new/cas/ab/" + hash[:2]: 11,
		"ci-0000/invocation-id.txt":            11,
		"ci-0000/invocation-id.txt/x":          11,
		"ci-0001/bazel-new/cas/ab/" + hash:     11,
		"ci-0001/invocation-id.txt":            11,
		"ci-0002/README":                       11,
	}
	src := filepath.Join(t.TempDir(), "archive.zip")
	if err := os.WriteFile(src, zipWith(t, t.TempDir(), claims), 0o644); err != nil {
		t.Fatal(err)
	}
	r, in, err := openArchive(src, maxRunPayloadFiles)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	// The archive's root counts once. The first invocation needs nine paths and the second six:
	// their own invocation directories, cache directories, objects and invocation-id files. The
	// third holds one skipped member, so it needs none.
	want := archiveUsage{bytes: 33, files: 16}
	inCache := map[string]bool{}
	plan, err := checkArchive(r, payloadExtraction(want, inCache))
	if err != nil || plan.usage != want || len(plan.refusals) != 0 {
		t.Fatalf("checkArchive = %+v, %q, %v; want %+v within its exact bounds", plan.usage, plan.refusals, err, want)
	}
	for _, room := range []archiveUsage{{bytes: 32, files: 16}, {bytes: 33, files: 15}} {
		var over *boundError
		if _, err := checkArchive(r, payloadExtraction(room, map[string]bool{})); !errors.As(err, &over) {
			t.Errorf("checkArchive with room %+v returned %v, want a refusal at its bound", room, err)
		}
	}
	dst := filepath.Join(t.TempDir(), "out")
	if err := plan.write(dst); err != nil {
		t.Fatal(err)
	}
	var paths int
	if err := filepath.WalkDir(dst, func(name string, _ fs.DirEntry, err error) error {
		paths++
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if paths != want.files {
		t.Errorf("extraction created %d files and directories, want %d", paths, want.files)
	}
	if wantInCache := map[string]bool{"ci-0000": true, "ci-0001": true, "ci-0002": true}; !maps.Equal(inCache, wantInCache) {
		t.Errorf("the cache archive holds the invocation directories %v, want %v", inCache, wantInCache)
	}
	for name := range inCache {
		wantWritten := name != "ci-0002"
		if _, err := os.Lstat(filepath.Join(dst, name)); (err == nil) != wantWritten {
			t.Errorf("the invocation directory %s is on the disk %v (%v), want %v", name, err == nil, err, wantWritten)
		}
	}
	for _, name := range []string{"ci-0000/bazel-new/ac/ab/" + hash, "ci-0000/bazel-new/cas/ab/" + hash, "ci-0000/invocation-id.txt", "ci-0001/bazel-new/cas/ab/" + hash, "ci-0001/invocation-id.txt"} {
		if data, err := os.ReadFile(filepath.Join(dst, name)); err != nil || string(data) != "a few bytes" {
			t.Errorf("%s holds %q (%v), want the kept member", name, data, err)
		}
	}
}

func TestExtractArchiveTreatsZeroAsNoRoom(t *testing.T) {
	src := filepath.Join(t.TempDir(), "archive.zip")
	if err := os.WriteFile(src, memberArchive(t, []string{"file"}, crc32.ChecksumIEEE([]byte("bytes")), false), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		room extraction
	}{
		{"bytes", extraction{maxBytes: 0, maxFiles: 2}},
		{"files", extraction{maxBytes: 5, maxFiles: 0}},
	} {
		t.Run(c.name, func(t *testing.T) {
			dst := filepath.Join(t.TempDir(), "out")
			var over *boundError
			if _, err := extractArchive(src, dst, 1, c.room); !errors.As(err, &over) {
				t.Errorf("extraction with no %s room returned %v, want a bound refusal", c.name, err)
			}
			if _, err := os.Lstat(dst); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the refused extraction made %s (%v)", dst, err)
			}
		})
	}
}
