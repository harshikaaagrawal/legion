package main

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestArchivePreflightPreservesBoundedZIPShapes(t *testing.T) {
	base := zipWithFiles(t, t.TempDir(), 2)
	end := len(base) - 22
	gap := append(bytes.Clone(base[:end]), bytes.Repeat([]byte{0}, 80)...)
	gap = append(gap, base[end:]...)
	comment := bytes.Clone(base)
	binary.LittleEndian.PutUint16(comment[len(comment)-2:], 65535)
	comment = append(comment, strings.Repeat("c", 65535)...)
	for name, data := range map[string][]byte{
		"plain":          base,
		"comment":        comment,
		"prepended":      append([]byte("an executable prefix\n"), base...),
		"gap before end": gap,
		"zip64":          zipDeclaredCount(t, base, 2, true),
	} {
		t.Run(name, func(t *testing.T) {
			src := filepath.Join(t.TempDir(), "archive.zip")
			if err := os.WriteFile(src, data, 0o644); err != nil {
				t.Fatal(err)
			}
			r, in, err := openArchive(src, 2)
			if err != nil {
				t.Fatal(err)
			}
			defer in.Close()
			if len(r.File) != 2 {
				t.Fatalf("read %d members, want two", len(r.File))
			}
			for _, f := range r.File {
				member, err := f.Open()
				if err != nil {
					t.Fatal(err)
				}
				_, err = io.Copy(io.Discard, member)
				member.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, in, err := openArchive(src, 1); err == nil || isLocal(err) {
				if in != nil {
					in.Close()
				}
				t.Errorf("two members under a bound of one returned %v", err)
			}
		})
	}
}

// archive/zip accepts these forged counts modulo 65536, and reads beyond a forged size. The
// preflight must count the headers actually present at either directory-start candidate instead.
func TestArchivePreflightCountsForgedDirectories(t *testing.T) {
	data := zipDeclaredCount(t, zipWithFiles(t, t.TempDir(), 65537), 1, false)
	for _, shape := range []string{"plain", "prepended", "gap before end", "false size"} {
		t.Run(shape, func(t *testing.T) {
			archive := bytes.Clone(data)
			switch shape {
			case "prepended":
				archive = append([]byte("an executable prefix\n"), archive...)
			case "gap before end":
				end := len(archive) - 22
				archive = append(append(bytes.Clone(archive[:end]), bytes.Repeat([]byte{0}, 80)...), archive[end:]...)
			case "false size":
				binary.LittleEndian.PutUint32(archive[len(archive)-10:], 1)
			}
			r, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
			if err != nil || len(r.File) != 65537 {
				t.Fatalf("the forged-count fixture is not accepted as 65537 members: %v", err)
			}
			// An ample byte budget leaves only the member count to refuse this directory.
			if err := checkZipMembers(bytes.NewReader(archive), int64(len(archive)), 2, 1<<62); err == nil || isLocal(err) {
				t.Fatalf("preflight accepted a directory with 65537 real members: %v", err)
			}
		})
	}
}

// A forged high count can itself drive archive/zip's preallocation. Results extraction and the
// cache reader must check it before indexing, even when its low 16 bits match the real count.
func TestArchivePreflightPrecedesBothReaders(t *testing.T) {
	data := zipDeclaredCount(t, zipWithFiles(t, t.TempDir(), 2), 1<<32|2, true)
	if r, err := zip.NewReader(bytes.NewReader(data), int64(len(data))); err != nil || len(r.File) != 2 {
		t.Fatalf("the forged high count is not accepted by archive/zip: %v", err)
	}
	src := filepath.Join(t.TempDir(), "archive.zip")
	if err := os.WriteFile(src, data, 0o644); err != nil {
		t.Fatal(err)
	}
	_, extractErr := extractArchive(src, filepath.Join(t.TempDir(), "out"), 10, extraction{maxBytes: maxResultsBytes, maxFiles: 10})
	_, in, payloadErr := openArchive(src, maxRunPayloadFiles)
	if in != nil {
		in.Close()
	}
	for _, err := range []error{extractErr, payloadErr} {
		if err == nil || isLocal(err) {
			t.Errorf("archive with a forged high count returned %v, want a content refusal", err)
		}
	}
}

func TestArchivePreflightPreservesReadFailures(t *testing.T) {
	data := zipWithFiles(t, t.TempDir(), 1000)
	end := len(data) - 22
	directory := int64(binary.LittleEndian.Uint32(data[end+16:]))
	reader := zipReadFailure{ReaderAt: bytes.NewReader(data), offset: directory}
	err := checkZipMembers(reader, int64(len(data)), 2000, 1<<62)
	if !errors.Is(err, syscall.EIO) || !isLocal(err) {
		t.Fatalf("preflight lost the directory read failure: %v", err)
	}
}

// A comment may hold the end record's signature. The preflight must take the end record
// archive/zip takes (its findSignatureInBlock): archive/zip refuses a false signature whose
// comment would run past the file rather than search on for an earlier one, takes one whose
// comment fits, and passes over signature bytes too close to the end to be a record. The
// preflight decides alone here, before archive/zip, at a member bound that the real directory's
// two members fit where archive/zip refuses the archive, and that they pass where archive/zip
// reads no member, so an end record other than archive/zip's shows as a different decision.
func TestArchivePreflightFindsTheEndRecordArchiveZipFinds(t *testing.T) {
	falseEnd := func(commentLen uint16) []byte {
		record := make([]byte, 22)
		binary.LittleEndian.PutUint32(record, 0x06054b50)
		binary.LittleEndian.PutUint16(record[20:], commentLen)
		return record
	}
	for _, c := range []struct {
		name     string
		comment  []byte
		accepted bool
		members  int
		bound    int
	}{
		{"impossible comment length", append(append([]byte("x"), falseEnd(0xffff)...), "tail"...), false, 0, 2},
		{"fitting comment length", append([]byte("x"), falseEnd(0)...), true, 0, 1},
		{"signature in the last 21 bytes", []byte("abcPK\x05\x06tail"), true, 2, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			data := zipWithFiles(t, t.TempDir(), 2)
			data = binary.LittleEndian.AppendUint16(data[:len(data)-2], uint16(len(c.comment)))
			data = append(data, c.comment...)
			std, stdErr := zip.NewReader(bytes.NewReader(data), int64(len(data)))
			if (stdErr == nil) != c.accepted || (stdErr == nil && len(std.File) != c.members) {
				t.Fatalf("archive/zip returned %v for the fixture, want accepted %v with %d members", stdErr, c.accepted, c.members)
			}
			preflight := checkZipMembers(bytes.NewReader(data), int64(len(data)), c.bound, 1<<62)
			if (preflight == nil) != c.accepted || isLocal(preflight) {
				t.Fatalf("the preflight returned %v, and archive/zip returned %v", preflight, stdErr)
			}
			if !c.accepted {
				return
			}
			src := filepath.Join(t.TempDir(), "archive.zip")
			if err := os.WriteFile(src, data, 0o644); err != nil {
				t.Fatal(err)
			}
			r, in, err := openArchive(src, c.bound)
			if err != nil {
				t.Fatalf("openArchive returned %v, and archive/zip accepts the archive", err)
			}
			defer in.Close()
			if len(r.File) != c.members {
				t.Fatalf("openArchive read %d members, and archive/zip %d", len(r.File), c.members)
			}
		})
	}
}

// Member counts alone leave each name, extra field and comment up to 65535 bytes. The preflight
// counts the directory's actual bytes too, at maxDirectoryBytesPerMember for each member the
// bound allows: two ordinary cache object members (about 136 bytes each) fit a two-member
// bound's 512, and two members whose name, extra field or comment is 400 bytes are refused, by
// both readers and before extraction makes anything, though their count is within the bound.
func TestArchivePreflightBoundsDirectoryBytes(t *testing.T) {
	long := strings.Repeat("x", 400)
	extra := binary.LittleEndian.AppendUint16(nil, 0xcafe)
	extra = binary.LittleEndian.AppendUint16(extra, uint16(len(long)))
	extra = append(extra, long...)
	object := "bazel-new/cas/ab/" + strings.Repeat("ab", 32)
	for _, c := range []struct {
		name    string
		header  func(i int) *zip.FileHeader
		refused bool
	}{
		{"cache objects", func(i int) *zip.FileHeader {
			return &zip.FileHeader{Name: fmt.Sprintf("%s%x", object[:len(object)-1], i), Method: zip.Store, Modified: t0}
		}, false},
		{"long names", func(i int) *zip.FileHeader {
			return &zip.FileHeader{Name: fmt.Sprintf("%s%d", long, i), Method: zip.Store}
		}, true},
		{"long extra fields", func(i int) *zip.FileHeader {
			return &zip.FileHeader{Name: fmt.Sprint(i), Method: zip.Store, Extra: extra}
		}, true},
		{"long comments", func(i int) *zip.FileHeader {
			return &zip.FileHeader{Name: fmt.Sprint(i), Method: zip.Store, Comment: long}
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			zw := zip.NewWriter(&buf)
			for i := range 2 {
				if _, err := zw.CreateHeader(c.header(i)); err != nil {
					t.Fatal(err)
				}
			}
			if err := zw.Close(); err != nil {
				t.Fatal(err)
			}
			src := filepath.Join(t.TempDir(), "archive.zip")
			if err := os.WriteFile(src, buf.Bytes(), 0o644); err != nil {
				t.Fatal(err)
			}
			r, in, err := openArchive(src, 2)
			if !c.refused {
				if err != nil {
					t.Fatalf("two ordinary members under a bound of two returned %v", err)
				}
				in.Close()
				if len(r.File) != 2 {
					t.Fatalf("read %d members, want two", len(r.File))
				}
				return
			}
			if err == nil || isLocal(err) {
				if in != nil {
					in.Close()
				}
				t.Fatalf("two members with long metadata returned %v, want a content refusal", err)
			}
			// Two members create three paths (the root and two files); the central directory
			// exceeds its 768-byte budget.
			dst := filepath.Join(t.TempDir(), "out")
			if _, err := extractArchive(src, dst, 3, extraction{maxBytes: maxResultsBytes, maxFiles: 3}); err == nil || isLocal(err) {
				t.Errorf("extract of two members with long metadata returned %v, want a content refusal", err)
			}
			if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the refused extraction made %s (%v)", dst, err)
			}
		})
	}
}

type zipReadFailure struct {
	io.ReaderAt
	offset int64
}

func (r zipReadFailure) ReadAt(p []byte, off int64) (int, error) {
	if off == r.offset {
		return 0, syscall.EIO
	}
	return r.ReaderAt.ReadAt(p, off)
}

// zipDeclaredCount keeps the real directory but replaces its end records with a chosen count.
// The standard library remains the fixture's independent parser in each forged-count test.
func zipDeclaredCount(t *testing.T, data []byte, count uint64, zip64 bool) []byte {
	t.Helper()
	end := len(data) - 22
	if binary.LittleEndian.Uint32(data[end:]) != 0x06054b50 {
		t.Fatal("fixture has no un-commented EOCD")
	}
	size := uint64(binary.LittleEndian.Uint32(data[end+12:]))
	offset := uint64(binary.LittleEndian.Uint32(data[end+16:]))
	bodyEnd := end
	if binary.LittleEndian.Uint32(data[end-20:]) == 0x07064b50 {
		bodyEnd = int(binary.LittleEndian.Uint64(data[end-12:]))
		size = binary.LittleEndian.Uint64(data[bodyEnd+40:])
		offset = binary.LittleEndian.Uint64(data[bodyEnd+48:])
	}
	out := bytes.Clone(data[:bodyEnd])
	if zip64 {
		var z64 [56]byte
		binary.LittleEndian.PutUint32(z64[:], 0x06064b50)
		binary.LittleEndian.PutUint64(z64[4:], 44)
		binary.LittleEndian.PutUint16(z64[12:], 45)
		binary.LittleEndian.PutUint16(z64[14:], 45)
		binary.LittleEndian.PutUint64(z64[24:], count)
		binary.LittleEndian.PutUint64(z64[32:], count)
		binary.LittleEndian.PutUint64(z64[40:], size)
		binary.LittleEndian.PutUint64(z64[48:], offset)
		out = append(out, z64[:]...)
		var locator [20]byte
		binary.LittleEndian.PutUint32(locator[:], 0x07064b50)
		binary.LittleEndian.PutUint64(locator[8:], uint64(bodyEnd))
		binary.LittleEndian.PutUint32(locator[16:], 1)
		out = append(out, locator[:]...)
	}
	var classic [22]byte
	binary.LittleEndian.PutUint32(classic[:], 0x06054b50)
	declared := uint16(count)
	if zip64 {
		declared = 0xffff
	}
	binary.LittleEndian.PutUint16(classic[8:], declared)
	binary.LittleEndian.PutUint16(classic[10:], declared)
	binary.LittleEndian.PutUint32(classic[12:], uint32(size))
	binary.LittleEndian.PutUint32(classic[16:], uint32(offset))
	return append(out, classic[:]...)
}
