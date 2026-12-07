package main

import (
	"archive/zip"
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

// Opening the downloaded archive is an environment boundary, unlike opening an archive member.
// Its path belongs to the uploader, so even ENOENT or a directory here must fail for retry.
type archiveOpenError struct{ error }

func (e *archiveOpenError) Unwrap() error { return e.error }

var openArtifactArchive = os.Open

// maxDirectoryBytesPerMember sizes an archive's central-directory budget from its member bound.
// A header is 46 bytes before its name, extra field and comment; a cache object's path is 82
// bytes after its invocation token (ci-0000/bazel-new/cas/<2 hex>/<64 hex> is 89), so 256 leaves
// room for ordinary extra fields. archive/zip keeps each member's metadata in its index, so this
// byte budget, not the member count alone, bounds that index's growth.
const (
	maxDirectoryBytesPerMember = 256
	eocdSig                    = 0x06054b50
	zip64LocatorSig            = 0x07064b50
	zip64EndSig                = 0x06064b50
	centralHeaderSig           = 0x02014b50
)

// openArchive checks the declared and actual member counts and the actual central-directory
// bytes before archive/zip allocates its index. The returned file owns the reader's lifetime.
// All member parsing stays in archive/zip.
func openArchive(src string, maxMembers int) (*zip.Reader, *os.File, error) {
	in, err := openArtifactArchive(src)
	if err != nil {
		return nil, nil, &archiveOpenError{err}
	}
	st, err := in.Stat()
	if err == nil && !st.Mode().IsRegular() {
		err = fmt.Errorf("the downloaded archive %q is not a regular file", src)
	}
	if err != nil {
		in.Close()
		return nil, nil, &archiveOpenError{err}
	}
	if maxMembers > 0 {
		err = checkZipMembers(in, st.Size(), maxMembers, int64(maxMembers)*maxDirectoryBytesPerMember)
	}
	var r *zip.Reader
	if err == nil {
		r, err = zip.NewReader(in, st.Size())
	}
	if err != nil {
		in.Close()
		return nil, nil, err
	}
	return r, in, nil
}

// checkZipMembers only reads end records and walks central-directory record lengths, in constant
// memory. EOCD counts alone are not a bound: archive/zip reads until a non-directory header and
// compares counts modulo 65536. Neither a forged count nor a forged directory size may hide
// entries or metadata bytes. The end-record search is archive/zip's own: a signature whose
// comment would run past the file stops that window's search, as in its findSignatureInBlock.
func checkZipMembers(r io.ReaderAt, size int64, maxMembers int, maxDirectoryBytes int64) error {
	// Match archive/zip's search: first the last 1 KiB, then the last 65 KiB. A ZIP comment
	// can occupy 65535 bytes. Keeping that search order also handles signatures in comments.
	var buf []byte
	end := -1
	for _, window := range []int64{1024, 65 * 1024} {
		buf = make([]byte, min(size, window))
		if _, err := r.ReadAt(buf, size-int64(len(buf))); err != nil {
			return err
		}
		for i := len(buf) - 22; i >= 0; i-- {
			if binary.LittleEndian.Uint32(buf[i:]) != eocdSig {
				continue
			}
			if i+22+int(binary.LittleEndian.Uint16(buf[i+20:])) <= len(buf) {
				end = i
			}
			break
		}
		if end >= 0 {
			break
		}
		if int64(len(buf)) == size {
			break
		}
	}
	if end < 0 {
		return zip.ErrFormat
	}
	b := buf[end:]
	endOffset := size - int64(len(buf)) + int64(end)
	records := uint64(binary.LittleEndian.Uint16(b[10:]))
	dirSize := uint64(binary.LittleEndian.Uint32(b[12:]))
	dirOffset := uint64(binary.LittleEndian.Uint32(b[16:]))
	if records == 0xffff || dirSize == 0xffffffff || dirOffset == 0xffffffff {
		// A ZIP64 locator immediately precedes EOCD. Absent/unsupported locators leave the
		// classic fields in force, as in archive/zip. Only the fixed ZIP64 end fields are needed.
		if endOffset >= 20 {
			var loc [20]byte
			if _, err := r.ReadAt(loc[:], endOffset-20); err != nil {
				return err
			}
			offset := binary.LittleEndian.Uint64(loc[8:])
			if binary.LittleEndian.Uint32(loc[:]) == zip64LocatorSig &&
				binary.LittleEndian.Uint32(loc[4:]) == 0 && binary.LittleEndian.Uint32(loc[16:]) == 1 &&
				offset <= 1<<63-1 {
				var z64 [56]byte
				if _, err := r.ReadAt(z64[:], int64(offset)); err != nil {
					return err
				}
				if binary.LittleEndian.Uint32(z64[:]) != zip64EndSig {
					return zip.ErrFormat
				}
				endOffset = int64(offset)
				records = binary.LittleEndian.Uint64(z64[32:])
				dirSize = binary.LittleEndian.Uint64(z64[40:])
				dirOffset = binary.LittleEndian.Uint64(z64[48:])
			}
		}
	}
	refuse := func() error {
		return fmt.Errorf("the archive holds more than the %d members an artifact may hold", maxMembers)
	}
	// This also prevents a forged high count from driving archive/zip's initial allocation.
	if records > uint64(maxMembers) {
		return refuse()
	}
	if dirSize > 1<<63-1 || dirOffset > 1<<63-1 {
		return zip.ErrFormat
	}
	start := endOffset - int64(dirSize)
	if start < 0 || start >= size {
		return zip.ErrFormat
	}
	// archive/zip can use either start: it compensates for prepended data, but prefers the
	// recorded offset when that holds a valid header. Count both candidates conservatively;
	// parsing ZIP64 extras and choosing between them remains the standard library's job.
	for _, offset := range []int64{start, int64(dirOffset)} {
		if offset < 0 || offset >= size {
			continue
		}
		br := bufio.NewReaderSize(io.NewSectionReader(r, offset, size-offset), int(min(size-offset, 1<<20)))
		var header [46]byte
		var directoryBytes int64
		for count := 0; ; count++ {
			if _, err := io.ReadFull(br, header[:]); err != nil {
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					break
				}
				return err
			}
			if binary.LittleEndian.Uint32(header[:]) != centralHeaderSig {
				break
			}
			length := int(binary.LittleEndian.Uint16(header[28:])) +
				int(binary.LittleEndian.Uint16(header[30:])) + int(binary.LittleEndian.Uint16(header[32:]))
			if _, err := br.Discard(length); err != nil {
				if err == io.EOF {
					break
				}
				return err
			}
			directoryBytes += int64(len(header) + length)
			if directoryBytes > maxDirectoryBytes {
				return fmt.Errorf("the archive's central directory holds more than the %d bytes an artifact's index may take", maxDirectoryBytes)
			}
			if count == maxMembers {
				return refuse()
			}
		}
		if start == int64(dirOffset) {
			break
		}
	}
	return nil
}
