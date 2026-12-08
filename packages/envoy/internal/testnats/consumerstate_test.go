//go:build unix

package testnats

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wholeStateFile is a consumer state file as nats-server writes it (encodeConsumerState), and the
// position it holds: magic 22 and version 2, an ack floor of consumer sequence 1 and stream
// sequence 2, a last delivery of 3 and 300 (a varint of two bytes), and 0 pending.
func wholeStateFile() ([]byte, storedConsumer) {
	data := []byte{22, 2}
	for _, field := range []uint64{1, 2, 3, 300, 0} {
		data = binary.AppendUvarint(data, field)
	}
	return data, positionOf(1, 2, 3, 300, 0)
}

// A state file read while nats-server v2.10.29 writes it in place has not caught up yet:
// AwaitConsumerStored's wait reads it again, and returns once the file is whole. Each read of the
// wait first writes the file as it stands at that read, so the reads meet, in order, the file
// empty after the write's truncate, holding one byte of its header, ending inside its fourth
// field, and whole.
func TestAStateFileReadDuringAWriteInPlaceIsReadAgainUntilItIsWhole(t *testing.T) {
	t.Parallel()
	whole, want := wholeStateFile()
	writes := [][]byte{{}, whole[:1], whole[:6], whole}
	path := filepath.Join(t.TempDir(), "o.dat")
	reads := 0
	until(t, boundOf(t), fmt.Sprintf("%s to hold %+v", path, want), func() (string, bool) {
		if err := os.WriteFile(path, writes[min(reads, len(writes)-1)], 0o600); err != nil {
			t.Fatalf("write the state file: %v", err)
		}
		reads++
		return stateFileHolds(t, path, "S", "C", want)
	})
	if reads != len(writes) {
		t.Fatalf("the wait returned after %d reads, want %d, one per write", reads, len(writes))
	}
}

// Only a file that a write in place cut short is read again: one that stays so fails the wait at
// its end, naming the path and where the file ends, and a file that is not there, or whose bytes
// say another format, fails it at the first read. Each row's wait has an end that has already
// come, so it gives up after a read or two.
func TestAStateFileFailsTheWaitAtOnceUnlessAWriteInPlaceCutItShort(t *testing.T) {
	t.Parallel()
	whole, want := wholeStateFile()
	for _, row := range []struct {
		name  string
		file  []byte // nil: no file
		waits bool
		says  string
	}{
		{"empty", []byte{}, true, "holds 0 of the 2 bytes of its header"},
		{"inside a field", whole[:6], true, "ends before field 4 of 5 does"},
		{"not there", nil, false, "no such file or directory"},
		{"another magic", []byte{23}, false, "does not start with magic 22 and version 2: 17"},
		{"another version", []byte{22, 3, 1}, false, "does not start with magic 22 and version 2: 16 03"},
		{"a field past 64 bits", append([]byte{22, 2}, append(bytes.Repeat([]byte{0xff}, 9), 0x7f)...), false, "field 1 of 5 is not an unsigned varint"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "o.dat")
			if row.file != nil {
				if err := os.WriteFile(path, row.file, 0o600); err != nil {
					t.Fatalf("write the state file: %v", err)
				}
			}
			failed := &fatalRecorder{TB: t}
			done := make(chan struct{})
			go func() {
				defer close(done)
				until(failed, waitEnd{bounded: true}, "the state file to hold the position the server reports", func() (string, bool) {
					return stateFileHolds(failed, path, "S", "C", want)
				})
			}()
			receive(t, boundOf(t), "the wait on the state file to fail", done)
			waited := strings.Contains(failed.message, "gave up waiting for ")
			if waited != row.waits || !strings.Contains(failed.message, path) || !strings.Contains(failed.message, row.says) {
				t.Fatalf("the wait on % x failed with %q, want a failure that waits (%t), naming %s and saying %q", row.file, failed.message, row.waits, path, row.says)
			}
		})
	}
}
