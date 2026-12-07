package main

// A peer that reads a document room's SyncStatus frames reads them with the pure functions of this
// file: readRoomFrame reads one Hocuspocus message, and pairStatuses pairs each SyncStatus the room
// sent with the frame it answers. The file has no build line, so the functions are checked in every
// build against frames ygo's server really wrote: the traces of testdata/status-frames, which
// internal/dispatch/docs' TestCaptureTheStatusFrameFixtures captured.

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/reearth/ygo/encoding"
	ygsync "github.com/reearth/ygo/sync"
)

// The Hocuspocus message types of a document socket: the type that follows the document's name in
// each message (cybermonklabs/ygo provider/websocket/server.go). The room writes sync, awareness,
// auth and SyncStatus messages to a page, and a page writes sync, awareness, auth and
// QueryAwareness messages to the room; readRoomFrame reads no other type.
const (
	roomMessageSync           = 0
	roomMessageAwareness      = 1
	roomMessageAuth           = 2
	roomMessageQueryAwareness = 3
	roomMessageSyncStatus     = 8
)

// The sub-kinds of an auth message: a page's token, and the room's two answers to it.
const (
	roomAuthToken            = 0
	roomAuthPermissionDenied = 1
	roomAuthAuthenticated    = 2
)

// roomFrame is one Hocuspocus message of a document socket, as readRoomFrame reads it.
type roomFrame struct {
	// document is the name the message carries, the document's artifact ID.
	document string
	// kind is the message's Hocuspocus type (roomMessageSync and the others).
	kind uint64
	// syncKind is a sync message's sub-kind: ygsync.MsgSyncStep1, MsgSyncStep2 or MsgUpdate.
	syncKind uint64
	// applied is a SyncStatus's flag: true for 1, false for 0.
	applied bool
}

// answeredWithStatus is whether the room answers frame, sent by a page, with one SyncStatus: a
// sync SyncStep2 or a sync Update, the frames the editor counts as it writes them (frameWritten,
// packages/dispatch/web/src/features/doc/pending-sync.ts).
func (frame roomFrame) answeredWithStatus() bool {
	return frame.kind == roomMessageSync && (frame.syncKind == ygsync.MsgSyncStep2 || frame.syncKind == ygsync.MsgUpdate)
}

// readRoomFrame reads message, one whole binary websocket message of a document socket, as a
// Hocuspocus message: the document's name, the message type, and the body of that type, read
// through ygo's lib0 encoding as docstest's peer reads the room's messages. A sync message carries
// its sub-kind and its payload, an awareness message its update, an auth message its sub-kind and
// text, a QueryAwareness nothing, and a SyncStatus its flag, a VarUint. It fails on a message it
// cannot read whole: one of a type no document socket carries, one cut short, a sync message of
// another sub-kind, an awareness update that does not decode, an auth message of another sub-kind,
// a SyncStatus whose flag is neither 0 nor 1, and one with bytes after its body.
func readRoomFrame(message []byte) (roomFrame, error) {
	decoder := encoding.NewDecoder(message)
	document, err := decoder.ReadVarString()
	if err != nil {
		return roomFrame{}, fmt.Errorf("read the document's name: %w", err)
	}
	kind, err := decoder.ReadVarUint()
	if err != nil {
		return roomFrame{}, fmt.Errorf("read the message type: %w", err)
	}
	frame := roomFrame{document: document, kind: kind}
	switch kind {
	case roomMessageSync:
		if frame.syncKind, err = decoder.ReadVarUint(); err != nil {
			return roomFrame{}, fmt.Errorf("read the sync message's kind: %w", err)
		}
		switch frame.syncKind {
		case ygsync.MsgSyncStep1, ygsync.MsgSyncStep2, ygsync.MsgUpdate:
		default:
			return roomFrame{}, fmt.Errorf("a sync message of kind %d, which is no SyncStep1, SyncStep2 or Update", frame.syncKind)
		}
		if _, err := decoder.ReadVarBytes(); err != nil {
			return roomFrame{}, fmt.Errorf("read the payload of a sync message of kind %d: %w", frame.syncKind, err)
		}
	case roomMessageAwareness:
		update, err := decoder.ReadVarBytes()
		if err != nil {
			return roomFrame{}, fmt.Errorf("read the awareness update: %w", err)
		}
		if err := readAwarenessUpdate(update); err != nil {
			return roomFrame{}, fmt.Errorf("read the awareness update: %w", err)
		}
	case roomMessageAuth:
		authKind, err := decoder.ReadVarUint()
		if err != nil {
			return roomFrame{}, fmt.Errorf("read the auth message's kind: %w", err)
		}
		switch authKind {
		case roomAuthToken, roomAuthPermissionDenied, roomAuthAuthenticated:
		default:
			return roomFrame{}, fmt.Errorf("an auth message of kind %d, which is no token, refusal or grant", authKind)
		}
		if _, err := decoder.ReadVarString(); err != nil {
			return roomFrame{}, fmt.Errorf("read the text of an auth message of kind %d: %w", authKind, err)
		}
	case roomMessageQueryAwareness:
	case roomMessageSyncStatus:
		flag, err := decoder.ReadVarUint()
		if err != nil {
			return roomFrame{}, fmt.Errorf("read the SyncStatus's flag: %w", err)
		}
		if flag > 1 {
			return roomFrame{}, fmt.Errorf("a SyncStatus whose flag is %d, which is neither 1, applied, nor 0, not applied", flag)
		}
		frame.applied = flag == 1
	default:
		return roomFrame{}, fmt.Errorf("a message of type %d, which no document socket carries", kind)
	}
	if left := decoder.Remaining(); left > 0 {
		return roomFrame{}, fmt.Errorf("%d bytes after the body of a message of type %d", left, kind)
	}
	return frame, nil
}

// readAwarenessUpdate reads update as y-protocols encodes an awareness update - a count, then each
// client's ID, clock and state JSON - and fails unless it reads exactly that.
func readAwarenessUpdate(update []byte) error {
	decoder := encoding.NewDecoder(update)
	clients, err := decoder.ReadVarUint()
	if err != nil {
		return fmt.Errorf("read the count of clients: %w", err)
	}
	for client := range clients {
		if _, err := decoder.ReadVarUint(); err != nil {
			return fmt.Errorf("read the ID of client %d of %d: %w", client+1, clients, err)
		}
		if _, err := decoder.ReadVarUint(); err != nil {
			return fmt.Errorf("read the clock of client %d of %d: %w", client+1, clients, err)
		}
		if _, err := decoder.ReadVarString(); err != nil {
			return fmt.Errorf("read the state of client %d of %d: %w", client+1, clients, err)
		}
	}
	if left := decoder.Remaining(); left > 0 {
		return fmt.Errorf("%d bytes after the update's %d clients", left, clients)
	}
	return nil
}

// traceFrame is one message of a socket's trace: whether the peer sent it or read it, and the
// message as readRoomFrame reads it.
type traceFrame struct {
	sent  bool
	frame roomFrame
}

// editState is the state of one frame a peer sent that the room answers with a SyncStatus. Its
// values are the words of a trace's expect lines.
type editState string

const (
	// editAcknowledged: a SyncStatus of 1 was paired with the frame.
	editAcknowledged editState = "acknowledged"
	// editNotStored: a SyncStatus of 0 was paired with the frame.
	editNotStored editState = "not-stored"
	// editNoAnswer: the socket ended before a SyncStatus was paired with the frame.
	editNoAnswer editState = "no-answer"
	// editPending: no SyncStatus has been paired with the frame, and the socket is still open.
	editPending editState = "pending"
)

// pairStatuses gives the state of each frame a peer sent that the room answers with a SyncStatus
// (roomFrame.answeredWithStatus), in the order sent, for trace, the frames the peer sent and read,
// in order, and ended, whether the socket has ended. It pairs each SyncStatus the peer read with
// the oldest frame sent before it that no SyncStatus has been paired with yet, first in, first
// out, as the editor pairs them (frameReceived,
// packages/dispatch/web/src/features/doc/pending-sync.ts). A frame left unpaired has no answer when
// the socket has ended and is pending while it is open. A SyncStatus with no such frame to pair is
// an error: the room answered a frame the peer did not send, or the trace lost one.
func pairStatuses(trace []traceFrame, ended bool) ([]editState, error) {
	var states []editState
	// unpaired holds the index in states of each frame no SyncStatus has been paired with yet,
	// oldest first.
	var unpaired []int
	for index, message := range trace {
		switch {
		case message.sent && message.frame.answeredWithStatus():
			unpaired = append(unpaired, len(states))
			states = append(states, "")
		case !message.sent && message.frame.kind == roomMessageSyncStatus:
			if len(unpaired) == 0 {
				return nil, fmt.Errorf("message %d of the trace is a SyncStatus (applied %t) with no frame sent before it left to pair it with", index+1, message.frame.applied)
			}
			state := editNotStored
			if message.frame.applied {
				state = editAcknowledged
			}
			states[unpaired[0]] = state
			unpaired = unpaired[1:]
		}
	}
	for _, index := range unpaired {
		states[index] = editPending
		if ended {
			states[index] = editNoAnswer
		}
	}
	return states, nil
}

// statusTrace is one file of testdata/status-frames: every message one socket sent and read, in
// order, whether the server ended the socket or the capture stopped reading with it open, and the
// expected state of each frame the socket sent that the room answers with a SyncStatus, in the
// order sent.
type statusTrace struct {
	frames []traceFrame
	ended  bool
	expect []editState
}

// capturedAt is the comment a trace names its capture in: the commit, as a whole commit ID, and
// the ygo module and version the frames were captured with.
var capturedAt = regexp.MustCompile(`^# captured at [0-9a-f]{40} with \S+ \S+ by TestCaptureTheStatusFrameFixtures$`)

// readStatusTrace reads the trace at path and reads each of its messages with readRoomFrame. The
// file is one item per line: the comment "# status-frames trace <name>", name being the file's
// own, first; a comment naming its capture (capturedAt); other comments, which start with "#";
// a "sent <hex>" or "read <hex>" line for each message, in lowercase hex; one "end closed" or "end
// open" line after them; and an "expect <state>" line for each frame the room answers with a
// SyncStatus, after that. It fails on any other line, a line out of that order, a message
// readRoomFrame cannot read, and messages naming more than one document.
func readStatusTrace(path string) (statusTrace, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return statusTrace{}, err
	}
	name := strings.TrimSuffix(filepath.Base(path), ".trace")
	var (
		trace    statusTrace
		ends     int
		captured bool
		document string
	)
	number := 0
	for line := range strings.Lines(string(content)) {
		number++
		line = strings.TrimSuffix(line, "\n")
		word, rest, _ := strings.Cut(line, " ")
		switch {
		case number == 1:
			if line != "# status-frames trace "+name {
				return statusTrace{}, fmt.Errorf("%s:1: %q is not the comment \"# status-frames trace %s\"", path, line, name)
			}
		case capturedAt.MatchString(line):
			captured = true
		case strings.HasPrefix(line, "#"):
		case word == "sent" || word == "read":
			if ends > 0 {
				return statusTrace{}, fmt.Errorf("%s:%d: a message after the end line", path, number)
			}
			if rest != strings.ToLower(rest) {
				return statusTrace{}, fmt.Errorf("%s:%d: the message is not in lowercase hex", path, number)
			}
			message, err := hex.DecodeString(rest)
			if err != nil {
				return statusTrace{}, fmt.Errorf("%s:%d: read the message's hex: %w", path, number, err)
			}
			frame, err := readRoomFrame(message)
			if err != nil {
				return statusTrace{}, fmt.Errorf("%s:%d: read the message %s: %w", path, number, rest, err)
			}
			if document == "" {
				document = frame.document
			}
			if frame.document != document {
				return statusTrace{}, fmt.Errorf("%s:%d: the message names document %q, and the trace's first message %q", path, number, frame.document, document)
			}
			trace.frames = append(trace.frames, traceFrame{sent: word == "sent", frame: frame})
		case line == "end closed" || line == "end open":
			ends++
			if ends > 1 {
				return statusTrace{}, fmt.Errorf("%s:%d: a second end line", path, number)
			}
			trace.ended = line == "end closed"
		case word == "expect":
			if ends == 0 {
				return statusTrace{}, fmt.Errorf("%s:%d: an expect line before the end line", path, number)
			}
			state := editState(rest)
			if !slices.Contains([]editState{editAcknowledged, editNotStored, editNoAnswer, editPending}, state) {
				return statusTrace{}, fmt.Errorf("%s:%d: %q is no state a trace expects", path, number, rest)
			}
			trace.expect = append(trace.expect, state)
		default:
			return statusTrace{}, fmt.Errorf("%s:%d: %q is no line of a trace", path, number, line)
		}
	}
	switch {
	case number == 0:
		return statusTrace{}, fmt.Errorf("%s is empty", path)
	case !captured:
		return statusTrace{}, fmt.Errorf("%s has no comment naming its capture", path)
	case ends == 0:
		return statusTrace{}, fmt.Errorf("%s has no end line", path)
	case len(trace.frames) == 0:
		return statusTrace{}, errors.New(path + " holds no message")
	}
	return trace, nil
}

// The status peer reads each frame ygo's server wrote, and each frame its page sent, in the
// traces TestCaptureTheStatusFrameFixtures captured, and pairs the room's SyncStatus frames with
// the frames they answer into each trace's expect lines.
func TestTheStatusPeerReadsEachCapturedTrace(t *testing.T) {
	t.Parallel()
	paths, err := filepath.Glob(filepath.Join("testdata", "status-frames", "*.trace"))
	if err != nil {
		t.Fatalf("list the traces: %v", err)
	}
	if len(paths) == 0 {
		t.Fatal("testdata/status-frames holds no trace; internal/dispatch/docs' TestCaptureTheStatusFrameFixtures captures them")
	}
	for _, path := range paths {
		t.Run(strings.TrimSuffix(filepath.Base(path), ".trace"), func(t *testing.T) {
			t.Parallel()
			trace, err := readStatusTrace(path)
			if err != nil {
				t.Fatal(err)
			}
			states, err := pairStatuses(trace.frames, trace.ended)
			if err != nil {
				t.Fatalf("pair the trace's SyncStatus frames: %v", err)
			}
			if !slices.Equal(states, trace.expect) {
				t.Errorf("the trace's frames pair to %q, and its expect lines are %q", states, trace.expect)
			}
		})
	}
}
