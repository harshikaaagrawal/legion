package docs

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygsync "github.com/reearth/ygo/sync"

	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The variables TestCaptureTheStatusFrameFixtures reads. It writes nothing unless the first names
// a directory, so a run of the package's tests leaves the fixtures alone.
const (
	// statusFramesDirectoryEnv names the directory the traces are written to, the
	// cmd/dispatch/testdata/status-frames of the checkout they are for.
	statusFramesDirectoryEnv = "DISPATCH_CAPTURE_STATUS_FRAMES"
	// statusFramesCommitEnv names the commit the service under capture is built from, in 40
	// lowercase hex digits. Each trace names it, and the test cannot read it off the code it runs.
	statusFramesCommitEnv = "DISPATCH_CAPTURE_STATUS_FRAMES_COMMIT"
	// statusFramesOwedEnv, set to 1, adds the row owed-status-at-the-end, whose trace holds only on
	// a service whose room answers an edit once what the room integrated of it is stored.
	statusFramesOwedEnv = "DISPATCH_CAPTURE_STATUS_FRAMES_OWED"
)

// fullCommitID is the form statusFramesCommitEnv takes: a whole commit ID, never an abbreviation,
// which a later commit can make ambiguous, or a branch name, which moves.
var fullCommitID = regexp.MustCompile(`^[0-9a-f]{40}$`)

// The Hocuspocus message types the capture's page reads and writes beside the awareness update
// (hocuspocusAwareness): the type that follows the document's name in each message (ygo
// provider/websocket/server.go).
const (
	hocuspocusSyncType           = 0
	hocuspocusQueryAwarenessType = 3
	hocuspocusSyncStatusType     = 8
)

// The expect lines of a trace: the state of one frame the page sent that the room answers with a
// SyncStatus (a sync SyncStep2 or Update), in the order the frames were sent.
const (
	// frameAcknowledged: the room answered the frame with a SyncStatus of 1.
	frameAcknowledged = "acknowledged"
	// frameNotStored: the room answered the frame with a SyncStatus of 0.
	frameNotStored = "not-stored"
	// frameNoAnswer: the server ended the socket before it answered the frame.
	frameNoAnswer = "no-answer"
	// framePending: the capture stopped reading with the frame unanswered and the socket open.
	framePending = "pending"
)

// owedEditHold is how long the row owed-status-at-the-end holds the store of its edit. It covers
// the steps from the hold to the room's close of the socket, which take milliseconds; a hold that
// ran out first would let the edit's answer go out before the close, and the row then fails on
// that answer rather than write a trace that says the edit was unanswered. The room's close waits
// for the held store, so the row takes this long.
const owedEditHold = 10 * time.Second

// statusFrameShape is one trace the capture writes: its name, which is its file's; what it
// arranges, in a sentence the trace carries as a comment; whether it is the row statusFramesOwedEnv
// adds; the expect line of each frame its page sends that the room answers with a SyncStatus, in
// the order sent, written as the row arranged them and never read off the trace; and the steps
// that arrange it, on a page's socket to a room of the row's own, returning that socket once the
// trace is whole.
type statusFrameShape struct {
	name    string
	about   string
	owed    bool
	expect  []string
	arrange func(t *testing.T) *statusFramePage
}

var statusFrameShapes = []statusFrameShape{
	{
		name:   "edit-answered-1",
		about:  "A writable page's handshake, then one edit: the room answers the page's SyncStep2 and the edit with a SyncStatus of 1 each.",
		expect: []string{frameAcknowledged, frameAcknowledged},
		arrange: func(t *testing.T) *statusFramePage {
			_, artifactID, serverURL := statusFrameRoom(t)
			socket := dialStatusFramePage(t, serverURL, artifactID, writableStatusFramePage())
			socket.handshake()
			socket.sendSync(ygsync.EncodeUpdate(typedParagraph(t, "An edit the room answers.")))
			socket.readUntil("the room's SyncStatus for the edit", func() bool { return len(socket.statuses) == 2 })
			return socket
		},
	},
	{
		name:   "edit-answered-0",
		about:  "A page the room admits read-only, since it creates above the schema version the server reads: the room answers its handshake's SyncStep2, which carries nothing the room lacks, with 1, and its edit with 0.",
		expect: []string{frameAcknowledged, frameNotStored},
		arrange: func(t *testing.T) *statusFramePage {
			_, artifactID, serverURL := statusFrameRoom(t)
			socket := dialStatusFramePage(t, serverURL, artifactID, page(pmdoc.SchemaVersion()+1, pmdoc.SchemaVersion()+1))
			socket.handshake()
			socket.sendSync(ygsync.EncodeUpdate(typedParagraph(t, "An edit of a read-only page.")))
			socket.readUntil("the room's SyncStatus for the edit", func() bool { return len(socket.statuses) == 2 })
			return socket
		},
	},
	{
		name:   "query-awareness",
		about:  "A writable page's handshake, then a QueryAwareness, which the room answers with its awareness.",
		expect: []string{frameAcknowledged},
		arrange: func(t *testing.T) *statusFramePage {
			_, artifactID, serverURL := statusFrameRoom(t)
			socket := dialStatusFramePage(t, serverURL, artifactID, writableStatusFramePage())
			socket.handshake()
			before := socket.awareness
			socket.send(documentMessage(artifactID, hocuspocusQueryAwarenessType, nil))
			socket.readUntil("the room's answer to the QueryAwareness", func() bool { return socket.awareness > before })
			return socket
		},
	},
	{
		name:   "room-sync",
		about:  "A writable page's handshake, in which the room sends its SyncStep1 and its SyncStep2, then an edit of another page of the room, which the room relays to this page as an Update.",
		expect: []string{frameAcknowledged},
		arrange: func(t *testing.T) *statusFramePage {
			_, artifactID, serverURL := statusFrameRoom(t)
			socket := dialStatusFramePage(t, serverURL, artifactID, writableStatusFramePage())
			socket.handshake()
			before := socket.updates
			other := mustDialPage(t, serverURL, artifactID, writableStatusFramePage())
			sendUpdate(t, other, artifactID, typedParagraph(t, "An edit another page of the room makes."))
			socket.readUntil("the other page's edit, relayed by the room", func() bool { return socket.updates > before })
			return socket
		},
	},
	{
		name:   "owed-status-at-the-end",
		about:  "A writable page's handshake, then an edit whose store a persistence hold keeps, then the room's close, which ends the socket with the edit unanswered.",
		owed:   true,
		expect: []string{frameAcknowledged, frameNoAnswer},
		arrange: func(t *testing.T) *statusFramePage {
			service, artifactID, serverURL := statusFrameRoom(t)
			socket := dialStatusFramePage(t, serverURL, artifactID, writableStatusFramePage())
			socket.handshake()
			// Every store before the edit's has landed, so the room's next durable append is the
			// edit's own.
			waitForLandedAppends(t, service, artifactID)
			if err := service.HoldRoomPersistence(artifactID, owedEditHold); err != nil {
				t.Fatalf("hold the room's appends: %v", err)
			}
			socket.sendSync(ygsync.EncodeUpdate(typedParagraph(t, "An edit whose store the hold keeps.")))
			waitFor(t, roomWait(t), "the room to take the edit and wait on its store", func() bool {
				return service.hasDurableAppend(artifactID)
			})
			closed := make(chan error, 1)
			go func() { closed <- service.srv.CloseRoom(artifactID, true) }()
			socket.readToTheEnd("the room's close of the socket")
			if err := testwait.Receive(t, "the room's close to return once the held store ends", closed); err != nil {
				t.Fatalf("close the room: %v", err)
			}
			return socket
		},
	},
}

// TestCaptureTheStatusFrameFixtures writes the traces cmd/dispatch's
// TestTheStatusPeerReadsEachCapturedTrace reads: for each shape, every message one page's
// document socket wrote and read, from the dial to the end of the capture, with how the socket
// ended and the state of each frame the page sent that the room answers with a SyncStatus. It
// runs only when statusFramesDirectoryEnv names a directory, and then needs statusFramesCommitEnv.
// The row owed-status-at-the-end runs only with statusFramesOwedEnv=1 too: it holds only where the
// room answers an edit once what the room integrated of it is stored, which a room that answers
// when it applies the edit does not.
//
// Each row checks that its run bore out its expect lines before it writes them: the SyncStatus
// flags the page read are, in order, the 1 of each acknowledged frame and the 0 of each frame not
// stored; the socket ended where a frame has no answer and is open where one is pending; and the
// page sent one frame the room answers for each expect line. A row whose run did otherwise fails
// and writes no trace.
func TestCaptureTheStatusFrameFixtures(t *testing.T) {
	t.Parallel()
	directory := os.Getenv(statusFramesDirectoryEnv)
	if directory == "" {
		t.Skipf("%s is unset; set it to the directory the traces are written to, cmd/dispatch/testdata/status-frames, with %s naming the commit they are captured at",
			statusFramesDirectoryEnv, statusFramesCommitEnv)
	}
	commit := os.Getenv(statusFramesCommitEnv)
	if !fullCommitID.MatchString(commit) {
		t.Fatalf("%s=%q; set it to the whole commit ID, in lowercase hex, of the tree under capture", statusFramesCommitEnv, commit)
	}
	ygo, err := ygoBuild()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Fatalf("make the traces' directory: %v", err)
	}
	owed := os.Getenv(statusFramesOwedEnv) == "1"
	for _, shape := range statusFrameShapes {
		if shape.owed && !owed {
			t.Logf("%s is not captured: it runs only with %s=1, on a tree whose room answers an edit once what it integrated is stored", shape.name, statusFramesOwedEnv)
			continue
		}
		t.Run(shape.name, func(t *testing.T) {
			t.Parallel()
			socket := shape.arrange(t)
			socket.requireArranged(shape.expect)
			path := filepath.Join(directory, shape.name+".trace")
			if err := os.WriteFile(path, socket.trace(shape, commit, ygo), 0o644); err != nil {
				t.Fatalf("write the trace: %v", err)
			}
			t.Logf("wrote %s: %d messages, end %s, expect %v", path, len(socket.lines), socket.end(), shape.expect)
		})
	}
}

// ygoBuild is the module and version of ygo the test binary was built with, as a trace names it:
// the replacement go.mod puts in place of github.com/reearth/ygo, or that module itself.
func ygoBuild() (string, error) {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "", errors.New("the test binary carries no build information to name the ygo it was built with")
	}
	for _, module := range info.Deps {
		if module.Path != "github.com/reearth/ygo" {
			continue
		}
		if module.Replace != nil {
			module = module.Replace
		}
		if module.Version == "" {
			return "", fmt.Errorf("the test binary was built with ygo from %s, which has no version for a trace to name", module.Path)
		}
		return module.Path + " " + module.Version, nil
	}
	return "", errors.New("the test binary's build information names no module for github.com/reearth/ygo")
}

// statusFrameRoom is a document on an open issue with its seeded text stored, served over HTTP by
// a service of its own on a database of its own whose room appends a test can hold
// (newHeldAppendsService). Its settlement waits an hour, so no repair of the room's sends a page a
// frame the row did not arrange.
func statusFrameRoom(t *testing.T) (service *Service, artifactID, serverURL string) {
	t.Helper()
	database := storetest.Open(t)
	artifactID = createDocument(t, database, "before")
	service, server := newHeldAppendsService(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	return service, artifactID, server.URL
}

// writableStatusFramePage is the query of a page the room admits writable: one that reads and
// creates what this process does.
func writableStatusFramePage() url.Values {
	return page(pmdoc.SchemaVersion(), pmdoc.SchemaCreatable())
}

// statusFramePage is one page's document socket that records every whole websocket message it
// writes and reads, in the order it wrote or read them, and behaves as a browser's provider does:
// it applies each sync message of the room's to its own copy of the document and answers the
// room's SyncStep1 with a SyncStep2. It counts what a row waits for: the flag of each SyncStatus,
// in order, the SyncStep2, Update and awareness messages it read, and the frames it sent that the
// room answers with a SyncStatus. One goroutine, the row's, writes and reads it.
type statusFramePage struct {
	t          *testing.T
	connection *gws.Conn
	artifactID string
	doc        *crdt.Doc
	// lines are the trace's message lines: "sent <hex>" and "read <hex>".
	lines     []string
	statuses  []uint64
	step2s    int
	updates   int
	awareness int
	answered  int
	// ended is the error the read that found the socket's end returned, nil while it is open.
	ended error
}

// dialStatusFramePage opens a page's socket to artifactID's room presenting query (mustDialPage).
// It closes when the test ends.
func dialStatusFramePage(t *testing.T, serverURL, artifactID string, query url.Values) *statusFramePage {
	t.Helper()
	return &statusFramePage{
		t:          t,
		connection: mustDialPage(t, serverURL, artifactID, query),
		artifactID: artifactID,
		doc:        crdt.New(),
	}
}

// send writes message to the room and records it.
func (s *statusFramePage) send(message []byte) {
	s.t.Helper()
	if err := s.connection.WriteMessage(gws.BinaryMessage, message); err != nil {
		s.t.Fatalf("send a message to the room: %v", err)
	}
	s.lines = append(s.lines, "sent "+hex.EncodeToString(message))
}

// sendSync sends syncMessage in a Hocuspocus sync message, as a provider does, and counts it when
// the room answers it with a SyncStatus: a SyncStep2 or an Update.
func (s *statusFramePage) sendSync(syncMessage []byte) {
	s.t.Helper()
	kind, _, err := ygsync.ReadSyncMessage(syncMessage)
	if err != nil {
		s.t.Fatalf("read the sync message the page sends: %v", err)
	}
	s.send(hocuspocusSyncMessage(s.artifactID, syncMessage))
	if kind == ygsync.MsgSyncStep2 || kind == ygsync.MsgUpdate {
		s.answered++
	}
}

// handshake is a provider's opening: the page asks for the document with its SyncStep1, answers
// the room's SyncStep1 with its SyncStep2, and reads until it holds the room's answer, which a
// SyncStep2 ends, and the SyncStatus of its own SyncStep2.
func (s *statusFramePage) handshake() {
	s.t.Helper()
	s.sendSync(ygsync.EncodeSyncStep1(s.doc))
	s.readUntil("the room's document and its SyncStatus for the page's SyncStep2", func() bool {
		return s.step2s == 1 && len(s.statuses) == 1
	})
}

// readUntil reads the room's messages until done holds, failing the test, naming what it waited
// for, when the socket ends first.
func (s *statusFramePage) readUntil(what string, done func() bool) {
	s.t.Helper()
	for !done() {
		if s.ended != nil {
			s.t.Fatalf("the socket ended (%v) before %s", s.ended, what)
		}
		s.readOne(what)
	}
}

// readToTheEnd reads the room's messages until the socket ends.
func (s *statusFramePage) readToTheEnd(what string) {
	s.t.Helper()
	for s.ended == nil {
		s.readOne(what)
	}
}

// readOne reads the room's next message, until rowDeadline, and records it. A read that fails on
// anything but that deadline is the socket's end: a close frame, or the connection closed under
// it. A read that reaches the deadline fails the test, naming what it waited for. A sync message
// is applied to the page's copy of the document, and the room's SyncStep1 answered with the page's
// SyncStep2; the flag of a SyncStatus and each SyncStep2, Update and awareness message are
// counted.
func (s *statusFramePage) readOne(what string) {
	s.t.Helper()
	_ = s.connection.SetReadDeadline(rowDeadline(s.t))
	_, message, err := s.connection.ReadMessage()
	if err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			s.t.Fatalf("the socket was still open at the read deadline, waiting for %s: %v", what, err)
		}
		s.ended = err
		return
	}
	s.lines = append(s.lines, "read "+hex.EncodeToString(message))
	_, kind, read, named := documentMessageKind(message)
	if !named {
		s.t.Fatalf("read the document name and type of the room's message %x", message)
	}
	switch kind {
	case hocuspocusSyncType:
		payload := message[read:]
		syncKind, _, err := ygsync.ReadSyncMessage(payload)
		if err != nil {
			s.t.Fatalf("read the room's sync message %x: %v", message, err)
		}
		reply, err := ygsync.ApplySyncMessage(s.doc, payload, nil)
		if err != nil {
			s.t.Fatalf("apply the room's sync message %x: %v", message, err)
		}
		switch syncKind {
		case ygsync.MsgSyncStep1:
			s.sendSync(reply)
		case ygsync.MsgSyncStep2:
			s.step2s++
		case ygsync.MsgUpdate:
			s.updates++
		}
	case hocuspocusAwareness:
		s.awareness++
	case hocuspocusSyncStatusType:
		flag, err := encoding.NewDecoder(message[read:]).ReadVarUint()
		if err != nil {
			s.t.Fatalf("read the flag of the room's SyncStatus %x: %v", message, err)
		}
		s.statuses = append(s.statuses, flag)
	}
}

// requireArranged fails the test unless the run bore out expect: the page sent one frame the room
// answers with a SyncStatus for each expect line, the flags it read are, in order, 1 for each
// acknowledged frame and 0 for each frame not stored, and the socket ended where a frame has no
// answer and is open where one is pending.
func (s *statusFramePage) requireArranged(expect []string) {
	s.t.Helper()
	if len(expect) != s.answered {
		s.t.Fatalf("the row expects %d frames the room answers with a SyncStatus, and the page sent %d", len(expect), s.answered)
	}
	var flags []uint64
	for _, state := range expect {
		switch state {
		case frameAcknowledged:
			flags = append(flags, 1)
		case frameNotStored:
			flags = append(flags, 0)
		case frameNoAnswer:
			if s.ended == nil {
				s.t.Fatal("the row expects a frame with no answer, and the socket is still open")
			}
		case framePending:
			if s.ended != nil {
				s.t.Fatalf("the row expects a frame still pending, and the socket ended (%v)", s.ended)
			}
		default:
			s.t.Fatalf("the row expects %q, which is no state a trace names", state)
		}
	}
	if !slices.Equal(s.statuses, flags) {
		s.t.Fatalf("the page read the SyncStatus flags %v, and the row's expect lines %v call for %v", s.statuses, expect, flags)
	}
}

// end is the trace's end line's word: closed once the server ended the socket, open while it is
// open.
func (s *statusFramePage) end() string {
	if s.ended != nil {
		return "closed"
	}
	return "open"
}

// trace is the file of the row's trace: its two header comments, the shape's sentence as a
// comment, each message line, the end line, and the shape's expect lines.
func (s *statusFramePage) trace(shape statusFrameShape, commit, ygo string) []byte {
	var trace strings.Builder
	fmt.Fprintf(&trace, "# status-frames trace %s\n", shape.name)
	fmt.Fprintf(&trace, "# captured at %s with %s by TestCaptureTheStatusFrameFixtures\n", commit, ygo)
	fmt.Fprintf(&trace, "# %s\n", shape.about)
	for _, line := range s.lines {
		trace.WriteString(line + "\n")
	}
	fmt.Fprintf(&trace, "end %s\n", s.end())
	for _, state := range shape.expect {
		fmt.Fprintf(&trace, "expect %s\n", state)
	}
	return []byte(trace.String())
}
