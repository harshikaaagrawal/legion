package agentstream

import (
	"context"
	"slices"
	"sync"
)

// Memory is an in-process Source. The e2e harness runs Dispatch with NATS disabled, so a browser
// test of the conversation view has no bus to take frames from; a test hook publishes into this
// instead. It is mounted only where Deps.TestHooksEnabled is set, and it holds a session's
// frames no longer than the session's viewers are attached.
type Memory struct {
	mu            sync.Mutex
	next          int
	viewers       map[string]map[int]func(Frame)
	replay        map[string]Frame
	history       map[historyKey]Frame
	responder     map[string]bool
	watchSeen     map[string]int
	interrupt     map[string]Frame
	interruptSeen map[string][]string
}

type historyKey struct {
	sessionID string
	before    string
}

func NewMemory() *Memory {
	return &Memory{
		replay:        make(map[string]Frame),
		history:       make(map[historyKey]Frame),
		responder:     make(map[string]bool),
		viewers:       make(map[string]map[int]func(Frame)),
		watchSeen:     make(map[string]int),
		interrupt:     make(map[string]Frame),
		interruptSeen: make(map[string][]string),
	}
}

func (m *Memory) Subscribe(sessionID string, deliver func(Frame)) (func(), error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.next
	m.next++
	session, found := m.viewers[sessionID]
	if !found {
		session = make(map[int]func(Frame))
		m.viewers[sessionID] = session
	}
	session[id] = deliver
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		delete(m.viewers[sessionID], id)
	}, nil
}

// Replay answers as a session would. A session this harness has not given a responder to is one
// nobody is listening for, which is the state a plugin that cannot stream leaves on the bus.
func (m *Memory) Replay(_ context.Context, sessionID string) (Frame, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.responder[sessionID] {
		return nil, ErrNoResponder
	}
	return m.replay[sessionID], nil
}

func (m *Memory) History(_ context.Context, sessionID, before string) (Frame, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	page, ok := m.history[historyKey{sessionID, before}]
	if !ok {
		return nil, ErrNoResponder
	}
	return page, nil
}

// SetHistory seeds a page for one cursor. An empty frame removes the answer.
func (m *Memory) SetHistory(sessionID, before string, frame Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := historyKey{sessionID, before}
	if len(frame) == 0 {
		delete(m.history, key)
		return
	}
	m.history[key] = frame
}

// ResetHistory removes all fixture history between browser tests.
func (m *Memory) ResetHistory() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.history)
}

func (m *Memory) Interrupt(send, _ context.Context, sessionID, turnID string) (Frame, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := send.Err(); err != nil {
		return nil, err
	}
	m.interruptSeen[sessionID] = append(m.interruptSeen[sessionID], turnID)
	frame, ok := m.interrupt[sessionID]
	if !ok {
		return nil, ErrNoResponder
	}
	return frame, nil
}

// SetInterrupt supplies the next and subsequent interrupt answers for sessionID.
func (m *Memory) SetInterrupt(sessionID string, frame Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.interrupt[sessionID] = frame
}

// Interrupts reports which turn IDs were requested for sessionID, in order.
func (m *Memory) Interrupts(sessionID string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.interruptSeen[sessionID])
}

func (m *Memory) Watch(sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.watchSeen[sessionID]++
	return nil
}

// Watches reports how many times a viewer has told sessionID it is attached.
func (m *Memory) Watches(sessionID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.watchSeen[sessionID]
}

// Viewers reports how many viewers are subscribed to sessionID's frames now.
func (m *Memory) Viewers(sessionID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.viewers[sessionID])
}

// SetReplay is what a session would answer a replay request with. Answering at all makes it a
// responder, exactly as a running session with a streaming plugin is.
func (m *Memory) SetReplay(sessionID string, frame Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.replay[sessionID] = frame
	m.responder[sessionID] = true
}

// SetResponder says whether anyone is listening on the session's control subject, without
// giving it a history: a live session that has produced nothing yet is a responder with no
// frames, and one on a plugin that predates the live view is not a responder at all.
func (m *Memory) SetResponder(sessionID string, responding bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.responder[sessionID] = responding
	if !responding {
		delete(m.replay, sessionID)
		for key := range m.history {
			if key.sessionID == sessionID {
				delete(m.history, key)
			}
		}
	}
}

// Publish fans a frame out to every viewer of sessionID, as the bus would.
func (m *Memory) Publish(sessionID string, frame Frame) {
	m.mu.Lock()
	delivers := make([]func(Frame), 0, len(m.viewers[sessionID]))
	for _, deliver := range m.viewers[sessionID] {
		delivers = append(delivers, deliver)
	}
	m.mu.Unlock()
	for _, deliver := range delivers {
		deliver(frame)
	}
}

// Drop ends every viewer's subscription for sessionID, as a connection lost on the way to the
// browser does. The relay's viewer reads a nil frame as the relay ending it (api/live_agent.go),
// which a session's own frame never is: a page rebuilds its transcript only from a new
// subscription's replay, so this is how the e2e suite gets a second one.
func (m *Memory) Drop(sessionID string) {
	m.Publish(sessionID, nil)
}
