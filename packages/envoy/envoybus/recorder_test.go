//go:build unix

package envoybus_test

import (
	"bytes"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/testport"
	"github.com/sjawhar/envoy/internal/testwait"
)

const wireMarker = "dispatch.rooms.doc-1.mark"

type roomWire struct {
	url     string
	mu      sync.Mutex
	streams []*bytes.Buffer
}

func recordRoomWire(t *testing.T, upstream string) *roomWire {
	t.Helper()
	target, err := url.Parse(upstream)
	require.NoError(t, err)
	listener, err := testport.ListenLoopback()
	require.NoError(t, err)
	recorder := &roomWire{url: "nats://" + listener.Addr().String()}
	var workers sync.WaitGroup
	workers.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			workers.Go(func() {
				defer client.Close()
				dial := net.Dialer{Timeout: 2 * time.Second}
				server, err := dial.DialContext(t.Context(), "tcp", target.Host)
				if err != nil {
					return
				}
				defer server.Close()
				stream := new(bytes.Buffer)
				recorder.mu.Lock()
				recorder.streams = append(recorder.streams, stream)
				recorder.mu.Unlock()
				var reader sync.WaitGroup
				reader.Go(func() {
					_, _ = io.Copy(client, server)
					_ = client.Close()
				})
				_, _ = io.Copy(server, io.TeeReader(client, wireWriter{&recorder.mu, stream}))
				_ = server.Close()
				reader.Wait()
			})
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		workers.Wait()
	})
	return recorder
}

type wireWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w wireWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

type roomFrame struct {
	command, subject, marker string
}

// roomFrames skips payload bytes, which can themselves look like a command.
// An incomplete last frame is ignored until the rest reaches the recorder.
func roomFrames(wire []byte) []roomFrame {
	var frames []roomFrame
	for len(wire) > 0 {
		line, rest, ok := bytes.Cut(wire, []byte("\r\n"))
		if !ok {
			break
		}
		wire = rest
		command, args, ok := strings.Cut(string(line), " ")
		if !ok {
			continue
		}
		subject, fields, _ := strings.Cut(args, " ")
		frame := roomFrame{command: command, subject: subject}
		switch frame.command {
		case "PUB", "HPUB":
			size, err := strconv.Atoi(fields[strings.LastIndexByte(fields, ' ')+1:])
			if err != nil || size < 0 || len(wire) < 2 || size > len(wire)-2 {
				return frames
			}
			if frame.subject == wireMarker && frame.command == "PUB" {
				if data, ok := openRoomFixture(frame.subject, wire[:size]); ok {
					frame.marker = string(data)
				}
			}
			wire = wire[size+2:]
		case "SUB":
		default:
			continue
		}
		frames = append(frames, frame)
	}
	return frames
}

func (r *roomWire) read() [][]roomFrame {
	r.mu.Lock()
	defer r.mu.Unlock()
	var all [][]roomFrame
	for _, stream := range r.streams {
		all = append(all, roomFrames(stream.Bytes()))
	}
	return all
}

func (r *roomWire) betweenMarkers(t *testing.T, pair int) []roomFrame {
	t.Helper()
	var result []roomFrame
	testwait.Eventually(t, "the recorder to hold the end marker", func() bool {
		for _, frames := range r.read() {
			start, seen := -1, 0
			for i, frame := range frames {
				switch frame.marker {
				case "start":
					start = i
				case "end":
					if start < 0 {
						continue
					}
					seen++
					if seen == pair {
						result = frames[start+1 : i]
						return true
					}
					start = -1
				}
			}
		}
		return false
	})
	return result
}
