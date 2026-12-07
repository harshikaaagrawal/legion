package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// bazelRemote is a running bazel-remote.
type bazelRemote struct {
	cmd      *exec.Cmd
	done     chan error
	stopOnce sync.Once
	grpcURL  string
	httpURL  string
}

// startBazelRemote starts bazel-remote with its store in dir and the flags given after the
// listeners, and waits until both listeners take a connection.
func (o *options) startBazelRemote(ctx context.Context, rec *recorder, dir string, extra ...string) (*bazelRemote, error) {
	if err := freshDir(dir); err != nil {
		return nil, err
	}
	grpcAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(o.grpcPort))
	httpAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(o.httpPort))
	args := o.bazelRemoteArgs()
	args = append(args, "--dir="+dir, "--max_size=1", "--grpc_address="+grpcAddr, "--http_address="+httpAddr)
	args = append(args, extra...)
	c := command{dir: o.scratch, args: args}
	rec.lines = append(rec.lines, c.String()+" &")
	fmt.Fprintf(rec.stderr, "+ %s &\n", c.String())
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = o.scratch
	cmd.Stdout = rec.stderr
	cmd.Stderr = rec.stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	br := &bazelRemote{cmd: cmd, done: make(chan error, 1), grpcURL: "grpc://" + grpcAddr, httpURL: "http://" + httpAddr}
	go func() { br.done <- cmd.Wait() }()
	deadline := time.Now().Add(3 * time.Minute)
	for _, addr := range []string{grpcAddr, httpAddr} {
		for {
			conn, err := net.DialTimeout("tcp", addr, time.Second)
			if err == nil {
				conn.Close()
				break
			}
			select {
			case err := <-br.done:
				return nil, fmt.Errorf("bazel-remote exited before it listened on %s: %v", addr, err)
			case <-ctx.Done():
				br.stop()
				return nil, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			if time.Now().After(deadline) {
				br.stop()
				return nil, fmt.Errorf("bazel-remote did not listen on %s within 3 minutes", addr)
			}
		}
	}
	return br, nil
}

func (o *options) bazelRemoteArgs() []string {
	if o.bazelRemote != "" {
		return []string{o.bazelRemote}
	}
	return []string{"go", "run", "github.com/buchgr/bazel-remote/v2@" + bazelRemoteVersion}
}

// stop ends bazel-remote (its whole process group, so a go run's child ends too); a second stop
// does nothing.
func (br *bazelRemote) stop() {
	if br == nil || br.cmd.Process == nil {
		return
	}
	br.stopOnce.Do(func() {
		_ = syscall.Kill(-br.cmd.Process.Pid, syscall.SIGTERM)
		select {
		case <-br.done:
		case <-time.After(30 * time.Second):
			_ = syscall.Kill(-br.cmd.Process.Pid, syscall.SIGKILL)
			<-br.done
		}
	})
}

// seed puts every entry of a Bazel disk cache (cas/<xx>/<hash>, ac/<xx>/<hash>) into
// bazel-remote through its HTTP API, CAS blobs first because bazel-remote checks that an
// ActionResult's blobs are there: the path an uploader of bazel-new takes into the bucket that
// each job's bazel-remote reads.
func (br *bazelRemote) seed(ctx context.Context, rec *recorder, diskCache string) error {
	count := map[string]int{}
	for _, kind := range []string{"cas", "ac"} {
		root := filepath.Join(diskCache, kind)
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			url := br.httpURL + "/" + kind + "/" + d.Name()
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
			if err != nil {
				return err
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			msg, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode/100 != 2 {
				return fmt.Errorf("PUT %s: %s: %s", url, resp.Status, msg)
			}
			count[kind]++
			return nil
		})
		if err != nil {
			return err
		}
	}
	rec.note("PUT each file of %s into bazel-remote's HTTP API at %s/cas/<hash> (%d) and then %s/ac/<hash> (%d)", diskCache, br.httpURL, count["cas"], br.httpURL, count["ac"])
	return nil
}

// recordingBackend is a stand-in of the HTTP proxy backend bazel-remote writes to
// (--http_proxy.url): it keeps each object bazel-remote PUTs, answers GET and HEAD from what it
// holds, and logs every request.
type recordingBackend struct {
	mu       sync.Mutex
	objects  map[string][]byte
	requests []string
	lastPut  time.Time
	server   *http.Server
	listener net.Listener
}

func startRecordingBackend() (*recordingBackend, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	b := &recordingBackend{objects: map[string][]byte{}, listener: l}
	b.server = &http.Server{Handler: b, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = b.server.Serve(l) }()
	return b, nil
}

func (b *recordingBackend) url() string { return "http://" + b.listener.Addr().String() }

func (b *recordingBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	status := http.StatusOK
	var body []byte
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			status = http.StatusBadRequest
			break
		}
		b.mu.Lock()
		b.objects[name] = data
		b.lastPut = time.Now()
		b.mu.Unlock()
	case http.MethodGet, http.MethodHead:
		b.mu.Lock()
		data, ok := b.objects[name]
		b.mu.Unlock()
		if !ok {
			status = http.StatusNotFound
		}
		body = data
	default:
		status = http.StatusMethodNotAllowed
	}
	b.mu.Lock()
	b.requests = append(b.requests, fmt.Sprintf("%s /%s %d", r.Method, name, status))
	b.mu.Unlock()
	if status == http.StatusOK && r.Method == http.MethodGet {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(status)
		_, _ = w.Write(body)
		return
	}
	w.WriteHeader(status)
}

// quiet waits until no PUT has come for the span given, after at least one, so bazel-remote's
// asynchronous uploads have drained.
func (b *recordingBackend) quiet(ctx context.Context, span time.Duration) error {
	deadline := time.Now().Add(5 * time.Minute)
	for {
		b.mu.Lock()
		last := b.lastPut
		b.mu.Unlock()
		if !last.IsZero() && time.Since(last) >= span {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("bazel-remote's uploads to the recording backend did not settle within 5 minutes")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (b *recordingBackend) stop() { _ = b.server.Close() }

// bucketObject is one object of objects.json.
type bucketObject struct {
	Name   string `json:"name"`
	Bytes  int    `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// write writes each object's bytes under dir/objects/<name>, objects.json (name, length,
// SHA-256, sorted by name) and requests.txt (every request in the order it came).
func (b *recordingBackend) write(dir string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	list := make([]bucketObject, 0, len(b.objects))
	for _, name := range slices.Sorted(maps.Keys(b.objects)) {
		data := b.objects[name]
		sum := sha256.Sum256(data)
		list = append(list, bucketObject{Name: name, Bytes: len(data), SHA256: hex.EncodeToString(sum[:])})
		path := filepath.Join(dir, "objects", filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "objects.json"), append(data, '\n'), 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "requests.txt"), []byte(strings.Join(b.requests, "\n")+"\n"), 0o644)
}
