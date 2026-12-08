package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pires/go-proxyproto"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testport"
	"github.com/sjawhar/envoy/internal/testwait"
)

func TestListenerProxyPortUsesInheritedHostAndSharesAPI(t *testing.T) {
	t.Parallel()
	cmd := exec.Command(cmdtest.Build(t, "envoy-listener"))
	cmd.Env = []string{
		"ENVOY_MACHINE_ID=proxy-listener-test",
		"NATS_URLS=" + testnats.URL(t),
		"ENVOY_API_TOKEN=" + listenerTestToken,
		"ENVOY_LISTEN_FD=3",
		"ENVOY_PROXY_PORT=0",
	}
	primary, err := testport.ListenLoopback()
	if err != nil {
		t.Fatal(err)
	}
	mainAddr := primary.Addr().(*net.TCPAddr)
	file, err := primary.(*net.TCPListener).File()
	_ = primary.Close() // The descriptor being passed now holds the socket.
	if err != nil {
		t.Fatal(err)
	}
	cmd.ExtraFiles = []*os.File{file}
	process := cmdtest.Start(t, "the listener with a PROXY port", cmd)
	if got := listeningAddr(t, process); got != mainAddr.String() {
		t.Fatalf("main address = %s, want the inherited %s", got, mainAddr)
	}
	const listening = `"msg":"envoy-listener PROXY listening"`
	process.WaitForOutput(t, listening, "envoy-listener ready (NATS connected)")
	started := soleRecord(t, process.Output.Lines(listening))
	proxyAddr, _ := started["addr"].(string)
	proxyHost, proxyPort, err := net.SplitHostPort(proxyAddr)
	if err != nil || proxyHost != mainAddr.IP.String() || proxyPort == "0" || proxyAddr == mainAddr.String() {
		t.Fatalf("PROXY address = %q, want a separate bound port on %s", proxyAddr, mainAddr.IP)
	}

	const incorrectToken = "not-the-listener-token"
	requirePublish := func(t *testing.T, conn net.Conn, header, token, wantPeer string) {
		t.Helper()
		wantStatus, wantCredential, wantOutcome, wantBody := http.StatusBadRequest, "shared_token", "invalid_request", "topic must begin"
		wantTopic := "not-a-notification"
		if token != listenerTestToken {
			wantStatus, wantCredential, wantOutcome, wantBody = http.StatusUnauthorized, "", "auth_refused", "unauthorized"
			wantTopic = ""
		}
		if wantPeer == "" {
			wantPeer = conn.LocalAddr().String()
		}
		start := process.Output.Len()
		writeProxyTestRequest(t, conn, header, token)
		status, body := readProxyTestResponse(t, conn)
		if status != wantStatus || !strings.Contains(body, wantBody) {
			t.Fatalf("publish answered %d %s, want %d containing %q", status, body, wantStatus, wantBody)
		}
		assertRecordFields(t, proxyRecordAfter(t, process, start, wantPeer), map[string]any{
			"msg": "listener publish", "route": "/v1/messages/publish", "peer": wantPeer,
			"status": float64(wantStatus), "credential": wantCredential, "outcome": wantOutcome, "topic": wantTopic,
		})
	}

	t.Run("plain main port", func(t *testing.T) {
		requirePublish(t, dialProxyTest(t, mainAddr.String()), "", listenerTestToken, "")
	})
	t.Run("v1 while another header is incomplete", func(t *testing.T) {
		slow := dialProxyTest(t, proxyAddr)
		if _, err := io.WriteString(slow, "PRO"); err != nil {
			t.Fatal(err)
		}
		requirePublish(t, dialProxyTest(t, proxyAddr), proxyTestV1Header, listenerTestToken, "198.51.100.21:40021")
		// Complete the first header only after the other connection was served. It must still work.
		requirePublish(t, slow, "XY TCP4 198.51.100.22 203.0.113.10 40022 9020\r\n", listenerTestToken, "198.51.100.22:40022")
	})
	t.Run("v2 IPv6 source", func(t *testing.T) {
		// v2 PROXY, TCP over IPv6, 36 bytes: two addresses and two ports.
		header := []byte("\r\n\r\n\x00\r\nQUIT\n\x21\x21\x00\x24")
		header = append(header, net.ParseIP("2001:db8::21").To16()...)
		header = append(header, net.ParseIP("2001:db8::10").To16()...)
		header = binary.BigEndian.AppendUint16(header, 40023)
		header = binary.BigEndian.AppendUint16(header, 9020)
		requirePublish(t, dialProxyTest(t, proxyAddr), string(header), listenerTestToken, "[2001:db8::21]:40023")
	})
	t.Run("both ports refuse the same bad bearer", func(t *testing.T) {
		requirePublish(t, dialProxyTest(t, mainAddr.String()), "", incorrectToken, "")
		requirePublish(t, dialProxyTest(t, proxyAddr), "PROXY TCP4 198.51.100.24 203.0.113.10 40024 9020\r\n", incorrectToken, "198.51.100.24:40024")
	})
	const mainClaimedPeer = "198.51.100.26:40026"
	t.Run("main port reads a PROXY header as plain HTTP", func(t *testing.T) {
		conn := dialProxyTest(t, mainAddr.String())
		writeProxyTestRequest(t, conn, "PROXY TCP4 198.51.100.26 203.0.113.10 40026 9020\r\n", listenerTestToken)
		status, body := readProxyTestResponse(t, conn)
		if status != http.StatusBadRequest || strings.Contains(body, "topic must begin") {
			t.Fatalf("a PROXY line on the main port answered %d %s, want net/http's bad request", status, body)
		}
	})

	badHeaders := []struct{ name, header string }{
		{"missing header", ""},
		{"malformed v1", "PROXY TCP4 invalid-header-sentinel 203.0.113.10 40000 9020\r\n"},
		{"v1 UNKNOWN has no peer", "PROXY UNKNOWN\r\n"},
		{"v2 LOCAL has no peer", "\r\n\r\n\x00\r\nQUIT\n\x20\x00\x00\x00"},
	}
	const rejected = `"msg":"listener PROXY connection rejected"`
	for _, row := range badHeaders {
		t.Run(row.name, func(t *testing.T) {
			conn := dialProxyTest(t, proxyAddr)
			peer := conn.LocalAddr().String()
			start := process.Output.Len()
			writeProxyTestRequest(t, conn, row.header, listenerTestToken)
			var first [1]byte
			if n, err := conn.Read(first[:]); n != 0 || !(errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)) {
				t.Fatalf("read after rejected header gave %d bytes and %v; want the connection closed without an HTTP answer", n, err)
			}
			assertRecordFields(t, proxyRecordAfter(t, process, start, peer), map[string]any{
				"msg": "listener PROXY connection rejected", "peer": peer, "reason": "invalid_or_missing_header",
			})
		})
	}

	process.Terminate(t)
	process.WaitExit(t, "SIGTERM")
	output := process.Output.String()
	if !strings.Contains(output, "envoy-listener shutdown complete") {
		t.Fatalf("the listener did not complete its shutdown:\n%s", output)
	}
	if count := strings.Count(output, rejected); count != len(badHeaders) {
		t.Errorf("logged %d PROXY refusals, want %d: %s", count, len(badHeaders), process.Output.Lines(rejected))
	}
	if strings.Contains(output, `"peer":`+strconv.Quote(mainClaimedPeer)) {
		t.Error("the main port logged a peer from a PROXY header")
	}
	for _, text := range []string{"invalid-header-sentinel", listenerTestToken, incorrectToken, callerTestMessage, callerTestPayload} {
		if strings.Contains(output, text) {
			t.Error("listener logs contain header, token or message bytes")
		}
	}
}

func TestListenerProxyPortKeepsInheritedIPv6WildcardMode(t *testing.T) {
	t.Parallel()
	for _, network := range []string{"tcp6", "tcp"} {
		t.Run(network, func(t *testing.T) {
			primary, err := net.ListenTCP(network, &net.TCPAddr{IP: net.IPv6unspecified})
			if errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EADDRNOTAVAIL) {
				t.Skipf("IPv6 wildcard unavailable: %v", err)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer primary.Close()
			file, err := primary.File()
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			// This is the socket conversion used to adopt ENVOY_LISTEN_FD.
			inherited, err := net.FileListener(file)
			if err != nil {
				t.Fatal(err)
			}
			defer inherited.Close()

			listener, err := listenProxyHTTP(inherited.(*net.TCPListener), "0", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			addr := listener.Addr().(*net.TCPAddr)
			if !addr.IP.Equal(net.IPv6unspecified) || addr.Port == 0 || addr.Port == primary.Addr().(*net.TCPAddr).Port {
				t.Fatalf("PROXY socket = %s, want a separate port on [::]", addr)
			}
			// [::] names both modes, and an IPv6-only socket does not hold the IPv4 port of its
			// number: the kernel may give it a port an IPv4 listener already has, so a dial of
			// 127.0.0.1 there can reach another program. Compare the actual socket options.
			want := kernelIPv6Only(t, primary)
			if got := kernelIPv6Only(t, listener.(*proxyHTTPListener).TCPListener); got != want {
				t.Fatalf("PROXY socket IPV6_V6ONLY = %t, primary %s socket's = %t", got, network, want)
			}
			t.Logf("primary %s socket and its PROXY socket: IPV6_V6ONLY = %t", network, want)
		})
	}
}

func TestListenerProxyPortPreservesCloseWrite(t *testing.T) {
	t.Parallel()
	primary, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer primary.Close()
	listener, err := listenProxyHTTP(primary, "0", logging.NewWithWriter("test", io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	conn := dialProxyTest(t, listener.Addr().String())
	if _, err := io.WriteString(conn, proxyTestV1Header); err != nil {
		t.Fatal(err)
	}
	accepted, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.Close()
	if deadline, ok := testwait.Context(t).Deadline(); ok {
		if err := accepted.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	if peer := accepted.RemoteAddr().String(); peer != "198.51.100.21:40021" {
		t.Fatalf("PROXY peer = %s, want 198.51.100.21:40021", peer)
	}
	// net/http uses this interface to send a FIN while the read side is still open.
	half, ok := accepted.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("accepted PROXY connection does not expose CloseWrite to net/http")
	}
	if err := half.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if n, err := conn.Read(b[:]); n != 0 || err != io.EOF {
		t.Fatalf("read after CloseWrite = %d bytes, %v, want EOF", n, err)
	}
	if _, err := io.WriteString(conn, "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(accepted, b[:]); err != nil || b[0] != 'x' {
		t.Fatalf("server read after CloseWrite = %q, %v, want x", b, err)
	}
}

func TestListenerProxyPortRejectsMissingHeaderBeforeHTTP(t *testing.T) {
	t.Parallel()
	primary, err := testport.ListenLoopback()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	listener, err := listenProxyHTTP(primary.(*net.TCPListener), "0", logging.NewWithWriter("test", io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	deadline := time.Now().Add(listenerWaitBound(t))
	if err := listener.(*proxyHTTPListener).SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}

	client := dialProxyTest(t, listener.Addr().String())
	if _, err := io.WriteString(client, "\x00listener-test-marker"); err != nil {
		t.Fatal(err)
	}
	accepted, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.Close()
	if err := accepted.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}

	// Follow net/http's call order without starting an HTTP server.
	accepted.RemoteAddr()
	var b [1]byte
	if n, err := accepted.Read(b[:]); n != 0 || !errors.Is(err, proxyproto.ErrNoProxyProtocol) {
		t.Fatalf("server read without a PROXY header = %d bytes, %v, want 0 bytes and %v", n, err, proxyproto.ErrNoProxyProtocol)
	}
}

func TestListenerRefusesInvalidOrOccupiedProxyPort(t *testing.T) {
	t.Parallel()
	binary := cmdtest.Build(t, "envoy-listener")
	occupied, err := testport.ListenLoopback()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = occupied.Close() })
	addr := occupied.Addr().(*net.TCPAddr)
	noNATS := "nats://" + testport.Refused(t)
	for _, row := range []struct{ name, port, want string }{
		{"-1", "-1", "ENVOY_PROXY_PORT must be an integer from 0 to 65535"},
		{"65536", "65536", "ENVOY_PROXY_PORT must be an integer from 0 to 65535"},
		{"not-a-port", "not-a-port", "ENVOY_PROXY_PORT must be an integer from 0 to 65535"},
		{"occupied", strconv.Itoa(addr.Port), "bind ENVOY_PROXY_PORT"},
	} {
		t.Run(row.name, func(t *testing.T) {
			cmd := exec.Command(binary)
			cmd.Env = []string{
				"ENVOY_MACHINE_ID=invalid-proxy-port",
				"NATS_URLS=" + noNATS,
				"ENVOY_API_TOKEN=" + listenerTestToken,
				"ENVOY_LISTEN_HOST=" + addr.IP.String(),
				"PORT=0",
				"ENVOY_PROXY_PORT=" + row.port,
			}
			process := refusedStart(t, cmd)
			if output := process.Output.String(); !strings.Contains(output, row.want) {
				t.Fatalf("start did not refuse the PROXY port with %q:\n%s", row.want, output)
			}
		})
	}
}

const proxyTestV1Header = "PROXY TCP4 198.51.100.21 203.0.113.10 40021 9020\r\n"

// A later connection can reuse a kernel-assigned source port. Count only lines written after
// this request began, and wait for a complete line before decoding it.
func proxyRecordAfter(t *testing.T, process *cmdtest.Process, start int, peer string) map[string]any {
	t.Helper()
	match := `"peer":` + strconv.Quote(peer)
	lines := testwait.Until(t, "a listener record for "+peer, func() (string, bool) {
		output := process.Output.String()[start:]
		var matched strings.Builder
		for line := range strings.Lines(output) {
			if strings.HasSuffix(line, "\n") && strings.Contains(line, match) {
				matched.WriteString(line)
			}
		}
		if matched.Len() == 0 {
			return output, false
		}
		return matched.String(), true
	})
	return soleRecord(t, lines)
}

func dialProxyTest(t *testing.T, address string) net.Conn {
	t.Helper()
	ctx := testwait.Context(t)
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	return conn
}

func writeProxyTestRequest(t *testing.T, conn net.Conn, header, token string) {
	t.Helper()
	if _, err := fmt.Fprintf(conn, "%sPOST /v1/messages/publish HTTP/1.1\r\nHost: %s\r\nConnection: close\r\nAuthorization: Bearer %s\r\nX-Forwarded-For: 203.0.113.251\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",
		header, conn.RemoteAddr(), token, len(callerTestBody), callerTestBody); err != nil {
		t.Fatal(err)
	}
}

func readProxyTestResponse(t *testing.T, conn net.Conn) (int, string) {
	t.Helper()
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, string(body)
}

// kernelIPv6Only reads a listening socket's IPV6_V6ONLY from the kernel directly. It must not
// use proxyPrimaryIPv6Only: the test checks the mode that reader chose, so a wrong answer of
// that reader must fail the test, not stand on both sides of the comparison.
func kernelIPv6Only(t *testing.T, ln *net.TCPListener) bool {
	t.Helper()
	raw, err := ln.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v6Only int
	if controlErr := raw.Control(func(fd uintptr) {
		v6Only, err = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY)
	}); controlErr != nil {
		t.Fatal(controlErr)
	}
	if err != nil {
		t.Fatalf("read IPV6_V6ONLY of %s: %v", ln.Addr(), err)
	}
	return v6Only != 0
}
