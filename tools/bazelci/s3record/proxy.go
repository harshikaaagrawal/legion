package s3record

import (
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
)

// ProxyOptions configure NewProxy.
type ProxyOptions struct {
	// Endpoint is the S3 endpoint's host (s3.us-east-1.amazonaws.com), and Bucket the bucket's
	// name: the proxy forwards a request for Endpoint (path-style) or for <Bucket>.<Endpoint>
	// (virtual-hosted), on port 80, and refuses every other host.
	Endpoint, Bucket string
	// Upstream sends the forwarded requests; nil is DefaultUpstream.
	Upstream http.RoundTripper
	// Recorder takes each forwarded request's record; it must be set.
	Recorder *Recorder
	// Log takes a line for each refused request and each request that got no answer.
	Log io.Writer
}

// DefaultUpstream is the transport the proxy forwards with: net/http's default one with no proxy
// of its own, since the job's HTTP_PROXY names this very proxy, and with no compression asked for,
// so each answer's bytes are the ones S3 sent. It keeps as many idle connections to a host as in
// all, not net/http's 2 per host: it reaches the S3 endpoint's host alone, S3 answers over
// HTTP/1.1, so each request in flight holds a connection of its own, and bazel-remote's reads and
// the upload's and the daily comparison's 16 workers come in bursts, after each of which a cap of
// 2 would close the other connections and the next burst would dial them all again.
func DefaultUpstream() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DisableCompression = true
	t.MaxIdleConnsPerHost = t.MaxIdleConns
	return t
}

// NewProxy is the forward proxy bazel-remote's S3 client reaches S3 through. bazel-remote's
// minio-go client honours HTTP_PROXY, and with --s3.disable_ssl it sends each request to the proxy
// as plain HTTP, with the Host it signed. The proxy forwards it over HTTPS to that host, its
// method, path, query, headers and body unchanged, so its SigV4 signature, which covers the Host
// and the path but not the scheme, stays valid; the plain leg never leaves the runner. It records
// each forwarded request through Transport. It refuses CONNECT, since a tunnel would carry
// requests it cannot read, and any host other than the endpoint's, so the job reaches nothing
// else through it.
func NewProxy(o ProxyOptions) http.Handler {
	upstream := o.Upstream
	if upstream == nil {
		upstream = DefaultUpstream()
	}
	w := o.Log
	if w == nil {
		w = io.Discard
	}
	p := &proxy{endpoint: strings.ToLower(o.Endpoint), virtual: strings.ToLower(o.Bucket + "." + o.Endpoint), log: w}
	p.rp = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "https"
			pr.Out.URL.Host, _ = splitHost(pr.In.Host)
			// The Host the request's signature covers, as the client sent it.
			pr.Out.Host = pr.In.Host
		},
		Transport: Transport(upstream, o.Recorder),
		ErrorHandler: func(rw http.ResponseWriter, r *http.Request, err error) {
			fmt.Fprintf(w, "bazel-s3proxy: %s %s got no answer: %v\n", r.Method, objectKey(r.Host, r.URL.Path), err)
			rw.WriteHeader(http.StatusBadGateway)
		},
		ErrorLog: log.New(w, "bazel-s3proxy: ", 0),
	}
	return p
}

type proxy struct {
	endpoint, virtual string
	log               io.Writer
	rp                *httputil.ReverseProxy
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		p.refuse(w, http.StatusMethodNotAllowed, "refused CONNECT %s: the proxy takes plain HTTP alone, so that it reads and records each request", r.Host)
		return
	}
	name, port := splitHost(r.Host)
	if name = strings.ToLower(name); (port != "" && port != "80") || (name != p.endpoint && name != p.virtual) {
		p.refuse(w, http.StatusForbidden, "refused %s %s: the proxy forwards the S3 endpoint %s alone", r.Method, r.Host, p.endpoint)
		return
	}
	p.rp.ServeHTTP(w, r)
}

func (p *proxy) refuse(w http.ResponseWriter, status int, format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	fmt.Fprintf(p.log, "bazel-s3proxy: %s\n", line)
	http.Error(w, line, status)
}

// splitHost is a Host's name and port, "" where it has none.
func splitHost(host string) (name, port string) {
	if h, p, err := net.SplitHostPort(host); err == nil {
		return h, p
	}
	return host, ""
}
