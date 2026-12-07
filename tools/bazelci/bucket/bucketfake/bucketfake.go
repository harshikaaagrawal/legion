// Package bucketfake is a stand-in of Amazon S3's REST API for one bucket, the bucket every test of
// the upload writes to: bucket.S3 reaches it at its URL, addressing the bucket by path
// (<url>/<bucket>/<key>), so a test runs the real client against it. It answers in the status
// codes, headers and XML of S3's own answers
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_Operations_Amazon_Simple_Storage_Service.html),
// and it serves what the upload and the daily comparison call and nothing else. It refuses with
// 501 NotImplemented, rather than ignore, each header and parameter of those calls that would
// change the answer and that it does not implement (a range, a condition other than
// If-None-Match: *, a list's delimiter, start-after, encoding or max-keys of 0, a version), and
// every other call. It checks no signature and no checksum: S3 refuses a request whose signature
// or checksum is wrong, and the stand-in answers it as S3 answers a right one. It serves:
//
//   - PutObject (PUT /<bucket>/<key>) with user metadata (x-amz-meta-*), tags (x-amz-tagging) and
//     If-None-Match: *, a conditional create, which answers 412 PreconditionFailed where the key
//     exists, read after a Hold. A write replaces the object whole, its metadata and tags too, so
//     an object written with no x-amz-tagging carries no tag, as in S3. A body in aws-chunked
//     encoding, which a streaming signature sends (minio-go, bazel-remote's client, signs each
//     chunk over plain HTTP), is decoded, as S3 decodes it;
//   - CopyObject (PUT with x-amz-copy-source) with x-amz-metadata-directive and
//     x-amz-tagging-directive, each COPY (the default) or REPLACE. The copy is a new object,
//     created at the copy. A copy of an object onto itself whose metadata directive is not
//     REPLACE is refused with S3's 400 InvalidRequest, as S3 refuses a copy that changes nothing;
//     a missing source is 404 NoSuchKey;
//   - GetObject and HeadObject (GET and HEAD /<bucket>/<key>), with the object's user metadata and
//     its count of tags; a missing key is 404 NoSuchKey, a HEAD's with no body;
//   - ListObjectsV2 (GET /<bucket>?list-type=2) by prefix, 1,000 keys a page at most, with
//     continuation tokens.
//
// Its switches are for the tests of the write rule and of the tries: HoldNext stops one write
// after its bytes arrived and before its condition is read, until the test releases it, and
// StopAnswering holds every request without an answer for a span, then drops it. Writes is the
// bucket's write log, Requests its own record of every request, and Lifecycle applies lifecycle
// rules as of a time.
package bucketfake

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/bytehours"
)

// Object is one object the stand-in holds.
type Object struct {
	Name string
	Data []byte
	// Seq is the number of the write that made the object, counted over the bucket: an overwrite
	// and a copy each make a new one, so a test tells two writes of one key apart, which S3 with
	// versioning off does not number.
	Seq         int64
	ContentType string
	Metadata    map[string]string
	Tags        map[string]string
	// Created is the object's creation (its Last-Modified), from which lifecycle rules count.
	Created time.Time
}

// Write is one change of the bucket's objects, in the order they happened: a write that was
// installed (Op "create" where no object was, "overwrite" where one was) or a copy ("copy"). Kind
// is the object's legion-kind.
type Write struct {
	Op          string
	Name        string
	Kind        bucket.Kind
	Seq         int64
	Conditional bool
	Time        time.Time
}

// Request is one request the stand-in received and its answer, the expected record of a recorder
// of the client's requests.
type Request struct {
	Time   time.Time
	Method string
	// Key is the object's key, empty for a list; the record leaves the bucket out.
	Key string
	// Query is the names of the request's query parameters, sorted.
	Query         []string
	Status        int
	RequestBytes  int64
	ResponseBytes int64
	// ErrorCode is the code of an S3 error answer's body; a HEAD's answer has no body, so none.
	ErrorCode string
	// Error says why no answer was sent.
	Error string
}

// Server is the stand-in, an http.Handler.
type Server struct {
	bucket string
	now    func() time.Time

	mu        sync.Mutex
	objects   map[string]*Object
	seq       int64
	writes    []Write
	requests  []Request
	holds     []*Hold
	downUntil time.Time
}

// New is a stand-in of the bucket named name, with no object.
func New(name string) *Server {
	return &Server{bucket: name, now: time.Now, objects: map[string]*Object{}}
}

// Hold stops the next write whose object name matches, once its bytes arrived and before its
// condition is read and it becomes visible, until Release.
type Hold struct {
	match   func(name string) bool
	taken   bool
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

// HoldNext sets a Hold on the next write whose object name match answers true for.
func (s *Server) HoldNext(match func(name string) bool) *Hold {
	h := &Hold{match: match, reached: make(chan struct{}), release: make(chan struct{})}
	s.mu.Lock()
	s.holds = append(s.holds, h)
	s.mu.Unlock()
	return h
}

// Reached is closed once a write stopped at the hold.
func (h *Hold) Reached() <-chan struct{} { return h.reached }

// Release lets the write stopped at the hold go on; a second Release does nothing.
func (h *Hold) Release() { h.once.Do(func() { close(h.release) }) }

// StopAnswering makes the stand-in answer no request for the span d from now: each request that
// arrives in it waits, unanswered, until its client gives up or the span ends, and its connection
// is then dropped with no answer.
func (s *Server) StopAnswering(d time.Duration) {
	s.mu.Lock()
	s.downUntil = s.now().Add(d)
	s.mu.Unlock()
}

// Put makes the stand-in hold an object, as a completed write with no condition would, created at
// created (now where it is zero), for a test's setup; it is no Write. It answers the object's Seq.
func (s *Server) Put(name string, data []byte, metadata, tags map[string]string, created time.Time) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	o := s.install(name, data, "application/octet-stream", metadata, tags)
	if !created.IsZero() {
		o.Created = created.UTC()
	}
	return o.Seq
}

// Delete removes an object, as the drills' delete does; it is no Write.
func (s *Server) Delete(name string) {
	s.mu.Lock()
	delete(s.objects, name)
	s.mu.Unlock()
}

// Object answers a copy of the object of that name.
func (s *Server) Object(name string) (Object, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objects[name]
	if !ok {
		return Object{}, false
	}
	c := *o
	c.Data = slices.Clone(o.Data)
	c.Metadata = maps.Clone(o.Metadata)
	c.Tags = maps.Clone(o.Tags)
	return c, true
}

// Names answers the name of every object, sorted.
func (s *Server) Names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.objects))
}

// Writes answers the write log so far.
func (s *Server) Writes() []Write {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.writes)
}

// Requests answers the stand-in's record of every request it received, in the order it finished
// them.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// Lifecycle applies the rules as of now, as S3 applies a bucket's lifecycle configuration: it
// deletes each object whose expiry under the rules (bytehours.Expiry, the one reading of them the
// cost reading shares), by its name, its size, its tags and its creation, is not after now, and
// answers their names.
func (s *Server) Lifecycle(rules []bytehours.Rule, now time.Time) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var deleted []string
	for name, o := range s.objects {
		if at, ok := bytehours.Expiry(rules, name, int64(len(o.Data)), o.Tags, o.Created); ok && !now.Before(at) {
			delete(s.objects, name)
			deleted = append(deleted, name)
		}
	}
	sort.Strings(deleted)
	return deleted
}

// install makes data the live object name under a new Seq, created now. The caller holds s.mu.
func (s *Server) install(name string, data []byte, contentType string, metadata, tags map[string]string) *Object {
	s.seq++
	o := &Object{Name: name, Data: data, Seq: s.seq, ContentType: contentType, Metadata: metadata, Tags: tags, Created: s.now().UTC()}
	s.objects[name] = o
	return o
}

// recorder is the ResponseWriter of one request: it counts the answer's body and keeps the code
// of an error answer.
type recorder struct {
	http.ResponseWriter
	status int
	n      int64
	code   string
}

func (w *recorder) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

// Write writes the answer's body with a Content-Type, the object's own or S3's default for an
// object, so no client takes the bytes of an object a test wrote for a page (every answer also
// carries nosniff, ServeHTTP).
func (w *recorder) Write(p []byte) (int, error) {
	if h := w.ResponseWriter.Header(); h.Get("Content-Type") == "" {
		h.Set("Content-Type", "application/octet-stream")
	}
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.n += int64(n)
	return n, err
}

// countingBody counts what the handler reads of the request's body.
type countingBody struct {
	io.ReadCloser
	n int64
}

func (c *countingBody) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n += int64(n)
	return n, err
}

// ServeHTTP serves one request and records it. A request that arrives while the stand-in answers
// none waits, and its connection is dropped.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	record := Request{Time: s.now().UTC(), Method: r.Method, Query: slices.Sorted(maps.Keys(r.URL.Query()))}
	if key, ok := strings.CutPrefix(r.URL.Path, "/"+s.bucket+"/"); ok {
		record.Key = key
	}
	body := &countingBody{ReadCloser: r.Body}
	r.Body = body
	rec := &recorder{ResponseWriter: w}
	defer func() {
		// The rest of a body the handler did not read is still a byte the client sent.
		_, _ = io.Copy(io.Discard, body)
		record.Status = rec.status
		record.RequestBytes = body.n
		record.ResponseBytes = rec.n
		record.ErrorCode = rec.code
		s.mu.Lock()
		s.requests = append(s.requests, record)
		s.mu.Unlock()
	}()
	if s.unanswered(r) {
		record.Error = "the stand-in did not answer"
		panic(http.ErrAbortHandler)
	}
	rec.Header().Set("x-amz-request-id", "BUCKETFAKE")
	rec.Header().Set("X-Content-Type-Options", "nosniff")
	s.serve(rec, r)
}

// unanswered waits while the stand-in answers no request, and says whether it waited.
func (s *Server) unanswered(r *http.Request) bool {
	s.mu.Lock()
	until := s.downUntil
	s.mu.Unlock()
	wait := until.Sub(s.now())
	if wait <= 0 {
		return false
	}
	// The server notices a client that gave up only once the request's body is read: read it, and
	// leave it unanswered.
	_, _ = io.Copy(io.Discard, r.Body)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-r.Context().Done():
	case <-timer.C:
	}
	return true
}

// The headers of a call whose meaning the stand-in does not implement, by call.
var (
	refusedWrite = []string{
		"If-Match", "X-Amz-Write-Offset-Bytes", "X-Amz-Object-Lock-Mode", "X-Amz-Object-Lock-Retain-Until-Date",
		"X-Amz-Object-Lock-Legal-Hold", "X-Amz-Server-Side-Encryption-Customer-Algorithm", "X-Amz-Website-Redirect-Location",
	}
	refusedCopy = []string{
		"If-None-Match", "X-Amz-Copy-Source-If-Match", "X-Amz-Copy-Source-If-None-Match", "X-Amz-Copy-Source-If-Modified-Since",
		"X-Amz-Copy-Source-If-Unmodified-Since", "X-Amz-Copy-Source-Range",
	}
	refusedRead = []string{"Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since", "X-Amz-Checksum-Mode"}
)

func (s *Server) serve(w *recorder, r *http.Request) {
	key, isObject := strings.CutPrefix(r.URL.Path, "/"+s.bucket+"/")
	if !isObject && r.URL.Path != "/"+s.bucket && r.URL.Path != "/"+s.bucket+"/" {
		s.writeError(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", "")
		return
	}
	query := r.URL.Query()
	if !isObject || key == "" {
		if r.Method != http.MethodGet || query.Get("list-type") != "2" {
			s.notImplemented(w, r, "bucketfake serves ListObjectsV2 (GET ?list-type=2) of the bucket alone, not "+r.Method+" ?"+r.URL.RawQuery)
			return
		}
		if name := unknown(query, "list-type", "prefix", "continuation-token", "max-keys", "x-id"); name != "" {
			s.notImplemented(w, r, "bucketfake does not implement the list parameter "+name)
			return
		}
		s.list(w, r)
		return
	}
	if name := unknown(query, "x-id"); name != "" {
		s.notImplemented(w, r, "bucketfake does not implement the parameter "+name+" of an object")
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		if h := present(r.Header, refusedRead...); h != "" {
			s.notImplemented(w, r, "bucketfake does not implement the header "+h+" of a read")
			return
		}
		s.read(w, r, key)
	case http.MethodPut:
		refused := refusedWrite
		if r.Header.Get("X-Amz-Copy-Source") != "" {
			refused = append(slices.Clone(refusedWrite), refusedCopy...)
		}
		if h := present(r.Header, refused...); h != "" {
			s.notImplemented(w, r, "bucketfake does not implement the header "+h+" of a write")
			return
		}
		if e := r.Header.Get("Content-Encoding"); e != "" && e != "aws-chunked" {
			s.notImplemented(w, r, "bucketfake keeps no content encoding but its decoding of aws-chunked, not "+e)
			return
		}
		if c := r.Header.Get("X-Amz-Storage-Class"); c != "" && c != "STANDARD" {
			s.notImplemented(w, r, "bucketfake keeps the storage class STANDARD alone, not "+c)
			return
		}
		if r.Header.Get("X-Amz-Copy-Source") != "" {
			s.copy(w, r, key)
			return
		}
		s.put(w, r, key)
	default:
		s.notImplemented(w, r, "bucketfake serves no "+r.Method+" of an object")
	}
}

// unknown answers the first query parameter not among allowed.
func unknown(query url.Values, allowed ...string) string {
	for _, name := range slices.Sorted(maps.Keys(query)) {
		if !slices.Contains(allowed, name) {
			return name
		}
	}
	return ""
}

// present answers the first of names that the header carries.
func present(h http.Header, names ...string) string {
	for _, name := range names {
		if h.Get(name) != "" {
			return name
		}
	}
	return ""
}

// s3Error is S3's XML error answer.
type s3Error struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Key       string   `xml:"Key,omitempty"`
	Condition string   `xml:"Condition,omitempty"`
	RequestID string   `xml:"RequestId"`
}

// writeError answers S3's error; a HEAD's answer has no body, as S3's has none.
func (s *Server) writeError(w *recorder, r *http.Request, status int, code, message, key string) {
	s.writeErrorBody(w, r, status, s3Error{Code: code, Message: message, Key: key})
}

func (s *Server) writeErrorBody(w *recorder, r *http.Request, status int, e s3Error) {
	e.RequestID = w.Header().Get("x-amz-request-id")
	if r.Method == http.MethodHead {
		w.WriteHeader(status)
		return
	}
	// The log keeps the code of a body that carried one, as a recorder of the client's requests
	// reads it from that body.
	w.code = e.Code
	writeXML(w, status, e)
}

func (s *Server) notImplemented(w *recorder, r *http.Request, message string) {
	s.writeError(w, r, http.StatusNotImplemented, "NotImplemented", message, "")
}

func writeXML(w http.ResponseWriter, status int, v any) {
	data, err := xml.Marshal(v)
	if err != nil {
		panic(err)
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(data)))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, xml.Header)
	_, _ = w.Write(data)
}

func etag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// timeText is a time as S3's XML writes it.
func timeText(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

func (s *Server) read(w *recorder, r *http.Request, key string) {
	o, ok := s.Object(key)
	if !ok {
		s.writeError(w, r, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", key)
		return
	}
	h := w.Header()
	h.Set("Content-Type", o.ContentType)
	h.Set("Content-Length", strconv.Itoa(len(o.Data)))
	h.Set("ETag", etag(o.Data))
	h.Set("Last-Modified", o.Created.Format(http.TimeFormat))
	h.Set("Accept-Ranges", "bytes")
	h.Set("x-amz-server-side-encryption", "AES256")
	for k, v := range o.Metadata {
		h.Set("x-amz-meta-"+k, v)
	}
	if len(o.Tags) > 0 {
		h.Set("x-amz-tagging-count", strconv.Itoa(len(o.Tags)))
	}
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write(o.Data)
	}
}

// metadataOf reads a write's user metadata (x-amz-meta-*), its keys in lower case as S3 keeps
// them.
func metadataOf(h http.Header) map[string]string {
	m := map[string]string{}
	for name, values := range h {
		if k, ok := strings.CutPrefix(strings.ToLower(name), "x-amz-meta-"); ok && len(values) > 0 {
			m[k] = values[0]
		}
	}
	return m
}

// tagsOf reads a write's x-amz-tagging, a URL query of keys and values.
func tagsOf(h http.Header) (map[string]string, error) {
	text := h.Get("X-Amz-Tagging")
	if text == "" {
		return nil, nil
	}
	values, err := url.ParseQuery(text)
	if err != nil {
		return nil, err
	}
	tags := map[string]string{}
	for k, v := range values {
		if len(v) != 1 {
			return nil, fmt.Errorf("the tag %s is given %d times", k, len(v))
		}
		tags[k] = v[0]
	}
	return tags, nil
}

// waitAtHold stops the write of name at the first Hold that matches it, until the Hold is
// released (true) or the request ends (false).
func (s *Server) waitAtHold(r *http.Request, name string) bool {
	s.mu.Lock()
	var hold *Hold
	for _, h := range s.holds {
		if !h.taken && h.match(name) {
			h.taken = true
			hold = h
			break
		}
	}
	s.mu.Unlock()
	if hold == nil {
		return true
	}
	close(hold.reached)
	select {
	case <-hold.release:
		return true
	case <-r.Context().Done():
		return false
	}
}

// put serves PutObject: it reads the body whole, waits at a Hold that matches it, then installs it
// where its condition holds.
func (s *Server) put(w *recorder, r *http.Request, key string) {
	conditional := false
	switch v := r.Header.Get("If-None-Match"); v {
	case "":
	case "*":
		conditional = true
	default:
		s.notImplemented(w, r, "bucketfake implements If-None-Match: * alone, not "+v)
		return
	}
	tags, err := tagsOf(r.Header)
	if err != nil {
		s.writeError(w, r, http.StatusBadRequest, "InvalidArgument", "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates: "+err.Error(), key)
		return
	}
	data, err := readBody(r)
	var bad malformed
	if errors.As(err, &bad) {
		s.writeError(w, r, http.StatusBadRequest, "IncompleteBody", bad.Error(), key)
		return
	}
	if err != nil {
		return
	}
	want, err := strconv.ParseInt(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 64)
	if err != nil {
		want = r.ContentLength
	}
	if want >= 0 && int64(len(data)) != want {
		s.writeError(w, r, http.StatusBadRequest, "IncompleteBody", "You did not provide the number of bytes specified by the Content-Length HTTP header.", key)
		return
	}
	if !s.waitAtHold(r, key) {
		return
	}
	s.mu.Lock()
	_, exists := s.objects[key]
	if conditional && exists {
		s.mu.Unlock()
		s.writeErrorBody(w, r, http.StatusPreconditionFailed, s3Error{
			Code: "PreconditionFailed", Message: "At least one of the pre-conditions you specified did not hold", Condition: "If-None-Match",
		})
		return
	}
	op := "create"
	if exists {
		op = "overwrite"
	}
	o := s.install(key, data, r.Header.Get("Content-Type"), metadataOf(r.Header), tags)
	s.writes = append(s.writes, Write{Op: op, Name: key, Kind: bucket.Kind(o.Metadata[bucket.MetaKind]), Seq: o.Seq, Conditional: conditional, Time: o.Created})
	s.mu.Unlock()
	w.Header().Set("ETag", etag(data))
	w.Header().Set("x-amz-server-side-encryption", "AES256")
	w.WriteHeader(http.StatusOK)
}

// malformed is a write's body whose aws-chunked encoding does not parse.
type malformed struct{ error }

// readBody reads a write's body whole, decoding aws-chunked encoding where the request's
// x-amz-content-sha256 names a streaming payload or its Content-Encoding names aws-chunked.
func readBody(r *http.Request) ([]byte, error) {
	if !strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") && r.Header.Get("Content-Encoding") != "aws-chunked" {
		return io.ReadAll(r.Body)
	}
	return decodeChunks(bufio.NewReader(r.Body))
}

// maxChunkBytes is the largest aws-chunked chunk the stand-in reads, far above the chunks the
// clients of the tests send (minio-go's are 64 KiB): a larger chunk header is refused with S3's
// IncompleteBody before the stand-in reads a byte of it.
const maxChunkBytes = 16 << 20

// decodeChunks reads aws-chunked encoding
// (https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming.html): chunks each of a hex
// size, a chunk-signature where the payload is signed, CRLF, the bytes and CRLF, up to one of size
// 0, then any trailing headers up to an empty line.
func decodeChunks(br *bufio.Reader) ([]byte, error) {
	var data bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, _, _ := strings.Cut(strings.TrimSuffix(line, "\r\n"), ";")
		n, err := strconv.ParseInt(size, 16, 64)
		if err != nil || n < 0 || !strings.HasSuffix(line, "\r\n") {
			return nil, malformed{fmt.Errorf("the aws-chunked header %q is no hex size", line)}
		}
		if n > maxChunkBytes {
			return nil, malformed{fmt.Errorf("the aws-chunked chunk of %d bytes is over the %d the stand-in reads", n, maxChunkBytes)}
		}
		if n == 0 {
			for {
				line, err := br.ReadString('\n')
				if err != nil {
					return nil, malformed{fmt.Errorf("the aws-chunked body ends before the empty line after its last chunk: %w", err)}
				}
				if line == "\r\n" {
					return data.Bytes(), nil
				}
			}
		}
		if _, err := io.CopyN(&data, br, n); err != nil {
			return nil, err
		}
		if end, err := br.ReadString('\n'); err != nil || end != "\r\n" {
			return nil, malformed{fmt.Errorf("an aws-chunked chunk of %d bytes ends in %q, not CRLF", n, end)}
		}
	}
}

// copyResult is CopyObject's answer.
type copyResult struct {
	XMLName      xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CopyObjectResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

// copy serves CopyObject.
func (s *Server) copy(w *recorder, r *http.Request, key string) {
	source, err := url.PathUnescape(strings.TrimPrefix(r.Header.Get("X-Amz-Copy-Source"), "/"))
	if err != nil || strings.Contains(source, "?") {
		s.notImplemented(w, r, "bucketfake copies from an unversioned bucket/key alone, not "+r.Header.Get("X-Amz-Copy-Source"))
		return
	}
	srcBucket, srcKey, _ := strings.Cut(source, "/")
	if srcBucket != s.bucket {
		s.writeError(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", "")
		return
	}
	metadataDirective, taggingDirective := r.Header.Get("X-Amz-Metadata-Directive"), r.Header.Get("X-Amz-Tagging-Directive")
	for _, d := range []string{metadataDirective, taggingDirective} {
		if d != "" && d != "COPY" && d != "REPLACE" {
			s.writeError(w, r, http.StatusBadRequest, "InvalidArgument", "Unknown directive "+d, key)
			return
		}
	}
	tags, err := tagsOf(r.Header)
	if err != nil {
		s.writeError(w, r, http.StatusBadRequest, "InvalidArgument", err.Error(), key)
		return
	}
	if srcKey == key && metadataDirective != "REPLACE" {
		s.writeError(w, r, http.StatusBadRequest, "InvalidRequest", "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.", "")
		return
	}
	if !s.waitAtHold(r, key) {
		return
	}
	s.mu.Lock()
	src, ok := s.objects[srcKey]
	if !ok {
		s.mu.Unlock()
		s.writeError(w, r, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", srcKey)
		return
	}
	contentType, metadata := src.ContentType, maps.Clone(src.Metadata)
	if metadataDirective == "REPLACE" {
		contentType, metadata = r.Header.Get("Content-Type"), metadataOf(r.Header)
	}
	if taggingDirective != "REPLACE" {
		tags = maps.Clone(src.Tags)
	}
	data := src.Data
	o := s.install(key, data, contentType, metadata, tags)
	s.writes = append(s.writes, Write{Op: "copy", Name: key, Kind: bucket.Kind(o.Metadata[bucket.MetaKind]), Seq: o.Seq, Time: o.Created})
	s.mu.Unlock()
	w.Header().Set("x-amz-server-side-encryption", "AES256")
	writeXML(w, http.StatusOK, copyResult{LastModified: timeText(o.Created), ETag: etag(data)})
}

// listResult is ListObjectsV2's answer.
type listResult struct {
	XMLName               xml.Name      `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
	Name                  string        `xml:"Name"`
	Prefix                string        `xml:"Prefix"`
	KeyCount              int           `xml:"KeyCount"`
	MaxKeys               int           `xml:"MaxKeys"`
	IsTruncated           bool          `xml:"IsTruncated"`
	ContinuationToken     string        `xml:"ContinuationToken,omitempty"`
	NextContinuationToken string        `xml:"NextContinuationToken,omitempty"`
	Contents              []listContent `xml:"Contents"`
}

type listContent struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int    `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
}

// list serves ListObjectsV2: the keys under the prefix in order, from after the key a
// continuation token names.
func (s *Server) list(w *recorder, r *http.Request) {
	query := r.URL.Query()
	prefix, token := query.Get("prefix"), query.Get("continuation-token")
	limit := 1000
	if v := query.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			s.writeError(w, r, http.StatusBadRequest, "InvalidArgument", "Provided max-keys not an integer or within integer range", "")
			return
		}
		if n == 0 {
			s.notImplemented(w, r, "bucketfake does not implement max-keys=0")
			return
		}
		limit = min(n, limit)
	}
	after := ""
	if token != "" {
		b, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			s.writeError(w, r, http.StatusBadRequest, "InvalidArgument", "The continuation token provided is incorrect", "")
			return
		}
		after = string(b)
	}
	s.mu.Lock()
	var names []string
	for name := range s.objects {
		if strings.HasPrefix(name, prefix) && name > after {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	page := listResult{Name: s.bucket, Prefix: prefix, MaxKeys: limit, ContinuationToken: token}
	for i, name := range names {
		if i == limit {
			page.IsTruncated = true
			page.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(names[i-1]))
			break
		}
		o := s.objects[name]
		page.Contents = append(page.Contents, listContent{Key: name, LastModified: timeText(o.Created), ETag: etag(o.Data), Size: len(o.Data), StorageClass: "STANDARD"})
	}
	page.KeyCount = len(page.Contents)
	s.mu.Unlock()
	writeXML(w, http.StatusOK, page)
}
