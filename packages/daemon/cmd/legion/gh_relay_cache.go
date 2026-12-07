package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// Body, encoded response metadata and its length prefix, before sealing.
	ghCacheAnswerBound   = 8 << 20
	ghCacheTotalBound    = 256 << 20
	ghCacheLifetime      = time.Hour
	ghCacheMetadataBound = http.DefaultMaxHeaderBytes
	// Let concurrent pod writers finish, but cap a completed answer's wait on a stuck lock.
	ghCacheFinalizeBound = 5 * time.Second
	// The clear header and complete entry name are authenticated additional data.
	ghCacheVersionOffset = 0
	ghCacheTimeOffset    = ghCacheVersionOffset + 1
	ghCacheNonceOffset   = ghCacheTimeOffset + 8
	ghCacheHeaderSize    = ghCacheNonceOffset + 12
	ghCacheVersion       = 2
	ghCacheTagSize       = 16
)

var errGhCachePrivate = errors.New("the gh cache is not a private regular store")

// ghRelayCache is shared by all sockets of a call and, through dir, all sessions of a pod.
// Its settings are immutable once requests start; tests inject small bounds and a clock here.
// A missing directory is recreated, since the volume trimmer may remove it at any time.
type ghRelayCache struct {
	dir                     string
	uid                     int
	now                     func() time.Time
	answerBound, totalBound int64
	// Tests advance the completed store's deadline only after it finds a held lock.
	finalizeContext func(context.Context, time.Duration) (context.Context, context.CancelFunc)
	// load's open of an entry, ghOpenPrivate. Tests act between its answer and load's use of it.
	openEntry func(dir, name string, uid int) (*os.File, os.FileInfo, error)
	// Pending publications belong to this call, not the shared on-disk cache.
	mu      sync.Mutex
	pending map[string]*ghCachePublication
}

type ghCachePublication struct {
	done       chan struct{}
	publishers int
}

// Wait only for responses already publishing this exact key, never for an upstream request.
func (c *ghRelayCache) wait(ctx context.Context, name string) bool {
	for {
		c.mu.Lock()
		publication := c.pending[name]
		c.mu.Unlock()
		if publication == nil {
			return ctx.Err() == nil
		}
		select {
		case <-publication.done:
		case <-ctx.Done():
			return false
		}
	}
}

func (c *ghRelayCache) publish(name string) *ghCachePublication {
	c.mu.Lock()
	defer c.mu.Unlock()
	publication := c.pending[name]
	if publication == nil {
		publication = &ghCachePublication{done: make(chan struct{})}
		c.pending[name] = publication
	}
	publication.publishers++
	return publication
}

// release also runs on a handler abort. Other cold misses may still publish this key.
func (s *ghCacheCapture) release() {
	if s == nil || s.publication == nil {
		return
	}
	c := s.read.cache
	c.mu.Lock()
	publication := s.publication
	s.publication = nil
	publication.publishers--
	if publication.publishers == 0 {
		delete(c.pending, s.read.name)
		close(publication.done)
	}
	c.mu.Unlock()
}

func newGhRelayCache() *ghRelayCache {
	base, err := os.UserCacheDir()
	dir := ""
	if err == nil {
		dir = filepath.Join(base, "legion-gh")
	}
	return &ghRelayCache{dir: dir, uid: os.Getuid(), now: time.Now,
		answerBound: ghCacheAnswerBound, totalBound: ghCacheTotalBound, finalizeContext: context.WithTimeout,
		openEntry: ghOpenPrivate, pending: make(map[string]*ghCachePublication)}
}

type ghCacheAnswer struct {
	Status  int
	Header  http.Header
	Trailer http.Header
}

// Only the metadata uses gob: strings keep HTTP's opaque header bytes, including obs-text.
// The body stays raw in the same buffer that GCM seals, never serialized or base64-encoded.
func ghCacheEncodeAnswer(answer ghCacheAnswer) ([]byte, error) {
	size := 0
	for _, header := range []http.Header{answer.Header, answer.Trailer} {
		for name, values := range header {
			if len(name) > ghCacheMetadataBound-8-size {
				return nil, nil
			}
			size += len(name) + 8
			for _, value := range values {
				if len(value) > ghCacheMetadataBound-4-size {
					return nil, nil
				}
				size += len(value) + 4
			}
		}
	}
	var encoded bytes.Buffer
	if err := gob.NewEncoder(&encoded).Encode(answer); err != nil {
		return nil, err
	}
	if encoded.Len() > ghCacheMetadataBound {
		return nil, nil
	}
	return encoded.Bytes(), nil
}

type ghCacheEntry struct {
	answer ghCacheAnswer
	body   []byte
	info   os.FileInfo
}

// ghCacheRead belongs to one eligible request. A caller-supplied validator never creates one.
type ghCacheRead struct {
	ctx     context.Context
	cache   *ghRelayCache
	name    string
	seal    cipher.AEAD
	entry   *ghCacheEntry
	onError func()
}

func (r *ghCacheRead) failed(err error) {
	if err != nil && r.onError != nil {
		r.onError()
	}
}

func ghCacheHasHeader(header http.Header, name string) bool {
	_, found := header[http.CanonicalHeaderKey(name)]
	return found
}

func ghCacheNoStore(header http.Header) bool {
	for _, value := range header.Values("Cache-Control") {
		for directive := range strings.SplitSeq(value, ",") {
			name, _, _ := strings.Cut(strings.TrimSpace(directive), "=")
			if strings.EqualFold(strings.TrimSpace(name), "no-store") {
				return true
			}
		}
	}
	return false
}

func ghCacheStorable(answer ghCacheAnswer) bool {
	return answer.Status == http.StatusOK && (answer.Header.Get("ETag") != "" || answer.Header.Get("Last-Modified") != "") &&
		!ghCacheHasHeader(answer.Header, "Set-Cookie") && !ghCacheNoStore(answer.Header)
}

func (c *ghRelayCache) expired(header []byte) bool {
	stored := int64(binary.BigEndian.Uint64(header[ghCacheTimeOffset:ghCacheNonceOffset]))
	return c.now().Sub(time.Unix(stored, 0)) >= ghCacheLifetime
}

func (r *ghCacheRead) authenticatedData(header []byte) []byte {
	var data [ghCacheHeaderSize + sha256.Size*2]byte
	copy(data[:], header)
	copy(data[ghCacheHeaderSize:], r.name)
	return data[:]
}

// Length prefixes distinguish field and repeated-header boundaries without building a second
// copy of the key material. Authorization itself is never part of a filename or persisted data.
func ghCacheKeyField(digest hash.Hash, value string) {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(value)))
	_, _ = digest.Write(length[:])
	_, _ = io.WriteString(digest, value)
}

func ghCacheKey(request *http.Request) string {
	digest := sha256.New()
	ghCacheKeyField(digest, "v1")
	authorization := sha256.Sum256([]byte(request.Header.Get("Authorization")))
	_, _ = digest.Write(authorization[:])
	ghCacheKeyField(digest, request.Method)
	ghCacheKeyField(digest, request.URL.Host)
	ghCacheKeyField(digest, request.URL.RequestURI())
	for _, name := range []string{"Accept", "Accept-Encoding", "X-GitHub-Api-Version"} {
		values := request.Header.Values(name)
		var count [8]byte
		binary.BigEndian.PutUint64(count[:], uint64(len(values)))
		_, _ = digest.Write(count[:])
		for _, value := range values {
			ghCacheKeyField(digest, value)
		}
	}
	return hex.EncodeToString(digest.Sum(nil))
}

func (c *ghRelayCache) request(request *http.Request, onError func()) *ghCacheRead {
	if c == nil || !strings.EqualFold(request.URL.Hostname(), "api.github.com") || request.Method != http.MethodGet ||
		request.URL.Path == "/rate_limit" || request.URL.Path == "/graphql" ||
		len(request.Header.Values("Authorization")) != 1 || request.Header.Get("Authorization") == "" ||
		ghCacheHasHeader(request.Header, "Cookie") || ghCacheHasHeader(request.Header, "X-GitHub-OTP") ||
		ghCacheHasHeader(request.Header, "If-None-Match") || ghCacheHasHeader(request.Header, "If-Modified-Since") || ghCacheNoStore(request.Header) {
		return nil
	}
	r := &ghCacheRead{ctx: request.Context(), cache: c, name: ghCacheKey(request), onError: onError}
	if !c.wait(r.ctx, r.name) {
		return nil
	}
	if c.dir == "" || !ghStateDir(c.dir, c.uid) {
		r.failed(errGhCachePrivate)
		return nil
	}
	authorization := request.Header.Get("Authorization")
	_, token, found := strings.Cut(authorization, " ")
	if !found {
		token = authorization
	}
	key := hmac.New(sha256.New, []byte(strings.TrimSpace(token)))
	_, _ = io.WriteString(key, "legion-gh cache v1")
	block, err := aes.NewCipher(key.Sum(nil))
	if err != nil {
		r.failed(err)
		return nil
	}
	r.seal, err = cipher.NewGCM(block)
	if err != nil {
		r.failed(err)
		return nil
	}
	r.entry = r.load()
	if r.entry != nil {
		if etag := r.entry.answer.Header.Get("ETag"); etag != "" {
			request.Header.Set("If-None-Match", etag)
		} else {
			request.Header.Set("If-Modified-Since", r.entry.answer.Header.Get("Last-Modified"))
		}
	}
	return r
}

func (r *ghCacheRead) load() *ghCacheEntry {
	c := r.cache
	// Only the open's own answer tells a miss from a refused entry: another call of the pod may
	// publish this key just after it, and a second look at the path would take that for refused.
	// An entry another call renamed over the one just opened is a miss too, and stays.
	file, info, err := c.openEntry(c.dir, r.name, c.uid)
	if os.IsNotExist(err) || errors.Is(err, errGhReplaced) {
		return nil
	}
	bad := func(err error) *ghCacheEntry {
		r.failed(err)
		r.failed(c.remove(r.ctx, r.name, info))
		return nil
	}
	if err != nil {
		return bad(errGhCachePrivate)
	}
	defer file.Close()
	size := info.Size()
	// The constant clamp lets CodeQL prove the allocation bound; settings only lower it.
	if size < ghCacheHeaderSize+ghCacheTagSize+4 ||
		size-ghCacheHeaderSize-ghCacheTagSize > min(c.answerBound, int64(ghCacheAnswerBound)) {
		return bad(errGhCachePrivate)
	}
	data := make([]byte, int(size))
	if _, err := io.ReadFull(file, data); err != nil {
		return bad(err)
	}
	if data[ghCacheVersionOffset] != ghCacheVersion {
		return bad(errGhCachePrivate)
	}
	plain, err := r.seal.Open(data[ghCacheHeaderSize:ghCacheHeaderSize], data[ghCacheNonceOffset:ghCacheHeaderSize],
		data[ghCacheHeaderSize:], r.authenticatedData(data[:ghCacheHeaderSize]))
	if err != nil {
		return bad(err)
	}
	if c.expired(data[:ghCacheHeaderSize]) {
		return bad(nil)
	}
	metadataSize := binary.BigEndian.Uint32(plain[len(plain)-4:])
	if metadataSize > ghCacheMetadataBound {
		return bad(errGhCachePrivate)
	}
	bodySize := len(plain) - 4 - int(metadataSize)
	if bodySize < 0 {
		return bad(errGhCachePrivate)
	}
	var answer ghCacheAnswer
	if err := gob.NewDecoder(bytes.NewReader(plain[bodySize : len(plain)-4])).Decode(&answer); err != nil {
		return bad(err)
	}
	if !ghCacheStorable(answer) {
		return bad(errGhCachePrivate)
	}
	return &ghCacheEntry{answer: answer, body: plain[:bodySize], info: info}
}

// response runs only after the upstream status was counted. In particular its replacement of
// a 304 with a stored 200 must not turn that upstream request into a charged one.
func (r *ghCacheRead) response(response *http.Response) (*http.Response, *ghCacheCapture) {
	if r == nil {
		return response, nil
	}
	if entry := r.entry; entry != nil {
		if response.StatusCode == http.StatusNotModified {
			_ = response.Body.Close()
			r.failed(r.cache.touch(r.ctx, r.name, entry.info))
			entry.answer.Header.Set("Content-Length", strconv.Itoa(len(entry.body)))
			return &http.Response{StatusCode: entry.answer.Status, Header: entry.answer.Header, Trailer: entry.answer.Trailer,
				ContentLength: int64(len(entry.body)), Body: io.NopCloser(bytes.NewReader(entry.body))}, nil
		}
		// Any answered non-304 invalidates the old answer, even if this body is interrupted.
		// Release its buffer before collecting the new body.
		r.failed(r.cache.remove(r.ctx, r.name, entry.info))
		r.entry = nil
	}
	answer := ghCacheAnswer{Status: response.StatusCode, Header: response.Header, Trailer: response.Trailer}
	// Keep the constant clamp so CodeQL can prove the capture's allocation bound.
	answerBound := min(r.cache.answerBound, int64(ghCacheAnswerBound))
	if !ghCacheStorable(answer) || answerBound < 4 || response.ContentLength > answerBound {
		return response, nil
	}
	metadata, err := ghCacheEncodeAnswer(answer)
	if err != nil {
		r.failed(err)
		return response, nil
	}
	if metadata == nil {
		return response, nil
	}
	bodyBound := int(answerBound) - len(metadata) - 4
	if bodyBound < 0 || response.ContentLength > int64(bodyBound) {
		return response, nil
	}
	capacity := response.ContentLength
	if capacity < 0 {
		capacity = int64(min(32<<10, bodyBound))
	}
	overhead := ghCacheHeaderSize + len(metadata) + 4 + ghCacheTagSize
	capture := &ghCacheCapture{read: r, answer: answer, metadata: metadata,
		limit: int(answerBound) + ghCacheHeaderSize + ghCacheTagSize,
		data:  make([]byte, ghCacheHeaderSize, int(capacity)+overhead)}
	// Register before the handler exposes any response bytes to the next request.
	capture.publication = r.cache.publish(r.name)
	return response, capture
}

// ghCacheCapture receives bytes only as they stream to gh. The raw body is followed by binary
// metadata and its uint32 length, then sealed in place: no base64 body or second full body copy.
// The answer bound includes the body, metadata and length prefix, but not the fixed seal envelope.
// Crossing it drops the buffer, not any part of the caller's response.
type ghCacheCapture struct {
	read           *ghCacheRead
	answer         ghCacheAnswer
	metadata, data []byte
	limit          int
	publication    *ghCachePublication
}

func (s *ghCacheCapture) Write(data []byte) (int, error) {
	if s.data != nil {
		if !s.grow(len(data) + len(s.metadata) + 4 + ghCacheTagSize) {
			s.data = nil
		} else {
			s.data = append(s.data, data...)
		}
	}
	return len(data), nil
}

// grow reserves room within the capture's fixed byte limit, including its seal envelope.
// Choose the smallest half-limit capacity that fits. Allocation sizes derive only from
// the bounded limit, never a sum or product of lengths supplied by the stream.
func (s *ghCacheCapture) grow(extra int) bool {
	if extra > s.limit-len(s.data) {
		return false
	}
	if extra <= cap(s.data)-len(s.data) {
		return true
	}
	capacity := s.limit
	for extra <= capacity/2-len(s.data) {
		capacity /= 2
	}
	data := make([]byte, len(s.data), capacity)
	copy(data, s.data)
	s.data = data
	return true
}

func (s *ghCacheCapture) store() {
	if s == nil {
		return
	}
	defer s.release()
	if s.data == nil {
		return
	}
	// gh can close after the last byte, and relay shutdown cancels its HTTP context.
	// Only finalization gets this bound; upstream work and invalidations keep the request context.
	ctx, cancel := s.read.cache.finalizeContext(context.WithoutCancel(s.read.ctx), ghCacheFinalizeBound)
	defer cancel()
	// Transport fills trailer values at EOF, after the initial metadata was encoded.
	if len(s.answer.Trailer) != 0 {
		var err error
		s.metadata, err = ghCacheEncodeAnswer(s.answer)
		if err != nil {
			s.read.failed(err)
			return
		}
		if s.metadata == nil {
			s.data = nil
			return
		}
	}
	if !s.grow(len(s.metadata) + 4 + ghCacheTagSize) {
		s.data = nil
		return
	}
	s.data = append(s.data, s.metadata...)
	s.data = binary.BigEndian.AppendUint32(s.data, uint32(len(s.metadata)))
	s.data[ghCacheVersionOffset] = ghCacheVersion
	binary.BigEndian.PutUint64(s.data[ghCacheTimeOffset:ghCacheNonceOffset], uint64(s.read.cache.now().Unix()))
	if _, err := rand.Read(s.data[ghCacheNonceOffset:ghCacheHeaderSize]); err != nil {
		s.read.failed(err)
		return
	}
	s.data = s.read.seal.Seal(s.data[:ghCacheHeaderSize], s.data[ghCacheNonceOffset:ghCacheHeaderSize],
		s.data[ghCacheHeaderSize:], s.read.authenticatedData(s.data[:ghCacheHeaderSize]))
	s.read.failed(s.read.cache.store(ctx, s.read.name, s.data))
}

func (c *ghRelayCache) remove(ctx context.Context, name string, old os.FileInfo) error {
	// Like a trimmer's removal, this leaves .size conservatively high until a scan.
	return c.withOwnedEntry(ctx, name, old, os.Remove)
}

// A reader must not remove or touch the new inode another writer put under the same key.
// Missing files, including a trimmer's deletion, are ordinary misses rather than cache errors.
func (c *ghRelayCache) withOwnedEntry(ctx context.Context, name string, old os.FileInfo, work func(string) error) error {
	return ghWithDirLock(ctx, c.dir, c.uid, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(c.dir, name)
		info, err := os.Lstat(path)
		if os.IsNotExist(err) || (err == nil && old != nil && !os.SameFile(old, info)) {
			return nil
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || !ghPrivate(info, c.uid) {
			return nil
		}
		err = work(path)
		if os.IsNotExist(err) {
			return nil
		}
		return err
	})
}

func (c *ghRelayCache) touch(ctx context.Context, name string, old os.FileInfo) error {
	return c.withOwnedEntry(ctx, name, old, func(path string) error {
		now := c.now()
		return os.Chtimes(path, now, now)
	})
}

func (c *ghRelayCache) total() (int64, bool, error) {
	file, _, err := ghOpenPrivate(c.dir, ".size", c.uid)
	if os.IsNotExist(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, errGhCachePrivate
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 32))
	if err != nil {
		return 0, false, err
	}
	total, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || total < 0 {
		return 0, false, errGhCachePrivate
	}
	// A reservation left by an interrupted store can exceed the bound. Rescan it.
	return total, total <= c.totalBound, nil
}

func (c *ghRelayCache) store(ctx context.Context, name string, data []byte) error {
	var sizeError error
	err := ghWithDirLock(ctx, c.dir, c.uid, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		total, known, readError := c.total()
		sizeError = readError
		// A store marks itself before creating any temporary. A killed writer leaves this
		// marker, so the next store reclaims its temporaries and recounts under .lock.
		// Hits and clean stores need no extra directory scan.
		dirtyPath := filepath.Join(c.dir, ".writing")
		_, dirtyErr := os.Lstat(dirtyPath)
		if dirtyErr == nil {
			dirty, _, err := ghOpenPrivate(c.dir, ".writing", c.uid)
			if err != nil {
				return errGhCachePrivate
			}
			if err := dirty.Close(); err != nil {
				return err
			}
			known = false
		} else if !os.IsNotExist(dirtyErr) {
			return dirtyErr
		}
		if !known {
			var err error
			total, err = c.trim()
			if err != nil {
				return err
			}
		}
		if os.IsNotExist(dirtyErr) {
			dirty, err := os.OpenFile(dirtyPath, os.O_CREATE|os.O_EXCL|os.O_RDONLY, 0o600)
			if err != nil {
				return err
			}
			if err := dirty.Close(); err != nil {
				return err
			}
		}
		var oldSize int64
		path := filepath.Join(c.dir, name)
		if info, err := os.Lstat(path); err == nil {
			if !info.Mode().IsRegular() || !ghPrivate(info, c.uid) {
				return errGhCachePrivate
			}
			oldSize = info.Size()
		} else if !os.IsNotExist(err) {
			return err
		}
		reserved := max(total, max(0, total-oldSize)+int64(len(data)))
		total = max(0, total-oldSize) + int64(len(data))
		// Record the upper bound before the rename: an interrupted store must leave
		// .size high, never low. A later scan corrects failed writes and trimmer deletions.
		sizePath := filepath.Join(c.dir, ".size")
		if err := ghReplaceFile(sizePath, ".size-", []byte(strconv.FormatInt(reserved, 10))); err != nil {
			return err
		}
		if err := ghReplaceFile(path, ".entry-", data); err != nil {
			return err
		}
		now := c.now()
		if err := os.Chtimes(path, now, now); err != nil {
			_ = os.Remove(path)
			return err
		}
		if total > c.totalBound {
			var err error
			total, err = c.trim()
			if err != nil {
				_ = os.Remove(path)
				return err
			}
		}
		if total != reserved {
			if err := ghReplaceFile(sizePath, ".size-", []byte(strconv.FormatInt(total, 10))); err != nil {
				return err
			}
		}
		return os.Remove(dirtyPath)
	})
	return errors.Join(err, sizeError)
}

type ghCacheDiskEntry struct {
	name string
	size int64
	used time.Time
}

// trim holds .lock. The clear timestamp permits eviction across tokens without their keys;
// lookup authenticates it before using an answer. Evicting a changed header can only cost a
// miss. Modification time orders last use and never decides an entry's lifetime.
func (c *ghRelayCache) trim() (int64, error) {
	dir, err := ghOpenDir(c.dir)
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	if _, err := ghOpenedAs(dir, c.dir, os.ModeDir, c.uid); err != nil {
		return 0, errGhCachePrivate
	}
	var entries []ghCacheDiskEntry
	var total int64
	for {
		batch, err := dir.ReadDir(128)
		if err != nil && err != io.EOF {
			return 0, err
		}
		for _, item := range batch {
			name := item.Name()
			// Only these private regular temporaries belong to ghReplaceFile's cache
			// writes. Every writer holds .lock, so none can still be active here.
			suffix, temporary := strings.CutPrefix(name, ".entry-")
			if !temporary {
				suffix, temporary = strings.CutPrefix(name, ".size-")
			}
			if temporary && suffix != "" && strings.Trim(suffix, "0123456789") == "" {
				file, _, openErr := ghOpenPrivate(c.dir, name, c.uid)
				if openErr != nil {
					continue
				}
				_ = file.Close()
				if err := os.Remove(filepath.Join(c.dir, name)); err != nil && !os.IsNotExist(err) {
					return 0, err
				}
				continue
			}
			if len(name) != 64 || strings.Trim(name, "0123456789abcdef") != "" {
				continue
			}
			file, info, openErr := ghOpenPrivate(c.dir, name, c.uid)
			if openErr != nil {
				continue
			}
			var header [ghCacheHeaderSize]byte
			_, readErr := io.ReadFull(file, header[:])
			_ = file.Close()
			if readErr != nil || header[ghCacheVersionOffset] != ghCacheVersion || c.expired(header[:]) {
				if err := os.Remove(filepath.Join(c.dir, name)); err != nil && !os.IsNotExist(err) {
					return 0, err
				}
				continue
			}
			total += info.Size()
			entries = append(entries, ghCacheDiskEntry{name: name, size: info.Size(), used: info.ModTime()})
		}
		if err == io.EOF {
			break
		}
	}
	if total <= c.totalBound {
		return total, nil
	}
	slices.SortFunc(entries, func(a, b ghCacheDiskEntry) int { return a.used.Compare(b.used) })
	for _, entry := range entries {
		if total <= c.totalBound {
			break
		}
		if err := os.Remove(filepath.Join(c.dir, entry.name)); err != nil && !os.IsNotExist(err) {
			return 0, err
		}
		total -= entry.size
	}
	return total, nil
}
