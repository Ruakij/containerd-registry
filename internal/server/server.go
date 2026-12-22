// Package server serves the pull side of the OCI distribution API.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// Memory is where a Store accounts for the manifest bytes it holds: Hold before
// reading size of them, which may wait or refuse, and Drop once they are
// discarded. Bytes it returns stay held until they are sent.
type Memory = interface {
	Hold(size int64) error
	Drop()
}

// Store reads manifests and blobs.
type Store interface {
	Manifest(ctx context.Context, repo, ref string, mem Memory) (ocispec.Descriptor, []byte, error)
	Blob(ctx context.Context, dgst digest.Digest) (ocispec.Descriptor, io.ReadSeekCloser, error)
}

// Router resolves a requested name and its ?ns= upstream to a fully
// qualified repository name.
type Router interface {
	Resolve(name, ns string) (string, error)
}

// Errors are the sentinel errors of Store and Router, matched with errors.Is.
type Errors struct {
	NotFound        error
	UnknownUpstream error
	InvalidName     error
}

type server struct {
	store  Store
	router Router
	errs   Errors
	log    *slog.Logger
	// manifests holds a token per large manifest in memory, which bounds their
	// memory. waiting holds one per request waiting for a token.
	manifests    chan struct{}
	waiting      chan struct{}
	slotWait     time.Duration
	stallTimeout time.Duration
}

const (
	// slotWait is how long a request waits for a slot. containerd repeats a 429
	// about 5 times, so a busy node queues pulls instead of failing them.
	slotWait = 5 * time.Second
	// maxWaiting bounds the waiting requests, each of which takes memory too.
	maxWaiting = 512
	// freeSize is the largest manifest that takes no slot, so slow clients of
	// large ones do not hold up small ones.
	freeSize = 256 << 10
	// manifestSlots is how many large manifests are held in memory at once.
	manifestSlots = 2
	// stallTimeout cuts a client that takes longer for a write of copyBuffer
	// and would keep its connection and memory.
	stallTimeout = 10 * time.Second
	// copyBuffer is large because every read of a containerd blob opens a gRPC
	// stream, and small reads slow downloads down.
	copyBuffer = 256 << 10
)

// New returns the HTTP handler of the registry.
func New(store Store, router Router, log *slog.Logger, errs Errors) http.Handler {
	return &server{
		store: store, router: router, errs: errs, log: log,
		manifests: make(chan struct{}, manifestSlots),
		waiting:   make(chan struct{}, maxWaiting), slotWait: slotWait, stallTimeout: stallTimeout,
	}
}

var errBusy = errors.New("too many concurrent downloads")

// slot is the token of slots that a request holds for content above freeSize.
type slot struct {
	ctx     context.Context
	slots   chan struct{}
	waiting chan struct{}
	wait    time.Duration
	held    bool
}

func (s *server) slot(ctx context.Context, slots chan struct{}) *slot {
	return &slot{ctx: ctx, slots: slots, waiting: s.waiting, wait: s.slotWait}
}

// Hold takes a token unless size needs none or one is held already. It answers
// errBusy when none gets free in time or too many requests wait for one.
func (l *slot) Hold(size int64) error {
	if l.held || size <= freeSize {
		return nil
	}
	select {
	case l.slots <- struct{}{}:
		l.held = true
		return nil
	default:
	}
	select {
	case l.waiting <- struct{}{}:
		defer func() { <-l.waiting }()
	default:
		return errBusy
	}
	ctx, cancel := context.WithTimeout(l.ctx, l.wait)
	defer cancel()
	select {
	case l.slots <- struct{}{}:
		l.held = true
		return nil
	case <-ctx.Done():
		return errBusy
	}
}

// Drop returns the token, if one is held.
func (l *slot) Drop() {
	if l.held {
		<-l.slots
		l.held = false
	}
}

type regError struct {
	status  int
	code    string
	message string
	err     error // logged, never sent
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := &recorder{ResponseWriter: w, status: http.StatusOK}
	rerr := s.serve(rec, r)
	if rerr != nil {
		writeError(rec, rerr)
	}

	level := slog.LevelDebug
	attrs := []any{"method", r.Method, "path", r.URL.RequestURI(), "status", rec.status, "bytes", rec.bytes, "duration", time.Since(start)}
	if rec.status >= 500 {
		level = slog.LevelError
		if rerr != nil && rerr.err != nil {
			attrs = append(attrs, "error", rerr.err)
		}
	}
	s.log.Log(r.Context(), level, "request", attrs...)
}

func (s *server) serve(w http.ResponseWriter, r *http.Request) *regError {
	w.Header().Set("Docker-Distribution-API-Version", "registry/2.0")
	if r.URL.Path == "/healthz" {
		return nil
	}
	if r.URL.Path != "/v2" && !strings.HasPrefix(r.URL.Path, "/v2/") {
		return &regError{http.StatusNotFound, "UNSUPPORTED", "unsupported endpoint", nil}
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return &regError{http.StatusMethodNotAllowed, "UNSUPPORTED", "only pulls are supported", nil}
	}

	path := strings.TrimPrefix(r.URL.Path, "/v2/")
	if path == "" || r.URL.Path == "/v2" {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, "{}")
		}
		return nil
	}

	// The name may contain any number of segments, so the route is found
	// from the end: the reference or digest is always the last segment.
	for _, kind := range []string{"manifests", "blobs"} {
		i := strings.LastIndex(path, "/"+kind+"/")
		if i <= 0 {
			continue
		}
		name, ref := path[:i], path[i+len(kind)+2:]
		if ref == "" || strings.Contains(ref, "/") {
			continue
		}
		repo, err := s.router.Resolve(name, r.URL.Query().Get("ns"))
		if err != nil {
			return s.nameError(err)
		}
		if kind == "manifests" {
			return s.manifest(w, r, repo, ref)
		}
		return s.blob(w, r, ref)
	}
	return &regError{http.StatusNotFound, "UNSUPPORTED", "unsupported endpoint", nil}
}

func (s *server) nameError(err error) *regError {
	switch {
	case errors.Is(err, s.errs.UnknownUpstream):
		return &regError{http.StatusNotFound, "NAME_UNKNOWN", err.Error(), nil}
	case errors.Is(err, s.errs.InvalidName):
		return &regError{http.StatusBadRequest, "NAME_INVALID", err.Error(), nil}
	}
	return internal(err)
}

func (s *server) manifest(w http.ResponseWriter, r *http.Request, repo, ref string) *regError {
	var want digest.Digest
	if strings.Contains(ref, ":") {
		d, err := digest.Parse(ref)
		if err != nil {
			return &regError{http.StatusBadRequest, "DIGEST_INVALID", err.Error(), nil}
		}
		want = d
	} else if !tagPattern.MatchString(ref) {
		return &regError{http.StatusBadRequest, "TAG_INVALID", "invalid tag", nil}
	}

	mem := s.slot(r.Context(), s.manifests)
	defer mem.Drop()
	desc, b, err := s.store.Manifest(r.Context(), repo, ref, mem)
	if errors.Is(err, errBusy) {
		return busy(w)
	}
	if errors.Is(err, s.errs.NotFound) {
		return &regError{http.StatusNotFound, "MANIFEST_UNKNOWN", "manifest unknown", nil}
	}
	if err != nil {
		return internal(err)
	}
	if want != "" && (desc.Digest != want || want.Algorithm().FromBytes(b) != want) {
		return internal(errors.New("manifest " + repo + "@" + want.String() + " has digest " + desc.Digest.String()))
	}

	h := w.Header()
	h.Set("Content-Type", desc.MediaType)
	h.Set("Docker-Content-Digest", desc.Digest.String())
	h.Set("Content-Length", strconv.Itoa(len(b)))
	h.Set("ETag", `"`+desc.Digest.String()+`"`)
	if r.Method == http.MethodGet {
		_, _ = stallWriter{w, s.stallTimeout}.Write(b)
	}
	return nil
}

func (s *server) blob(w http.ResponseWriter, r *http.Request, ref string) *regError {
	dgst, err := digest.Parse(ref)
	if err != nil {
		return &regError{http.StatusBadRequest, "DIGEST_INVALID", err.Error(), nil}
	}
	_, rc, err := s.store.Blob(r.Context(), dgst)
	if errors.Is(err, s.errs.NotFound) {
		return &regError{http.StatusNotFound, "BLOB_UNKNOWN", "blob unknown", nil}
	}
	if err != nil {
		return internal(err)
	}
	defer rc.Close()

	if r.Method == http.MethodGet {
		w = stallWriter{w, s.stallTimeout}
	}
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Docker-Content-Digest", dgst.String())
	h.Set("ETag", `"`+dgst.String()+`"`)
	rw := &rangeWriter{ResponseWriter: w}
	http.ServeContent(rw, r, "", time.Time{}, rc)
	if rw.unsatisfiable {
		return &regError{http.StatusRequestedRangeNotSatisfiable, "RANGE_INVALID", "requested range not satisfiable", nil}
	}
	return nil
}

// rangeWriter holds back the plain text 416 of http.ServeContent, to answer it
// with an OCI error.
type rangeWriter struct {
	http.ResponseWriter
	unsatisfiable bool
}

func (w *rangeWriter) WriteHeader(status int) {
	if status == http.StatusRequestedRangeNotSatisfiable {
		w.unsatisfiable = true
		return
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *rangeWriter) Write(b []byte) (int, error) {
	if w.unsatisfiable {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

// ReadFrom keeps the copy of the wrapped writer.
func (w *rangeWriter) ReadFrom(src io.Reader) (int64, error) {
	return io.Copy(w.ResponseWriter, src)
}

func busy(w http.ResponseWriter) *regError {
	w.Header().Set("Retry-After", "10")
	return &regError{http.StatusTooManyRequests, "TOOMANYREQUESTS", errBusy.Error(), nil}
}

// OCI distribution tag grammar; checked here so a bad tag never reaches a pull.
var tagPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}$`)

func internal(err error) *regError {
	return &regError{http.StatusInternalServerError, "UNKNOWN", "internal error", err}
}

func writeError(w http.ResponseWriter, e *regError) {
	body, _ := json.Marshal(map[string]any{"errors": []map[string]any{{"code": e.code, "message": e.message}}})
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(e.status)
	_, _ = w.Write(body)
}

// stallWriter cuts the connection of a client that takes longer than timeout for
// a write of up to copyBuffer bytes.
type stallWriter struct {
	http.ResponseWriter
	timeout time.Duration
}

func (w stallWriter) Write(b []byte) (n int, err error) {
	for len(b) > 0 && err == nil {
		piece := b[:min(len(b), copyBuffer)]
		b = b[len(piece):]
		// A ResponseWriter without deadlines, as in tests, has no client to stall.
		_ = http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now().Add(w.timeout))
		var written int
		written, err = w.ResponseWriter.Write(piece)
		n += written
	}
	return n, err
}

// ReadFrom is how http.ServeContent copies, here with copyBuffer.
func (w stallWriter) ReadFrom(src io.Reader) (int64, error) {
	return io.CopyBuffer(struct{ io.Writer }{w}, src, make([]byte, copyBuffer))
}

type recorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

// Unwrap gives http.ResponseController access to the connection.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (r *recorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Write(b []byte) (int, error) {
	n, err := r.ResponseWriter.Write(b)
	r.bytes += int64(n)
	return n, err
}
