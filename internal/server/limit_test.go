package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

var (
	blobPath     = "/v2/x/blobs/" + blobDigest.String()
	manifestPath = "/v2/x/manifests/latest"
)

// sizedStore holds a blob and a manifest of size bytes.
type sizedStore struct {
	size int
}

func (s *sizedStore) Blob(context.Context, digest.Digest) (ocispec.Descriptor, io.ReadSeekCloser, error) {
	return ocispec.Descriptor{Size: int64(s.size)}, nopCloser{bytes.NewReader(make([]byte, s.size))}, nil
}

func (s *sizedStore) Manifest(_ context.Context, _, _ string, mem Memory) (ocispec.Descriptor, []byte, error) {
	if err := mem.Hold(int64(s.size)); err != nil {
		return ocispec.Descriptor{}, nil, fmt.Errorf("not held: %w", err)
	}
	return ocispec.Descriptor{Digest: manifestDigest}, make([]byte, s.size), nil
}

func newSized(size int) (*server, *sizedStore) {
	st := &sizedStore{size: size}
	h := New(st, &fakeRouter{}, slog.New(slog.DiscardHandler), Errors{NotFound: errNotFound})
	return h.(*server), st
}

// heldWriter takes no data until release is closed.
type heldWriter struct {
	*httptest.ResponseRecorder
	once             *sync.Once
	writing, release chan struct{}
}

func (w heldWriter) Write(b []byte) (int, error) {
	w.once.Do(func() { close(w.writing) })
	<-w.release
	return w.ResponseRecorder.Write(b)
}

func TestLimits(t *testing.T) {
	s, _ := newSized(0)
	if cap(s.manifests) != 2 || cap(s.waiting) != 512 || s.slotWait != 5*time.Second || s.stallTimeout != 10*time.Second {
		t.Errorf("%d manifests, %d waiting, wait %v, stall %v", cap(s.manifests), cap(s.waiting), s.slotWait, s.stallTimeout)
	}
}

// maxConnections bounds the memory of blob downloads; a limit of their own would
// fail pulls while others are busy.
func TestBlobsNotLimited(t *testing.T) {
	h, _ := newSized(256<<10 + 1)
	release := make(chan struct{})
	var held sync.WaitGroup
	defer held.Wait()
	defer close(release)
	for range 64 {
		w := heldWriter{httptest.NewRecorder(), &sync.Once{}, make(chan struct{}), release}
		held.Go(func() { h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, blobPath, nil)) })
		select {
		case <-w.writing:
		case <-time.After(5 * time.Second):
			t.Fatal("a blob download waits for others")
		}
	}
}

func TestSlotLimit(t *testing.T) {
	const large, small = 256<<10 + 1, 256 << 10
	h, st := newSized(large)
	release := make(chan struct{})
	var held sync.WaitGroup
	for range cap(h.manifests) {
		w := heldWriter{httptest.NewRecorder(), &sync.Once{}, make(chan struct{}), release}
		held.Go(func() { h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, manifestPath, nil)) })
		<-w.writing
	}

	h.slotWait = 10 * time.Millisecond
	w := do(h, http.MethodGet, manifestPath)
	if w.Code != http.StatusTooManyRequests || errCode(t, w) != "TOOMANYREQUESTS" || w.Header().Get("Retry-After") == "" {
		t.Errorf("GET over the limit = %d %v, want 429 with Retry-After", w.Code, w.Header())
	}
	st.size = small
	if w := do(h, http.MethodGet, manifestPath); w.Code != http.StatusOK || w.Body.Len() != small {
		t.Errorf("GET of 256 KiB over the limit = %d, %d bytes, want it served", w.Code, w.Body.Len())
	}
	st.size = large

	// A waiting request ends with its client.
	h.slotWait = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, manifestPath, nil).WithContext(ctx))
	if w.Code != http.StatusTooManyRequests {
		t.Errorf("GET of a client that gave up = %d", w.Code)
	}

	// A request beyond the waiting ones is not kept.
	for range cap(h.waiting) {
		h.waiting <- struct{}{}
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := time.Now()
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, manifestPath, nil).WithContext(ctx))
	if w.Code != http.StatusTooManyRequests || time.Since(start) > 10*time.Second {
		t.Errorf("GET beyond the waiting requests = %d after %v, want 429 at once", w.Code, time.Since(start))
	}
	for range cap(h.waiting) {
		<-h.waiting
	}

	// A waiting request is served once a slot is free.
	waiting := make(chan *httptest.ResponseRecorder)
	go func() { waiting <- do(h, http.MethodGet, manifestPath) }()
	time.Sleep(10 * time.Millisecond)
	close(release)
	if w := <-waiting; w.Code != http.StatusOK || w.Body.Len() != large {
		t.Errorf("waiting GET = %d, %d bytes", w.Code, w.Body.Len())
	}
	held.Wait()
}

func TestStalledClientCutOff(t *testing.T) {
	for _, path := range []string{blobPath, manifestPath} {
		t.Run(strings.Split(path, "/")[3], func(t *testing.T) {
			h, _ := newSized(64 << 20)
			h.manifests = make(chan struct{}, 1)
			h.stallTimeout = 100 * time.Millisecond
			returned := make(chan struct{}, 2)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h.ServeHTTP(w, r)
				returned <- struct{}{}
			}))
			defer srv.Close()

			c, err := net.Dial("tcp", srv.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: x\r\n\r\n", path)
			// The status line shows that the response started; nothing more is
			// read.
			if _, err := c.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-returned:
			case <-time.After(10 * time.Second):
				t.Fatal("the response to a stalled client goes on")
			}

			client := &http.Client{Timeout: 10 * time.Second}
			resp, err := client.Get(srv.URL + path)
			if err != nil {
				t.Fatalf("GET behind a stalled client: %v", err)
			}
			defer resp.Body.Close()
			if n, err := io.Copy(io.Discard, resp.Body); resp.StatusCode != http.StatusOK || n != 64<<20 || err != nil {
				t.Errorf("GET behind a stalled client = %d, %d bytes, %v", resp.StatusCode, n, err)
			}
		})
	}
}

// deadlines records the size of every write and the time its deadline leaves.
type deadlines struct {
	*httptest.ResponseRecorder
	sizes *[]int
	left  *[]time.Duration
}

func (d deadlines) SetWriteDeadline(t time.Time) error {
	*d.left = append(*d.left, time.Until(t).Round(time.Second))
	return nil
}

func (d deadlines) Write(b []byte) (int, error) {
	*d.sizes = append(*d.sizes, len(b))
	return len(b), nil
}

// The slowest client served takes 256 KiB per stall timeout, so a manifest
// written at once is split.
func TestStallWriterPieces(t *testing.T) {
	d := deadlines{httptest.NewRecorder(), new([]int), new([]time.Duration)}
	n, err := stallWriter{d, 10 * time.Second}.Write(make([]byte, 600<<10))
	if n != 600<<10 || err != nil {
		t.Errorf("Write = %d, %v", n, err)
	}
	if want := []int{256 << 10, 256 << 10, 88 << 10}; !slices.Equal(*d.sizes, want) {
		t.Errorf("writes of %v bytes, want %v", *d.sizes, want)
	}
	if want := slices.Repeat([]time.Duration{10 * time.Second}, 3); !slices.Equal(*d.left, want) {
		t.Errorf("deadlines in %v, want %v", *d.left, want)
	}
}

// readSizes records the largest read of a blob.
type readSizes struct {
	io.ReadSeeker
	max *int
}

func (r readSizes) Read(p []byte) (int, error) {
	*r.max = max(*r.max, len(p))
	return r.ReadSeeker.Read(p)
}

func (readSizes) Close() error { return nil }

type sizeStore struct {
	fakeStore
	max int
}

func (s *sizeStore) Blob(context.Context, digest.Digest) (ocispec.Descriptor, io.ReadSeekCloser, error) {
	return ocispec.Descriptor{}, readSizes{bytes.NewReader(make([]byte, 1<<20)), &s.max}, nil
}

func TestBlobReadSize(t *testing.T) {
	st := &sizeStore{}
	h := New(st, &fakeRouter{}, slog.New(slog.DiscardHandler), Errors{NotFound: errNotFound})
	if w := do(h, http.MethodGet, blobPath); w.Body.Len() != 1<<20 || st.max != 256<<10 {
		t.Errorf("GET = %d bytes in reads of up to %d, want reads of 256 KiB", w.Body.Len(), st.max)
	}
}
