package store

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtime "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func TestMediaType(t *testing.T) {
	for data, want := range map[string]string{
		`{"mediaType":"application/vnd.docker.distribution.manifest.v2+json","config":{}}`: "application/vnd.docker.distribution.manifest.v2+json",
		`{"schemaVersion":2,"manifests":[]}`:                                               ocispec.MediaTypeImageIndex,
		`{"schemaVersion":2,"config":{},"layers":[]}`:                                      ocispec.MediaTypeImageManifest,
		`not json`: ocispec.MediaTypeImageManifest,
	} {
		if got := mediaType([]byte(data)); got != want {
			t.Errorf("mediaType(%s) = %s, want %s", data, got, want)
		}
	}
}

func TestDescribe(t *testing.T) {
	data := []byte(`{"schemaVersion":2,"manifests":[]}`)
	desc, _, err := describe(ocispec.Descriptor{Digest: digest.FromBytes(data)}, data)
	if err != nil || desc.Size != int64(len(data)) || desc.MediaType != ocispec.MediaTypeImageIndex {
		t.Errorf("describe = %+v, %v", desc, err)
	}
	desc, _, err = describe(ocispec.Descriptor{Digest: digest.FromBytes(data), MediaType: "x"}, data)
	if err != nil || desc.MediaType != "x" {
		t.Errorf("describe with media type = %+v, %v", desc, err)
	}
	if _, _, err := describe(ocispec.Descriptor{Digest: digest.FromString("other")}, data); err == nil {
		t.Error("describe accepted content of another digest")
	}
}

func TestPullErr(t *testing.T) {
	for msg, notFound := range map[string]bool{
		`failed to pull and unpack image "docker.io/library/nope:1": failed to resolve reference "docker.io/library/nope:1": docker.io/library/nope:1: not found`:             true,
		`failed to pull and unpack image "docker.io/library/busybox@sha256:abc": no match for platform in manifest: not found`:                                                true,
		`failed to pull and unpack image "docker.io/library/alpine@sha256:abc": failed to unpack image on snapshotter overlayfs: mismatched image rootfs and manifest layers`: true,
		`failed to pull and unpack image "docker.io/x/y:1": pull access denied, repository does not exist or may require authorization`:                                       true,
		`failed to pull and unpack image "docker.io/library/busybox:1": dial tcp: i/o timeout`:                                                                                false,
	} {
		err := pullErr("ref", status.Error(codes.Unknown, msg))
		if errors.Is(err, ErrNotFound) != notFound {
			t.Errorf("pullErr(%q) = %v, want not found %v", msg, err, notFound)
		}
	}
	if !errors.Is(pullErr("ref", status.Error(codes.NotFound, "x")), ErrNotFound) {
		t.Error("codes.NotFound is not ErrNotFound")
	}
	if pullErr("ref", nil) != nil {
		t.Error("pullErr(nil) != nil")
	}
}

// fakeStore counts pulls, which answer pullErr; read answers ErrNotFound, or
// data once a pull succeeded or with a local image.
type fakeStore struct {
	*Store
	pulls   int
	pullErr error
	data    []byte
	pulled  bool
	local   bool
}

func newFakeStore(ttl time.Duration) *fakeStore {
	f := &fakeStore{Store: &Store{failureTTL: ttl}}
	f.pull = func(context.Context, string) error {
		f.pulls++
		f.pulled = f.pullErr == nil
		return f.pullErr
	}
	return f
}

func (f *fakeStore) get(name string, dgst digest.Digest) error {
	return f.getRefresh(name, dgst, false)
}

func (f *fakeStore) getRefresh(name string, dgst digest.Digest, refresh bool) error {
	_, _, err := f.manifest(context.Background(), name, dgst, refresh, func() {}, func() (ocispec.Descriptor, []byte, error) {
		if !f.pulled && !f.local {
			return ocispec.Descriptor{}, nil, ErrNotFound
		}
		return describe(ocispec.Descriptor{Digest: digest.FromBytes(f.data)}, f.data)
	})
	return err
}

func TestFailureTTL(t *testing.T) {
	f := newFakeStore(time.Minute)
	f.pullErr = fmt.Errorf("%w: upstream", ErrNotFound)
	for range 2 {
		if err := f.get("docker.io/x/y:1", ""); !errors.Is(err, ErrNotFound) {
			t.Fatalf("get = %v, want ErrNotFound", err)
		}
	}
	if f.pulls != 1 {
		t.Errorf("%d pulls within the TTL, want 1", f.pulls)
	}

	f.failed["docker.io/x/y:1"] = remembered{until: time.Now().Add(-time.Second), err: ErrNotFound}
	f.pullErr = nil
	f.data = []byte(`{"schemaVersion":2,"config":{},"layers":[]}`)
	if err := f.get("docker.io/x/y:1", ""); err != nil || f.pulls != 2 {
		t.Errorf("get after expiry = %v with %d pulls, want a second pull", err, f.pulls)
	}
	if _, ok := f.failed["docker.io/x/y:1"]; ok {
		t.Error("expired entry kept")
	}

	f.pullErr = errors.New("dial tcp: i/o timeout")
	f.pulled = false
	for range 2 {
		err := f.get("docker.io/x/z:1", "")
		if err == nil || errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), "i/o timeout") {
			t.Fatalf("get = %v, want the timeout, not a not found", err)
		}
	}
	if f.pulls != 3 {
		t.Errorf("%d pulls, want other errors cached within the TTL too", f.pulls)
	}

	f.pullErr = context.Canceled
	for range 2 {
		_ = f.get("docker.io/x/c:1", "")
	}
	if f.pulls != 5 {
		t.Errorf("%d pulls, want a canceled pull not cached", f.pulls)
	}

	off := newFakeStore(0)
	off.pullErr = ErrNotFound
	for range 2 {
		_ = off.get("docker.io/x/y:1", "")
	}
	if off.pulls != 2 {
		t.Errorf("%d pulls with TTL 0, want 2", off.pulls)
	}
}

func TestTagRefresh(t *testing.T) {
	const tag = "docker.io/x/y:1"
	f := newFakeStore(time.Minute)
	f.tagTTL = time.Minute
	f.local = true
	f.data = []byte(`{"schemaVersion":2,"config":{},"layers":[]}`)
	for range 2 {
		if err := f.getRefresh(tag, "", true); err != nil {
			t.Fatal(err)
		}
	}
	if f.pulls != 1 {
		t.Errorf("%d pulls within the TTL, want 1", f.pulls)
	}

	f.refreshed[tag] = remembered{until: time.Now().Add(-time.Second)}
	if err := f.getRefresh(tag, "", true); err != nil || f.pulls != 2 {
		t.Errorf("get after expiry = %v with %d pulls, want a second pull", err, f.pulls)
	}

	if err := f.getRefresh("docker.io/x/y@"+digest.FromBytes(f.data).String(), digest.FromBytes(f.data), false); err != nil || f.pulls != 2 {
		t.Errorf("digest get = %v with %d pulls, want no refresh", err, f.pulls)
	}

	off := newFakeStore(0)
	off.local = true
	off.data = f.data
	for range 2 {
		_ = off.getRefresh(tag, "", true)
	}
	if off.pulls != 2 {
		t.Errorf("%d pulls with TTL 0, want 2", off.pulls)
	}
}

func TestTagRefreshMiss(t *testing.T) {
	f := newFakeStore(0)
	f.tagTTL = time.Minute
	f.data = []byte(`{"schemaVersion":2,"config":{},"layers":[]}`)
	if err := f.getRefresh("docker.io/x/y:1", "", true); err != nil || f.pulls != 1 {
		t.Errorf("get of a missing tag = %v with %d pulls, want one pull", err, f.pulls)
	}
}

func TestTagRefreshFailure(t *testing.T) {
	const tag = "docker.io/x/y:1"
	f := newFakeStore(time.Minute)
	f.tagTTL = time.Minute
	f.local = true
	f.data = []byte(`{"schemaVersion":2,"config":{},"layers":[]}`)
	f.pullErr = errors.New("dial tcp: i/o timeout")
	for range 2 {
		if err := f.getRefresh(tag, "", true); err != nil {
			t.Fatalf("get with a local image = %v, want it served", err)
		}
	}
	if f.pulls != 1 {
		t.Errorf("%d pulls, want a failed refresh not repeated within the TTL", f.pulls)
	}

	f.pullErr = fmt.Errorf("%w: gone upstream", ErrNotFound)
	f.refreshed = nil
	if err := f.getRefresh(tag, "", true); err != nil {
		t.Errorf("get with a local image and a tag gone upstream = %v, want it served", err)
	}
	if _, ok := f.failed[tag]; ok {
		t.Error("tag with a local image remembered as failed")
	}

	g := newFakeStore(time.Minute)
	g.tagTTL = time.Minute
	g.pullErr = fmt.Errorf("%w: gone upstream", ErrNotFound)
	for range 2 {
		if err := g.getRefresh(tag, "", true); !errors.Is(err, ErrNotFound) {
			t.Fatalf("get without a local image = %v, want ErrNotFound", err)
		}
	}
	if g.pulls != 1 {
		t.Errorf("%d pulls, want the not found remembered", g.pulls)
	}

	g.pullErr = errors.New("dial tcp: i/o timeout")
	for range 2 {
		err := g.getRefresh("docker.io/x/z:1", "", true)
		if err == nil || errors.Is(err, ErrNotFound) {
			t.Errorf("get without a local image = %v, want the pull error", err)
		}
	}
	if g.pulls != 2 {
		t.Errorf("%d pulls, want the other failure remembered too", g.pulls)
	}
}

// A hung upstream holds a request only for refreshWait when the image is here.
func TestTagRefreshHung(t *testing.T) {
	f := newFakeStore(time.Minute)
	f.tagTTL = time.Minute
	f.refreshWait = 10 * time.Millisecond
	f.local = true
	f.data = []byte(`{"schemaVersion":2,"config":{},"layers":[]}`)
	release := time.After(5 * time.Second)
	f.pull = func(ctx context.Context, _ string) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return errors.New("the request waited for the pull")
		}
	}
	start := time.Now()
	if err := f.getRefresh("docker.io/x/y:1", "", true); err != nil {
		t.Fatalf("get with a local image = %v", err)
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Errorf("waited %v, want about refreshWait", waited)
	}
}

func TestFailureSweep(t *testing.T) {
	f := newFakeStore(time.Minute)
	f.failed = map[string]remembered{}
	for i := range maxRemembered {
		f.failed[fmt.Sprint(i)] = remembered{until: time.Now().Add(-time.Second)}
	}
	f.rememberFailure("new", ErrNotFound)
	if len(f.failed) != 1 {
		t.Errorf("%d entries after a sweep, want 1", len(f.failed))
	}
}

func TestRememberBound(t *testing.T) {
	f := newFakeStore(time.Minute)
	for i := range maxRemembered + 1 {
		f.rememberFailure(fmt.Sprint(i), ErrNotFound)
	}
	if len(f.failed) > maxRemembered {
		t.Errorf("%d entries, bound is %d", len(f.failed), maxRemembered)
	}
}

func TestAttestations(t *testing.T) {
	att := digest.FromString("attestation")
	unknown := digest.FromString("unknown platform")
	image := digest.FromString("image")
	f := newFakeStore(0)
	f.pullErr = ErrNotFound
	f.pulled = true
	f.data = []byte(fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.docker.distribution.manifest.list.v2+json","manifests":[
		{"digest":%q,"platform":{"os":"linux","architecture":"amd64"}},
		{"digest":%q,"annotations":{"vnd.docker.reference.type":"attestation-manifest"}},
		{"digest":%q,"platform":{"os":"unknown","architecture":"unknown"}}]}`, image, att, unknown))
	if err := f.get("docker.io/x/y:1", ""); err != nil {
		t.Fatal(err)
	}
	f.pulled = false
	for _, d := range []digest.Digest{att, unknown, image} {
		_ = f.get("docker.io/x/y@"+d.String(), d)
	}
	if f.pulls != 1 {
		t.Errorf("%d pulls, want only the image manifest pulled", f.pulls)
	}
}

func TestNothingHeldAcrossPull(t *testing.T) {
	data := []byte(`{"schemaVersion":2,"manifests":[]}`)
	// A refresh of a present tag, and a miss after reading found nothing.
	for _, refresh := range []bool{true, false} {
		s := &Store{}
		held, pulls := false, 0
		s.pull = func(context.Context, string) error {
			pulls++
			if held {
				t.Errorf("manifest held over the pull, refresh %v", refresh)
			}
			return nil
		}
		_, _, err := s.manifest(context.Background(), "docker.io/x/y:1", "", refresh, func() { held = false }, func() (ocispec.Descriptor, []byte, error) {
			held = true
			if !refresh && pulls == 0 {
				return ocispec.Descriptor{}, nil, ErrNotFound
			}
			return describe(ocispec.Descriptor{Digest: digest.FromBytes(data)}, data)
		})
		if err != nil || pulls != 1 || !held {
			t.Errorf("= %v after %d pulls, held %v", err, pulls, held)
		}
	}
}

func TestRefusedManifestSaysNothingAboutImage(t *testing.T) {
	data := []byte(`{"schemaVersion":2,"manifests":[]}`)
	// Refused before the refresh pull, and after it failed.
	for okReads := range 2 {
		s := &Store{failureTTL: time.Minute}
		pulls, reads := 0, 0
		s.pull = func(context.Context, string) error {
			pulls++
			return errors.New("upstream down")
		}
		_, _, err := s.manifest(context.Background(), "docker.io/x/y:1", "", true, func() {}, func() (ocispec.Descriptor, []byte, error) {
			if reads++; reads > okReads {
				return ocispec.Descriptor{}, nil, errNoMemory
			}
			return describe(ocispec.Descriptor{Digest: digest.FromBytes(data)}, data)
		})
		if !errors.Is(err, errNoMemory) || pulls != okReads || len(s.failed) != 0 {
			t.Errorf("= %v after %d pulls with %d failures remembered", err, pulls, len(s.failed))
		}
	}
}

type fakeCRI struct {
	runtime.UnimplementedImageServiceServer
	pull func(ctx context.Context)
}

func (*fakeCRI) ImageFsInfo(context.Context, *runtime.ImageFsInfoRequest) (*runtime.ImageFsInfoResponse, error) {
	return &runtime.ImageFsInfoResponse{}, nil
}

func (f *fakeCRI) PullImage(ctx context.Context, _ *runtime.PullImageRequest) (*runtime.PullImageResponse, error) {
	f.pull(ctx)
	return &runtime.PullImageResponse{}, nil
}

func TestNew(t *testing.T) {
	// Not t.TempDir, whose path can exceed the limit of a socket address.
	dir, err := os.MkdirTemp("", "cri")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	l, err := net.Listen("unix", filepath.Join(dir, "sock"))
	if err != nil {
		t.Fatal(err)
	}
	started, release, cancelled := make(chan struct{}), make(chan struct{}), make(chan bool, 1)
	srv := grpc.NewServer()
	runtime.RegisterImageServiceServer(srv, &fakeCRI{pull: func(ctx context.Context) {
		close(started)
		select {
		case <-ctx.Done():
			cancelled <- true
		case <-release:
			cancelled <- false
		}
	}})
	go func() { _ = srv.Serve(l) }()
	defer srv.Stop()

	s, err := New(context.Background(), l.Addr().String(), nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.refreshWait != 10*time.Second {
		t.Errorf("a refresh is waited for %v, want 10s", s.refreshWait)
	}

	// A request that gives up leaves the pull running, for the others that
	// wait on it.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-started
		cancel()
	}()
	if err := s.pull(ctx, "docker.io/library/x:1"); !errors.Is(err, context.Canceled) {
		t.Errorf("pull of a request that gave up = %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	close(release)
	if <-cancelled {
		t.Error("pull cancelled with its request")
	}
}
