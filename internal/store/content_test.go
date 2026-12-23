package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/plugins/content/local"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// contentStore is a Store on a real content store, without image records, whose
// pulls only count.
type contentStore struct {
	*Store
	cs    content.Store
	pulls int
	reads int
}

// countingStore counts the content opened for reading.
type countingStore struct {
	content.Store
	reads *int
}

func (c countingStore) ReaderAt(ctx context.Context, desc ocispec.Descriptor) (content.ReaderAt, error) {
	*c.reads++
	return c.Store.ReaderAt(ctx, desc)
}

func newContentStore(t *testing.T) *contentStore {
	t.Helper()
	cs, err := local.NewLabeledStore(t.TempDir(), labelStore{})
	if err != nil {
		t.Fatal(err)
	}
	s := &contentStore{cs: cs}
	c, err := client.New("", client.WithServices(client.WithContentStore(countingStore{cs, &s.reads})))
	if err != nil {
		t.Fatal(err)
	}
	allowed := func(host string) bool { return host == "docker.io" }
	s.Store = &Store{client: c, allowed: allowed}
	s.pull = func(context.Context, string) error {
		s.pulls++
		return nil
	}
	return s
}

func (s *contentStore) put(t *testing.T, data string, labels map[string]string) digest.Digest {
	t.Helper()
	desc := ocispec.Descriptor{Digest: digest.FromString(data), Size: int64(len(data))}
	if err := content.WriteBlob(context.Background(), s.cs, desc.Digest.String(), strings.NewReader(data), desc, content.WithLabels(labels)); err != nil {
		t.Fatal(err)
	}
	return desc.Digest
}

func (s *contentStore) byDigest(repo string, dgst digest.Digest) ([]byte, error) {
	_, data, err := s.Manifest(context.Background(), repo, dgst.String(), &memory{})
	return data, err
}

// memory records what Manifest holds, or refuses to hold it.
type memory struct {
	refuse error
	sizes  []int64
	held   bool
}

func (m *memory) Hold(size int64) error {
	if m.refuse != nil {
		return m.refuse
	}
	m.sizes, m.held = append(m.sizes, size), true
	return nil
}

func (m *memory) Drop() { m.held = false }

type labelStore map[digest.Digest]map[string]string

func (l labelStore) Get(d digest.Digest) (map[string]string, error) { return maps.Clone(l[d]), nil }

func (l labelStore) Set(d digest.Digest, labels map[string]string) error {
	l[d] = maps.Clone(labels)
	return nil
}

func (l labelStore) Update(d digest.Digest, labels map[string]string) (map[string]string, error) {
	if l[d] == nil {
		l[d] = map[string]string{}
	}
	maps.Copy(l[d], labels)
	return maps.Clone(l[d]), nil
}

func TestNotAManifest(t *testing.T) {
	s := newContentStore(t)
	for name, data := range map[string]string{
		"layer":        "\x1f\x8b" + string(bytes.Repeat([]byte{1}, 3<<20)),
		"empty":        "",
		"too large":    `{"layers":[],"x":"` + strings.Repeat("a", maxManifestSize) + `"}`,
		"image config": `{"architecture":"amd64","config":{"Env":["A=b"]},"rootfs":{"type":"layers"}}`,
		"not JSON":     "{nope",
	} {
		if data, err := s.byDigest("docker.io/library/x", s.put(t, data, nil)); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s as a manifest = %d bytes, %v, want ErrNotFound", name, len(data), err)
		}
	}
	if s.pulls != 0 {
		t.Errorf("%d pulls for content that is there, want none", s.pulls)
	}

	for _, want := range []string{` {"schemaVersion":2,"manifests":[]}`, `{"schemaVersion":2,"layers":null}`} {
		if data, err := s.byDigest("docker.io/library/x", s.put(t, want, nil)); err != nil || string(data) != want {
			t.Errorf("%s = %q, %v", want, data, err)
		}
	}
}

// A manifest is refused before decoding takes memory per value.
func TestTooManyValues(t *testing.T) {
	s := newContentStore(t)
	layer := s.put(t, "\x1f\x8blayer", nil)
	many := func(value string) string {
		return strings.Repeat(value+",", maxValues) + value
	}
	for name, data := range map[string]string{
		"index":  `{"manifests":[` + many(`{}`) + `]}`,
		"layers": `{"layers":[` + many(`{}`) + `]}`,
		"urls":   `{"layers":[],"config":{"urls":[` + many(`""`) + `]}}`,
	} {
		if data, err := s.byDigest("docker.io/library/x", s.put(t, data, nil)); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s = %d bytes, %v, want ErrNotFound", name, len(data), err)
		}
	}
	if s.pulls != 0 {
		t.Errorf("%d pulls for content that is there, want none", s.pulls)
	}

	for name, data := range map[string]string{
		"1000 layers":           `{"layers":[` + strings.Repeat(fmt.Sprintf(`{"mediaType":"a","digest":%q,"size":7},`, layer), 999) + fmt.Sprintf(`{"digest":%q}]}`, layer),
		"separators in strings": `{"manifests":[],"annotations":{"a":"` + strings.Repeat(`\",[{`, maxValues) + `\\"}}`,
	} {
		if _, err := s.byDigest("docker.io/library/x", s.put(t, data, nil)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestManifestHeldBeforeRead(t *testing.T) {
	s := newContentStore(t)
	const data = `{"schemaVersion":2,"manifests":[]}`
	dgst := s.put(t, data, nil)

	refused := errors.New("no slot")
	mem := &memory{refuse: refused}
	if _, got, err := s.Manifest(context.Background(), "docker.io/library/x", dgst.String(), mem); !errors.Is(err, refused) || got != nil {
		t.Errorf("refused manifest = %q, %v", got, err)
	}
	if s.reads != 0 || s.pulls != 0 {
		t.Errorf("%d reads and %d pulls of a refused manifest, want none", s.reads, s.pulls)
	}

	mem = &memory{}
	if _, _, err := s.Manifest(context.Background(), "docker.io/library/x", dgst.String(), mem); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(mem.sizes, []int64{int64(len(data))}) || !mem.held {
		t.Errorf("held %v, still %v, want %d bytes held until sent", mem.sizes, mem.held, len(data))
	}
}

func TestIncompleteImage(t *testing.T) {
	const config, layer = `{"config":{}}`, "\x1f\x8blayer"
	manifest := fmt.Sprintf(`{"config":{"digest":%q},"layers":[{"digest":%q}]}`, digest.FromString(config), digest.FromString(layer))
	for name, present := range map[string]string{"layer": layer, "config": config} {
		s := newContentStore(t)
		dgst := s.put(t, manifest, nil)
		s.put(t, present, nil)
		if _, err := s.byDigest("docker.io/library/x", dgst); !errors.Is(err, ErrNotFound) || s.pulls != 1 {
			t.Errorf("with only the %s = %v after %d pulls, want ErrNotFound after 1", name, err, s.pulls)
		}
		complete := func() {
			s.put(t, config, nil)
			s.put(t, layer, nil)
		}
		s.pull = func(context.Context, string) error {
			complete()
			return nil
		}
		if data, err := s.byDigest("docker.io/library/x", dgst); err != nil || string(data) != manifest {
			t.Errorf("with only the %s, after a pull that completes it = %q, %v", name, data, err)
		}
	}
}

// A pull that leaves blobs out, as with discard_unpacked_layers, is not repeated
// for every request.
func TestIncompleteAfterPull(t *testing.T) {
	s := newContentStore(t)
	s.failureTTL = time.Minute
	dgst := s.put(t, fmt.Sprintf(`{"layers":[{"digest":%q}]}`, digest.FromString("\x1f\x8bgone")), nil)
	for range 2 {
		if _, err := s.byDigest("docker.io/library/x", dgst); !errors.Is(err, ErrNotFound) {
			t.Errorf("= %v, want ErrNotFound", err)
		}
	}
	if s.pulls != 1 {
		t.Errorf("%d pulls, want 1", s.pulls)
	}
}

func TestAllowlistByDigest(t *testing.T) {
	const key = "containerd.io/distribution.source."
	docker := map[string]string{key + "docker.io": "library/x"}
	ghcr := map[string]string{key + "ghcr.io": "corp/secret"}
	both := map[string]string{key + "ghcr.io": "corp/x", key + "docker.io": "library/x"}
	s := newContentStore(t)

	for i, c := range []struct {
		labels  map[string]string
		allowed bool
	}{{docker, true}, {both, true}, {nil, true}, {ghcr, false}} {
		manifest := s.put(t, fmt.Sprintf(`{"layers":[],"n":%d}`, i), c.labels)
		config := s.put(t, fmt.Sprintf(`{"config":{},"n":%d}`, i), c.labels)
		_, errManifest := s.byDigest("docker.io/library/x", manifest)
		_, rc, errConfig := s.Blob(context.Background(), config)
		if errConfig == nil {
			rc.Close()
		}
		for what, err := range map[string]error{"manifest": errManifest, "config": errConfig} {
			if c.allowed && err != nil || !c.allowed && !errors.Is(err, ErrNotFound) {
				t.Errorf("%s with %v = %v, want allowed %v", what, c.labels, err, c.allowed)
			}
		}
	}
	if s.pulls != 1 {
		t.Errorf("%d pulls, want 1 that asks the allowed upstream for the refused manifest", s.pulls)
	}

	// A layer shared with an unpacked image keeps only the first record.
	_, rc, err := s.Blob(context.Background(), s.put(t, "\x1f\x8bshared", ghcr))
	if err != nil {
		t.Fatalf("layer = %v, want it served", err)
	}
	rc.Close()
}
