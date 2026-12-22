package store

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"strings"
	"testing"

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
}

func newContentStore(t *testing.T) *contentStore {
	t.Helper()
	cs, err := local.NewLabeledStore(t.TempDir(), labelStore{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New("", client.WithServices(client.WithContentStore(cs)))
	if err != nil {
		t.Fatal(err)
	}
	s := &contentStore{Store: &Store{client: c}, cs: cs}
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
	_, data, err := s.Manifest(context.Background(), repo, dgst.String())
	return data, err
}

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

	want := ` {"schemaVersion":2,"manifests":[]}`
	if data, err := s.byDigest("docker.io/library/x", s.put(t, want, nil)); err != nil || string(data) != want {
		t.Errorf("index = %q, %v", data, err)
	}
}
