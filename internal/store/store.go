// Package store serves manifests and blobs from the content store and image
// records of the node containerd, and pulls missing images through its CRI
// image service.
package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/pkg/labels"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/errdefs"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtime "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// The kubelet pulls into this namespace, so images pulled here are used,
// shared through Spegel and garbage-collected like any other image of the node.
const namespace = "k8s.io"

// maxManifestSize follows the 4 MiB limit of the distribution spec and keeps a
// layer requested as a manifest out of memory.
const maxManifestSize = 4 << 20

// maxValues bounds the JSON values of a manifest or index. Decoding takes memory
// per value, so 4 MiB of empty entries would take hundreds of MiB. Images stay
// far below: a layer takes 4 values.
const maxValues = 50000

// ErrNotFound means the manifest or blob exists neither in containerd nor upstream.
var ErrNotFound = errors.New("not found")

// errNotManifest marks content that exists and is not a manifest. A digest names
// the same bytes upstream, so no pull changes that.
var errNotManifest = fmt.Errorf("%w: not a manifest", ErrNotFound)

// errIncomplete marks a manifest whose blobs are not all there, as while it is
// being pulled. A pull fetches them, or joins the one that does.
var errIncomplete = fmt.Errorf("%w: incomplete image", ErrNotFound)

// errNoMemory marks a manifest that Memory refused to hold, which says nothing
// about the image.
var errNoMemory = errors.New("manifest not held")

// Memory is where Manifest accounts for the manifest bytes it holds: Hold
// before reading size of them, which may wait or refuse, and Drop once they are
// discarded.
type Memory = interface {
	Hold(size int64) error
	Drop()
}

// maxRemembered bounds the failure, refresh and attestation memories.
const maxRemembered = 10000

// Store is the containerd backend.
type Store struct {
	client *client.Client
	cri    runtime.ImageServiceClient
	pulls  singleflight.Group
	// allowed says whether a registry host is in the allowlist.
	allowed func(host string) bool
	// pull is criPull, replaced in tests.
	pull       func(ctx context.Context, ref string) error
	failureTTL time.Duration
	tagTTL     time.Duration
	// refreshWait is how long a request waits for a refresh when the local image
	// can answer it. containerd takes 60s to give up on a hung upstream.
	refreshWait time.Duration

	mu sync.Mutex
	// failed maps repo:tag and repo@digest refs whose pull failed to the time
	// until they answer with that error without another pull.
	failed map[string]remembered
	// refreshed maps repo:tag refs to the time until they are served without
	// another refresh.
	refreshed map[string]remembered
	// attestations holds the attestation manifest digests of served indexes,
	// which CRI fetches but cannot unpack.
	attestations map[digest.Digest]struct{}
}

// New connects to the containerd socket at address, which serves both the
// containerd and the CRI API. Manifests and image configs pulled only from
// registry hosts that allowed rejects are not served. A ref whose pull failed
// answers with that error without another pull for failureTTL. A tag is pulled
// again to follow upstream at most every tagTTL.
func New(ctx context.Context, address string, allowed func(host string) bool, failureTTL, tagTTL time.Duration) (*Store, error) {
	c, err := client.New(address, client.WithDefaultNamespace(namespace))
	if err != nil {
		return nil, fmt.Errorf("connect to containerd at %s: %w", address, err)
	}
	conn, ok := c.Conn().(grpc.ClientConnInterface)
	if !ok {
		c.Close()
		return nil, fmt.Errorf("containerd client connection is a %T, not a gRPC connection", c.Conn())
	}
	cri := runtime.NewImageServiceClient(conn)
	if _, err := cri.ImageFsInfo(ctx, &runtime.ImageFsInfoRequest{}); err != nil {
		c.Close()
		return nil, fmt.Errorf("CRI image service at %s: %w", address, err)
	}
	s := &Store{client: c, cri: cri, allowed: allowed, failureTTL: failureTTL, tagTTL: tagTTL, refreshWait: 10 * time.Second}
	s.pull = s.criPull
	return s, nil
}

// Close closes the containerd connection.
func (s *Store) Close() error {
	return s.client.Close()
}

// Manifest returns the manifest or index of repo (fully qualified, such as
// docker.io/library/node) at ref, a tag or a digest, pulling the image through
// CRI when containerd does not have it. A tag is pulled again every tagTTL, so
// containerd re-resolves it upstream; the local image serves when that fails.
func (s *Store) Manifest(ctx context.Context, repo, ref string, mem Memory) (ocispec.Descriptor, []byte, error) {
	ctx = namespaces.WithNamespace(ctx, namespace)
	name := repo + ":" + ref
	lookup := func() (ocispec.Descriptor, error) {
		img, err := s.client.ImageService().Get(ctx, name)
		if err != nil {
			return ocispec.Descriptor{}, mapErr(err)
		}
		return img.Target, nil
	}
	var dgst digest.Digest
	refresh := true
	if strings.Contains(ref, ":") {
		var err error
		if dgst, err = digest.Parse(ref); err != nil {
			return ocispec.Descriptor{}, nil, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		name = repo + "@" + ref
		refresh = false
		lookup = func() (ocispec.Descriptor, error) { return ocispec.Descriptor{Digest: dgst}, nil }
	}
	return s.manifest(ctx, name, dgst, refresh, mem.Drop, func() (ocispec.Descriptor, []byte, error) {
		return s.read(ctx, lookup, mem.Hold)
	})
}

// manifest serves name, with dgst set for a digest ref, from read, pulling
// it on a miss unless it is a known attestation manifest or upstream lacked
// it within failureTTL. The local read runs first, so an image pulled
// meanwhile by the kubelet is served. With refresh, a tag is pulled first
// unless that happened within tagTTL; when that pull fails, or takes longer
// than refreshWait, the local image is served if there is one. drop discards
// what read holds, so nothing is held over a pull.
func (s *Store) manifest(ctx context.Context, name string, dgst digest.Digest, refresh bool, drop func(), read func() (ocispec.Descriptor, []byte, error)) (ocispec.Descriptor, []byte, error) {
	pulled := false
	if refresh && s.skipPull(name, dgst) == nil && s.refreshDue(name) {
		pulled = true
		pullCtx := ctx
		_, _, err := read()
		if errors.Is(err, errNoMemory) {
			return ocispec.Descriptor{}, nil, err
		}
		drop()
		if err == nil {
			// The pull goes on after the wait and updates the image.
			var cancel context.CancelFunc
			pullCtx, cancel = context.WithTimeout(ctx, s.refreshWait)
			defer cancel()
		}
		pullErr := s.pull(pullCtx, name)
		s.rememberRefresh(name)
		if pullErr != nil {
			desc, data, err := read()
			if errors.Is(err, errNoMemory) {
				return ocispec.Descriptor{}, nil, err
			}
			if err != nil {
				s.rememberFailure(name, pullErr)
				return ocispec.Descriptor{}, nil, pullErr
			}
			slog.Warn("refresh failed, serving the local image", "ref", name, "error", pullErr)
			s.rememberAttestations(desc.MediaType, data)
			return desc, data, nil
		}
	}
	desc, data, err := read()
	if errors.Is(err, ErrNotFound) && !errors.Is(err, errNotManifest) && !pulled {
		if skip := s.skipPull(name, dgst); skip != nil {
			return ocispec.Descriptor{}, nil, skip
		}
		drop()
		if err := s.pull(ctx, name); err != nil {
			s.rememberFailure(name, err)
			return ocispec.Descriptor{}, nil, err
		}
		desc, data, err = read()
		pulled = true
	}
	if pulled && errors.Is(err, errIncomplete) {
		slog.Warn("image lacks blobs after a pull, containerd needs discard_unpacked_layers = false", "ref", name, "error", err)
		s.rememberFailure(name, err)
	}
	if err == nil {
		s.rememberAttestations(desc.MediaType, data)
	}
	return desc, data, err
}

// skipPull returns why name is not worth a pull, or nil when it is. A recent
// failure is returned as it was, so it keeps its kind (not found or not).
func (s *Store) skipPull(name string, dgst digest.Digest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.attestations[dgst]; ok && dgst != "" {
		return fmt.Errorf("%w: %s is an attestation manifest", ErrNotFound, name)
	}
	if f, ok := s.failed[name]; ok {
		if time.Now().Before(f.until) {
			return fmt.Errorf("%s failed recently: %w", name, f.err)
		}
		delete(s.failed, name)
	}
	return nil
}

// refreshDue says whether the tag name is to be pulled again.
func (s *Store) refreshDue(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.refreshed[name]; ok {
		if time.Now().Before(r.until) {
			return false
		}
		delete(s.refreshed, name)
	}
	return true
}

// rememberFailure records a failed pull of name, except when the caller gave up,
// which says nothing about upstream.
func (s *Store) rememberFailure(name string, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	s.remember(&s.failed, name, s.failureTTL, err)
}

func (s *Store) rememberRefresh(name string) {
	s.remember(&s.refreshed, name, s.tagTTL, nil)
}

// remembered is a memory entry: valid until the time, with the error it answers.
type remembered struct {
	until time.Time
	err   error
}

// remember records name in m for ttl. A full m drops its expired entries, or
// all of them when none is.
func (s *Store) remember(m *map[string]remembered, name string, ttl time.Duration, err error) {
	if ttl <= 0 {
		return
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if *m == nil {
		*m = map[string]remembered{}
	}
	if len(*m) >= maxRemembered {
		for n, r := range *m {
			if !now.Before(r.until) {
				delete(*m, n)
			}
		}
		// Forgetting costs a repeated pull. Sweeping on every insert would not
		// bound m.
		if len(*m) >= maxRemembered {
			clear(*m)
		}
	}
	(*m)[name] = remembered{until: now.Add(ttl), err: err}
}

// rememberAttestations records the attestation manifests listed in data when
// it is an index. docker clients request them by digest, and a CRI pull of
// one fails to unpack after fetching it and leaves a dangling image record.
func (s *Store) rememberAttestations(mediaType string, data []byte) {
	if !images.IsIndexType(mediaType) {
		return
	}
	var index ocispec.Index
	if err := json.Unmarshal(data, &index); err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range index.Manifests {
		if m.Annotations["vnd.docker.reference.type"] != "attestation-manifest" &&
			(m.Platform == nil || m.Platform.OS != "unknown" || m.Platform.Architecture != "unknown") {
			continue
		}
		// ponytail: cleared at maxRemembered digests, an LRU if refetching attestations after a clear ever shows up
		if s.attestations == nil || len(s.attestations) >= maxRemembered {
			s.attestations = map[digest.Digest]struct{}{}
		}
		s.attestations[m.Digest] = struct{}{}
	}
}

func (s *Store) read(ctx context.Context, lookup func() (ocispec.Descriptor, error), hold func(size int64) error) (ocispec.Descriptor, []byte, error) {
	desc, err := lookup()
	if err != nil {
		return ocispec.Descriptor{}, nil, err
	}
	cs := s.client.ContentStore()
	info, err := cs.Info(ctx, desc.Digest)
	if err != nil {
		return ocispec.Descriptor{}, nil, mapErr(err)
	}
	// A pull of the requested ref, if its upstream has it, records that one.
	if !s.sourceAllowed(info.Labels) {
		return ocispec.Descriptor{}, nil, fmt.Errorf("%w: %s is from a registry not in proxy.registries", ErrNotFound, desc.Digest)
	}
	if info.Size > maxManifestSize {
		return ocispec.Descriptor{}, nil, fmt.Errorf("%w: %s is %d bytes, too large", errNotManifest, desc.Digest, info.Size)
	}
	if err := hold(info.Size); err != nil {
		return ocispec.Descriptor{}, nil, fmt.Errorf("%w: %w", errNoMemory, err)
	}
	data, blobs, err := readManifest(ctx, cs, ocispec.Descriptor{Digest: desc.Digest, Size: info.Size})
	if err != nil {
		return ocispec.Descriptor{}, nil, fmt.Errorf("read %s: %w", desc.Digest, mapErr(err))
	}
	for _, b := range blobs {
		if _, err := cs.Info(ctx, b.Digest); errdefs.IsNotFound(err) {
			return ocispec.Descriptor{}, nil, fmt.Errorf("%w: %s lacks blob %s", errIncomplete, desc.Digest, b.Digest)
		} else if err != nil {
			return ocispec.Descriptor{}, nil, fmt.Errorf("blob %s of %s: %w", b.Digest, desc.Digest, err)
		}
	}
	return describe(desc, data)
}

// readManifest returns the content of desc if it is a manifest or index, and the
// blobs a manifest consists of. A layer is refused by its first bytes, so it is
// never held in memory.
func readManifest(ctx context.Context, cs content.Provider, desc ocispec.Descriptor) ([]byte, []ocispec.Descriptor, error) {
	ra, err := cs.ReaderAt(ctx, desc)
	if err != nil {
		return nil, nil, err
	}
	defer ra.Close()
	if ok, err := isJSON(ra); err != nil {
		return nil, nil, err
	} else if !ok {
		return nil, nil, errNotManifest
	}
	data, err := io.ReadAll(content.NewReader(ra))
	if err != nil {
		return nil, nil, err
	}
	// Every decode of data happens after this one check.
	if countValues(data) > maxValues {
		return nil, nil, fmt.Errorf("%w: more than %d JSON values", errNotManifest, maxValues)
	}
	// Image configs and other JSON blobs have neither layers nor manifests.
	var m struct {
		Config    *ocispec.Descriptor `json:"config"`
		Layers    json.RawMessage     `json:"layers"`
		Manifests json.RawMessage     `json:"manifests"`
	}
	if err := json.Unmarshal(data, &m); err != nil || (m.Layers == nil && m.Manifests == nil) {
		return nil, nil, errNotManifest
	}
	var blobs []ocispec.Descriptor
	if m.Layers != nil && json.Unmarshal(m.Layers, &blobs) != nil {
		return nil, nil, errNotManifest
	}
	if m.Config != nil {
		blobs = append(blobs, *m.Config)
	}
	return data, blobs, nil
}

// countValues counts the values of the JSON document data without decoding it,
// rounding up: one per comma, object and array outside strings.
func countValues(data []byte) (n int) {
	inString := false
	for i := 0; i < len(data); i++ {
		switch c := data[i]; {
		case inString && c == '\\':
			i++
		case c == '"':
			inString = !inString
		case !inString && (c == ',' || c == '{' || c == '['):
			n++
		}
	}
	return n
}

// isJSON says whether the content begins as a JSON object, as manifests and
// image configs do and layers do not.
func isJSON(ra content.ReaderAt) (bool, error) {
	head := make([]byte, min(ra.Size(), 64))
	if _, err := ra.ReadAt(head, 0); err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	return bytes.HasPrefix(bytes.TrimLeft(head, " \t\r\n"), []byte("{")), nil
}

// sourceAllowed says whether the allowlist covers content with these labels.
// containerd records the registries content was pulled from, by host name
// without port. Content without a record, such as an imported image, passes.
func (s *Store) sourceAllowed(info map[string]string) bool {
	recorded := false
	for key := range info {
		if host, ok := strings.CutPrefix(key, labels.LabelDistributionSource+"."); ok {
			if s.allowed(host) {
				return true
			}
			recorded = true
		}
	}
	return !recorded
}

// describe completes desc for data, after checking that data is the content of desc.Digest.
func describe(desc ocispec.Descriptor, data []byte) (ocispec.Descriptor, []byte, error) {
	if got := desc.Digest.Algorithm().FromBytes(data); got != desc.Digest {
		return ocispec.Descriptor{}, nil, fmt.Errorf("content store returned %s for %s", got, desc.Digest)
	}
	if desc.MediaType == "" {
		desc.MediaType = mediaType(data)
	}
	desc.Size = int64(len(data))
	return desc, data, nil
}

// mediaType reads the media type of a manifest or index. Docker schema 2 and
// OCI manifests carry it; for OCI manifests without one it is inferred from
// the fields, as the image spec allows it to be absent.
func mediaType(data []byte) string {
	var m struct {
		MediaType string          `json:"mediaType"`
		Manifests json.RawMessage `json:"manifests"`
	}
	if err := json.Unmarshal(data, &m); err == nil {
		switch {
		case m.MediaType != "":
			return m.MediaType
		case m.Manifests != nil:
			return ocispec.MediaTypeImageIndex
		}
	}
	return ocispec.MediaTypeImageManifest
}

// criPull pulls ref through CRI, so the node registry config applies and the
// image is unpacked and labelled like a kubelet pull. Concurrent requests for
// the same ref share one pull; a caller that gives up leaves it running for
// the others, bounded by the CRI pull progress timeout of containerd.
func (s *Store) criPull(ctx context.Context, ref string) error {
	ch := s.pulls.DoChan(ref, func() (any, error) {
		start := time.Now()
		_, err := s.cri.PullImage(context.WithoutCancel(ctx), &runtime.PullImageRequest{Image: &runtime.ImageSpec{Image: ref}})
		slog.Info("pull", "ref", ref, "duration", time.Since(start), "error", err)
		return nil, pullErr(ref, err)
	})
	select {
	case r := <-ch:
		return r.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pullErr maps CRI pull errors. containerd returns them as codes.Unknown with
// the message chain, so not found is recognised in the text. A repository
// that does not exist answers 401 on Docker Hub, which containerd reports as
// pull access denied.
func pullErr(ref string, err error) error {
	if err == nil {
		return nil
	}
	msg := status.Convert(err).Message()
	// A digest that CRI cannot unpack names no image for this node, such as the
	// attestation manifests in an index, which docker clients request too.
	if status.Code(err) == codes.NotFound || strings.HasSuffix(msg, ": not found") ||
		strings.Contains(msg, "pull access denied") || strings.Contains(msg, "no match for platform") ||
		strings.Contains(msg, "mismatched image rootfs and manifest layers") {
		return fmt.Errorf("%w: pull %s: %s", ErrNotFound, ref, msg)
	}
	return fmt.Errorf("pull %s: %w", ref, err)
}

func mapErr(err error) error {
	if errdefs.IsNotFound(err) {
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	}
	return err
}

// Blob returns the blob dgst from the content store. Blobs arrive with their
// manifest, so a missing blob is not pulled.
//
// No lease holds the blob while it is read: containerd GC only removes content
// that no image references, so only an image removed during the read (kubelet
// image GC) cuts the stream, and the client retries as after any broken pull.
func (s *Store) Blob(ctx context.Context, dgst digest.Digest) (ocispec.Descriptor, io.ReadSeekCloser, error) {
	ctx = namespaces.WithNamespace(ctx, namespace)
	cs := s.client.ContentStore()
	info, err := cs.Info(ctx, dgst)
	if err != nil {
		return ocispec.Descriptor{}, nil, mapErr(err)
	}
	desc := ocispec.Descriptor{MediaType: "application/octet-stream", Digest: dgst, Size: info.Size}
	ra, err := cs.ReaderAt(ctx, desc)
	if err != nil {
		return ocispec.Descriptor{}, nil, mapErr(err)
	}
	// The record of a layer is incomplete: a pull does not fetch, and so does
	// not record, a layer already unpacked for another image. A config is
	// recorded by every pull, so it follows the allowlist.
	if !s.sourceAllowed(info.Labels) {
		if config, err := isJSON(ra); err != nil || config {
			ra.Close()
			if err == nil {
				err = fmt.Errorf("%w: %s is from a registry not in proxy.registries", ErrNotFound, dgst)
			}
			return ocispec.Descriptor{}, nil, err
		}
	}
	return desc, readSeekCloser{io.NewSectionReader(ra, 0, ra.Size()), ra}, nil
}

type readSeekCloser struct {
	*io.SectionReader
	io.Closer
}
