package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/plugins/content/local"
	"github.com/containerd/containerd/v2/plugins/services/content/contentserver"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtime "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func TestSendBufferCapped(t *testing.T) {
	size := make(chan int, 1)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		size <- sndbuf(t, r.Context().Value(connKey{}).(*net.TCPConn))
	}))
	srv.Config = newServer("", srv.Config.Handler)
	srv.Config.ConnContext = withConn
	srv.Start()
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	// Kernels clamp and round the requested size, so a socket set by hand says
	// what to expect.
	ref, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ref.Close() }()
	if err := ref.(*net.TCPConn).SetWriteBuffer(sendBuffer); err != nil {
		t.Fatal(err)
	}
	if n, want := <-size, sndbuf(t, ref.(*net.TCPConn)); n != want {
		t.Errorf("send buffer of %d bytes, want %d", n, want)
	}
}

func sndbuf(t *testing.T, c *net.TCPConn) (n int) {
	raw, err := c.SyscallConn()
	if err == nil {
		err = raw.Control(func(fd uintptr) { n, err = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF) })
	}
	if err != nil {
		t.Error(err)
	}
	return n
}

// Downloads still running when the time is up are cut without failing the exit.
func TestShutdownCutsRunningRequests(t *testing.T) {
	running, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(running)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	go func() {
		if resp, err := http.Get(srv.URL); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-running
	if err := shutdown(srv.Config, 10*time.Millisecond); err != nil {
		t.Errorf("shutdown = %v", err)
	}
}

func TestRequestBodyTimesOut(t *testing.T) {
	if newServer("", nil).ReadTimeout <= 0 {
		t.Error("a request body is waited for without end")
	}
}

// ReadTimeout is about the request: a download may take longer.
func TestResponseOutlastsReadTimeout(t *testing.T) {
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newServer("", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		if r.Context().Err() == nil {
			_, _ = io.WriteString(w, "all of it")
		}
	}))
	srv.Config.ReadTimeout = 100 * time.Millisecond
	srv.Start()
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "all of it" {
		t.Errorf("response = %q, %v", body, err)
	}
}

type connKey struct{}

func withConn(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, c)
}

type fakeCRI struct {
	runtime.UnimplementedImageServiceServer
}

func (fakeCRI) ImageFsInfo(context.Context, *runtime.ImageFsInfoRequest) (*runtime.ImageFsInfoResponse, error) {
	return &runtime.ImageFsInfoResponse{}, nil
}

func (fakeCRI) PullImage(context.Context, *runtime.PullImageRequest) (*runtime.PullImageResponse, error) {
	return nil, status.Error(codes.NotFound, "not found")
}

// sourceStore records the registry host that content was pulled from.
type sourceStore struct {
	content.Store
	hosts map[digest.Digest]string
}

func (s sourceStore) Info(ctx context.Context, dgst digest.Digest) (content.Info, error) {
	info, err := s.Store.Info(ctx, dgst)
	info.Labels = map[string]string{"containerd.io/distribution.source." + s.hosts[dgst]: "library/x"}
	return info, err
}

func TestRunKeepsToAllowlist(t *testing.T) {
	cs, err := local.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	hosts := map[digest.Digest]string{}
	put := func(data, host string) digest.Digest {
		desc := ocispec.Descriptor{Digest: digest.FromString(data), Size: int64(len(data))}
		if err := content.WriteBlob(context.Background(), cs, data, strings.NewReader(data), desc); err != nil {
			t.Fatal(err)
		}
		hosts[desc.Digest] = host
		return desc.Digest
	}
	allowed := put(`{"schemaVersion":2,"manifests":[]}`, "docker.io")
	refused := put(`{"schemaVersion":2,"manifests":[],"x":1}`, "ghcr.io")

	// Not t.TempDir, whose path can exceed the limit of a socket address.
	dir, err := os.MkdirTemp("", "cri")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket, err := net.Listen("unix", filepath.Join(dir, "sock"))
	if err != nil {
		t.Fatal(err)
	}
	containerd := grpc.NewServer()
	runtime.RegisterImageServiceServer(containerd, fakeCRI{})
	contentService := contentserver.New(sourceStore{cs, hosts}).(interface{ Register(*grpc.Server) error })
	if err := contentService.Register(containerd); err != nil {
		t.Fatal(err)
	}
	go func() { _ = containerd.Serve(socket) }()
	defer containerd.Stop()

	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := free.Addr().String()
	_, port, _ := net.SplitHostPort(address)
	_ = free.Close()
	config := filepath.Join(dir, "config.yml")
	yml := fmt.Sprintf(`{http: {address: 127.0.0.1, port: %q}, proxy: {registries: {docker.io: {}}}, storage: {containerd: {address: %q}}}`, port, socket.Addr())
	if err := os.WriteFile(config, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- run(config) }()

	get := func(path string) (int, error) {
		resp, err := http.Get("http://" + address + path)
		if err != nil {
			return 0, err
		}
		_ = resp.Body.Close()
		return resp.StatusCode, nil
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := get("/healthz"); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("run = %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("not serving")
		}
	}
	// run takes the signal, as it serves only once it is notified of it.
	defer func() {
		_ = syscall.Kill(os.Getpid(), syscall.SIGINT)
		if err := <-done; err != nil {
			t.Errorf("run = %v", err)
		}
	}()

	for dgst, want := range map[digest.Digest]int{allowed: http.StatusOK, refused: http.StatusNotFound} {
		if code, err := get("/v2/docker.io/library/x/manifests/" + dgst.String()); code != want {
			t.Errorf("manifest from %s = %d, %v, want %d", hosts[dgst], code, err, want)
		}
	}
}

// A pod is killed once its grace period is over, 30s unless the chart sets one.
func TestShutdownWithinGracePeriod(t *testing.T) {
	daemonset, err := os.ReadFile("../../charts/containerd-registry/templates/daemonset.yaml")
	if err != nil {
		t.Fatal(err)
	}
	grace := 30 * time.Second
	if m := regexp.MustCompile(`terminationGracePeriodSeconds:\s*(.+)`).FindSubmatch(daemonset); m != nil {
		seconds, err := strconv.Atoi(string(m[1]))
		if err != nil {
			t.Fatal(err)
		}
		grace = time.Duration(seconds) * time.Second
	}
	if shutdownTimeout >= grace {
		t.Errorf("shutdown takes up to %v of a grace period of %v", shutdownTimeout, grace)
	}
}

func TestChartMemoryLimit(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	env := regexp.MustCompile(`name: GOMEMLIMIT\s+value: "(.*)"`)
	render := func(want string, args ...string) {
		t.Helper()
		cmd := exec.Command("helm", append([]string{"template", "x", "../../charts/containerd-registry"}, args...)...)
		cmd.Env = append(os.Environ(), "KUBECONFIG="+os.DevNull)
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("helm template %v: %v", args, err)
		}
		got := ""
		if m := env.FindSubmatch(out); m != nil {
			got = string(m[1])
		}
		if got != want {
			t.Errorf("GOMEMLIMIT with %v = %q, want %q", args, got, want)
		}
	}
	for set, want := range map[string]string{
		"":                                            "93952409",
		"resources.limits.memory=1Gi":                 "751619276",
		"resources.limits.memory=0.5Gi":               "375809638",
		"resources.limits.memory=500M":                "350000000",
		"resources.limits.memory=1000000":             "700000",
		"resources.limits.memory=null":                "",
		"goMemLimit=100MiB":                           "100MiB",
		"resources.limits.memory=null,goMemLimit=off": "off",
	} {
		render(want, "--set", set)
	}

	// A number in a values file is a float64, which prints as 1e+08 by default.
	values := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(values, []byte("goMemLimit: 100000000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	render("100000000", "--values", values)
}
