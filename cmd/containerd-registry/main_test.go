package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
		size <- sndbuf(t, r.Context().Value(connKey{}).(*conn).TCPConn)
	}))
	srv.Listener = newListener(srv.Listener.(*net.TCPListener), 4)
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

func TestIdleConnectionsClosed(t *testing.T) {
	srv := newServer("", nil)
	if srv.Protocols.HTTP2() || srv.Protocols.UnencryptedHTTP2() {
		t.Error("HTTP/2 serves many requests over a connection counted once")
	}
	if srv.IdleTimeout <= 0 || srv.IdleTimeout > time.Minute {
		t.Errorf("idle keep-alive connections are closed after %v", srv.IdleTimeout)
	}
}

func TestRequestBodyTimesOut(t *testing.T) {
	if newServer("", nil).ReadTimeout <= 0 {
		t.Error("a request body is waited for without end")
	}
}

// At the limit a further connection is established, as a TCP probe needs, and
// served once another one closes.
func TestConnectionLimit(t *testing.T) {
	handler := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := newServer("", handler)
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(newListener(tcp.(*net.TCPListener), 1)) }()
	defer func() { _ = srv.Close() }()

	// request sends one over a new connection and says whether it is answered.
	request := func() (net.Conn, func(time.Duration) bool) {
		c, err := net.DialTimeout("tcp", tcp.Addr().String(), time.Second)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		if _, err := io.WriteString(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		return c, func(wait time.Duration) bool {
			_ = c.SetReadDeadline(time.Now().Add(wait))
			_, err := c.Read(make([]byte, 1024))
			return err == nil
		}
	}
	first, firstAnswered := request()
	if !firstAnswered(5 * time.Second) {
		t.Fatal("first connection not served")
	}
	_, secondAnswered := request()
	if secondAnswered(300 * time.Millisecond) {
		t.Fatal("served beyond the limit")
	}
	_ = first.Close()
	if !secondAnswered(5 * time.Second) {
		t.Fatal("not served once a connection closed")
	}

	// The limit is reached, so Accept is waiting for a connection to close.
	if err := srv.Close(); err != nil {
		t.Error(err)
	}
	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("Serve does not return when closed at the limit")
	}
}

// served says whether another client is answered within d.
func served(url string, d time.Duration) bool {
	client := http.Client{Timeout: d, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Get(url)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return true
}

// listenOne is a listener that allows one connection at a time.
func listenOne(t *testing.T) *listener {
	t.Helper()
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := newListener(tcp.(*net.TCPListener), 1)
	t.Cleanup(func() { _ = l.Close() })
	return l
}

// accept returns the outcome of l.Accept once it has one.
func accept(t *testing.T, l *listener) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err == nil {
			t.Cleanup(func() { _ = c.Close() })
		}
		done <- err
	}()
	return done
}

func dial(t *testing.T, l net.Listener) {
	t.Helper()
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
}

// containerd builds a transport for each pull and leaves its connections idle.
func TestIdleConnectionFreesLimit(t *testing.T) {
	handler := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	srv := httptest.NewUnstartedServer(handler)
	srv.Listener = listenOne(t)
	srv.Config = newServer("", handler)
	srv.Start()
	defer srv.Close()

	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	resp, err := (&http.Client{Transport: transport}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if !served(srv.URL, 5*time.Second) {
		t.Error("an idle connection holds the limit")
	}
}

func TestFailedAcceptFreesLimit(t *testing.T) {
	l := listenOne(t)
	if err := l.SetDeadline(time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	if err := <-accept(t, l); err == nil {
		t.Fatal("accepted past the deadline")
	}
	if err := l.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	dial(t, l)
	select {
	case err := <-accept(t, l):
		if err != nil {
			t.Errorf("Accept after a failed one: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a failed Accept holds the limit")
	}
}

// http.Server.Close must not leave Serve waiting for the limit.
func TestCloseEndsAcceptAtLimit(t *testing.T) {
	l := listenOne(t)
	dial(t, l)
	if err := <-accept(t, l); err != nil {
		t.Fatal(err)
	}
	waiting := accept(t, l)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waiting:
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("Accept after Close = %v, want net.ErrClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("Accept at the limit goes on after Close")
	}
}

func TestLargeRequestHeaderRefused(t *testing.T) {
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newServer("", http.NotFoundHandler())
	srv.Start()
	defer srv.Close()
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Large", strings.Repeat("a", 100<<10))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("got %d, want 431", resp.StatusCode)
	}
}

// Probes connect without sending, which the limit does not delay.
func TestChartProbesConnect(t *testing.T) {
	daemonset, err := os.ReadFile("../../charts/containerd-registry/templates/daemonset.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(daemonset), "tcpSocket:"); n != 2 || strings.Contains(string(daemonset), "httpGet:") {
		t.Errorf("%d TCP probes, want liveness and readiness and no HTTP probe", n)
	}
}

// A TCP probe of a TLS server fails the handshake, which is not worth a line.
func TestProbeNotLogged(t *testing.T) {
	var out bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))

	srv := httptest.NewUnstartedServer(nil)
	closed := make(chan struct{})
	srv.Config = newServer("", http.NotFoundHandler())
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			close(closed)
		}
	}
	srv.StartTLS()
	defer srv.Close()
	c, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	<-closed
	if out.Len() != 0 {
		t.Errorf("logged %s", out.String())
	}
	_, _ = serverLog{}.Write([]byte("http: panic serving x\n"))
	if !strings.Contains(out.String(), "panic serving") {
		t.Error("other server errors are not logged")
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
		"":                                            "140928614",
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
