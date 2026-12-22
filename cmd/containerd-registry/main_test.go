package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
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

type connKey struct{}

func withConn(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, c)
}
