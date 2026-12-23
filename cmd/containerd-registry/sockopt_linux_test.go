package main

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"
)

// dialUnread connects with a receive buffer too small for the response.
func dialUnread(t *testing.T, address, request string) net.Conn {
	t.Helper()
	d := net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		return raw.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 1024)
		})
	}}
	c, err := d.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := io.WriteString(c, request); err != nil {
		t.Fatal(err)
	}
	return c
}

// taken returns how much of the response c still gets.
func taken(c net.Conn) int64 {
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _ := io.Copy(io.Discard, c)
	return n
}

// responseSize is small enough for the send buffer to take a response whole,
// also for a client with a tiny window, so that the handler returns.
const responseSize = 64 << 10

// limited serves one connection at a time: /big has responseSize bytes.
func limited(t *testing.T) *httptest.Server {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/big" {
			_, _ = w.Write(make([]byte, responseSize))
		}
	})
	srv := httptest.NewUnstartedServer(handler)
	srv.Listener = newListener(srv.Listener.(*net.TCPListener), 1)
	srv.Config = newServer("", handler)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

const closingRequest = "GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"

func setDrainTimeout(t *testing.T, drain time.Duration) {
	d := drainTimeout
	drainTimeout = drain
	t.Cleanup(func() { drainTimeout = d })
}

// A response still in the send buffer keeps its connection counted, and is
// discarded after drainTimeout.
func TestClosedConnectionCountsUntilDrained(t *testing.T) {
	setDrainTimeout(t, 3*time.Second)
	srv := limited(t)
	c := dialUnread(t, srv.Listener.Addr().String(), closingRequest)
	time.Sleep(200 * time.Millisecond)
	if served(srv.URL, time.Second) {
		t.Fatal("served while the response of the only connection is parked")
	}
	if !served(srv.URL, 5*time.Second) {
		t.Fatal("the parked response holds the limit beyond drainTimeout")
	}
	if n := taken(c); n >= responseSize {
		t.Errorf("got %d bytes, want the rest discarded", n)
	}
}

// A connection reset by its client stops counting at once.
func TestAbortedConnectionFreesLimit(t *testing.T) {
	setDrainTimeout(t, time.Hour)
	srv := limited(t)
	c := dialUnread(t, srv.Listener.Addr().String(), closingRequest)
	time.Sleep(200 * time.Millisecond)
	if err := c.(*net.TCPConn).SetLinger(0); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if !served(srv.URL, 10*time.Second) {
		t.Error("an aborted connection holds the limit")
	}
}

// A client slower than the server gets all of a response of a closed connection.
func TestSlowClientGetsAll(t *testing.T) {
	srv := limited(t)
	c := dialUnread(t, srv.Listener.Addr().String(), closingRequest)
	time.Sleep(500 * time.Millisecond)
	if n := taken(c); n < responseSize {
		t.Errorf("got %d bytes, want %d and the header", n, responseSize)
	}
}

// A client may take nothing for a while, as containerd does when the disk of
// its node stalls, and still gets the rest.
func TestPausedClientGetsAll(t *testing.T) {
	srv := limited(t)
	c := dialUnread(t, srv.Listener.Addr().String(), closingRequest)
	time.Sleep(20 * time.Second)
	if n := taken(c); n < responseSize {
		t.Errorf("got %d bytes after a pause of 20s, want %d and the header", n, responseSize)
	}
}
