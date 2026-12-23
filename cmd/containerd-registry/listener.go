package main

import (
	"context"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"
)

// drainTimeout is how long a closed connection is left to take what is still in
// its send buffer, which is enough at the minimum rate of a download.
var drainTimeout = 30 * time.Second

// listener has at most cap(open) connections open at once, which bounds their
// memory. Further ones wait in the accept queue of the kernel, which completes
// their handshake, so a TCP probe passes at the limit.
type listener struct {
	*net.TCPListener
	open   chan struct{}
	closed chan struct{}
	stop   func()
	// drainTimeout as of newListener, which connections outliving it read.
	drainTimeout time.Duration
}

func newListener(l *net.TCPListener, maxConnections int) *listener {
	closed := make(chan struct{})
	return &listener{l, make(chan struct{}, maxConnections), closed, sync.OnceFunc(func() { close(closed) }), drainTimeout}
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case l.open <- struct{}{}:
	case <-l.closed:
		return nil, net.ErrClosed
	}
	c, err := l.AcceptTCP()
	if err != nil {
		<-l.open
		return nil, err
	}
	// The send buffer counts against the memory limit of the pod and grows to
	// MiBs per slow client otherwise.
	_ = c.SetWriteBuffer(sendBuffer)
	return &conn{TCPConn: c, drainTimeout: l.drainTimeout, release: func() { <-l.open }}, nil
}

func (l *listener) Close() error {
	l.stop()
	return l.TCPListener.Close()
}

// conn counts as open until its send buffer is empty. The kernel would otherwise
// keep that for a closed connection as long as the client reads a trickle.
type conn struct {
	*net.TCPConn
	closing      sync.Once
	drainTimeout time.Duration
	release      func()
}

// Close gives the client drainTimeout to take the rest and then discards it.
func (c *conn) Close() error {
	err := net.ErrClosed
	c.closing.Do(func() {
		if unsent(c.TCPConn) == 0 {
			err = c.TCPConn.Close()
			c.release()
			return
		}
		// Interrupts pending reads and writes, as Close does, and sends the FIN
		// after the data.
		_ = c.SetDeadline(time.Unix(1, 0))
		err = c.CloseWrite()
		go c.drain()
	})
	return err
}

func (c *conn) drain() {
	for end := time.Now().Add(c.drainTimeout); unsent(c.TCPConn) > 0; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			_ = c.SetLinger(0)
			break
		}
	}
	_ = c.TCPConn.Close()
	c.release()
}

// serverLog takes the messages of http.Server. A TCP probe of a TLS server
// leaves a handshake error each time, which is logged at debug level.
type serverLog struct{}

func (serverLog) Write(b []byte) (int, error) {
	msg := strings.TrimSuffix(string(b), "\n")
	level := slog.LevelInfo
	if strings.HasPrefix(msg, "http: TLS handshake error") &&
		(strings.HasSuffix(msg, ": EOF") || strings.HasSuffix(msg, ": connection reset by peer")) {
		level = slog.LevelDebug
	}
	slog.Log(context.Background(), level, msg)
	return len(b), nil
}
