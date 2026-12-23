package main

import (
	"net"

	"golang.org/x/sys/unix"
)

func control(c *net.TCPConn, f func(fd int) error) error {
	raw, err := c.SyscallConn()
	if err != nil {
		return err
	}
	var ferr error
	if err := raw.Control(func(fd uintptr) { ferr = f(int(fd)) }); err != nil {
		return err
	}
	return ferr
}

// tcpClose is the kernel state of a connection that is gone.
const tcpClose = 7

// unsent returns how many bytes the peer of c has not acknowledged, 0 once the
// connection is gone.
func unsent(c *net.TCPConn) (n int) {
	_ = control(c, func(fd int) error {
		info, err := unix.GetsockoptTCPInfo(fd, unix.IPPROTO_TCP, unix.TCP_INFO)
		if err != nil || info.State == tcpClose {
			return err
		}
		n, err = unix.IoctlGetInt(fd, unix.TIOCOUTQ)
		return err
	})
	return n
}
