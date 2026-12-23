//go:build !linux

package main

import "net"

// unsent is unknown here, so a closed connection does not count as open.
func unsent(*net.TCPConn) int { return 0 }
