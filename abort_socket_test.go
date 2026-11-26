//go:build unix || windows

package byterate

import (
	"errors"
	"io"
	"net"
	"runtime"
	"syscall"
	"testing"
	"time"
)

// netConnWrapper hides a connection behind a NetConn method, as the
// wrappers of other packages do.
type netConnWrapper struct{ net.Conn }

func (w netConnWrapper) NetConn() net.Conn { return w.Conn }

func isReset(err error) bool {
	if runtime.GOOS == "windows" {
		// Winsock WSAECONNRESET, or ERROR_NETNAME_DELETED from overlapped I/O.
		return errors.Is(err, syscall.Errno(10054)) || errors.Is(err, syscall.Errno(64))
	}
	return errors.Is(err, syscall.ECONNRESET)
}

// Abort resets a TCP connection, also beneath a NetConn wrapper and the
// Notifying form, so that the peer reads a reset, not EOF.
func TestConnAbortResetsTCP(t *testing.T) {
	for name, wrap := range map[string]func(net.Conn) net.Conn{
		"direct":  func(c net.Conn) net.Conn { return NewConn(c, WithLimiter(NewRate(1<<20))) },
		"beneath": func(c net.Conn) net.Conn { return NewConn(netConnWrapper{c}).Notifying() },
	} {
		t.Run(name, func(t *testing.T) {
			client, server := tcpPair(t)
			c := wrap(client)
			a, ok := c.(interface{ Abort(cause error) })
			if !ok {
				t.Fatalf("%T has no Abort", c)
			}
			a.Abort(errors.New("cut"))
			_ = server.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, err := io.ReadAll(server)
			if !isReset(err) {
				t.Fatalf("peer read after Abort = %v, want a connection reset", err)
			}
			if _, err := c.Write([]byte("x")); err == nil {
				t.Fatal("Write after Abort = nil error")
			}
		})
	}
}
