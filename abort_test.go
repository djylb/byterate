package byterate

import (
	"errors"
	"io"
	"testing"
)

// abortStream records Abort and Close.
type abortStream struct {
	cause   error
	aborted bool
	closed  bool
}

func (*abortStream) Read([]byte) (int, error)    { return 0, io.EOF }
func (*abortStream) Write(p []byte) (int, error) { return len(p), nil }
func (s *abortStream) Close() error              { s.closed = true; return nil }
func (s *abortStream) Abort(cause error)         { s.aborted, s.cause = true, cause }

// Abort passes the cause to the wrapped stream's Abort, then closes the
// wrapper and the stream, as Close does.
func TestStreamAbortForwards(t *testing.T) {
	inner := &abortStream{}
	s := NewStream(inner, WithLimiter(NewRate(1<<20)))
	cause := errors.New("cut")
	s.Abort(cause)
	if !inner.aborted || !errors.Is(inner.cause, cause) || !inner.closed {
		t.Fatalf("inner aborted=%v cause=%v closed=%v, want true, %v, true", inner.aborted, inner.cause, inner.closed, cause)
	}
}
