package byterate

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

// reviewNotifyReader deliberately exposes no Close method: NewReader accepts
// such sources, and closing its wrapper must still finish a readiness wait.
type reviewNotifyReader struct{ source *notifyStream }

func (r reviewNotifyReader) Read(p []byte) (int, error)    { return r.source.Read(p) }
func (r reviewNotifyReader) TryRead(p []byte) (int, error) { return r.source.TryRead(p) }
func (r reviewNotifyReader) NotifyReadable(f func()) func() bool {
	return r.source.NotifyReadable(f)
}

func TestReviewNotifyReaderCloseWakesSourceWait(t *testing.T) {
	for _, name := range []string{"unlimited", "rate", "budget", "released-debt"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				source := &notifyStream{}
				var limit Limiter
				switch name {
				case "rate":
					limit = NewRate(1000)
				case "budget":
					limit = NewBudget()
				case "released-debt":
					r := NewRate(1000)
					_ = r.Charge(3000)
					limit = r
				}
				s := NewReader(reviewNotifyReader{source}, WithLimiter(limit))
				n := s.Notifying().(readNotifier)
				var calls atomic.Int32
				stop := n.NotifyReadable(func() { calls.Add(1) })
				defer stop()
				if name == "released-debt" {
					limit.(*Rate).Disable()
				}
				synctest.Wait() // The notification has reached the idle source.
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if got := calls.Load(); got != 1 {
					t.Errorf("Close delivered %d readiness notifications, want 1", got)
				}
				if _, err := n.TryRead(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
					t.Errorf("TryRead after Close = %v, want net.ErrClosed", err)
				}
				source.mu.Lock()
				registered := source.f != nil
				source.mu.Unlock()
				if registered {
					t.Error("Close left a notification registered on the open source")
				}
				source.feed([]byte{1})
				if got := calls.Load(); got != 1 {
					t.Errorf("source arrival after Close delivered %d total notifications, want 1", got)
				}
			})
		})
	}
}

type reviewNotifyDuringRegistration struct {
	reviewNotifyReader
	afterRegister func()
}

func (r reviewNotifyDuringRegistration) NotifyReadable(f func()) func() bool {
	stop := r.reviewNotifyReader.NotifyReadable(f)
	r.afterRegister()
	return stop
}

func TestReviewCloseDuringSourceRegistration(t *testing.T) {
	source := &notifyStream{}
	var s *Stream
	s = NewReader(reviewNotifyDuringRegistration{
		reviewNotifyReader: reviewNotifyReader{source},
		afterRegister:      func() { _ = s.Close() },
	})
	var calls atomic.Int32
	stop := s.Notifying().(readNotifier).NotifyReadable(func() { calls.Add(1) })
	if stop() || calls.Load() != 1 {
		t.Fatalf("Close during registration delivered %d notifications", calls.Load())
	}
	source.mu.Lock()
	registered := source.f != nil
	source.mu.Unlock()
	if registered {
		t.Fatal("source kept the registration after wrapper Close")
	}
}

func TestReviewStoppedSourceWaitStaysStoppedOnClose(t *testing.T) {
	source := &notifyStream{}
	s := NewReader(reviewNotifyReader{source})
	var calls atomic.Int32
	stop := s.Notifying().(readNotifier).NotifyReadable(func() { calls.Add(1) })
	if !stop() || stop() {
		t.Fatal("first stop must succeed and repeated stop must not")
	}
	_ = s.Close()
	source.feed([]byte{1})
	if got := calls.Load(); got != 0 {
		t.Fatalf("stopped callback was called %d times", got)
	}
}

func TestReviewReadyCallbackCanCloseReader(t *testing.T) {
	source := &notifyStream{}
	source.feed([]byte{1})
	s := NewReader(reviewNotifyReader{source})
	var calls atomic.Int32
	stop := s.Notifying().(readNotifier).NotifyReadable(func() {
		calls.Add(1)
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if stop() || calls.Load() != 1 {
		t.Fatalf("immediate callback count = %d", calls.Load())
	}
}

func BenchmarkReviewNotifySourceWait(b *testing.B) {
	source := &notifyStream{}
	s := NewReader(reviewNotifyReader{source})
	defer func() { _ = s.Close() }()
	n := s.Notifying().(readNotifier)
	f := func() {}
	b.ReportAllocs()
	for b.Loop() {
		if !n.NotifyReadable(f)() {
			b.Fatal("idle registration was not stopped")
		}
	}
}
