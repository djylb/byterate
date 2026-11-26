package byterate

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestBudgetBoundaryAdmissions(t *testing.T) {
	for _, step := range []Step{{After: 10, Pause: true}, {After: 10, Limit: NewRate(1)}, {After: 10, Stop: true}} {
		b := NewBudget(step)
		if got, err := b.TryAcquire(1, 100); got != 10 || err != nil {
			t.Fatalf("step %+v: got %d, %v", step, got, err)
		}
	}
	// Another account uses nine bytes after the hierarchy has sized its
	// optional grant, before this budget takes the charge.
	moving := NewBudget(Step{After: 10, Pause: true})
	other := &hookLimiter{}
	other.hook = func() { other.hook = nil; _ = moving.Charge(9) }
	h := NewHierarchy(other, moving)
	if n, err := h.TryAcquire(1, 100); err != nil || n != 1 || moving.Used() != 10 || other.taken-other.back != 1 {
		t.Fatal(n, err, moving.Used(), other.taken-other.back)
	}
	across := NewBudget(Step{After: 10, Pause: true})
	if n, err := across.TryAcquire(12, 100); n != 12 || err != nil {
		t.Fatal(n, err)
	}
	b := stopAfter(maxI64)
	b.SetUsed(maxI64 - 1)
	if b.Remaining() != 1 || !errors.Is(b.TryWait(2), ErrBudgetExhausted) {
		t.Fatal("admitted past MaxInt64 stop")
	}
	if err := b.Wait(bg, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Ready(bg, 1); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatal(err)
	}
	if _, err := b.Lease(1); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatal(err)
	}
}

func TestBudgetStepAccounting(t *testing.T) {
	l := &hookLimiter{}
	b := NewBudget(Step{Limit: l}, Step{After: 10})
	_ = b.Charge(10)
	_ = b.Charge(5)
	b.Refund(6)
	if b.Used() != 9 || l.taken-l.back != 9 {
		t.Fatalf("budget %d, limiter %d", b.Used(), l.taken-l.back)
	}
	b.SetSteps(Step{Stop: true, Limit: l}, Step{After: 1, Limit: l})
	if err := b.Charge(1); !errors.Is(err, ErrBudgetExhausted) || l.taken != 10 {
		t.Fatal(err, l.taken)
	}
}

func TestLeaseSettlementOwnership(t *testing.T) {
	b := NewBudget()
	l, _ := b.Lease(10)
	_ = b.Charge(20)
	NewBudget().Return(l, 10)
	if b.Used() != 30 {
		t.Fatal(b.Used())
	}
	alias := l
	b.Return(alias, 7)
	b.Return(l, 9)
	b.Settle(l, 0)
	b.Settle(alias, 100)
	if b.Used() != 20 {
		t.Fatal(b.Used())
	}
}

type blockedWrite struct{ entered, release chan struct{} }

func (w blockedWrite) Write([]byte) (int, error) {
	close(w.entered)
	<-w.release
	return 0, io.ErrShortWrite
}

func TestLeaseRefundAfterReplacement(t *testing.T) {
	for _, reset := range []bool{true, false} {
		w := blockedWrite{make(chan struct{}), make(chan struct{})}
		a, b := NewBudget(), NewBudget()
		s := NewWriter(w, WithLimiter(a))
		done := make(chan struct{})
		go func() { defer close(done); _, _ = s.Write([]byte("held")) }()
		<-w.entered
		s.SetLimiters(nil, b)
		if reset {
			a.SetUsed(23)
		}
		close(w.release)
		<-done
		_ = s.Close()
		want := int64(0)
		if reset {
			want = 23
		}
		if a.Used() != want || b.Used() != 0 {
			t.Fatalf("reset %v: %d/%d", reset, a.Used(), b.Used())
		}
	}
}

type lateReader struct {
	nopRWC
	entered, release chan struct{}
}

func (r lateReader) Read(b []byte) (int, error) {
	close(r.entered)
	<-r.release
	return copy(b, "end"), io.EOF
}

func TestCloseWithPendingRead(t *testing.T) {
	r := lateReader{entered: make(chan struct{}), release: make(chan struct{})}
	g := NewGroup(nil)
	b := NewBudget()
	c := &Counter{}
	s, err := g.OpenStream(r, WithLimiter(b), WithCounter(nil), WithCounter(c))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); _, _ = s.Read(make([]byte, 4)) }()
	<-r.entered
	_ = s.Close()
	slots := g.Conns()
	close(r.release)
	<-done
	m, _ := s.Meter().Total()
	x, _ := c.Total()
	y, _ := g.Traffic().Total()
	if slots != 1 || g.Conns() != 0 || m != 3 || x != 3 || y != 3 || b.Used() != 3 {
		t.Fatalf("slots %d/%d, meter %d counter %d traffic %d budget %d", slots, g.Conns(), m, x, y, b.Used())
	}
}

func TestClosedBufferRefusesWrites(t *testing.T) {
	var buf bytes.Buffer
	s := NewWriter(&buf, WithLimiter(stopAfter(0)))
	_ = s.Close()
	s.SetLimiters(nil, nil)
	if n, err := s.Write([]byte("closed")); n != 0 || !errors.Is(err, net.ErrClosed) || buf.Len() != 0 {
		t.Fatal(n, err)
	}
}

func TestPublicGrantSurvivesChange(t *testing.T) {
	old, next := NewRate(0), NewRate(0)
	s := NewSwitch(old)
	g, err := Reserve(bg, s, 1, 10)
	if err != nil || g.Bytes() != 10 {
		t.Fatal(g.Bytes(), err)
	}
	s.Set(next)
	g.Settle(3)
	g.Settle(0)
	if metered(old) != 3 || metered(next) != 0 {
		t.Fatal(metered(old), metered(next))
	}
	g, err = Reserve(bg, next, 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	next.Reset(0)
	_ = next.Charge(1)
	g.Settle(0)
	if metered(next) != 1 {
		t.Fatal(metered(next))
	}
}

func TestCancelBeforeGroupAcquire(t *testing.T) {
	g := NewGroup(nil)
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if err := g.AcquireContext(ctx); !errors.Is(err, context.Canceled) || g.Conns() != 0 {
		t.Fatal(err, g.Conns())
	}
}

func TestOuterSwitchWakesNestedRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1)
		inner := NewSwitch(r)
		outer := NewSwitch(inner)
		done := make(chan error, 1)
		go func() { done <- outer.Wait(bg, 100) }()
		synctest.Wait()
		start := time.Now()
		outer.Set(nil)
		if err := <-done; err != nil || time.Since(start) != 0 || metered(r) != 0 {
			t.Fatal(err, time.Since(start), metered(r))
		}
	})
}

func TestPauseReclaimsIdleLease(t *testing.T) {
	b := NewBudget(Step{After: 10, Pause: true})
	s := NewWriter(io.Discard, WithLimiter(b))
	defer func() { _ = s.Close() }()
	_, _ = s.Write([]byte{1})
	if err := b.TryWait(9); err != nil || b.Used() != 10 {
		t.Fatal(err, b.Used())
	}
}

func TestLeaseCallbackReentersWrapper(t *testing.T) {
	b := stopAfter(1)
	s := NewWriter(io.Discard, WithLimiter(b))
	_, _ = s.Write([]byte{1})
	called := false
	b.OnStep(func(int, int64) { called = true; s.SetLimiters(nil, nil); _ = s.Close() })
	s.SetLimiters(nil, nil)
	if !called {
		t.Fatal("step not reported")
	}
}

func TestLeaseRevocationInvalidatesSnapshot(t *testing.T) {
	b := stopAfter(10)
	s := NewWriter(io.Discard, WithLimiter(b))
	defer func() { _ = s.Close() }()
	_, _ = s.Write([]byte{0})
	saved := s.write.leases.credits.Load()
	if _, err := b.Lease(9); err != nil {
		t.Fatal(err)
	}
	var rv reservation
	if rv.take(saved, 1, 1) {
		t.Fatal("spent a revoked byte")
	}
}

func TestDeepShortWriteAllocations(t *testing.T) {
	levels := make([]Limiter, 0, 10)
	for range 9 {
		levels = append(levels, NewRate(0))
	}
	b := NewBudget()
	levels = append(levels, b)
	s := NewStream(&scriptedConn{writeN: 1}, WithLimiter(NewHierarchy(levels...)))
	defer func() { _ = s.Close() }()
	p := make([]byte, 2)
	if n := testing.AllocsPerRun(50, func() { _, _ = s.Write(p) }); n != 0 {
		t.Fatalf("nine-level short write: %v allocations", n)
	}
}

func TestNilRateMethods(t *testing.T) {
	for _, r := range []*Rate{nil, {}} {
		if err := r.Wait(bg, 1); err != nil {
			t.Fatal(err)
		}
		if err := r.TryWait(1); err != nil {
			t.Fatal(err)
		}
		if n, err := r.Ready(bg, 1); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		if err := r.Charge(1); err != nil {
			t.Fatal(err)
		}
		r.Refund(1)
	}
}

func TestStrictBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1_000_000)
		r.SetBurst(time.Millisecond)
		if !errors.Is(r.TryWait(1001), ErrWouldWait) {
			t.Fatal("burst+1 admitted")
		}
		if err := r.TryWait(1000); err != nil {
			t.Fatal(err)
		}
		if _, err := r.TryAcquire(1, 200); !errors.Is(err, ErrWouldWait) {
			t.Fatal(err)
		}
	})
}

type clockFunc func() time.Time

func (f clockFunc) Now() time.Time { return f() }
func TestExpiryClockReadsUsage(t *testing.T) {
	synctest.Test(t, func(_ *testing.T) {
		b := NewBudget()
		s := NewWriter(io.Discard, WithLimiter(b))
		defer func() { _ = s.Close() }()
		_, _ = s.Write([]byte("x"))
		b.SetClock(clockFunc(func() time.Time { _ = b.Used(); return time.Now() }))
		b.SetExpiry(time.Now().Add(time.Second))
		defer b.SetExpiry(time.Time{})
		done := make(chan struct{})
		b.AfterExpiry(func() { close(done) })
		time.Sleep(time.Second)
		_ = b.Remaining()
		<-done
	})
}

type sliceLimiter struct {
	Limiter
	_ []int
}

func TestConfigureUncomparableLimiter(t *testing.T) {
	s := NewWriter(io.Discard, WithCounter(nil))
	defer func() { _ = s.Close() }()
	l := sliceLimiter{Limiter: NewRate(0)}
	s.SetLimiters(nil, l)
	s.SetLimiters(nil, l)
	if _, err := s.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
}

func TestDatagramBulkCopy(t *testing.T) {
	p := bytes.Repeat([]byte("d"), 48<<10)
	src := bytes.NewReader(p)
	s := NewReader(src, WithDatagram())
	outer := NewReader(s)
	if _, err := outer.WriteTo(io.Discard); !errors.Is(err, errors.ErrUnsupported) || src.Len() != len(p) {
		t.Fatal(err, src.Len())
	}
}
func BenchmarkGroupUnchargedWrite(b *testing.B) {
	g := NewGroup(nil)
	s, err := g.Open(&nopNetConn{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	p := make([]byte, 1024)
	b.ReportAllocs()
	for b.Loop() {
		_, _ = s.Write(p)
	}
}

func TestPausedDeadlineCallbackReenters(t *testing.T) {
	c := NewConn(notifyNetConn{Conn: &nopNetConn{}, notifyStream: &notifyStream{}}, WithLimiter(NewBudget(Step{Pause: true})))
	defer func() { _ = c.Close() }()
	called := make(chan error, 1)
	c.Notifying().(readNotifier).NotifyReadable(func() { called <- c.SetReadDeadline(time.Time{}) })
	if err := c.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := <-called; err != nil {
		t.Fatal(err)
	}
}

type cancelReady struct {
	Limiter
	entered, ended chan struct{}
}

func (l cancelReady) Ready(ctx context.Context, _ int64) (int64, error) {
	if ctx.Err() == nil {
		l.entered <- struct{}{}
		<-ctx.Done()
		l.ended <- struct{}{}
	}
	return 0, ctx.Err()
}
func TestCanceledNotificationLeavesWait(t *testing.T) {
	l := cancelReady{NewRate(0), make(chan struct{}, 1), make(chan struct{}, 1)}
	s := NewStream(&notifyStream{}, WithLimiter(l))
	defer func() { _ = s.Close() }()
	n := s.Notifying().(readNotifier)
	for range 3 {
		stop := n.NotifyReadable(func() { t.Error("stopped callback fired") })
		<-l.entered
		if !stop() {
			t.Fatal("stop failed")
		}
		<-l.ended
	}
}

func TestNestedDatagramStaysWhole(t *testing.T) {
	_, dst := udpPair(t)
	c, err := net.DialUDP("udp", nil, dst.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	// Probe the socket's payload capacity, which can be smaller than 48 KiB.
	// Drain the successful probe before writing through the wrappers.
	data := make([]byte, 48<<10)
	for {
		n, err := c.Write(data)
		if err == nil && n == len(data) {
			break
		}
		if err == nil || n != 0 || len(data) <= 2 {
			t.Fatalf("UDP probe of %d bytes: wrote %d, %v", len(data), n, err)
		}
		data = data[:len(data)/2]
	}
	if err := dst.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := dst.ReadFromUDP(data); n != len(data) || err != nil {
		t.Fatalf("UDP probe of %d bytes: received %d, %v", len(data), n, err)
	}

	const bytesPerSecond = 1 << 20
	r := NewRate(bytesPerSecond)
	// A stream wrapper would split the payload at the burst limit.
	r.SetBurst(min(time.Millisecond, time.Duration(len(data)/2)*time.Second/bytesPerSecond))
	s := NewConn(NewConn(c), WithLimiter(r))
	defer func() { _ = s.Close() }()
	if n, err := s.Write(data); n != len(data) || err != nil {
		t.Fatal(n, err)
	}
	if err := dst.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := dst.ReadFromUDP(data); err != nil || n != len(data) {
		t.Fatalf("first datagram %d, %v", n, err)
	}
}

type abortLink struct {
	net.Conn
	_ []byte
}

func (w abortLink) NetConn() net.Conn { return w.Conn }

type cyclicLink struct {
	net.Conn
	calls *int
	f     func()
}

func (c cyclicLink) NetConn() net.Conn {
	*c.calls++
	if *c.calls > 2 {
		panic("failed to detect value cycle")
	}
	return c
}

type abortLeaf struct {
	nopNetConn
	cause error
}

func (l *abortLeaf) Abort(cause error) { l.cause = cause }

type lingerLink struct {
	net.Conn
	called bool
}

func (l *lingerLink) NetConn() net.Conn   { return l.Conn }
func (l *lingerLink) SetLinger(int) error { l.called = true; return nil }
func TestAbortTraversal(t *testing.T) {
	leaf := &abortLeaf{}
	var c net.Conn = leaf
	for range 32 {
		c = abortLink{c, []byte{1}}
	}
	outer := &lingerLink{Conn: c}
	cause := errors.New("aborted")
	abortBeneath(outer, cause)
	if !errors.Is(leaf.cause, cause) || outer.called {
		t.Fatal("nested abort did not take priority")
	}
	calls := 0
	abortBeneath(cyclicLink{calls: &calls, f: func() {}}, cause)
	outer.Conn = outer
	abortBeneath(outer, cause)
	if !outer.called {
		t.Fatal("cyclic chain lost linger")
	}
}

func TestRemovedStepWakesWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1)
		b := NewBudget(Step{Limit: r})
		done := make(chan error, 1)
		go func() { done <- b.Wait(bg, 100) }()
		synctest.Wait()
		start := time.Now()
		b.SetSteps()
		if err := <-done; err != nil || time.Since(start) != 0 || metered(r) != 0 || b.Used() != 100 {
			t.Fatal(err, time.Since(start), metered(r), b.Used())
		}
	})
}

func TestStepRefundUsesOriginalGeneration(t *testing.T) {
	r := NewRate(0)
	sw := NewSwitch(r)
	b := NewBudget(Step{Limit: sw})
	if err := b.Charge(10); err != nil {
		t.Fatal(err)
	}
	other := NewRate(0)
	sw.Set(other)
	_ = other.Charge(2)
	b.SetSteps()
	b.Refund(6)
	if metered(r) != 4 || metered(other) != 2 {
		t.Fatal(metered(r), metered(other))
	}
	r.Reset(0)
	_ = r.Charge(3)
	b.Refund(4)
	if metered(r) != 3 || b.Used() != 0 {
		t.Fatal(metered(r), b.Used())
	}
}

func TestSparseLaneSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1000)
		r.SetFair(true)
		_ = r.Charge(4000)
		now := nowNs()
		for _, sent := range []int64{0, 5} {
			var rc receipt
			_, g := r.take(10, now, &rc, &waitTimer{})
			before := g.sparse.Load()
			rc.settle(10, sent, nil)
			if got := before - g.sparse.Load(); got != bytesToNsCeil(10-sent, 1000) {
				t.Fatal(got)
			}
		}
		r.Reset(1000)
		_ = r.Charge(4000)
		if end, _, lane := r.debtEndFor(now, &waitTimer{}); end != 0 || !lane {
			t.Fatal(end, lane)
		}
	})
}

func TestLeaseRefillAllocations(t *testing.T) {
	b := NewBudget()
	s := NewWriter(io.Discard, WithLimiter(b))
	defer func() { _ = s.Close() }()
	data := make([]byte, maxLease)
	if n := testing.AllocsPerRun(20, func() { _, _ = s.Write(data) }); n != 0 {
		t.Fatal(n)
	}
}

func TestNineWaitingLevelsReuseStorage(t *testing.T) {
	if runtime.GOOS == "js" {
		t.Skip("timers allocate on js")
	}
	synctest.Test(t, func(t *testing.T) {
		levels := make([]Limiter, 0, 9)
		for range cap(levels) {
			r := NewRate(1024)
			_ = r.Charge(2048)
			levels = append(levels, r)
		}
		s := NewWriter(io.Discard, WithLimiter(NewHierarchy(levels...)))
		defer func() { _ = s.Close() }()
		data := make([]byte, 128)
		if n := testing.AllocsPerRun(30, func() { _, _ = s.Write(data) }); n != 0 {
			t.Fatal(n)
		}
	})
}

type parkedCharge struct {
	*hookLimiter
	started, resume chan struct{}
}

func (p parkedCharge) Charge(n int64) error {
	close(p.started)
	<-p.resume
	return p.hookLimiter.Charge(n)
}
func TestRefundInAdmissionOrder(t *testing.T) {
	l := parkedCharge{&hookLimiter{}, make(chan struct{}), make(chan struct{})}
	b := NewBudget(Step{Limit: l}, Step{After: 1})
	done := make(chan error, 1)
	go func() { done <- b.Charge(1) }()
	<-l.started
	err := b.Charge(1)
	close(l.resume)
	if first := <-done; first != nil || err != nil {
		t.Fatal(first, err)
	}
	b.Refund(1)
	if b.Used() != 1 || l.taken-l.back != 1 {
		t.Fatal(b.Used(), l.taken-l.back)
	}
}

func TestSplitGrantReportsSettledUsage(t *testing.T) {
	b := NewBudget(Step{After: 10})
	var reports []int64
	b.OnStep(func(_ int, n int64) { reports = append(reports, n) })
	g, err := Reserve(bg, b, 12, 20)
	if err != nil || g.Bytes() != 12 {
		t.Fatal(g.Bytes(), err)
	}
	g.Settle(0)
	if len(reports) != 0 || b.Used() != 0 {
		t.Fatal(reports, b.Used())
	}
	_ = b.Charge(10)
	if len(reports) != 1 || reports[0] != 10 {
		t.Fatal(reports)
	}
}

func TestStepReentersLimitedWrite(t *testing.T) {
	b := NewBudget(Step{Limit: NewRate(0)}, Step{After: 1, Limit: NewRate(0)})
	w := NewWriter(io.Discard, WithLimiter(b))
	defer func() { _ = w.Close() }()
	called := false
	b.OnStep(func(int, int64) {
		called = true
		_, err := w.Write([]byte{1})
		if err != nil {
			t.Error(err)
		}
	})
	if _, err := w.Write([]byte{1}); err != nil || !called || b.Used() != 2 {
		t.Fatal(err, called, b.Used())
	}
}

func TestNestedDeadlineCallback(t *testing.T) {
	inner := NewConn(notifyNetConn{Conn: &nopNetConn{}, notifyStream: &notifyStream{}}, WithLimiter(NewBudget(Step{Pause: true})))
	outer := NewConn(inner)
	defer func() { _ = outer.Close() }()
	called := make(chan error, 1)
	inner.Notifying().(readNotifier).NotifyReadable(func() { called <- outer.SetReadDeadline(time.Time{}) })
	if err := outer.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := <-called; err != nil || outer.read.cancel.current().ended() || inner.read.cancel.current().ended() {
		t.Fatal("deadline was not cleared", err)
	}
}

type nanLink struct {
	net.Conn
	calls  *int
	marker float64
}

func (w nanLink) NetConn() net.Conn {
	*w.calls++
	if *w.calls > 2 {
		return nil
	}
	return w
}

type funcLink func() net.Conn

func (f funcLink) NetConn() net.Conn              { return f() }
func (funcLink) Read([]byte) (int, error)         { return 0, io.EOF }
func (funcLink) Write(b []byte) (int, error)      { return len(b), nil }
func (funcLink) Close() error                     { return nil }
func (funcLink) LocalAddr() net.Addr              { return nil }
func (funcLink) RemoteAddr() net.Addr             { return nil }
func (funcLink) SetDeadline(time.Time) error      { return nil }
func (funcLink) SetReadDeadline(time.Time) error  { return nil }
func (funcLink) SetWriteDeadline(time.Time) error { return nil }
func TestAbortValueIdentity(t *testing.T) {
	calls := 0
	abortBeneath(nanLink{calls: &calls, marker: math.NaN()}, io.EOF)
	if calls > 2 {
		t.Error("unbounded NaN cycle")
	}
	leaf := &abortLeaf{}
	var c net.Conn = leaf
	for range 4 {
		next := c
		c = funcLink(func() net.Conn { return next })
	}
	abortBeneath(c, io.EOF)
	if !errors.Is(leaf.cause, io.EOF) {
		t.Fatal("missed closure target")
	}
}

func TestSaturatedLeases(t *testing.T) {
	b := NewBudget()
	b.SetUsed(maxI64 - 1)
	l, err := b.Lease(7)
	if err != nil || l.Bytes() != 1 {
		t.Fatal(l.Bytes(), err)
	}
	full, err := b.Lease(7)
	b.Return(full, 7)
	if !errors.Is(err, ErrBudgetExhausted) || b.Used() != maxI64 {
		t.Fatal(full.Bytes(), err, b.Used())
	}
	w := NewWriter(io.Discard, WithLimiter(b))
	if n, e := w.Write([]byte{1}); n != 0 || !errors.Is(e, ErrBudgetExhausted) {
		t.Fatal(n, e)
	}
	_ = w.Close()
	b.Return(l, 1)
	if b.Used() != maxI64-1 {
		t.Fatal(b.Used())
	}
}
func TestNestedSwitchWaitAllocations(t *testing.T) {
	var l Limiter = NewRate(0)
	for range 12 {
		l = NewSwitch(l)
	}
	if got := testing.AllocsPerRun(20, func() { _ = l.Wait(bg, 1) }); got != 0 {
		t.Fatal(got)
	}
}
func TestSparseReadKeepsGeneration(t *testing.T) {
	for _, many := range []bool{false, true} {
		r := NewRate(1)
		r.SetFair(true)
		var lim Limiter = r
		if many {
			lim = NewHierarchy(r, NewRate(0))
		}
		w := NewReader(bytes.NewReader(nil), WithLimiter(lim))
		w.read.timer.flowLane.Store(true)
		old := genOf(r)
		hook := func(*Rate) { r.Reset(1) }
		testHooks.reserved.Store(&hook)
		a := readAdmission{target: w.read.sw.state()}
		err := a.finish(&w.read, 100, nil)
		testHooks.reserved.Store(nil)
		_ = w.Close()
		if err != nil || old.sparse.Load() == 0 || genOf(r).sparse.Load() != 0 {
			t.Fatal(many, err, genOf(r).sparse.Load())
		}
	}
}

func TestUnchargedCloseCountsLateRead(t *testing.T) {
	r := lateReader{entered: make(chan struct{}), release: make(chan struct{})}
	g := NewGroup(nil)
	var c Counter
	s, err := g.OpenStream(r, WithCounter(&c), WithCounter(&c))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); _, _ = s.Read(make([]byte, 3)) }()
	<-r.entered
	pins := s.reg.active.Load()
	_ = s.Close()
	slots := g.Conns()
	err = c.Attach(s.Meter()) // do not count a late completion twice
	close(r.release)
	<-done
	c.Detach(s.Meter())
	read, _ := c.Total()
	traffic, _ := g.Traffic().Total()
	if err != nil || pins != 0 || slots != 0 || read != 3 || traffic != 3 {
		t.Fatal(err, pins, slots, read, traffic)
	}
}

func TestRefundWhileChargeIsPending(t *testing.T) {
	l := parkedCharge{&hookLimiter{}, make(chan struct{}), make(chan struct{})}
	b := NewBudget(Step{Limit: l})
	done := make(chan error, 1)
	go func() { done <- b.Charge(3) }()
	<-l.started
	b.Refund(2)
	close(l.resume)
	if err := <-done; err != nil || b.Used() != 1 || l.taken-l.back != 1 {
		t.Fatal(err, b.Used(), l.taken-l.back)
	}
}

func TestRejectedReserveReusesBothReceipts(t *testing.T) {
	ls := make([]Limiter, 0, 12)
	for range 10 {
		ls = append(ls, NewRate(0))
	}
	b := NewBudget(Step{After: 1})
	leaf := stopAfter(2)
	h := NewHierarchy(append(ls, b, leaf)...).(*hierarchy)
	if a := testing.AllocsPerRun(30, func() {
		_, err := Reserve(bg, h, 3, 4)
		if !errors.Is(err, ErrBudgetExhausted) {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatal(a)
	}
	if b.Used() != 0 || leaf.Used() != 0 {
		t.Fatal(b.Used(), leaf.Used())
	}
	for slot := h.buffers.entries.head.Load(); slot != nil; slot = slot.next {
		if slot.busy.Load() {
			t.Fatal("receipt still borrowed after refusal")
		}
	}
}

func TestDeepSwitchBlockingAllocations(t *testing.T) {
	if runtime.GOOS == "js" {
		t.Skip("timers allocate on js")
	}
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1000)
		_ = r.Charge(2000)
		var l Limiter = r
		for range 12 {
			l = NewSwitch(l)
		}
		s := NewWriter(io.Discard, WithLimiter(l))
		defer func() { _ = s.Close() }()
		data := make([]byte, 100)
		if a := testing.AllocsPerRun(20, func() { _, _ = s.Write(data) }); a != 0 {
			t.Fatal(a)
		}
	})
}

func TestRefundWithoutConfigurationLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1000)
		g, err := Reserve(bg, r, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		r.mu.Lock()
		go func() { g.Settle(0); close(done) }()
		synctest.Wait()
		finished := signaled(done)
		r.mu.Unlock()
		<-done
		if !finished || metered(r) != 0 {
			t.Fatal(finished, metered(r))
		}
	})
}

type blockingWait struct {
	Limiter
	entered, release chan struct{}
}

func (l blockingWait) Wait(_ context.Context, n int64) error {
	if n == 2 {
		l.entered <- struct{}{}
		<-l.release
	}
	return nil
}

// Every round holds the first spill in a different goroutine while the
// caller borrows and returns a second one. Both slots must survive the round.
func TestOverlappingHierarchyReceipts(t *testing.T) {
	leaf := blockingWait{NewRate(0), make(chan struct{}), make(chan struct{})}
	ls := make([]Limiter, 0, 11)
	for range 10 {
		ls = append(ls, NewRate(0))
	}
	h := NewHierarchy(append(ls, leaf)...)
	start, done := make(chan struct{}), make(chan error)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		for range start {
			done <- h.Wait(bg, 2)
		}
	}()
	defer func() { close(start); <-exited }()
	if a := testing.AllocsPerRun(20, func() {
		start <- struct{}{}
		<-leaf.entered
		err := h.Wait(bg, 1)
		leaf.release <- struct{}{}
		if e := <-done; e != nil || err != nil {
			t.Fatal(e, err)
		}
	}); a != 0 {
		t.Fatal(a)
	}
}

func TestWaitingWriterRechecksLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1)
		_ = r.Charge(100)
		s := NewWriter(io.Discard, WithLimiter(r))
		defer func() { _ = s.Close() }()
		done := make(chan error, 1)
		go func() { _, err := s.Write([]byte{1}); done <- err }()
		synctest.Wait()
		b := stopAfter(0)
		s.SetLimiters(nil, b)
		err := <-done
		if _, n := s.Meter().Total(); !errors.Is(err, ErrBudgetExhausted) || n != 0 || b.Used() != 0 {
			t.Fatal(n, err, b.Used())
		}
	})
}

func TestReadSettlesRemovedBudget(t *testing.T) {
	r := lateReader{entered: make(chan struct{}), release: make(chan struct{})}
	b, next := NewBudget(), NewBudget()
	s := NewReader(r, WithLimiter(b))
	defer func() { _ = s.Close() }()
	done := make(chan error, 1)
	go func() { _, err := s.Read(make([]byte, 3)); done <- err }()
	<-r.entered
	s.SetLimiters(next, nil)
	close(r.release)
	if err := <-done; !errors.Is(err, io.EOF) || b.Used() != 3 || next.Used() != 0 {
		t.Fatal(err, b.Used(), next.Used())
	}
}

func TestGroupGrantKeepsAncestorAccounts(t *testing.T) {
	a, b := NewGroup(nil), NewGroup(nil)
	child := NewGroup(a)
	g, err := Reserve(bg, child.Reads(), 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = child.SetParent(b); err != nil {
		t.Fatal(err)
	}
	g.Settle(3)
	old, _ := a.Traffic().Total()
	now, _ := b.Traffic().Total()
	if old != 3 || now != 0 {
		t.Fatal(old, now)
	}
}

func TestOpaqueGrantRefused(t *testing.T) {
	r := NewRate(0)
	opaque := struct{ Limiter }{NewSwitch(r)}
	for _, l := range []Limiter{opaque, NewSwitch(NewBudget(Step{Limit: opaque}))} {
		g, err := Reserve(bg, l, 10, 10)
		if !errors.Is(err, errors.ErrUnsupported) || g.Bytes() != 0 || metered(r) != 0 {
			t.Fatal(g.Bytes(), err, metered(r))
		}
	}
}

func TestLateCompletionThroughReattachedGroup(t *testing.T) {
	r := lateReader{entered: make(chan struct{}), release: make(chan struct{})}
	var c Counter
	g := NewGroup(nil)
	s, err := g.OpenStream(r, WithCounter(&c))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); _, _ = s.Read(make([]byte, 3)) }()
	<-r.entered
	_ = s.Close()
	err = g.SetTraffic(&c)
	close(r.release)
	<-done
	if n, _ := c.Total(); err != nil || n != 3 {
		t.Fatal(err, n)
	}
}

type reentrantWait struct {
	Limiter
	write func() error
}

func (l *reentrantWait) Wait(context.Context, int64) error {
	if f := l.write; f != nil {
		l.write = nil
		return f()
	}
	return nil
}
func TestLimiterReentersWrite(t *testing.T) {
	l := &reentrantWait{Limiter: NewRate(0)}
	s := NewWriter(io.Discard, WithLimiter(l))
	defer func() { _ = s.Close() }()
	l.write = func() error { _, err := s.Write([]byte{1}); return err }
	_, err := s.Write([]byte{1})
	if _, n := s.Meter().Total(); err != nil || n != 2 {
		t.Fatal(err, n)
	}
}

func TestStepUnpausesSameWrite(t *testing.T) {
	b := NewBudget(Step{After: 1, Pause: true})
	s := NewWriter(io.Discard, WithLimiter(b))
	defer func() { _ = s.Close() }()
	b.OnStep(func(_ int, n int64) {
		if n != 1 {
			t.Error(n)
		}
		b.SetSteps()
	})
	if n, err := s.Write([]byte{1, 2}); n != 2 || err != nil {
		t.Fatal(n, err)
	}
}

func TestBareRefundSkipsOutstandingGrant(t *testing.T) {
	a, b := NewRate(0), NewRate(0)
	budget := NewBudget(Step{Limit: a})
	if err := budget.TryWait(3); err != nil {
		t.Fatal(err)
	}
	budget.SetSteps(Step{Limit: b})
	g, err := Reserve(bg, budget, 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	budget.Refund(3)
	g.Settle(2)
	if budget.Used() != 2 || metered(a) != 0 || metered(b) != 2 {
		t.Fatal(budget.Used(), metered(a), metered(b))
	}
}

func TestRefillUsesNoRegistrationLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBudget()
		s := NewWriter(io.Discard, WithLimiter(b))
		defer func() { _ = s.Close() }()
		buf := make([]byte, maxLease)
		if _, err := s.Write(buf); err != nil {
			t.Fatal(err)
		}
		s.write.leases.mu.Lock()
		b.lessees.mu.Lock()
		done := make(chan error, 1)
		go func() { _, err := s.Write(buf); done <- err }()
		synctest.Wait()
		complete := len(done) == 1
		b.lessees.mu.Unlock()
		s.write.leases.mu.Unlock()
		if err := <-done; err != nil || !complete {
			t.Fatal(err, complete)
		}
	})
}

func TestOutstandingGrantsDoNotReachStep(t *testing.T) {
	b := NewBudget(Step{After: 10})
	var reports []int64
	b.OnStep(func(_ int, n int64) { reports = append(reports, n) })
	first, err := Reserve(bg, b, 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Reserve(bg, b, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	second.Settle(1)
	first.Settle(0)
	if b.Used() != 1 || len(reports) != 0 {
		t.Fatal(b.Used(), reports)
	}
	_ = b.Charge(9)
	if len(reports) != 1 || reports[0] != 10 {
		t.Fatal(reports)
	}
	b.SetUsed(maxI64 - 1)
	g, err := Reserve(bg, b, 100, 100)
	g.Settle(0)
	if !errors.Is(err, ErrBudgetExhausted) || g.Bytes() != 0 || b.Used() != maxI64-1 {
		t.Fatal(err, g.Bytes(), b.Used())
	}
}

func TestRemovingOuterStepNotifiesReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBudget(Step{Limit: NewBudget(Step{Pause: true})})
		source := &notifyStream{}
		s := NewStream(source, WithLimiter(b))
		defer func() { _ = s.Close() }()
		source.feed([]byte{1})
		ready := make(chan struct{})
		stop := s.Notifying().(readNotifier).NotifyReadable(func() { close(ready) })
		defer stop()
		b.SetSteps()
		synctest.Wait()
		if !signaled(ready) {
			t.Fatal("readable registration remained parked")
		}
	})
}

type overlappingCharges struct {
	Limiter
	block            atomic.Bool
	entered, release chan struct{}
}

func (l *overlappingCharges) Charge(n int64) error {
	if l.block.Swap(false) {
		l.entered <- struct{}{}
		<-l.release
	}
	return l.Limiter.Charge(n)
}
func TestConcurrentHistoryCoalesces(t *testing.T) {
	r := NewRate(0)
	l := &overlappingCharges{Limiter: r, entered: make(chan struct{}), release: make(chan struct{})}
	inner := NewBudget(Step{Limit: l})
	b := NewBudget(Step{Limit: inner})
	done := make(chan error, 1)
	for range 100 {
		l.block.Store(true)
		go func() { done <- b.Charge(1) }()
		<-l.entered
		err := b.Charge(1)
		l.release <- struct{}{}
		if first := <-done; first != nil || err != nil {
			t.Fatal(first, err)
		}
	}
	state := b.per().used.read()
	count := len(state.runs)
	state.release()
	b.Refund(200)
	if count != 1 || b.Used() != 0 || inner.Used() != 0 || metered(r) != 0 {
		t.Fatal(count, b.Used(), inner.Used(), metered(r))
	}
}

func TestFullStepRefundAllocations(t *testing.T) {
	b := NewBudget(Step{Limit: NewBudget(Step{Limit: NewRate(0)})})
	s := NewWriter(&shortSink{}, WithLimiter(b))
	defer func() { _ = s.Close() }()
	buf := []byte{1}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := b.TryWait(1); err != nil {
			t.Fatal(err)
		}
		b.Refund(1)
		if n, err := s.Write(buf); n != 0 || !errors.Is(err, io.ErrShortWrite) {
			t.Fatal(n, err)
		}
	}); allocs != 0 || b.Used() != 0 {
		t.Fatal(allocs, b.Used())
	}
}
