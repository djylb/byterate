package byterate

import (
	"errors"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Set ends a wait on the old Limiter, refunds it there, and charges the new
// one instead.
func TestSwitchMovesWaitToNewLimiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow, fast := NewRate(1000), NewRate(1<<20)
		slow.reserve(2000) // spend the burst
		s := NewSwitch(slow)
		done := make(chan time.Duration, 1)
		start := time.Now()
		go func() {
			_ = s.Wait(bg, 10000) // 10s on slow
			done <- time.Since(start)
		}()
		synctest.Wait()
		s.Set(fast)
		if got := <-done; got != 0 {
			t.Fatalf("Wait took %v after Set, want it moved to the fast limiter at once", got)
		}
		if metered(slow) != 2000 || metered(fast) != 10000 {
			t.Fatalf("metered slow/fast = %d/%d, want the charge moved: 2000/10000", metered(slow), metered(fast))
		}
	})
}

// A connection limited through a Switch follows Set for the bytes it has not
// sent yet.
func TestConnFollowsSwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow, fast := NewRate(1000), NewRate(1<<20)
		s := NewSwitch(slow)
		inner := &dataConn{}
		conn := NewConn(inner, WithLimiter(s))
		done := make(chan time.Duration, 1)
		start := time.Now()
		go func() {
			_, _ = conn.Write(make([]byte, 100000))
			done <- time.Since(start)
		}()
		time.Sleep(time.Second)
		s.Set(fast)
		if got := <-done; got > time.Second+time.Millisecond {
			t.Fatalf("Write took %v, want it to finish on the new limiter at once after 1s", got)
		}
		if len(inner.data) != 100000 {
			t.Fatalf("connection got %d B, want the 100000 written", len(inner.data))
		}
		// slow kept its burst and what it passed in the second before the
		// switch, not the grant the switch ended.
		if got := metered(slow); got > 3000 {
			t.Fatalf("slow limiter kept %d B, want only what it passed", got)
		}
	})
}

func TestZeroSwitchPasses(t *testing.T) {
	var s Switch
	if err := s.Wait(bg, 1<<30); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Ready(bg, 1<<30); n != 1<<30 || err != nil {
		t.Fatalf("Ready of a zero Switch = %d, %v", n, err)
	}
	s.Set(NewRate(1000))
	if s.Limiter() == nil {
		t.Fatal("Set on a zero Switch kept no Limiter")
	}
}

// A Switch inside a Hierarchy refunds a failed write to the Limiter it
// charged, not to the one Set put in its place since.
func TestNestedSwitchRefundsWhereItCharged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1000)
		r.reserve(2000) // spend the burst, so that the grant waits
		a, b := NewBudget(), NewBudget()
		s := NewSwitch(a)
		failed := errors.New("write failed")
		conn := NewStream(&scriptedConn{writeErr: failed}, WithLimiter(NewHierarchy(r, s)))
		done := make(chan error, 1)
		go func() {
			_, err := conn.Write(make([]byte, 100))
			done <- err
		}()
		synctest.Wait() // charged to a, waiting on r
		s.Set(b)
		if err := <-done; !errors.Is(err, failed) {
			t.Fatalf("Write() = %v, want %v", err, failed)
		}
		if a.Used() != 0 || b.Used() != 0 {
			t.Fatalf("budgets used a/b = %d/%d, want the failed write refunded to a: 0/0", a.Used(), b.Used())
		}
	})
}

func TestSwitchZeroCountsDoNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1000)
		r.reserve(12000) // 10s of debt
		s := NewSwitch(r)
		start := time.Now()
		if n, err := s.Ready(bg, 0); n != 0 || err != nil || time.Since(start) != 0 {
			t.Fatalf("Ready(0) = %d, %v after %v; want 0 at once", n, err, time.Since(start))
		}
		if err := s.Wait(bg, 0); err != nil || time.Since(start) != 0 {
			t.Fatalf("Wait(0) = %v after %v; want nil at once", err, time.Since(start))
		}
	})
}

func TestSwitchSetToItselfPanics(t *testing.T) {
	s := NewSwitch(nil)
	defer func() {
		if recover() == nil {
			t.Fatal("Set(s) on s did not panic")
		}
	}()
	s.Set(s)
}

// Read once on each connection while all earlier subscriptions are still live.
// The source always has data and the shared Switch has no debt.
func firstReadsOnSwitch(tb testing.TB, n int) {
	tb.Helper()
	opt := WithLimiters(NewSwitch(nil), nil)
	conns := make([]*Conn, n)
	var buf [1]byte
	for i := range conns {
		c := NewConn(&nopNetConn{}, opt)
		conns[i] = c
		if got, err := c.Read(buf[:]); got != 1 || err != nil {
			tb.Fatalf("Read = %d, %v", got, err)
		}
	}
	for _, c := range conns {
		if err := c.Close(); err != nil {
			tb.Fatal(err)
		}
	}
}

func TestSharedSwitchAllocationGrowth(t *testing.T) {
	allocated := func(n int) uint64 {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		firstReadsOnSwitch(t, n)
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	const small, large = 64, 2048
	base := allocated(small)
	total := allocated(large)
	// Allow twice the small batch's bytes per connection for allocator and
	// runtime overhead. Copying a growing subscriber slice exceeds this.
	if total > 2*(large/small)*base {
		t.Fatalf("%d connections allocated %d bytes, %d allocated %d; want linear growth", small, base, large, total)
	}
}

func BenchmarkSharedSwitchFirstReads(b *testing.B) {
	for _, n := range []int{64, 512, 2048} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				firstReadsOnSwitch(b, n)
			}
		})
	}
}

func BenchmarkSharedSwitchCachedRead(b *testing.B) {
	c := NewConn(&nopNetConn{}, WithLimiters(NewSwitch(nil), nil))
	defer func() { _ = c.Close() }()
	var buf [1]byte
	if _, err := c.Read(buf[:]); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.Read(buf[:]); err != nil {
			b.Fatal(err)
		}
	}
}

// An explicit close removes the weak entry synchronously. A dropped caller
// must also leave a shared Switch that neither changes nor gets another read.
func TestSharedSwitchReleasesSubscription(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		shared := NewSwitch(nil)
		set := func() *sync.Map {
			c := NewConn(&nopNetConn{}, WithLimiters(shared, nil))
			if _, err := c.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			s := shared.state().changed.observers
			if s == nil {
				t.Fatal("no subscription on the shared Switch")
			}
			if explicit {
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			}
			return s
		}()
		occupied := func() bool {
			present := false
			set.Range(func(_, _ any) bool { present = true; return false })
			return present
		}
		deadline := time.Now().Add(10 * time.Second)
		for occupied() {
			if explicit || time.Now().After(deadline) {
				t.Fatalf("shared Switch retained a registration (explicit Close = %t)", explicit)
			}
			runtime.GC()
			time.Sleep(time.Millisecond)
		}
		runtime.KeepAlive(shared)
	}
}

func TestSignalConcurrentJoinAndClose(t *testing.T) {
	outer := newChangeSignal()
	var inners [32]*changeSignal
	var paths [len(inners)][2]*changeSignal
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range inners {
		inners[i] = newChangeSignal()
		for j := range paths[i] {
			wg.Go(func() {
				<-start
				paths[i][j] = outer.with(inners[i])
			})
		}
	}
	close(start)
	wg.Wait()
	for i, pair := range paths {
		if pair[0] != pair[1] || pair[0].changed() {
			t.Fatalf("callers on path %d did not share a live signal", i)
		}
	}
	// End half the paths from the inner end, then race outer close with
	// fresh subscriptions and verify that every returned path wakes.
	for i := 0; i < len(inners); i += 2 {
		inners[i].close()
		if outer.first.Load().forInner(inners[i]) != nil || outer.extraChild(inners[i]) != nil {
			t.Fatal("closed inner configuration remained in the outer cache")
		}
	}
	start = make(chan struct{})
	var late [len(inners)]*changeSignal
	for i := range late {
		wg.Go(func() {
			<-start
			late[i] = outer.with(newChangeSignal())
		})
	}
	close(start)
	outer.close()
	wg.Wait()
	for i := range paths {
		if !paths[i][0].changed() || !late[i].changed() {
			t.Fatalf("missed close on path %d", i)
		}
	}
}
