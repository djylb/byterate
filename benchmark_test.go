package byterate

import (
	"context"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func benchmarkConn(b *testing.B, run func(*testing.B, Limiter, []byte)) {
	b.Helper()
	for _, levels := range []int{1, 3, 5} {
		b.Run(strconv.Itoa(levels), func(b *testing.B) {
			limits := make([]Limiter, levels)
			for i := range limits {
				limits[i] = NewRate(benchLimit)
			}
			b.ReportAllocs()
			run(b, NewHierarchy(limits...), make([]byte, 32<<10))
		})
	}
}

func BenchmarkConnWrite(b *testing.B) {
	benchmarkConn(b, func(b *testing.B, l Limiter, buf []byte) {
		b.Helper()
		c := NewConn(&nopNetConn{}, WithLimiter(l))
		defer func() { _ = c.Close() }()
		for b.Loop() {
			_, _ = c.Write(buf)
		}
	})
}

func BenchmarkConnRead(b *testing.B) {
	benchmarkConn(b, func(b *testing.B, l Limiter, buf []byte) {
		b.Helper()
		c := NewConn(&recordingConn{}, WithLimiter(l))
		defer func() { _ = c.Close() }()
		for b.Loop() {
			_, _ = c.Read(buf)
		}
	})
}

func BenchmarkCanceledWait(b *testing.B) {
	r := NewRate(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b.ReportAllocs()
	for b.Loop() {
		_ = r.Wait(ctx, 3)
	}
}

func BenchmarkRateRefund(b *testing.B) {
	r := NewRate(benchLimit)
	b.ReportAllocs()
	for b.Loop() {
		_ = r.Wait(bg, 32<<10)
		r.Refund(32 << 10)
	}
}

// BenchmarkRateRefundShared charges and refunds one Rate from every
// goroutine, the worst case for the lock Refund takes.
func BenchmarkRateRefundShared(b *testing.B) {
	r := NewRate(benchLimit)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = r.Wait(bg, 32<<10)
			r.Refund(32 << 10)
		}
	})
}

// benchLimit is a limit that never makes a 32 KiB charge wait.
const benchLimit = 1 << 50

func BenchmarkRateWait(b *testing.B) {
	for _, limit := range []int64{0, benchLimit} {
		name := "unlimited"
		if limit > 0 {
			name = "limited"
		}
		b.Run(name, func(b *testing.B) {
			r := NewRate(limit)
			for b.Loop() {
				_ = r.Wait(bg, 32<<10)
			}
		})
	}
}

// BenchmarkRateWaitShared charges one Rate from every goroutine, as a global
// limit does.
func BenchmarkRateWaitShared(b *testing.B) {
	r := NewRate(benchLimit)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = r.Wait(bg, 32<<10)
		}
	})
}

// BenchmarkHierarchyWait charges a connection Rate, one of four user Rates
// and a global Rate.
func BenchmarkHierarchyWait(b *testing.B) {
	b.Run("single", func(b *testing.B) {
		l := NewHierarchy(NewRate(benchLimit), NewRate(benchLimit), NewRate(benchLimit))
		for b.Loop() {
			_ = l.Wait(bg, 32<<10)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		global := NewRate(benchLimit)
		users := []*Rate{NewRate(benchLimit), NewRate(benchLimit), NewRate(benchLimit), NewRate(benchLimit)}
		var next atomic.Int64
		b.RunParallel(func(pb *testing.PB) {
			user := users[next.Add(1)%int64(len(users))]
			l := NewHierarchy(NewRate(benchLimit), user, global)
			for pb.Next() {
				_ = l.Wait(bg, 32<<10)
			}
		})
	})
}

func BenchmarkCounterThroughput(b *testing.B) {
	var c Counter
	for b.Loop() {
		_, _ = c.Throughput()
	}
}

func BenchmarkNewConn(b *testing.B) {
	c, r := &nopNetConn{}, NewRate(benchLimit)
	b.ReportAllocs()
	for b.Loop() {
		_ = NewConn(c, WithLimiter(r))
	}
}

// BenchmarkConnSetDeadline sets a deadline before every operation, as
// servers with idle timeouts do.
func BenchmarkConnSetDeadline(b *testing.B) {
	c := NewConn(&nopNetConn{}, WithLimiter(NewRate(benchLimit)))
	b.ReportAllocs()
	for b.Loop() {
		_ = c.SetReadDeadline(time.Now().Add(time.Minute))
	}
}

// BenchmarkConnWriteShared writes small packets on one connection per
// goroutine, each charged to its own Rate, one of four user Rates and a
// global Rate, as a proxy does.
func BenchmarkConnWriteShared(b *testing.B) {
	for _, limit := range []int64{0, benchLimit} {
		name := "unlimited"
		if limit > 0 {
			name = "limited"
		}
		b.Run(name, func(b *testing.B) {
			global := NewRate(limit)
			users := []*Rate{NewRate(limit), NewRate(limit), NewRate(limit), NewRate(limit)}
			var next atomic.Int64
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				user := users[next.Add(1)%int64(len(users))]
				c := NewConn(&nopNetConn{}, WithLimiter(NewHierarchy(NewRate(limit), user, global)))
				defer func() { _ = c.Close() }()
				buf := make([]byte, 1500)
				for pb.Next() {
					_, _ = c.Write(buf)
				}
			})
		})
	}
}

// BenchmarkGroupWrite writes through a connection opened in the leaf of a
// tree of four Groups, each with a Rate and its traffic counted.
func BenchmarkGroupWrite(b *testing.B) {
	_, user, client, tunnel := tree()
	root := user.Parent()
	for _, g := range []*Group{root, user, client, tunnel} {
		setRead(g, NewRate(benchLimit))
		setWrite(g, NewRate(benchLimit))
	}
	c, err := tunnel.Open(&nopNetConn{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	buf := make([]byte, 32<<10)
	b.ReportAllocs()
	for b.Loop() {
		_, _ = c.Write(buf)
	}
}

// BenchmarkConnWriteNested writes through a Hierarchy of a Rate, a Budget
// whose first step has a Limit, and a Switch, so that the receipts of the
// Budget and the Switch are on the path.
func BenchmarkConnWriteNested(b *testing.B) {
	budget := NewBudget(Step{After: 0, Limit: NewRate(benchLimit)})
	sw := NewSwitch(NewRate(benchLimit))
	c := NewConn(&nopNetConn{}, WithLimiter(NewHierarchy(NewRate(benchLimit), budget, sw)))
	defer func() { _ = c.Close() }()
	buf := make([]byte, 32<<10)
	b.ReportAllocs()
	for b.Loop() {
		_, _ = c.Write(buf)
	}
}

// BenchmarkGroupOpenWrite writes through connections of users under one
// root, which only counts, while another goroutine takes and gives back a
// connection slot under the root without pause, so that the root's slot
// count changes under charges that read the root's chain. Only the writes
// are timed; more such goroutines would take processors from the writers.
func BenchmarkGroupOpenWrite(b *testing.B) {
	root := NewGroup(nil)
	_ = root.SetTraffic(new(Counter))
	stop := make(chan struct{})
	var churn sync.WaitGroup
	churner := NewGroup(root)
	churn.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if churner.Acquire() == nil {
				churner.Release()
			}
		}
	})
	defer churn.Wait()
	defer close(stop)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		user := NewGroup(root)
		setWrite(user, NewRate(benchLimit))
		c, err := user.Open(&nopNetConn{})
		if err != nil {
			b.Error(err)
			return
		}
		defer func() { _ = c.Close() }()
		buf := make([]byte, 1500)
		for pb.Next() {
			_, _ = c.Write(buf)
		}
	})
}

// BenchmarkConnReadFrom copies a file through the same trusted file sink
// and bounded grants as an application.
func BenchmarkConnReadFrom(b *testing.B) {
	const size = 4 * copyChunk
	src, err := os.CreateTemp(b.TempDir(), "source")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = src.Close() }()
	if err = src.Truncate(size); err != nil {
		b.Fatal(err)
	}
	dst, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		b.Fatal(err)
	}
	w := NewWriter(dst, WithLimiter(NewRate(0)))
	defer func() { _ = w.Close() }()
	b.ReportAllocs()
	b.SetBytes(size)
	for b.Loop() {
		if _, err = src.Seek(0, io.SeekStart); err != nil {
			b.Fatal(err)
		}
		if n, e := w.ReadFrom(src); e != nil || n != size {
			b.Fatal(n, e)
		}
	}
}

// BenchmarkTryWait admits datagrams without waiting, through a Rate alone
// and through a connection's, a user's and a global Rate.
func BenchmarkTryWait(b *testing.B) {
	b.Run("rate", func(b *testing.B) {
		r := NewRate(benchLimit)
		b.ReportAllocs()
		for b.Loop() {
			_ = r.TryWait(1500)
		}
	})
	b.Run("hierarchy", func(b *testing.B) {
		l := NewHierarchy(NewRate(benchLimit), NewRate(benchLimit), NewRate(benchLimit))
		b.ReportAllocs()
		for b.Loop() {
			_ = l.TryWait(1500)
		}
	})
}

// BenchmarkMeterWrite writes 512 B through a connection without a limit,
// as most connections are, so that only the Meter counts: raw is the
// wrapped connection alone, for comparison.
func BenchmarkMeterWrite(b *testing.B) {
	buf := make([]byte, 512)
	b.Run("raw", func(b *testing.B) {
		var c net.Conn = &nopNetConn{}
		b.ReportAllocs()
		for b.Loop() {
			_, _ = c.Write(buf)
		}
	})
	b.Run("meter", func(b *testing.B) {
		var c net.Conn = NewConn(&nopNetConn{})
		b.ReportAllocs()
		for b.Loop() {
			_, _ = c.Write(buf)
		}
	})
	b.Run("group", func(b *testing.B) {
		_, _, _, tunnel := tree()
		c, err := tunnel.Open(&nopNetConn{})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		b.ReportAllocs()
		for b.Loop() {
			_, _ = c.Write(buf)
		}
	})
	b.Run("budget", func(b *testing.B) {
		c := NewConn(&nopNetConn{}, WithLimiter(NewBudget(Step{After: 1 << 62, Stop: true})))
		defer func() { _ = c.Close() }()
		b.ReportAllocs()
		for b.Loop() {
			_, _ = c.Write(buf)
		}
	})
	b.Run("limited", func(b *testing.B) {
		c := NewConn(&nopNetConn{}, WithLimiter(NewRate(1<<50)))
		defer func() { _ = c.Close() }()
		b.ReportAllocs()
		for b.Loop() {
			_, _ = c.Write(buf)
		}
	})
}

// BenchmarkMeterWriteParallel writes through a connection per goroutine,
// all in one Group tree and one shared Budget, as the users of a server do:
// counting must not slow down with the processors.
func BenchmarkMeterWriteParallel(b *testing.B) {
	_, _, _, tunnel := tree()
	budget := NewBudget(Step{After: 1 << 62, Stop: true})
	setWrite(tunnel, budget)
	benchmarkMeterWriteParallel(b, tunnel)
}

// BenchmarkMeterWriteParallelUnlimited is BenchmarkMeterWriteParallel
// without the Budget.
func BenchmarkMeterWriteParallelUnlimited(b *testing.B) {
	_, _, _, tunnel := tree()
	benchmarkMeterWriteParallel(b, tunnel)
}

func benchmarkMeterWriteParallel(b *testing.B, tunnel *Group) {
	b.Helper()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		c, err := tunnel.Open(&nopNetConn{})
		if err != nil {
			b.Error(err)
			return
		}
		defer func() { _ = c.Close() }()
		buf := make([]byte, 512)
		for pb.Next() {
			_, _ = c.Write(buf)
		}
	})
}

// BenchmarkHookConn measures established connections charged through a leaf's
// public hooks. Connection setup and slot acquisition are outside the loop.
func BenchmarkHookConn(b *testing.B) {
	_, _, _, leaf := tree()
	if err := leaf.Acquire(); err != nil {
		b.Fatal(err)
	}
	defer leaf.Release()
	for _, name := range []string{"raw", "read", "write"} {
		b.Run(name, func(b *testing.B) {
			var conn net.Conn = &nopNetConn{}
			if name != "raw" {
				conn = NewConn(conn, WithLimiters(leaf.Reads(), leaf.Writes()))
			}
			defer func() { _ = conn.Close() }()
			buf := make([]byte, 1500)
			transfer := conn.Write
			if name == "read" {
				transfer = conn.Read
			}
			b.ReportAllocs()
			for b.Loop() {
				if n, err := transfer(buf); n != len(buf) || err != nil {
					b.Fatalf("transferred %d bytes: %v", n, err)
				}
			}
		})
	}
}

// One sample per interval over a hook-only tree of varying width.
func BenchmarkGroupHookSample(b *testing.B) {
	for _, width := range []int{1, 256} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			root := NewGroup(nil)
			leaves := make([]*Group, width)
			for i := range leaves {
				leaves[i] = NewGroup(root)
				if err := leaves[i].Writes().Charge(1500); err != nil {
					b.Fatal(err)
				}
			}
			c := root.Traffic()
			var clock fakeClock
			c.SetClock(&clock)
			b.ReportAllocs()
			for b.Loop() {
				clock.advance(time.Second)
				c.Sample()
			}
			runtime.KeepAlive(leaves)
		})
	}
}
