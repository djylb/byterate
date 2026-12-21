package byterate

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

// ErrWouldBlock is returned by the TryRead of a wrapper while its read
// limit has debt to wait out: the read would block on the limit, as it
// would on a source without data. Its WouldBlock method reports true, the
// way a source of such reads tells that a read found nothing yet.
var ErrWouldBlock error = wouldBlockError{}

type wouldBlockError struct{}

func (wouldBlockError) Error() string    { return "byterate: read would block" }
func (wouldBlockError) WouldBlock() bool { return true }

// readNotifier is a source that reads without blocking and tells when it
// becomes readable, such as a stream of a multiplexed connection: TryRead
// reads as Read does, returning an error whose WouldBlock method reports
// true while it holds nothing, and NotifyReadable calls f once when it is
// readable, unless the function it returns stops the call first.
type readNotifier interface {
	TryRead(p []byte) (int, error)
	NotifyReadable(f func()) (stop func() bool)
}

// A notification records the custom readiness checks that succeeded. Rates
// and budgets are probed afresh, including a step or switch replaced since.
type readGrant struct {
	*waitGen
	checks []readCheck
}
type readCheck struct {
	lv   *level
	n    int64
	path *changeSignal
}
type recordReadChecks struct{}

func (v *levels) customReady(ctx context.Context, lv *level, n int64) (int64, error) {
	size, err := lv.l.Ready(ctx, n)
	if grant, ok := ctx.(*readGrant); ok && errors.Is(err, context.Canceled) {
		for _, check := range grant.checks {
			if check.lv == lv && !check.path.changed() {
				return min(n, check.n), nil
			}
		}
	}
	if err == nil {
		if grant, ok := ctx.Value(recordReadChecks{}).(*readGrant); ok {
			path := v.path

			grant.checks = append(grant.checks, readCheck{lv: lv, n: min(n, size), path: path})
		}
	}
	return size, err
}

// probeCtx is an ended context, with which a Limiter's Ready reports at
// once whether it would wait.
var probeCtx = func() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}()

// probeRead returns, without waiting, how many of size bytes d's limiter
// lets a read take now, as awaitRead does once its wait is over, or
// ErrWouldBlock while it would make the read wait. A wait of
// NotifyReadable that found the limiter ready grants the read that
// follows, so that a Limiter whose Ready fails on an ended context
// however ready it is does not keep the reader from reading.
func (d *direction) probeRead(size int64, whole bool) (int64, error) {
	n, _, err := d.probe(size, whole)
	return n, err
}

// probe is probeRead, which also returns, with ErrWouldBlock, the gate of
// a Budget that holds the read in a step with Pause, nil for a read that
// waits for a Rate's debt.
func (d *direction) probe(size int64, whole bool) (int64, *pauseGate, error) {
	for {
		if g := d.cancel.current(); g.ended() {
			return 0, nil, g.cause()
		}
		st := d.sw.state()
		var n int64
		var err error
		if r := st.t.one[0].rate; r != nil {
			if n, err = r.ready(probeCtx, &d.timer, size, whole, st.changed.channel()); errors.Is(err, errSwitched) {
				continue
			}
		} else {
			ctx := probeCtx
			if grant := d.granted.Swap(nil); grant != nil {
				ctx = grant
			}
			n, err = d.lim.ready(ctx, &d.timer, size, whole)
		}
		switch {
		case err == nil:
			return n, nil, nil
		case !errors.Is(err, context.Canceled):
			return 0, nil, err // a refusal, such as an exhausted Budget
		default:
			if pe, ok := errors.AsType[*pausedError](err); ok {
				if pe.path == nil || pe.path == st.changed {
					return 0, pe.gate, ErrWouldBlock
				}
				// The caller owns the cached gate until either configuration ends.
				path := pe.path.with(pe.gate.change)
				gate := path.notes.Load()
				if gate == nil {
					path.notes.CompareAndSwap(nil, &pauseGate{})
					gate = path.notes.Load()
				}
				if path.changed() {
					continue
				}
				return 0, gate, ErrWouldBlock
			}
			return 0, nil, ErrWouldBlock
		}
	}
}

// tryRead is the TryRead of a wrapper over u: Read without waiting for
// data or for the limiter, charged and counted as Read is.
func (s *rateConn) tryRead(u readNotifier, b []byte) (int, error) {
	if u == nil {
		return 0, ErrNilConn
	}
	d := &s.read
	st, pinned := d.begin()
	if pinned {
		defer d.reg.leave()
	}
	if st&dirClosed != 0 {
		return 0, net.ErrClosed
	}
	if st == 0 || len(b) == 0 {
		n, err := u.TryRead(b)
		d.count(int64(n))
		return n, err
	}
	return s.readSlow(b, u)
}

// notifyReadable is the NotifyReadable of a wrapper over u. While the read
// limit has no debt, it passes the call to u. While a Budget holds the read
// in a step with Pause, it parks the call on the Budget's gate and on the
// read's wait generation, without a goroutine: the change that may end the
// pause, Close, the read deadline and SetLimiters advance it, to look at
// the limit again. Otherwise, a goroutine waits out the debt, as Read would,
// and then passes the call to u, so that the reader is called once both
// the limit and u let it read; Close and the read deadline end the wait
// and call f, for TryRead to return their error. The goroutine lives only
// while the debt lasts: a reader that is idle within its limit holds none.
func (s *rateConn) notifyReadable(u readNotifier, f func()) (stop func() bool) {
	d := &s.read
	if u == nil || d.load() == 0 {
		if u == nil {
			f()
			return func() bool { return false }
		}
		return d.notifySource(u, f)
	}
	if err := d.checkReadLease(); err != nil {
		f() // readable: TryRead returns the error
		return func() bool { return false }
	}
	if s.drop || d.load()&dirLimited == 0 {
		return d.notifySource(u, f)
	}
	_, gate, err := d.probe(1, false)
	if !errors.Is(err, ErrWouldBlock) {
		if err != nil {
			f() // readable: TryRead returns the error
			return func() bool { return false }
		}
		return d.notifySource(u, f)
	}
	n := &pendingNotify{f: f, d: d, u: u}
	if gate != nil {
		n.advance()
	} else {
		n.passed = make(chan struct{})
		n.startDebt()
	}
	return n.stop
}

// notifySource binds a source's readiness registration to the wrapper's
// lifetime too. A Reader need not implement Close, so the source alone cannot
// wake a registration when the wrapper stops reading.
func (d *direction) notifySource(u readNotifier, f func()) func() bool {
	n := &pendingNotify{f: f, d: d, u: u, state: notifyPassing}
	n.pass(nil)
	return n.stop
}

// pendingNotify is a NotifyReadable waiting for the read limit or source:
// parked on a paused Budget, in a goroutine that waits out debt, or registered
// on the read generation while the source owns its readiness callback.
type pendingNotify struct {
	f      func()
	d      *direction
	u      readNotifier
	cancel context.CancelFunc
	inner  func() bool   // u's stop, under mu; set before passed is closed
	passed chan struct{} // closed after handing off to u; nil for a synchronous registration
	// Under mu: where the call is parked, the gate and its list and the
	// wait generation, nil for none.
	gate  *pauseGate
	glist *noteList
	gen   *waitGen
	// The links of the gate list, under its mu.
	gnext, gprev *pendingNotify
	mu           sync.Mutex
	linked       bool // on the gate list, under its mu
	state        uint8
	called       atomic.Bool
}

// The states of a pendingNotify, under its mu.
const (
	notifyWaiting uint8 = iota // parked, or about to look at the limit
	notifyDebt                 // a goroutine waits out the debt
	notifyPassing              // the call is being passed on, or f called
	notifyStopped              // stopped before the callback ran
)

// call calls f once.
func (n *pendingNotify) call() {
	if !n.called.Swap(true) {
		n.mu.Lock()
		n.unparkGen()
		n.mu.Unlock()
		n.f()
	}
}

// advance looks at the read limit again: it parks n on the gate of a
// Budget that still pauses the read, starts a goroutine for a Rate's debt,
// and otherwise passes the call on. Once passed on, only the end of the
// read generation advances it, to report the wrapper's close or deadline.
func (n *pendingNotify) advance() {
	for {
		n.mu.Lock()
		if n.state != notifyWaiting {
			ended := n.state == notifyPassing && n.gen != nil && n.gen.ended()
			n.mu.Unlock()
			if ended {
				n.callAndStopSource()
			}
			return
		}
		n.mu.Unlock()
		st := n.d.sw.state()
		_, gate, err := n.d.probe(1, false)
		n.mu.Lock()
		if n.state != notifyWaiting {
			n.mu.Unlock()
			return
		}
		if gate != nil {
			// A SetLimiters after the probe either finds n parked or
			// changed the state that n checks once parked.
			parked := n.parkLocked(gate) && n.d.sw.state() == st
			n.mu.Unlock()
			if parked {
				return
			}
			continue // the gate opened or the generation ended meanwhile
		}
		n.unparkGate()
		n.unparkGen()
		n.passed = make(chan struct{})
		if errors.Is(err, ErrWouldBlock) {
			n.startDebt()
			n.mu.Unlock()
			return
		}
		n.state = notifyPassing
		n.mu.Unlock()
		n.pass(err)
		return
	}
}

// callAndStopSource calls f once and then stops the source's registration,
// also if f panics.
func (n *pendingNotify) callAndStopSource() {
	defer n.stopSource()
	n.call()
}

// parkLocked parks n on gate and on the read's wait generation, and
// reports whether it did: false once the gate opened or the generation
// ended, for the caller to look at the limit again. n.mu must be held.
func (n *pendingNotify) parkLocked(gate *pauseGate) bool {
	if n.gate != gate {
		n.unparkGate()
		if !gate.add(n, mix32(addrOf(n))) {
			return false
		}
		n.gate = gate
	}
	if g := n.d.cancel.current(); n.gen != g {
		n.unparkGen()
		if !g.park(n) {
			return false
		}
		n.gen = g
	}
	return true
}

// unparkGen takes n off the wait generation it parked on. n.mu must be
// held.
func (n *pendingNotify) unparkGen() {
	if n.gen != nil {
		n.gen.unpark(n)
		n.gen = nil
	}
}

// startDebt gives the registration its own cancellable wait.
func (n *pendingNotify) startDebt() {
	n.state = notifyDebt
	ctx, cancel := context.WithCancel(n.d.cancel.current())
	n.cancel = cancel
	go n.wait(ctx)
}

func (n *pendingNotify) wait(ctx context.Context) {
	defer n.cancel()
	grant := &readGrant{waitGen: closedGen}
	_, err := n.d.lim.ready(context.WithValue(ctx, recordReadChecks{}, grant), &n.d.timer, 1, false)
	n.mu.Lock()
	if n.state == notifyStopped {
		n.mu.Unlock()
		return
	}
	n.state = notifyPassing
	n.mu.Unlock()
	if err == nil && len(grant.checks) > 0 {
		n.d.granted.Store(grant)
	}
	n.pass(err)
}

// pass passes the call on to u, or calls f for an error, which TryRead
// returns. n's state must be notifyPassing.
func (n *pendingNotify) pass(err error) {
	if err != nil {
		if n.passed != nil {
			close(n.passed)
		}
		n.call() // readable: TryRead returns the error
		return
	}
	n.mu.Lock()
	g := n.d.cancel.current()
	parked := g.park(n)
	if parked {
		n.gen = g
	}
	n.mu.Unlock()
	if !parked || n.called.Load() {
		if n.passed != nil {
			close(n.passed)
		}
		n.call()
		return
	}
	// f may run before NotifyReadable returns and call stop, which then
	// finds it called and does not wait for passed.
	inner := n.u.NotifyReadable(n.call)
	n.mu.Lock()
	n.inner = inner
	called := n.called.Load()
	n.mu.Unlock()
	if n.passed != nil {
		close(n.passed)
	}
	if called {
		n.stopSource() // Close or a synchronous callback won the registration race.
	}
}

// stopSource takes the underlying stop function once, outside n's lock.
func (n *pendingNotify) stopSource() bool {
	n.mu.Lock()
	inner := n.inner
	n.inner = nil
	n.mu.Unlock()
	return inner != nil && inner()
}

// stop stops the call as the stop of NotifyReadable does. A goroutine
// still waiting out the debt ends with the wait.
func (n *pendingNotify) stop() bool {
	n.mu.Lock()
	if n.state == notifyWaiting || n.state == notifyDebt {
		if n.cancel != nil {
			n.cancel()
		}
		n.state = notifyStopped
		n.unparkGate()
		n.unparkGen()
		n.mu.Unlock()
		return true
	}
	stopped, passed := n.state == notifyStopped, n.passed
	n.mu.Unlock()
	if stopped || n.called.Load() {
		return false
	}
	if passed != nil {
		<-passed // NotifyReadable does not block
	}
	if !n.stopSource() || n.called.Swap(true) {
		return false
	}
	n.mu.Lock()
	n.state = notifyStopped
	n.unparkGen()
	n.mu.Unlock()
	return true
}

// kickNotes advances the NotifyReadable calls parked on d's wait
// generation, for SetLimiters to have them look at the new limiter.
func (d *direction) kickNotes() {
	if g := d.cancel.current(); g != nil {
		g.advanceNotes(false)
	}
}

// NotifyConn is a Conn over a connection that reads without blocking and
// tells when it becomes readable, made by Conn.Notifying. Its TryRead and
// NotifyReadable pass those of the wrapped connection on, charged,
// counted and limited as Read is.
type NotifyConn struct {
	*Conn
	u readNotifier
}

// TryRead reads as Read does without blocking: where Read would wait for
// data, it returns what the wrapped connection's TryRead returns, an error
// whose WouldBlock method reports true; where it would wait for the read
// limit, it returns ErrWouldBlock. What it reads is charged and counted as
// Read charges and counts it. WithDrop discards datagrams that would wait
// for the read limit and tries the next datagram without blocking.
func (c *NotifyConn) TryRead(b []byte) (int, error) { return c.tryRead(c.u, b) }

// NotifyReadable calls f once TryRead would not block: once the read limit
// has no debt and the wrapped connection is readable, or on Close or when
// the read deadline passes. It returns a function that stops the call, as
// the wrapped connection's NotifyReadable does. WithDrop on a datagram
// connection uses the wrapped connection's readiness without waiting for
// the read limit. TryRead may discard the available datagrams and report
// that the wrapped connection would block.
func (c *NotifyConn) NotifyReadable(f func()) (stop func() bool) {
	return c.notifyReadable(c.u, f)
}

// NotifyStream is a Stream over a stream that reads without blocking and
// tells when it becomes readable, made by Stream.Notifying; see NotifyConn.
type NotifyStream struct {
	*Stream
	u readNotifier
}

// TryRead reads without blocking, as NotifyConn's TryRead does.
func (s *NotifyStream) TryRead(b []byte) (int, error) { return s.tryRead(s.u, b) }

// NotifyReadable calls f once TryRead would not block, as NotifyConn's
// NotifyReadable does.
func (s *NotifyStream) NotifyReadable(f func()) (stop func() bool) {
	return s.notifyReadable(s.u, f)
}

// Notifying returns c as a *NotifyConn when the wrapped connection has
// methods TryRead(p []byte) (int, error) and NotifyReadable(f func())
// (stop func() bool), such as a stream of a multiplexed connection, so
// that a relay can copy from it without a goroutine waiting while it is
// idle; otherwise it returns c itself, without those methods.
func (c *Conn) Notifying() net.Conn {
	if u, ok := c.conn.(readNotifier); ok {
		return &NotifyConn{Conn: c, u: u}
	}
	return c
}

// Notifying returns s as a *NotifyStream when what it reads has the
// methods TryRead and NotifyReadable, as Conn's Notifying does; otherwise
// it returns s itself.
func (s *Stream) Notifying() io.ReadWriteCloser {
	if u, ok := s.r.(readNotifier); ok {
		return &NotifyStream{Stream: s, u: u}
	}
	return s
}
