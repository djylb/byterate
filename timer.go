package byterate

import (
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

const (
	maxI64 = int64(^uint64(0) >> 1)
	minI64 = -maxI64 - 1

	sampleIntervalNs = int64(time.Second)
	coalesceWaitNs   = int64(200 * time.Microsecond)
	shortWaitNs      = int64(2 * time.Millisecond)

	// A stream wrapper without credit lets about quantumNs of traffic through
	// per charge, at least minQuantum and at most maxQuantum bytes, so that a
	// large Read or Write neither bursts nor holds a shared limit for long.
	quantumNs  = int64(20 * time.Millisecond)
	minQuantum = int64(512)
	maxQuantum = int64(64 << 10)
)

// epoch is the shared monotonic origin for the timestamps of Rates, Counters
// and Budgets, so zero values and clones need no per-instance clock base and
// wall-clock steps do not affect them. It is set one second in the past, so
// that nowNs is positive outside a testing/synctest bubble. Inside one, whose
// clock starts in 2000, nowNs is negative; arithmetic on it saturates rather
// than wraps.
var epoch = time.Now().Add(-time.Second) // Add keeps the monotonic reading

// nowNs returns monotonic nanoseconds since epoch.
func nowNs() int64 {
	return int64(time.Since(epoch))
}

// sleepResult says how a wait ended.
type sleepResult uint8

const (
	slept    sleepResult = iota // the wait elapsed
	stopped                     // Disable on the generation ended it
	canceled                    // done was closed first
	switched                    // a Switch the wait went through changed limiter
)

// waitTimer keeps the timer of a connection direction's last wait for the
// next one, so that a throttled connection does not make a timer for every
// Read and Write. It is not shared between connections: a timer belongs to
// the testing/synctest bubble that made it, and fails fatally when used from
// another or from outside one. A nil *waitTimer makes a timer for each wait.
type waitTimer struct {
	t atomic.Pointer[time.Timer] // idle timer, nil while a wait holds it
	// The direction as a flow of fair Rates (Rate.SetFair): when its last
	// charge was allowed, as nowNs, the bytes it charged since it last
	// paused, and whether its last ready went through a sparse lane.
	flowEnd   atomic.Int64
	flowBytes atomic.Int64
	flowLane  atomic.Bool
}

// sparseGapNs is how long a flow must pause after its last charge was
// allowed to count as sparse again: longer than a busy flow takes to come
// back for its next grant.
const sparseGapNs = shortWaitNs

// sparse reports whether w's flow is sparse at now for a charge of size
// bytes on a Rate of quantum q: since it last paused, its charges with
// this one stay within a quantum. A nil w is no flow.
func (w *waitTimer) sparse(now, size, q int64) bool {
	if w == nil {
		return false
	}
	b := w.flowBytes.Load()
	if subSat(now, w.flowEnd.Load()) >= sparseGapNs {
		b = 0 // paused
	}
	return addSat(b, size) <= q
}

// noteFlow records a charge of n bytes of w's flow at now that waits
// waitNs, and whether it went through a sparse lane, for a read to charge
// what it receives there too.
func (w *waitTimer) noteFlow(now, waitNs, n int64, lane bool) {
	if w == nil {
		return
	}
	if subSat(now, w.flowEnd.Load()) >= sparseGapNs {
		w.flowBytes.Store(n)
	} else {
		w.flowBytes.Add(n)
	}
	w.flowEnd.Store(addSat(now, max(waitNs, 0)))
	w.flowLane.Store(lane)
}

// received records n bytes that w's flow received after a ready, which
// noteFlow recorded with none.
func (w *waitTimer) received(n int64) {
	if w != nil && n > 0 {
		w.flowBytes.Add(n)
	}
}

// laneCharge reports whether the charge of what w's flow received goes to
// the sparse lanes of its fair Rates too.
func (w *waitTimer) laneCharge() bool { return w != nil && w.flowLane.Load() }

// sleep waits waitNs in w's timer, returning early when Disable on g, done
// or switched ends the wait. A nil g has no Disable.
//
// Without done and switched, a wait of up to shortWaitNs sleeps without a
// timer and without taking one of g's stop channels: only Disable could end
// it, and it ends within 2 ms anyway. A wait with done always watches it,
// however short, since a deadline or Close must end it.
func (w *waitTimer) sleep(waitNs int64, g *generation, done, switchCh <-chan struct{}) sleepResult {
	return w.sleepOn(waitNs, g.stops(), done, switchCh)
}

// Each configuration owns its signal. The outer configuration caches a joint
// signal per inner configuration, so even very deep waits select on one channel.
type changeSignal struct {
	done      chan struct{}
	notes     atomic.Pointer[pauseGate]
	first     atomic.Pointer[signalLink] // the usual single cached child
	more      atomic.Pointer[sync.Map]   // additional inner -> child pairs, if needed
	observers *sync.Map                  // weak child keys only, under mu until detached
	parents   *signalLink                // nil on a configuration
	mu        sync.Mutex                 // serializes registration with closing done and detaching observers
}

type signalLink struct {
	outer, inner, child *changeSignal
	observer            signalObserver
	cleanup             runtime.Cleanup
}

// The cleanup can keep the registry alive: it contains only weak keys and
// has no reference back to the configuration or to the joint signal.
type signalObserver struct {
	set   *sync.Map
	child weak.Pointer[changeSignal]
}

func (o signalObserver) remove() { o.set.Delete(o.child) }

func (p *signalLink) unlink() {
	p.cleanup.Stop()
	p.observer.remove()
	// Serialize with publication: the inner configuration can close its
	// observer before the outer configuration finishes caching the child.
	p.outer.mu.Lock()
	if p.outer.first.Load() == p {
		p.outer.first.Store(nil)
	} else if more := p.outer.more.Load(); more != nil {
		more.CompareAndDelete(p.inner, p.child)
	}
	p.outer.mu.Unlock()
}

func newChangeSignal() *changeSignal { return &changeSignal{done: make(chan struct{})} }
func (s *changeSignal) channel() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.done
}
func (s *changeSignal) changed() bool { return s != nil && signaled(s.done) }

func (s *changeSignal) close() {
	s.mu.Lock()
	if s.changed() {
		s.mu.Unlock()
		return
	}
	close(s.done)
	first, more := s.first.Swap(nil), s.more.Swap(nil)
	observers, parents := s.observers, s.parents
	s.observers, s.parents = nil, nil
	s.mu.Unlock()

	if parents != nil {
		parents.unlink()
	}
	if gate := s.notes.Load(); gate != nil {
		gate.open()
	}
	if first != nil {
		first.child.close()
	}
	if more != nil {
		more.Range(func(_, value any) bool {
			value.(*changeSignal).close()
			return true
		})
	}
	if observers != nil {
		observers.Range(func(key, _ any) bool {
			if child := key.(weak.Pointer[changeSignal]).Value(); child != nil {
				child.close()
			}
			return true
		})
	}
}

func (s *changeSignal) with(other *changeSignal) *changeSignal {
	if other == nil || s == other {
		return s
	}
	if s == nil {
		return other
	}
	if child := s.first.Load().forInner(other); child != nil {
		return child
	}
	return s.join(other)
}

func (p *signalLink) forInner(inner *changeSignal) *changeSignal {
	if p != nil && p.inner == inner {
		return p.child
	}
	return nil
}

func (s *changeSignal) join(other *changeSignal) *changeSignal {
	if child := s.extraChild(other); child != nil {
		return child
	}
	if s.changed() {
		return s
	}
	link := other.subscribe(s)
	if link == nil {
		return other
	}
	chosen := s.publish(link)
	if chosen != link.child {
		link.child.close()
	}
	return chosen
}

func (s *changeSignal) extraChild(inner *changeSignal) *changeSignal {
	if more := s.more.Load(); more != nil {
		if child, ok := more.Load(inner); ok {
			return child.(*changeSignal)
		}
	}
	return nil
}

// subscribe registers with the inner configuration before the outer cache
// publishes the child. No operation holds both parents' locks.
func (s *changeSignal) subscribe(outer *changeSignal) *signalLink {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.changed() {
		return nil
	}
	if s.observers == nil {
		s.observers = new(sync.Map)
	}
	child := newChangeSignal()
	o := signalObserver{set: s.observers, child: weak.Make(child)}
	link := &signalLink{
		outer: outer, inner: s, child: child, observer: o,
		cleanup: runtime.AddCleanup(child, signalObserver.remove, o),
	}
	child.parents = link
	o.set.Store(o.child, struct{}{})
	return link
}

// publish chooses one live subscription for concurrent callers on the pair.
func (s *changeSignal) publish(link *signalLink) *changeSignal {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.changed() {
		return s
	}
	child, other := link.child, link.inner
	if child.changed() {
		return other
	}
	if cached := s.first.Load().forInner(other); cached != nil {
		return cached
	}
	if cached := s.extraChild(other); cached != nil {
		return cached
	}
	if s.first.Load() == nil {
		s.first.Store(link)
	} else {
		more := s.more.Load()
		if more == nil {
			more = new(sync.Map)
			s.more.Store(more)
		}
		more.Store(other, child)
	}
	return child
}

// sleepOn is sleep with the channels of g, nil for none, which stopped
// says closed.
func (w *waitTimer) sleepOn(waitNs int64, g *stopper, done <-chan struct{}, change <-chan struct{}) sleepResult {
	if waitNs <= 0 {
		return slept
	}
	if done == nil && change == nil && (g == nil || waitNs <= shortWaitNs) {
		time.Sleep(time.Duration(waitNs))
		return slept
	}
	// A canceled operation needs no timer, including repeated writes after
	// Close. Keep the check before taking one, but do not skip a live
	// cancellation signal even for a sub-millisecond wait. Testing each
	// channel separately takes no lock while it is open. The stop channel
	// is shared with other waiters.
	if signaled(done) {
		return canceled
	}
	if signaled(change) {
		return switched
	}
	stopCh := g.waitCh(w.key())
	if signaled(stopCh) {
		return stopped
	}

	t := w.take(time.Duration(waitNs))
	defer w.put(t)
	select {
	case <-t.C:
		return slept
	case <-stopCh:
		return stopped
	case <-done:
		return canceled
	case <-change:
		return switched
	}
}

// key spreads the waiters of a shared Rate over its generation's stop
// channels while keeping a connection direction on one, so that a Rate of
// its own makes no more channels than it has directions waiting. A nil w,
// the waiter of a plain Wait, takes one at random.
func (w *waitTimer) key() uint32 {
	if w == nil {
		return rand.Uint32() //nolint:gosec // The random value only distributes waiters over stop channels and needs no cryptographic guarantees.
	}
	return mix32(addrOf(w))
}

// signaled reports whether ch is closed.
func signaled(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// take returns a timer set to fire after d: w's idle one, or a new one if a
// concurrent wait holds it.
func (w *waitTimer) take(d time.Duration) *time.Timer {
	if w != nil {
		if t := w.t.Swap(nil); t != nil {
			// put left the channel empty, so a receive sees this setting
			// alone.
			t.Reset(d)
			return t
		}
	}
	return time.NewTimer(d)
}

// put stops t and keeps it for w's next wait.
func (w *waitTimer) put(t *time.Timer) {
	if !t.Stop() {
		// A timer that fired keeps its value in the channel when the program
		// runs with asynchronous timer channels (GODEBUG asynctimerchan=1),
		// which would end the next wait at once.
		select {
		case <-t.C:
		default:
		}
	}
	if w != nil {
		w.t.CompareAndSwap(nil, t)
	}
}
