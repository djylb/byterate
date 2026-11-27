package byterate

import (
	"runtime"
	"sync/atomic"
	"unsafe"
)

// generation is the state of a Rate from one Enable that clears it to the
// next: its debt and the channels that Disable closes. Enable
// replaces the generation instead of clearing it in place, and a new one is
// complete before it is published, so a charge and a refund each act on the
// one generation they loaded, and one that an Enable retired keeps its
// effects to itself.
//
// The stop signal occupies the first cache line. Debt and byte counters
// start on the next line and occupy a whole number of lines.
type generation struct {
	generationRead
	_ [(cacheLineSize - unsafe.Sizeof(generationRead{})%cacheLineSize) % cacheLineSize]byte
	generationWrite
	_ [(cacheLineSize - unsafe.Sizeof(generationWrite{})%cacheLineSize) % cacheLineSize]byte
}
type generationWrite struct {
	tat    arrivalTime
	total  atomic.Int64
	sparse atomic.Int64
}

// Each unit has its own timestamp, so an obsolete charge or refund CAS
// cannot modify a timestamp that a limit change converted to another unit.
type debtUnit struct {
	at   atomic.Int64
	rate int64
	next atomic.Pointer[debtUnit]
}
type arrivalTime struct {
	current atomic.Pointer[debtUnit]
	first   debtUnit
}

func (t *arrivalTime) init(n, rate int64) {
	t.first.rate = rate
	t.first.at.Store(max(n, minI64+1))
	t.current.Store(&t.first)
}
func (t *arrivalTime) snapshot() (*debtUnit, int64) {
	for {
		u := t.current.Load()
		n := u.at.Load()
		if n != minI64 {
			return u, n
		}
		// The converter published its successor before retiring the old
		// timestamp. Any operation may complete the handoff.
		t.current.CompareAndSwap(u, u.next.Load())
	}
}
func (t *arrivalTime) Load() int64 { _, n := t.snapshot(); return n }

// generationRead are the fields of a generation that every charge reads.
type generationRead struct {
	stopper
}

// stopper is a set of channels that close once, waking every waiter at
// once: a Rate generation's, which Disable closes, and a paused Budget's,
// which the change that may end the pause closes.
type stopper struct {
	stop atomic.Pointer[stopSet] // made by the first waiter
}

// stops returns g's stopper, nil for no generation.
func (g *generation) stops() *stopper {
	if g == nil {
		return nil
	}
	return &g.stopper
}

// stopSet holds the channels of a generation that Disable closes. Waiters
// spread over them, as a wait locks the channel it selects on, and one
// channel for every waiter of a shared Rate would serialize them. A
// generation makes a small set for its first waiter and each channel for the
// first waiter keyed to it, so that a Rate that never makes callers wait pays
// for none, and one of a single connection, whose directions keep a key
// each, pays for a channel per direction. Once every channel of the small set
// is made, the Rate is shared, and a set sized for the processors replaces
// it, keeping the small one for Disable to close.
type stopSet struct {
	shards []atomic.Pointer[stopChan] // a power of two of them
	made   atomic.Int32               // channels made in shards
	prev   *stopSet                   // the set this one replaced, still to close
}

// initialStopShards is the size of a generation's first stop set.
const initialStopShards = 8

func newStopSet(n int, prev *stopSet) *stopSet {
	return &stopSet{shards: make([]atomic.Pointer[stopChan], n), prev: prev}
}

// sharedStopShards is the size of the set that replaces a full first one:
// eight channels per processor, at most 256.
func sharedStopShards() int {
	return min(pow2AtLeast(max(8*runtime.GOMAXPROCS(0), initialStopShards)), 256)
}

// stopChan is one of the channels of a generation that Disable closes.
type stopChan struct{ ch chan struct{} }

var (
	// stoppedSet is left by Disable in a generation that no waiter had given a
	// set, and closedStop in the shards of a set that no waiter had made.
	stoppedSet = &stopSet{}
	closedStop = &stopChan{ch: closedChan}
)

// newGeneration returns a generation with a full burst at now.
func newGeneration(now, burstNs, rate int64) *generation {
	g := &generation{}
	g.tat.init(subSat(now, burstNs), rate)
	return g
}

// waitCh returns the channel of g that closes for the waiter keyed by key,
// or nil for no stopper.
func (g *stopper) waitCh(key uint32) <-chan struct{} {
	if g == nil {
		return nil
	}
	set := g.stop.Load()
	if set == nil {
		set = newStopSet(initialStopShards, nil)
		if !g.stop.CompareAndSwap(nil, set) {
			set = g.stop.Load() // another waiter's, or stoppedSet
		}
	}
	if set == stoppedSet {
		return closedChan
	}
	s := &set.shards[shardIndex(key, len(set.shards))]
	c := s.Load()
	if c == nil {
		c = &stopChan{ch: make(chan struct{})}
		if !s.CompareAndSwap(nil, c) {
			return s.Load().ch // another waiter's, or closedStop
		}
		if int(set.made.Add(1)) == len(set.shards) {
			g.grow(set)
		}
	}
	return c.ch
}

// grow replaces g's full stop set with a larger one, unless Disable or another
// waiter replaced it first. Waiters keep the channels they took from the
// full set, which Disable closes through the new set's prev.
func (g *stopper) grow(full *stopSet) {
	if n := sharedStopShards(); n > len(full.shards) {
		g.stop.CompareAndSwap(full, newStopSet(n, full))
	}
}

// closeStop closes g's channels, waking its waiters, and leaves stoppedSet
// and closedStop for waiters to come. It runs once, for Disable or for the
// change that opens a pauseGate.
func (g *stopper) closeStop() {
	for set := g.stop.Swap(stoppedSet); set != nil; set = set.prev {
		for i := range set.shards {
			if c := set.shards[i].Swap(closedStop); c != nil {
				close(c.ch)
			}
		}
	}
}
