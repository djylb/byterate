package byterate

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// burstWindowNs is the default burst allowance: after an idle period a Rate
// lets up to two seconds' worth of bytes through without waiting.
const burstWindowNs = int64(2 * time.Second)

// Rate is a bytes-per-second limiter (GCRA, a token-bucket variant). A limit
// <= 0 means unlimited, and after an idle period a burst of bytes passes
// without waiting, two seconds' worth unless SetBurst sets another. Disable
// turns the limit off for a while, waking the callers waiting for it;
// unlimited and disabled alike, a Rate passes everything. A Counter measures
// throughput.
//
// All methods are safe for concurrent use and on a nil *Rate, which never
// limits. The zero value is an enabled, unlimited Rate, ready for SetLimit. A
// Rate must not be copied after first use; use Clone.
type Rate struct {
	// The fields fill whole cache lines, so that those every charge reads
	// share them with nothing that others write.
	rateFields
	_ [(cacheLineSize - unsafe.Sizeof(rateFields{})%cacheLineSize) % cacheLineSize]byte
}

// rateFields are the fields of a Rate.
type rateFields struct {
	gen      atomic.Pointer[generation] // nil until a zero value's first charge or Enable
	rate     atomic.Int64               // bytes/s, <=0 => unlimited
	burst    atomic.Int64               // ns of traffic passed at once after an idle period, 0 for burstWindowNs
	debtRate int64                      // protected by mu: the limit tat's debt is reckoned at, the last one above 0
	mu       sync.Mutex                 // serializes Enable, Disable, SetLimit, and Clone; charges take no lock
	disabled atomic.Bool                // written under mu
	fair     atomic.Bool                // SetFair

}

// NewRate returns a Rate limited to limitBps bytes per second with a full
// burst available. A limitBps <= 0 means unlimited; such a Rate takes no
// more memory than its own until something is charged to it.
func NewRate(limitBps int64) *Rate {
	limitBps = max(limitBps, 0)
	r := &Rate{rateFields: rateFields{debtRate: limitBps}}
	r.rate.Store(limitBps)
	if limitBps > 0 {
		r.gen.Store(newGeneration(nowNs(), burstWindowNs, limitBps)) // the full burst starts now
	}
	return r
}

// generation returns r's generation, making a zero value's first one, with a
// full burst, at now.
func (r *Rate) generation(now int64) *generation {
	if g := r.gen.Load(); g != nil {
		return g
	}
	if g := newGeneration(now, r.burstNs(), 0); r.gen.CompareAndSwap(nil, g) {
		return g
	}
	return r.gen.Load() // another charge's, or Enable's
}

// Clone returns an independent copy of r's limit, burst, debt, enabled or
// disabled state. Callers blocked on r are not affected by the copy.
func (r *Rate) Clone() *Rate {
	if r == nil {
		return nil
	}
	// Under r.mu, so that the enabled or disabled state is not torn by a
	// concurrent Enable or Disable: a clone with a closed stop channel that is
	// enabled would charge without ever waiting.
	r.mu.Lock()
	defer r.mu.Unlock()
	c := &Rate{rateFields: rateFields{debtRate: r.debtRate}}
	c.rate.Store(r.rate.Load())
	c.burst.Store(r.burst.Load())
	if g := r.gen.Load(); g != nil {
		cg := &generation{}
		cg.sparse.Store(g.sparse.Load())
		cg.tat.init(g.tat.Load(), r.debtRate)
		cg.total.Store(g.total.Load())
		if r.disabled.Load() {
			cg.closeStop()
		}
		c.gen.Store(cg)
	}
	c.disabled.Store(r.disabled.Load())
	c.fair.Store(r.fair.Load())
	return c
}

// SetLimit sets the limit in bytes per second; limitBps <= 0 means unlimited.
// It applies from the next charge, and debt is kept as bytes: what callers
// owe at the old limit is repaid at the new one, also after a time without a
// limit. Callers blocked in Wait are not woken and keep their wait; Reset
// wakes them, drops the debt, and restores the full burst.
func (r *Rate) SetLimit(limitBps int64) {
	if r == nil {
		return
	}
	limitBps = max(limitBps, 0)
	r.mu.Lock()
	defer r.mu.Unlock()
	if limitBps > 0 && limitBps != r.debtRate {
		g := r.generation(nowNs())
		g.tat.convert(limitBps)
		r.debtRate = limitBps
	}
	r.rate.Store(limitBps)
}

// convert publishes the timestamp and its denomination together. Only
// setters serialize. Charges continue in the old unit until its final CAS.
func (t *arrivalTime) convert(to int64) {
	next := &debtUnit{rate: to}
	old, prev := t.snapshot()
	old.next.Store(next)
	for {
		now := nowNs()
		at := prev
		if prev > now && old.rate > 0 {
			at = addSat(now, mulDiv(subSat(prev, now), old.rate, to))
		}
		// Keep the rounding of SetLimit at nanosecond boundaries.
		at = subSat(at, 1)
		if at == prev {
			at = subSat(at, 1)
		}
		next.at.Store(max(at, minI64+1))
		if old.at.CompareAndSwap(prev, minI64) {
			t.current.CompareAndSwap(old, next)
			old.next.Store(nil)
			return
		}
		prev = old.at.Load()
	}
}

// Reset is Disable, SetLimit and Enable: it wakes blocked callers, clears the
// debt, and starts over with a full burst at the new limit.
func (r *Rate) Reset(limitBps int64) {
	if r == nil {
		return
	}
	r.Disable()
	r.SetLimit(limitBps)
	r.Enable()
}

// Limit returns the limit in bytes per second, or 0 if unlimited.
func (r *Rate) Limit() int64 {
	if r == nil {
		return 0
	}
	return r.rate.Load()
}

// Enable undoes Disable, starting over with a full burst. It is a no-op on
// an enabled Rate.
func (r *Rate) Enable() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.disabled.Load() {
		// Only a zero value's first generation may be missing; a charge
		// that makes it at the same time keeps its own.
		r.gen.CompareAndSwap(nil, newGeneration(nowNs(), r.burstNs(), r.debtRate))
		return
	}
	// A charge that loaded the old generation lands there, where it no
	// longer limits anyone, or sees the new one and charges it instead.
	r.gen.Store(newGeneration(nowNs(), r.burstNs(), r.debtRate))
	r.disabled.Store(false)
}

// Disable turns r's limit off until Enable: traffic charged to it passes at
// once, as with no limit, and callers blocked in Wait are woken. It keeps
// the limit for Enable. It does not block traffic; a
// hierarchy keeps its other Rates.
func (r *Rate) Disable() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.disabled.Load() {
		// Disabled before the generation is loaded: a charge that made a zero
		// value's first generation and then saw r enabled made it before this
		// load, so it waits on channels that are closed here.
		r.disabled.Store(true)
		if g := r.gen.Load(); g != nil {
			g.closeStop() // wake sleepers immediately
		}
	}
}

// Refund gives back n bytes charged by Wait, TryWait or Charge that were not
// transferred, such as the unwritten part of a short write. A refund never
// raises the available burst above r's burst. While r is unlimited, the
// refund still comes off the debt left from the last limit, which SetLimit
// keeps as bytes; while it is disabled, it does nothing.
//
// Refund takes no receipt, so it cannot tell which charge it gives back:
// bytes charged before the last Enable or Reset, which cleared the debt,
// are refunded all the same, and so is debt for bytes charged while r was
// unlimited or disabled, which added none. Refund only bytes of
// a charge that r took since the last Enable or Reset and while it had the
// same kind of limit. The connection wrappers, hierarchies, Switches,
// Budgets and Groups keep a receipt of each charge instead and refund
// exactly what it took, in the generation it took it.
func (r *Rate) Refund(n int64) {
	if r == nil || n <= 0 {
		return
	}
	if g := r.gen.Load(); g != nil {
		r.refund(g, n, !r.disabled.Load())
	}
}

// refund always targets the charged generation. A concurrent conversion
// invalidates the old unit's CAS, so a retry uses the new denomination.
func (r *Rate) refund(g *generation, size int64, debt bool) {
	g.total.Add(-size)
	if !debt {
		return
	}
	minTat := max(subSat(nowNs(), r.burstNs()), minI64+1)
	for {
		unit, prev := g.tat.snapshot()
		if unit.rate <= 0 {
			return
		}
		next := max(subSat(prev, bytesToNsCeil(size, unit.rate)), minTat)
		if unit.at.CompareAndSwap(prev, next) {
			return
		}
	}
}

// Wait charges n bytes and blocks until the limit allows them, or until
// ctx is done, when it returns ctx.Err() and keeps the charge; refund bytes
// that were not transferred with Refund. It returns at once if r is nil,
// disabled or unlimited; Disable and Reset wake a blocked Wait early.
func (r *Rate) Wait(ctx context.Context, n int64) error {
	// A whole charge, as grant makes it, without its cuts and receipt.
	wait, g := r.reserveAt(n, nowNs())
	if wait > coalesceWaitNs && (*waitTimer)(nil).sleep(wait, g, ctx.Done(), nil) == canceled {
		return ctx.Err()
	}
	return nil
}

// TryWait charges n bytes if r lets them through without waiting, as Wait
// would, and otherwise charges nothing and returns ErrWouldWait. A nil,
// disabled or unlimited r lets everything through; a limited one never
// lets through more than its burst at once, so set the burst to at least
// the largest datagram.
func (r *Rate) TryWait(n int64) error {
	if n <= 0 || r.tryTake(n, nowNs(), nil) {
		return nil
	}
	return ErrWouldWait
}

// Ready blocks until r has no debt worth a wait, or until ctx is done, and
// returns how many of n bytes may pass at once: r's credit or, without
// enough, a quantum of about 20 ms of traffic, at least 1 byte. It charges
// nothing; Charge records the bytes that passed.
func (r *Rate) Ready(ctx context.Context, n int64) (int64, error) {
	if n <= 0 {
		return n, nil
	}
	return r.ready(ctx, nil, n, false, nil)
}

// Charge records n transferred bytes without waiting, as debt that the next
// Ready or Wait waits for. It returns nil.
func (r *Rate) Charge(n int64) error {
	r.reserveAt(n, nowNs())
	return nil
}

// grant is levels.wait for r alone, without a waitSet: it charges r for a
// transfer of size bytes, or unless whole for r's grant of them, records the
// charge in rc, and waits in t until r allows it or ctx is done. It returns
// the bytes charged.
//
// A closed switchCh ends the wait with errSwitched, keeping the charge.
func (r *Rate) grant(ctx context.Context, t *waitTimer, size int64, whole bool, rc *receipt, switchCh <-chan struct{}) (int64, error) {
	now := nowNs()
	if !whole {
		size = r.allowance(size, now)
	}
	wait, g := r.take(size, now, rc, t)
	if !whole && wait > coalesceWaitNs {
		if q, ok := requeue(size, r.quantum()); ok {
			rc.refund(size)
			size = q
			now = nowNs()
			wait, g = r.take(size, now, rc, t)
		}
	}
	if r.fair.Load() {
		t.noteFlow(now, wait, size, false)
	}
	if wait > coalesceWaitNs {
		switch t.sleep(wait, g, ctx.Done(), switchCh) {
		case canceled:
			return size, ctx.Err()
		case switched:
			return size, errSwitched
		case slept, stopped:
		}
	}
	return size, nil
}

// ready is levels.ready for r alone, without a waitSet: it waits in t until
// r has no debt worth a wait and returns how much of size a transfer may
// take, all of it when whole.
//
// A closed switchCh ends the wait with errSwitched.
func (r *Rate) ready(ctx context.Context, t *waitTimer, size int64, whole bool, switchCh <-chan struct{}) (int64, error) {
	if r == nil {
		return size, nil
	}
	now := nowNs()
	end, g, lane := r.debtEndFor(now, t)
	if r.fair.Load() {
		t.noteFlow(now, subSat(end, now), 0, lane)
	}
	if end != 0 {
		switch t.sleep(subSat(end, now), g, ctx.Done(), switchCh) {
		case canceled:
			return 0, ctx.Err()
		case switched:
			return 0, errSwitched
		case slept, stopped:
		}
		now = nowNs()
	}
	if whole {
		return size, nil
	}
	return r.allowance(size, now), nil
}

// take charges size to r at now, records the charge in rc unless rc is nil,
// and returns how long the caller must wait and the generation charged,
// whose Disable ends the wait. A sparse flow f of a fair r waits on the
// sparse lane instead, when that is shorter (SetFair). It takes no lock.
func (r *Rate) take(size, now int64, rc *receipt, f *waitTimer) (int64, *generation) {
	wait, g, metered, debt := r.reserveCore(size, now)
	if metered && rc != nil {
		rc.addRate(r, g, debt)
	}
	if wait > coalesceWaitNs && r.sparseFor(f, size, now) {
		if limit := r.rate.Load(); limit > 0 {
			wait = min(wait, g.takeSparse(bytesToNsCeil(size, limit), now))
			if rc != nil {
				rc.at(rc.n - 1).laneRate = limit
			}
		}
	}
	r.notifyReserved(wait)
	return wait, g
}

// SetFair turns fair scheduling of r's flows on or off. A flow is a
// direction of a connection wrapper; plain Wait, Ready and Charge calls are
// not flows. Without it, every charge queues behind the debt of all
// charges before it, so a flow that sends little, such as an interactive
// one, waits behind the grants of the flows that keep r busy. With it, a
// sparse flow — one whose last charge did not wait, or that paused since
// — takes up to a quantum of traffic (about 20 ms at the limit) through a
// sparse lane, without waiting for that debt, while the flows that stay
// busy share the limit in turns of a quantum, as before. The bytes of the
// sparse lane are charged to r all the same, so the other flows pay for
// them and the limit holds over time; the lane itself runs at the limit
// with a burst of one quantum, which bounds what sparse flows pass ahead
// of the others, and a flow that fills it waits and counts as busy. TryWait
// does not use the lane. The zero value is off.
func (r *Rate) SetFair(on bool) {
	if r != nil {
		r.fair.Store(on)
	}
}

// Fair reports whether SetFair turned fair scheduling on.
func (r *Rate) Fair() bool { return r != nil && r.fair.Load() }

// sparseFor reports whether a charge of size bytes at now from flow f
// takes r's sparse lane: r is fair and limits, f is sparse and the charge
// fits in a quantum.
func (r *Rate) sparseFor(f *waitTimer, size, now int64) bool {
	return f != nil && r.fair.Load() && !r.disabled.Load() && r.rate.Load() > 0 && f.sparse(now, size, r.quantum())
}

// takeSparse charges size bytes to r's sparse lane at now and returns how
// long the lane makes the caller wait.
func (g *generation) takeSparse(cost, now int64) int64 {
	for {
		prev := g.sparse.Load()
		next := addSat(max(laneTat(prev), subSat(now, quantumNs)), cost)
		if g.sparse.CompareAndSwap(prev, next) {
			return max(subSat(next, now), 0)
		}
	}
}

// laneTat reads a sparse lane's arrival time: 0, the zero value's, is
// none, as nowNs may be negative in a testing/synctest bubble.
func laneTat(v int64) int64 {
	if v == 0 {
		return minI64
	}
	return v
}

// chargeSparse charges n bytes that a sparse flow received after a ready
// on the sparse lane to that lane too, as its debt.
func (r *Rate) chargeSparse(g *generation, n, now int64) {
	if r.fair.Load() && n > 0 {
		if limit := r.rate.Load(); limit > 0 {
			g.takeSparse(bytesToNsCeil(n, limit), now)
		}
	}
}

// debtEndFor is debtEnd for flow f: for a sparse flow of a fair r, the end
// of the sparse lane's debt instead, and true. Ready then lets f's next
// transfer through ahead of r's debt, and the charge of what it received
// goes to the lane too.
func (r *Rate) debtEndFor(now int64, f *waitTimer) (int64, *generation, bool) {
	end, g := r.debtEnd(now)
	if end == 0 || f == nil || !r.sparseFor(f, 1, now) {
		return end, g, false
	}
	if lane := laneTat(g.sparse.Load()); subSat(lane, now) > coalesceWaitNs {
		return min(end, lane), g, true
	}
	return 0, nil, true
}

// wouldWait reports whether a charge of size bytes at now would wait, as
// tryTake would refuse it. It charges nothing.
func (r *Rate) wouldWait(size, now int64) bool {
	if r == nil || r.disabled.Load() {
		return false
	}
	limit := r.rate.Load()
	if limit <= 0 {
		return false
	}
	tat := subSat(now, r.burstNs()) // a zero value's first charge gets a full burst
	if g := r.gen.Load(); g != nil {
		tat = max(tat, g.tat.Load())
	}
	return addSat(tat, bytesToNsCeil(size, limit)) > now
}

// tryTake charges size to r at now, recording the charge in rc unless rc is
// nil, unless the charge would wait, and reports whether it charged. It
// takes no lock.
func (r *Rate) tryTake(size, now int64, rc *receipt) bool {
	if r == nil || size <= 0 {
		return true
	}
	for {
		g := r.generation(now)
		debt := false
		if r.disabled.Load() {
			g.total.Add(size)
		} else {
			var ok bool
			if ok, debt = g.tryCharge(r, size, now); !ok {
				return false
			}
		}
		// As in reserveCore: a charge to a generation that an Enable
		// retired meanwhile is made again on the new one.
		if r.gen.Load() == g {
			if rc != nil {
				rc.addRate(r, g, debt)
			}
			return true
		}
	}
}

// credit returns r's credit at now, the nanoseconds of traffic it passes at
// once, and its limit; a limit of 0 when r does not limit.
func (r *Rate) credit(now int64) (creditNs, limit int64) {
	if r == nil || r.disabled.Load() {
		return 0, 0
	}
	limit = r.rate.Load()
	if limit <= 0 {
		return 0, 0
	}
	burst := r.burstNs()
	g := r.gen.Load()
	if g == nil {
		return burst, limit // a zero value's first charge gets a full burst
	}
	return max(subSat(now, max(g.tat.Load(), subSat(now, burst))), 0), limit
}

// grant returns how much of size creditNs of traffic at limit, with a burst
// of burstNs, let through in one charge: the bytes they cover or, when fewer,
// a quantum.
func grant(size, creditNs, limit, burstNs int64) int64 {
	if covers(size, creditNs, limit) {
		return size
	}
	return min(size, max(mulDiv(creditNs, limit, int64(time.Second)), quantumAt(limit, burstNs)))
}

// quantumAt returns the grant without credit at limit: about quantumNs of
// traffic, within [minQuantum, maxQuantum], but never more than the burst of
// burstNs, which a credit at its cap must cover.
func quantumAt(limit, burstNs int64) int64 {
	q := min(max(mulDiv(limit, quantumNs, int64(time.Second)), minQuantum), maxQuantum)
	return max(min(q, mulDiv(limit, burstNs, int64(time.Second))), 1)
}

// quantum returns r's grant without credit, or maxI64 if r does not limit.
func (r *Rate) quantum() int64 {
	if r == nil || r.disabled.Load() {
		return maxI64
	}
	if limit := r.rate.Load(); limit > 0 {
		return quantumAt(limit, r.burstNs())
	}
	return maxI64
}

// allowance returns how much of size r lets through at now in one charge,
// as grant does. It charges nothing; a charge of the allowance that loses a
// race to other chargers waits as any charge does.
func (r *Rate) allowance(size, now int64) int64 {
	creditNs, limit := r.credit(now)
	return grant(size, creditNs, limit, r.burstNs())
}

// SetBurst sets how much traffic r lets through at once after an idle
// period: d's worth at the limit, two seconds' worth by default and for a
// d <= 0. A smaller burst smooths traffic out, a larger one lets bursts
// through; it also bounds the bytes a connection passes per grant. It
// applies from the next charge.
func (r *Rate) SetBurst(d time.Duration) {
	if r == nil {
		return
	}
	r.burst.Store(max(int64(d), 0))
}

// Burst returns how much traffic r lets through at once after an idle
// period.
func (r *Rate) Burst() time.Duration {
	return time.Duration(r.burstNs())
}

// burstNs returns r's burst in nanoseconds of traffic.
func (r *Rate) burstNs() int64 {
	if r != nil {
		if b := r.burst.Load(); b > 0 {
			return b
		}
	}
	return burstWindowNs
}

// debtEnd returns when r's debt is repaid, as nowNs, and its generation,
// whose Disable ends a wait for it; 0 when r has no debt at now worth a wait.
func (r *Rate) debtEnd(now int64) (int64, *generation) {
	if r == nil || r.disabled.Load() || r.rate.Load() <= 0 {
		return 0, nil
	}
	g := r.gen.Load()
	if g == nil {
		return 0, nil
	}
	if tat := g.tat.Load(); subSat(tat, now) > coalesceWaitNs {
		return tat, g
	}
	return 0, nil
}

// reserveAt charges size at time now, as returned by nowNs, and returns how
// long the caller must wait and the generation charged, whose Disable ends the
// wait. A hierarchy passes one now to all its Rates, reading the
// clock once.
func (r *Rate) reserveAt(size, now int64) (int64, *generation) {
	wait, g, _, _ := r.reserveCore(size, now)
	r.notifyReserved(wait)
	return wait, g
}

// reserveCore is reserveAt without the test hook. It returns the generation
// charged, and reports whether the charge was made there and whether it
// added debt there, for write receipts.
func (r *Rate) reserveCore(size, now int64) (wait int64, g *generation, metered, debt bool) {
	if r == nil || size <= 0 {
		return 0, nil, false, false
	}
	for {
		// The generation before the disabled check, so that a Disable after
		// this charge closes the channel the caller waits on.
		g = r.generation(now)
		if r.disabled.Load() {
			g.total.Add(size)
			if r.gen.Load() == g {
				return 0, g, true, false
			}
			continue
		}
		if hook := testHooks.charging.Load(); hook != nil {
			(*hook)(r)
		}
		wait, debt = g.charge(r, size, now)
		// g was current throughout the charge, as generations never return.
		// Otherwise an Enable retired g, which no longer limits anyone, and
		// the bytes are charged to the new generation instead.
		if r.gen.Load() == g {
			return wait, g, true, debt
		}
	}
}

// charge adds size to g's total and, while r has a limit, to its debt. It
// returns how long the caller must wait and whether it added debt.
func (g *generation) charge(r *Rate, size, now int64) (int64, bool) {
	g.total.Add(size)
	wait, _, debt := g.addDebt(r, size, now, false)
	return wait, debt
}

// tryCharge records the bytes only if the same debt update can admit them now.
func (g *generation) tryCharge(r *Rate, size, now int64) (bool, bool) {
	_, ok, debt := g.addDebt(r, size, now, true)
	if ok {
		g.total.Add(size)
	}
	return ok, debt
}

func (g *generation) addDebt(r *Rate, size, now int64, immediate bool) (wait int64, ok, debt bool) {
	minTat := subSat(now, r.burstNs())
	for r.rate.Load() > 0 {
		unit, prev := g.tat.snapshot()
		if unit.rate <= 0 || r.disabled.Load() {
			break
		}
		next := addSat(max(prev, minTat), bytesToNsCeil(size, unit.rate))
		if immediate && next > now {
			return 0, false, false
		}
		if unit.at.CompareAndSwap(prev, next) {
			return max(subSat(next, now), 0), true, true
		}
	}
	return 0, true, false
}

func (r *Rate) notifyReserved(wait int64) {
	if wait > 0 {
		if hook := testHooks.reserved.Load(); hook != nil {
			(*hook)(r)
		}
	}
}

// testHooks are read by every charge, so they keep a cache line of their own.
var testHooks struct {
	_ cacheLinePad
	// charging, if set, is called with a Rate at the start of a charge,
	// after the charger has loaded its generation, so that tests can Reset
	// the Rate there.
	charging atomic.Pointer[func(*Rate)]
	// reserved, if set, is called with a Rate whose charge must wait,
	// between the charge and the wait, so that tests can Disable the Rate
	// there.
	reserved atomic.Pointer[func(*Rate)]
	_        cacheLinePad
}
