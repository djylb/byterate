package byterate

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"
	"weak"
)

// errPaused is take's refusal while a step with Pause applies.
var errPaused = errors.New("byterate: budget paused")

// ErrBudgetExhausted is returned for bytes that a Budget stops: once its
// usage reaches a step with Stop, or once its expiry has passed.
var ErrBudgetExhausted = errors.New("byterate: budget exhausted")

// Step is a step of a Budget: what applies once the bytes used in the period
// reach After.
type Step struct {
	// After is the number of bytes used in the period from which the step
	// applies.
	After int64
	// Limit, if set, is charged for the bytes of the step on top of the
	// other limits, so that it sets their pace, such as a slower Rate. A
	// step with Stop or Pause needs none, and charges none given.
	Limit Limiter
	// Stop ends the period's traffic: from After on, the Budget refuses all
	// bytes with ErrBudgetExhausted, which ends the connection reads and
	// writes charged to it, and steps after it never apply. A step with
	// Stop stops, whether it has Pause or not.
	Stop bool
	// Pause holds the traffic from After on without refusing it: Wait and
	// Ready block, and the connection reads and writes charged to the
	// Budget with them, and TryWait returns ErrWouldWait, until a change
	// of the Budget lets the bytes through or refuses them. SetSteps,
	// Reset, SetUsed, SetExpiry, SetClock and the expiry itself wake the
	// waits, which, with a Clock set, find the expiry at the next change;
	// so do the end of their ctx and a wrapper's Close, deadline and
	// SetLimiters, and, for a blocking wait, a Switch it waits through.
	// Bytes given back meanwhile by Refund or a Lease pass the next charge
	// but wake no wait, and the levels of a Group apply to a wait from the
	// next read or write. The NotifyReadable of a wrapper paused so holds
	// no goroutine; the change that ends the pause has its calls made on
	// a goroutine of their own.
	Pause bool
}

// Budget is a Limiter that counts the bytes used in a period and applies a
// Step once they reach its After: from there on, its Limit sets their pace,
// Pause holds them, or Stop refuses them. Steps can slow traffic down in
// stages and stop it, such as to 1 MiB/s past 10 GiB, to 64 KiB/s past 20
// GiB and not at all past 30 GiB. Before the first step a Budget limits
// nothing, and without steps it only counts.
//
// Reset starts a new period, and SetSteps and SetUsed change the steps and
// the bytes used, at any time and without ending the connections charged to
// the Budget: the next charge sees the change. When periods begin, such as
// each hour, day or month, is up to the caller. SetExpiry makes the Budget
// stop all bytes after a time, until it is set again.
//
// The bytes used count everything charged to the Budget, refunds taken off,
// whichever step applied; a step's Limit sees only the bytes of its step.
// Ready and the connection wrappers end a grant at the next step, so a step
// applies from its After, and a Write never takes the usage past a Stop. A
// Read charges what it read, so concurrent Reads can each pass a Stop by
// their last grant, as can a Read in progress when a change takes back the
// lease it read on, as Lease describes; Charge, which records bytes already
// transferred, counts them in the step that applied before them.
//
// All methods are safe for concurrent use and on a nil *Budget, which never
// limits. The zero value only counts until SetSteps.
type Budget struct {
	// The period: Reset and SetUsed start a new one, which voids the
	// refunds and leases of the earlier ones.
	cur    atomic.Pointer[budgetPeriod]
	expiry atomic.Pointer[budgetExpiry]
	steps  atomic.Pointer[budgetSteps]
	pause  atomic.Pointer[pauseGate] // made by the first paused charge
	onStep atomic.Pointer[func(step int, used int64)]
	clock  atomic.Pointer[clockBox] // SetClock's, nil for the monotonic clock
	// The wrappers' leases, whose unused bytes Used leaves out, and,
	// under its mu, the timer that takes them back at the expiry.
	buffers hierarchyBuffers // receipts of nested step limits
	lessees lessees
	timer   *time.Timer
	// AfterExpiry's funcs, under lessees.mu, and their number.
	afterExpiry  map[*expiryFunc]struct{}
	nAfterExpiry atomic.Int64
}

// budgetPeriod is a period of a Budget and its bytes used. Charges, refunds
// and leases hold the period they were made in, so that those of a period
// that a Reset ended change nothing.
type budgetPeriod struct {
	used periodUsage
	// reached is the most of the usage that OnStep looked at, so that
	// each step is reported at most once in the period.
	reached atomic.Int64
}

// per returns b's period.
func (b *Budget) per() *budgetPeriod {
	if p := b.cur.Load(); p != nil {
		return p
	}
	p := new(budgetPeriod)
	p.used.init(0)
	b.cur.CompareAndSwap(nil, p)
	return b.cur.Load()
}

// budgetExpiry is the time after which a Budget stops all bytes, as given
// and as nowNs.
type budgetExpiry struct {
	t  time.Time
	at int64
}

// budgetSteps is one set of steps of a Budget, sorted by After, the After of
// its first step with Stop, or maxI64 for none, and whether a step has
// Pause.
type budgetSteps struct {
	changed *changeSignal
	steps   []budgetStep
	stopAt  int64
	hasStop bool
	pause   bool
}

// budgetStep prepares the Limit and carries its configuration's wake signal.
type budgetStep struct {
	changed *changeSignal
	Step
	t target // Limit, prepared for charging
}

// noSteps is the step set of a Budget without steps.
var noSteps = &budgetSteps{stopAt: maxI64}

// NewBudget returns a Budget with steps, at the start of a period.
func NewBudget(steps ...Step) *Budget {
	b := &Budget{}
	b.SetSteps(steps...)
	return b
}

// SetSteps replaces the steps of b, given in any order, from the next
// charge; Steps returns them sorted. Of steps with the same After, the last
// one given applies, except that a step with Stop always does: from its After
// on, b refuses everything. The waits on a step with Pause wake to look at
// the new steps. It panics if a step's Limit passes charges on to
// b, which would charge b without end.
func (b *Budget) SetSteps(steps ...Step) {
	if b == nil {
		return
	}
	sorted := slices.Clone(steps)
	slices.SortStableFunc(sorted, func(x, y Step) int { return cmp.Compare(x.After, y.After) })
	if slices.ContainsFunc(sorted, func(s Step) bool { return mayReach(s.Limit) }) {
		cycleMu.Lock()
		defer cycleMu.Unlock()
	}
	set := &budgetSteps{changed: newChangeSignal(), steps: make([]budgetStep, len(sorted)), stopAt: maxI64}
	for i, s := range sorted {
		s.Limit = classify(s.Limit).l
		if mayReach(s.Limit) && reaches(s.Limit, func(x Limiter) bool { return x == Limiter(b) }) {
			panic("byterate: Budget step limited by a Limiter that charges the Budget")
		}
		set.steps[i].changed = set.changed
		set.steps[i].Step = s
		set.steps[i].t.init(s.Limit)
		if s.Stop && !set.hasStop {
			set.hasStop = true
			set.stopAt = s.After
		}
		set.pause = set.pause || s.Pause
	}
	b.lessees.mu.Lock()
	if old := b.steps.Swap(set); old != nil {
		old.changed.close()
	}
	b.revokeLocked()
	b.lessees.mu.Unlock()
	b.wakePaused()
}

// Steps returns b's steps, sorted by After.
func (b *Budget) Steps() []Step {
	set := b.stepSet()
	steps := make([]Step, len(set.steps))
	for i := range set.steps {
		steps[i] = set.steps[i].Step
	}
	return steps
}

// Reset starts a new period: the bytes used go back to zero, and with them
// the step that applies. Old leases and grants settle in their original period.
// A direct Refund applies to the new period.
func (b *Budget) Reset() { b.SetUsed(0) }

// Used returns current-period charges, including outstanding Grant reservations
// and external leases. It excludes idle credit held by connection wrappers.
func (b *Budget) Used() int64 {
	if b == nil {
		return 0
	}
	p := b.per()
	n := p.used.Load()
	if credits := b.lessees.active.Load(); credits != nil {
		for _, c := range *credits {
			if c.per == p {
				n -= max(0, c.left.Load())
			}
		}
	}
	return max(0, n)
}

// SetUsed makes n the bytes used in a new period, such as the bytes
// persisted before a restart, or a total that several Budgets share.
// OnStep skips the step reached by n. Outstanding leases and grants settle
// in their original period. Direct calls to Refund debit the new period.
func (b *Budget) SetUsed(n int64) {
	if b == nil {
		return
	}
	p := &budgetPeriod{}
	p.used.init(max(n, 0))
	p.reached.Store(max(n, 0))
	b.lessees.mu.Lock()
	b.cur.Store(p)
	b.revokeLocked()
	b.lessees.mu.Unlock()
	b.wakePaused()
}

// Step returns the index of the step that applies to Used, in the order of
// After, or -1 before the first step.
func (b *Budget) Step() int {
	if b == nil {
		return -1
	}
	i, _ := b.stepSet().at(b.Used())
	return i
}

// SetExpiry makes b stop all bytes after t, as a step with Stop does; a zero
// t means never. The expiry is kept on the monotonic clock, as a deadline
// is, so a later change of the wall clock does not move it. A timer takes
// the wrappers' leases back when it passes; with a Clock set, which no
// timer follows, the wrappers charge b at every read and write instead
// while it has an expiry.
func (b *Budget) SetExpiry(t time.Time) {
	if b == nil {
		return
	}
	var e *budgetExpiry
	if !t.IsZero() {
		e = &budgetExpiry{t: t, at: addSat(nowNs(), int64(time.Until(t)))}
	}
	b.lessees.mu.Lock()
	b.expiry.Store(e)
	b.scheduleLocked()
	b.revokeLocked()
	b.lessees.mu.Unlock()
	b.wakePaused()
}

// scheduleLocked sets the timer that takes the leases back at b's expiry,
// unless b reads a Clock or has none. b.lessees.mu must be held.
func (b *Budget) scheduleLocked() {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	e := b.expiry.Load()
	if e == nil || b.clock.Load() != nil {
		return
	}
	// Weak, so that a pending timer does not keep an unused Budget.
	w := weak.Make(b)
	b.timer = time.AfterFunc(time.Duration(e.at-nowNs()), func() {
		if b := w.Value(); b != nil {
			b.revoke()
			b.wakePaused()
			b.runAfterExpiry()
		}
	})
}

// Expiry returns the time SetExpiry set, or the zero time for none.
func (b *Budget) Expiry() time.Time {
	if b != nil {
		if e := b.expiry.Load(); e != nil {
			return e.t
		}
	}
	return time.Time{}
}

// Remaining returns how many more bytes b lets through before it stops
// them: the bytes up to the first step with Stop, 0 once the usage has
// reached it or the expiry has passed, and math.MaxInt64 without such a
// step. It charges nothing, so a concurrent charge can take the bytes
// first.
func (b *Budget) Remaining() int64 {
	if b == nil {
		return maxI64
	}
	if b.expired() {
		return 0
	}
	set := b.stepSet()
	if !set.hasStop {
		return maxI64
	}
	return max(subSat(set.stopAt, b.Used()), 0)
}

// OnStep makes b call f with the index of the step that the usage reached
// and the bytes used then, each time it reaches a later step than any
// before in the period; of several steps passed at once, it reports the
// last. Each step is reported at most once a period, however refunds and
// leases taken back move the usage below it again. Wrappers and grants
// report the transferred bytes on completion. Outstanding reservations
// contribute when settled. f runs on the goroutine that found the step
// reached, so it must return quickly. A step that a TryWait reached before
// another level of a hierarchy refused the bytes counts as reached. A nil
// f stops the reports.
func (b *Budget) OnStep(f func(step int, used int64)) {
	if b == nil {
		return
	}
	if f == nil {
		b.onStep.Store(nil)
		return
	}
	b.onStep.Store(&f)
}

// Wait charges n bytes to b and to the Limit of the step that applies, and
// waits for that Limit. It refuses them with ErrBudgetExhausted, charging
// nothing, when they would take the usage past a step with Stop, or after
// the expiry.
func (b *Budget) Wait(ctx context.Context, n int64) error {
	var rc receipt
	defer rc.extra.release()
	_, err := b.wait(ctx, nil, n, cutNone, &rc, nil)
	return err
}

// wait is Wait in timer t, nil for one per wait, recording the charges in rc:
// b's own, then those of the step's Limit. Unless cutNone, it charges fewer
// bytes when fewer are left below the next step or a Stop, as take does,
// and the Limit may cut them further. It returns the bytes charged. A
// refusal leaves rc as it was. While a step with Pause applies, it charges
// nothing and waits for the pause to end, or for ctx or switchCh, whose
// end returns ctx's error or errSwitched with nothing charged.
func (b *Budget) wait(ctx context.Context, t *waitTimer, n int64, c cut, rc *receipt, switchCh *changeSignal) (int64, error) {
	for {
		got, err := b.waitStep(ctx, t, n, c, rc, switchCh)
		if !errors.Is(err, errSwitched) || switchCh.changed() {
			return got, err
		}
	}
}

func (b *Budget) waitStep(ctx context.Context, t *waitTimer, n int64, c cut, rc *receipt, switchCh *changeSignal) (int64, error) {
	if b == nil || n <= 0 {
		return n, nil
	}
	m := rc.mark()
	got, s, err := b.take(n, c != cutNone, rc)
	for errors.Is(err, errPaused) {
		if g := b.paused(); g != nil {
			if werr := awaitResume(ctx, t, g, switchCh); werr != nil {
				return 0, werr
			}
		}
		got, s, err = b.take(n, c != cutNone, rc)
	}
	n = got
	if err != nil {
		return 0, err
	}
	if s == nil {
		return n, nil
	}
	own := rc.mark()
	got, err = waitOnParent(ctx, s.t.one[:], t, n, c, rc, switchCh.with(s.changed))
	if got < n && (err == nil || isCanceled(ctx, err)) {
		rc.shrink(m, own, n-got)
		n = got
	}
	if err != nil {
		if !isCanceled(ctx, err) {
			rc.refundFrom(m, n) // refused, so b keeps no charge either
			return 0, err
		}
		rc.recordRun(m.n, own)
		return n, err
	}
	rc.recordRun(m.n, own)
	if !rc.held {
		b.report()
	}
	return n, nil
}

// TryWait charges n bytes to b and to the Limit of the step that applies if
// that Limit lets them through without waiting, and otherwise charges
// nothing and returns ErrWouldWait. It refuses them with ErrBudgetExhausted,
// as Wait does.
func (b *Budget) TryWait(n int64) error {
	var rc receipt
	defer rc.extra.release()
	return b.tryWait(n, nowNs(), &rc)
}

// tryWait is TryWait at now, recording the charges in rc: b's own, then those
// of the step's Limit. A refusal leaves rc as it was.
func (b *Budget) tryWait(n, now int64, rc *receipt) error {
	if b == nil || n <= 0 {
		return nil
	}
	m := rc.mark()
	_, s, err := b.take(n, false, rc)
	if errors.Is(err, errPaused) {
		return ErrWouldWait
	}
	if err != nil || s == nil {
		return err
	}
	own := rc.mark()
	if err := s.t.tryWait(n, now, rc); err != nil {
		rc.refundFrom(m, n)
		return err
	}
	rc.recordRun(m.n, own)
	if !rc.held {
		b.report()
	}
	return nil
}

// check reports, without charging, what tryWait would refuse n bytes at now
// with: ErrBudgetExhausted, or what the Limit of the step that applies
// would refuse them with.
func (b *Budget) check(n, now int64) error {
	for {
		if b.expired() {
			return ErrBudgetExhausted
		}
		set := b.stepSet()
		used := b.per().used.Load()
		if set.exceeds(used, n) {
			// The wrappers' unused leases may hold the bytes.
			if !b.reclaim() {
				return ErrBudgetExhausted
			}
			if used = b.per().used.Load(); set.exceeds(used, n) {
				return ErrBudgetExhausted
			}
		}
		if _, s := set.at(used); s != nil && s.Pause {
			if b.reclaim() {
				continue
			}
			return ErrWouldWait
		} else if s != nil && s.Limit != nil {
			return s.t.check(n, now)
		}
		return nil
	}
}

// take adds n bytes to the usage, unless they would take it past a Stop or
// the expiry has passed, and records the charge in rc. With cut, it adds
// fewer bytes when fewer are left below the next step or the Stop, in the
// same atomic update that reads the usage, as a Lease does, and refuses only
// at the Stop. It returns the bytes added and the step whose Limit must take
// them as well, owed them, or nil, when it reports the step the bytes reach
// itself. While a step with Pause applies, it adds nothing and returns
// errPaused.
func (b *Budget) take(n int64, cut bool, rc *receipt) (int64, *budgetStep, error) {
	rc.useBuffer(&b.buffers)
	set := b.stepSet()
	p := b.per()
	// Take the bytes before waiting, so that concurrent charges cannot pass
	// a Stop together.
	reclaimed := false
	var used, take int64
	var s *budgetStep
	var id uint64
	for {
		if b.expired() {
			return 0, nil, ErrBudgetExhausted
		}
		used = p.used.Load()
		var index int
		index, s = set.at(used)
		next := set.nextAfterIndex(index)
		if set.pause && (!set.hasStop || used < set.stopAt) {
			if s != nil && s.Pause {
				if !reclaimed && b.reclaim() {
					reclaimed = true
					continue
				}
				return 0, nil, errPaused
			}
		}
		take = n
		if rc.optional && used < maxI64 && n > next-used {
			// Credit may have moved since TryAcquire sized the range.
			return 0, nil, ErrWouldWait
		}
		if cut && used < set.stopAt {
			take = min(n, set.stopAt-used, next-used)
		}
		if set.exceeds(used, take) || take > maxI64-used || take <= 0 {
			if !reclaimed {
				// The wrappers' unused leases may hold the bytes.
				reclaimed = true
				if b.reclaim() {
					p = b.per()
					continue
				}
			}
			return 0, nil, ErrBudgetExhausted
		}
		if s != nil && s.Limit == nil {
			s = nil
		}
		var ok bool
		if id, ok = p.used.admit(used, used+take, s != nil, !rc.held); ok {
			break
		}
	}
	e := entry{l: b, per: p, id: id, held: rc.held}
	rc.add(e)
	if s == nil && !rc.held {
		b.report()
	}
	return take, s, nil
}

// Ready returns how many of n bytes may pass at once: up to the next step,
// and as the Limit of the step that applies allows. It refuses with
// ErrBudgetExhausted once the usage reaches a step with Stop, or after the
// expiry, and charges nothing.
func (b *Budget) Ready(ctx context.Context, n int64) (int64, error) {
	return b.ready(ctx, nil, n, nil, false)
}

// ready is Ready in timer t, nil for one per wait. While a step with Pause
// applies, it waits for the pause to end, or for ctx or switchCh, whose
// end returns ctx's error, as awaitResume does, or errSwitched.
func (b *Budget) ready(ctx context.Context, t *waitTimer, n int64, switchCh *changeSignal, bound bool) (int64, error) {
	for {
		got, err := b.readyStep(ctx, t, n, switchCh, bound)
		if !errors.Is(err, errSwitched) || switchCh.changed() {
			return got, err
		}
	}
}

func (b *Budget) readyStep(ctx context.Context, t *waitTimer, n int64, switchCh *changeSignal, bound bool) (int64, error) {
	if b == nil || n <= 0 {
		return n, nil
	}
	for {
		g := b.paused()
		if g == nil {
			break
		}
		if err := awaitResume(ctx, t, g, switchCh); err != nil {
			return 0, err
		}
	}
	if b.expired() {
		return 0, ErrBudgetExhausted
	}
	set := b.stepSet()
	used := b.per().used.Load()
	if set.hasStop && used >= set.stopAt {
		if !b.reclaim() {
			return 0, ErrBudgetExhausted
		}
		if used = b.per().used.Load(); set.hasStop && used >= set.stopAt {
			return 0, ErrBudgetExhausted
		}
	}
	i, s := set.at(used)
	// Up to the next step, so that a step applies from its After.
	if i+1 < len(set.steps) {
		n = min(n, max(set.steps[i+1].After-used, 1))
	}
	if s == nil || s.Limit == nil || s.Pause {
		return n, nil
	}
	return readyOnParent(ctx, s.t.one[:], t, n, false, switchCh.with(s.changed), bound)
}

// Charge records n transferred bytes on b and on the Limit of the step that
// applied before them, without waiting. It returns ErrBudgetExhausted when
// the usage has reached a step with Stop, or after the expiry, and otherwise
// the Limit's error; the bytes stay charged either way.
func (b *Budget) Charge(n int64) error { return b.charge(n, nil) }

func (b *Budget) charge(n int64, rc *receipt) error {
	if b == nil || n <= 0 {
		return nil
	}
	set := b.stepSet()
	p := b.per()
	var used int64
	var s *budgetStep
	var id uint64
	for {
		used = p.used.Load()
		_, s = set.at(used)
		var ok bool
		if (set.hasStop && used >= set.stopAt) || (s != nil && (s.Limit == nil || s.Pause)) {
			s = nil
		}
		id, ok = p.used.admit(used, addSat(used, n), s != nil, true)
		if ok {
			break
		}
	}
	var err error
	var local receipt
	if rc == nil {
		rc = &local
		defer local.extra.release()
	}
	rc.useBuffer(&b.buffers)
	idx := rc.n
	rc.add(entry{l: b, per: p, id: id})
	own := rc.mark()
	if s != nil {
		v := expand(s.t.one[:])
		err = v.chargeFlow(n, nil, rc)
	}
	rc.recordRun(idx, own)
	after := addSat(used, n)
	b.report()
	if set.hasStop && after >= set.stopAt || b.expired() {
		return ErrBudgetExhausted
	}
	return err
}

// Refund takes back up to n bytes of direct Limiter charges in the current
// period, latest first. It returns each step's share to its original accounts.
// A SetUsed baseline is also refundable in that period. Leases, grants and
// wrapper I/O settle against their own receipts.
func (b *Budget) Refund(n int64) {
	if b == nil || n <= 0 {
		return
	}
	b.per().used.refundBefore(n, 0)
}

// confirm adds delta to the bytes of p that OnStep counts. Every metered
// write and read confirms its bytes, so the sum is striped rather than kept
// in the ledger: confirming must not serialize the connections of a shared
// Budget. It only feeds OnStep; admission and the Stop bound read the
// ledger's balance, so a confirm racing a report delays a notice to the next
// report at most and never lets a byte past a Stop.
func (p *budgetPeriod) confirm(delta int64) { p.used.confirmed.add(0, delta) }

// add adds n bytes to p's usage, saturating.
func (p *budgetPeriod) add(n int64) {
	for {
		used := p.used.Load()
		if p.used.CompareAndSwap(used, addSat(used, n)) {
			return
		}
	}
}

// sub takes up to n bytes off this period.
func (p *budgetPeriod) sub(n int64) { p.used.subtract(n) }

// report tells the OnStep callback of the step that the usage of b's
// period reached, unless an earlier report of the period covered it. The
// usage it looks at leaves out what the wrappers' leases hold unused, so
// that only bytes that were charged or passed reach a step.
type stepNotice struct {
	f    *func(int, int64)
	step int
	used int64
}

type stepNotices struct {
	first stepNotice
	more  []stepNotice
}

func (ns *stepNotices) add(n stepNotice) {
	switch {
	case ns == nil:
		(*n.f)(n.step, n.used)
	case ns.first.f == nil:
		ns.first = n
	default:
		ns.more = append(ns.more, n)
	}
}

func (ns *stepNotices) dispatch() {
	if n := ns.first; n.f != nil {
		(*n.f)(n.step, n.used)
	}
	for _, n := range ns.more {
		(*n.f)(n.step, n.used)
	}
	ns.first = stepNotice{}
	clear(ns.more)
	ns.more = ns.more[:0]
}

func (b *Budget) report() { b.reportTo(nil) }

func (b *Budget) reportTo(ns *stepNotices) {
	set := b.stepSet()
	if len(set.steps) == 0 {
		return
	}
	p := b.per()
	for {
		seen := p.reached.Load()
		i, _ := set.at(seen)
		used := p.used.confirmedBytes()
		j, _ := set.at(used)
		if j <= i {
			return
		}
		if p.reached.CompareAndSwap(seen, used) {
			if f := b.onStep.Load(); f != nil {
				ns.add(stepNotice{f, j, used})
			}
			return
		}
	}
}

// stepSet returns b's steps.
func (b *Budget) stepSet() *budgetSteps {
	if b != nil {
		if set := b.steps.Load(); set != nil {
			return set
		}
	}
	return noSteps
}

func (set *budgetSteps) exceeds(used, n int64) bool {
	return set.hasStop && (used >= set.stopAt || n > set.stopAt-used)
}

// at returns the index of the step of set that applies at used bytes and
// the step, or -1 and nil before the first step.
func (set *budgetSteps) at(used int64) (int, *budgetStep) {
	i := -1
	for j := range set.steps {
		if set.steps[j].After > used {
			break
		}
		i = j
	}
	if i < 0 {
		return -1, nil
	}
	return i, &set.steps[i]
}

// expired reports whether b's expiry has passed. With a Clock set, which
// no timer follows, it starts the funcs of AfterExpiry when it finds so.
func (b *Budget) expired() bool {
	if !b.expiryPassedNow() {
		return false
	}
	if b.nAfterExpiry.Load() != 0 && b.clock.Load() != nil {
		b.runAfterExpiry()
	}
	return true
}

// expiryPassedNow is expired without starting the funcs of AfterExpiry; it
// samples the configured clock outside the budget locks.
func (b *Budget) expiryPassedNow() bool {
	if b == nil {
		return false
	}
	return expiryPassed(b.expiry.Load(), b.clock.Load())
}

func expiryPassed(e *budgetExpiry, c *clockBox) bool {
	if e == nil {
		return false
	}
	if c != nil {
		return !c.c.Now().Before(e.t)
	}
	return nowNs() >= e.at
}

// A history segment covers adjacent admission IDs with the same refund
// targets. A pending child occupies its position before calling the limiter.
// A simultaneous Refund leaves the child's share there until it completes.
type historySegment struct {
	first, last uint64
	bytes, owed int64
	targets     chargeTargets
	pending     bool
}

type chargeTargets struct {
	entries []entry
	views   []level
}

func (t *chargeTargets) refund(n int64) {
	if n <= 0 {
		return
	}
	for i := len(t.entries) - 1; i >= 0; i-- {
		t.entries[i].refund(n)
	}
	for _, v := range t.views {
		v.l.Refund(n)
	}
}

func (t *chargeTargets) matches(other *chargeTargets) bool {
	if len(t.entries) != len(other.entries) || len(t.views) != len(other.views) {
		return false
	}
	for i := range t.views {
		if t.views[i].l != other.views[i].l {
			return false
		}
	}
	for i, a := range t.entries {
		b := &other.entries[i]
		if a.src != b.src || a.src == nil && a.l != b.l || a.gen != b.gen || a.per != b.per || a.aux != b.aux || a.laneRate != b.laneRate {
			return false
		}
		if a.id != b.id {
			// Overlapping admissions can finish out of order. Once their
			// child has coalesced the accounts, either ID refunds that run.
			s := a.per.used.read()
			i := s.find(a.id)
			same := i >= 0 && b.id >= s.runs[i].first && b.id <= s.runs[i].last
			s.release()
			if !same {
				return false
			}
		}
	}
	return true
}

func (rc *receipt) recordRun(index int, from mark) {
	e := rc.at(index)
	if e.id == 0 {
		return
	}
	e.id = e.per.used.complete(e.id, rc, from)
}

// Readers pin immutable snapshots. Each writer borrows another slot,
// modifies its private copy, then publishes the balance and ordered history
// in one CAS. Slots are reused once all readers of that snapshot finish.
type ledgerState struct {
	next       *ledgerState
	refs       atomic.Int64
	balance    int64
	refundable int64 // ordinary Limiter charges, separate from outstanding leases and grants
	serial     uint64
	runs       []historySegment
	entries    []entry // backing storage for this snapshot's supplementary charges
}
type periodUsage struct {
	current atomic.Pointer[ledgerState]
	slots   atomic.Pointer[ledgerState]
	// confirmed is the usage OnStep reports: charges, settled leases and
	// passed wrapper bytes, without the wrappers' unused credit. Sum 0
	// only; it is outside the ledger so that hot-path confirms do not
	// contend on its CAS (see budgetPeriod.confirm).
	confirmed stripes
}

// confirmedBytes returns the confirmed usage. Concurrent undos may take the
// striped sum below zero for a moment; it reads as zero then.
func (u *periodUsage) confirmedBytes() int64 { return max(0, u.confirmed.sum(0)) }

func (u *periodUsage) init(n int64) {
	u.confirmed.add(0, n)
	s := &ledgerState{balance: n, refundable: n}
	s.refs.Store(1)
	u.slots.Store(s)
	u.current.Store(s)
}
func (s *ledgerState) release() {
	for {
		n := s.refs.Load()
		if n == 1 {
			if s.refs.CompareAndSwap(1, -1) {
				clear(s.entries)
				s.entries = s.entries[:0]
				clear(s.runs)
				s.runs = s.runs[:0]
				s.refs.Store(0)
				return
			}
		} else if s.refs.CompareAndSwap(n, n-1) {
			return
		}
	}
}
func (u *periodUsage) read() *ledgerState {
	for {
		s := u.current.Load()
		if n := s.refs.Load(); n > 0 && s.refs.CompareAndSwap(n, n+1) {
			if u.current.Load() == s {
				return s
			}
			s.release()
		}
	}
}
func (u *periodUsage) borrow() *ledgerState {
	for {
		head := u.slots.Load()
		for s := head; s != nil; s = s.next {
			if s.refs.CompareAndSwap(0, 1) {
				return s
			}
		}
		s := &ledgerState{next: head}
		s.refs.Store(1)
		if u.slots.CompareAndSwap(head, s) {
			return s
		}
	}
}
func (u *periodUsage) copyOf(old *ledgerState) *ledgerState {
	s := u.borrow()
	s.balance, s.serial, s.refundable = old.balance, old.serial, old.refundable
	s.runs = append(s.runs, old.runs...)
	for i := range s.runs {
		start := len(s.entries)
		s.entries = append(s.entries, old.runs[i].targets.entries...)
		s.runs[i].targets.entries = s.entries[start:]
	}
	return s
}

// publish leaves the caller's read reference on old.
func (u *periodUsage) publish(old, s *ledgerState) bool {
	if u.current.CompareAndSwap(old, s) {
		old.release()
		return true
	}
	s.release()
	return false
}
func (u *periodUsage) Load() int64 {
	s := u.read()
	n := s.balance
	s.release()
	return n
}
func (u *periodUsage) CompareAndSwap(old, n int64) bool {
	s := u.read()
	defer s.release()
	if s.balance != old {
		return false
	}
	next := u.copyOf(s)
	next.balance = n
	return u.publish(s, next)
}
func (u *periodUsage) subtract(n int64) {
	for {
		old := u.Load()
		if u.CompareAndSwap(old, max(old-n, 0)) {
			return
		}
	}
}

func (u *periodUsage) admit(old, n int64, child, confirmed bool) (uint64, bool) {
	s := u.read()
	defer s.release()
	if s.balance != old {
		return 0, false
	}
	next := u.copyOf(s)
	next.balance = n
	if !confirmed {
		return 0, u.publish(s, next)
	}
	next.refundable = addSat(next.refundable, n-old)
	var id uint64
	if child || len(next.runs) > 0 {
		next.serial++
		id = next.serial
		next.runs = append(next.runs, historySegment{first: id, last: id, bytes: n - old, pending: child})
		if !child {
			id = next.merge(len(next.runs) - 1)
		}
	}
	ok := u.publish(s, next)
	if ok {
		u.confirmed.add(0, n-old)
	}
	return id, ok
}

func (s *ledgerState) find(id uint64) int {
	for i := len(s.runs) - 1; i >= 0; i-- {
		r := &s.runs[i]
		if id >= r.first && id <= r.last {
			return i
		}
	}
	return -1
}

// join merges equivalent neighboring charges while retaining their admission IDs.
func (s *ledgerState) join(i int) bool {
	if i <= 0 || i >= len(s.runs) {
		return false
	}
	a, b := &s.runs[i-1], &s.runs[i]
	if a.pending || b.pending || !a.targets.matches(&b.targets) {
		return false
	}
	a.last = b.last
	a.bytes = addSat(a.bytes, b.bytes)
	s.runs = slices.Delete(s.runs, i, i+1)
	return true
}
func (s *ledgerState) merge(i int) uint64 {
	if s.runs[i].bytes == 0 {
		s.runs = slices.Delete(s.runs, i, i+1)
		s.join(i)
		return 0
	}
	if s.join(i) {
		i--
	}
	s.join(i + 1)
	return s.runs[i].first
}
func (u *periodUsage) complete(id uint64, rc *receipt, from mark) uint64 {
	for {
		s := u.read()
		i := s.find(id)
		if i < 0 || !s.runs[i].pending {
			s.release()
			return id
		}
		next := u.copyOf(s)
		r := &next.runs[i]
		owed := r.owed
		r.pending, r.owed = false, 0
		if rc != nil {
			start := len(next.entries)
			for j := from.n; j < rc.n; j++ {
				next.entries = append(next.entries, *rc.at(j))
			}
			r.targets.entries = next.entries[start:]
			if !from.views {
				r.targets.views = rc.views
			}
		}
		first := next.merge(i)
		ok := u.publish(s, next)
		s.release()
		if ok {
			rc.shrink(from, rc.mark(), owed)
			return first
		}
	}
}

func (u *periodUsage) undo(id uint64, n int64, confirmed bool) {
	for {
		s := u.read()
		next := u.copyOf(s)
		var redirect int64
		back := min(n, next.balance)
		if id == 0 {
			if confirmed {
				back = min(back, next.refundable)
			}
		} else if i := next.find(id); i >= 0 {
			r := &next.runs[i]
			back = min(r.bytes, n)
			r.bytes -= back
			redirect = min(n-back, r.owed)
			r.owed -= redirect
			if r.bytes == 0 && !r.pending {
				next.runs = slices.Delete(next.runs, i, i+1)
				next.join(i)
			}
		} else {
			back = 0
		}
		next.balance -= back
		if confirmed {
			next.refundable -= back
		}
		ok := u.publish(s, next)
		s.release()
		if ok {
			if confirmed {
				u.confirmed.add(0, -back)
			}
			if redirect > 0 {
				u.refundBefore(redirect, id)
			}
			return
		}
	}
}
func (u *periodUsage) refundBefore(n int64, before uint64) {
	for {
		s := u.read()
		next := u.copyOf(s)
		available := next.refundable
		if before != 0 {
			for i := len(next.runs) - 1; i >= 0 && next.runs[i].first >= before; i-- {
				available -= next.runs[i].bytes
			}
		}
		back := min(n, available)
		next.refundable -= back
		next.balance -= back
		left := back
		for i := len(next.runs) - 1; i >= 0 && left > 0; i-- {
			r := &next.runs[i]
			if before != 0 && r.first >= before {
				continue
			}
			part := min(left, r.bytes)
			r.bytes -= part
			left -= part
			if r.pending {
				r.owed += part
			} else if r.bytes == 0 {
				next.runs = slices.Delete(next.runs, i, i+1)
			}
		}
		if !u.publish(s, next) {
			s.release()
			continue
		}
		u.confirmed.add(0, -back)
		left = back
		for i := len(s.runs) - 1; i >= 0 && left > 0; i-- {
			r := &s.runs[i]
			if before != 0 && r.first >= before {
				continue
			}
			part := min(left, r.bytes)
			left -= part
			r.targets.refund(part)
		}
		s.release()
		return
	}
}
