package byterate

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
)

// Lease is a part of a Budget's usage taken ahead of the traffic: Budget.Lease
// adds its Bytes to the usage at once, the holder passes up to that many
// bytes without asking the Budget again, and Return or Settle gives back what
// it did not use. A Lease belongs to the period it was taken in: once a
// Reset or SetUsed ends that period, Return and Settle change nothing.
type Lease struct {
	bytes int64
	state *leaseState
	per   *budgetPeriod
}

// Bytes returns the original grant.
func (l Lease) Bytes() int64 { return l.bytes }

type leaseState struct {
	owner     *Budget
	remaining atomic.Int64
}

// The wrappers lease about half of what a Budget has left, within these
// bounds, so that leases shrink as the Budget runs out. A Read or Write
// with less credit left than minLease leases more first, so that small
// remainders do not split the I/O.
const (
	minLease = int64(16 << 10)
	maxLease = int64(1 << 20)
)

// Lease takes up to n bytes of b's usage at once and returns them as a Lease:
// n, or fewer when b reaches the next step or a step with Stop first. It
// refuses with ErrBudgetExhausted once b is stopped or expired, and with
// ErrWouldWait while the step that applies has a Limit, whose bytes must be
// charged to b as a Limiter instead. A nil b leases all n; an n <= 0 leases
// nothing. A full int64 ledger refuses further leases with ErrBudgetExhausted.
//
// Leased bytes count as used from the moment they are leased, so that the
// holders of leases together never take the usage past a Stop. Before it
// refuses, b takes back what the wrappers' leases hold unused, so that the
// bytes they hold never keep anyone else from the Budget. OnStep reports a
// step that a Lease taken here reaches as it is taken, since its bytes
// count as used; the wrappers' leases report a step once the bytes that
// passed on them reach it, so that one taken back unused reports none. Leases never span a
// step, so a step's Limit applies from its After.
//
// The wrappers of this package lease from the Budgets among their levels by
// themselves, and Used and Remaining leave out what their leases hold
// unused. Reset, SetUsed, SetSteps, SetExpiry and the expiry itself take
// those leases back at once; a Lease taken here stays with its holder.
func (b *Budget) Lease(n int64) (Lease, error) {
	if b == nil || n <= 0 {
		if b.expired() {
			return Lease{}, ErrBudgetExhausted
		}
		return Lease{bytes: max(n, 0)}, nil
	}
	for {
		e, c := b.expiry.Load(), b.clock.Load()
		set, p := b.stepSet(), b.per()
		if expiryPassed(e, c) {
			if b.nAfterExpiry.Load() != 0 {
				b.runAfterExpiry()
			}
			return Lease{}, ErrBudgetExhausted
		}
		l, err := b.leaseBytes(n, set, p, nil)
		if b.expiry.Load() != e || b.clock.Load() != c || b.stepSet() != set || b.per() != p {
			if err == nil {
				p.sub(l.bytes)
			}
			continue
		}
		if err == nil {
			p.confirm(l.bytes)
			l.state = &leaseState{owner: b}
			l.state.remaining.Store(l.bytes)
			b.report()
		}
		return l, err
	}
}

// leaseBytes atomically reserves idle credit in the specified configuration.
func (b *Budget) leaseBytes(n int64, set *budgetSteps, p *budgetPeriod, self *leaseCredit) (Lease, error) {
	reclaimed := false
	for {
		used := p.used.Load()
		index, step := set.at(used)
		var err error
		if used >= set.stopAt {
			err = ErrBudgetExhausted
		} else if step != nil && (step.Limit != nil || step.Pause) {
			err = ErrWouldWait
		}
		if err != nil {
			if !reclaimed {
				reclaimed = true
				if b.reclaimIn(p, self) {
					continue
				}
			}
			return Lease{}, err
		}
		take := min(n, set.stopAt-used, set.nextAfterIndex(index)-used)
		if p.used.CompareAndSwap(used, addSat(used, take)) {
			return Lease{bytes: take, per: p}, nil
		}
	}
}

// nextAfterIndex gives the upper boundary of the step selected by at.
func (set *budgetSteps) nextAfterIndex(index int) int64 {
	if index+1 < len(set.steps) {
		return set.steps[index+1].After
	}
	return maxI64
}

// Return gives back up to n bytes of the outstanding lease. Copies of a
// Lease share the same balance. Only the issuing Budget can accept it.
func (b *Budget) Return(l Lease, n int64) {
	if l.state == nil || l.state.owner != b || n <= 0 {
		return
	}
	for {
		rem := l.state.remaining.Load()
		if rem <= 0 {
			return
		}
		back := min(rem, n)
		if l.state.remaining.CompareAndSwap(rem, rem-back) {
			l.per.sub(back)
			l.per.confirm(-back)
			return
		}
	}
}

// Settle closes the lease once, keeping used bytes in its original period.
// Bytes previously returned reduce the outstanding balance. Usage beyond that
// balance is charged to the original period, saturating at MaxInt64.
func (b *Budget) Settle(l Lease, used int64) {
	if l.state == nil || l.state.owner != b {
		return
	}
	rem := l.state.remaining.Swap(-1)
	if rem < 0 {
		return
	}
	used = max(used, 0)
	l.per.confirm(used - rem)
	if used > rem {
		l.per.add(used - rem)
	} else {
		l.per.sub(rem - used)
	}
}

// A credit belongs to one configuration and one period. Negative left
// permanently closes the account to new admissions. Outstanding I/O keeps
// the old pointer through settlement.
type leaseCredit struct {
	b           *Budget
	per         *budgetPeriod
	steps       *budgetSteps
	expiry      *budgetExpiry
	customClock bool
	left        atomic.Int64
}
type leaseCredits []*leaseCredit

func (b *Budget) newCredit() *leaseCredit {
	return &leaseCredit{b: b, per: b.per(), steps: b.stepSet(), expiry: b.expiry.Load(), customClock: b.clock.Load() != nil}
}

func (c *leaseCredit) revoke() {
	if left := c.left.Swap(-1); left > 0 {
		c.per.sub(left)
	}
}

// Refill may race revocation. Only an open account can accept the bytes.
func (c *leaseCredit) refill(want, need int64) error {
	for {
		left := c.left.Load()
		if left < 0 {
			return errRecheck
		}
		if left >= want {
			return nil
		}
		if c.expiry != nil {
			if c.customClock {
				return ErrWouldWait
			}
			if nowNs() >= c.expiry.at {
				return ErrBudgetExhausted
			}
		}
		room := subSat(c.steps.stopAt, c.per.used.Load())
		size := max(want-left, min(max(room/2, minLease), maxLease))
		l, err := c.b.leaseBytes(size, c.steps, c.per, c)
		if err != nil {
			if left >= need {
				return nil
			}
			return err
		}
		if !c.left.CompareAndSwap(left, left+l.bytes) {
			c.per.sub(l.bytes)
		}
	}
}

type lessees struct {
	mu     sync.Mutex                 // registration and configuration only
	m      map[*leaseSet]*leaseCredit // nil credit while charging the step limiter
	active atomic.Pointer[leaseCredits]
	n      atomic.Int64
}

func (ls *lessees) publish() {
	credits := make(leaseCredits, 0, len(ls.m))
	for _, c := range ls.m {
		if c != nil {
			credits = append(credits, c)
		}
	}
	ls.active.Store(&credits)
	ls.n.Store(int64(len(ls.m)))
}

func (b *Budget) reclaimIn(p *budgetPeriod, self *leaseCredit) bool {
	credits := b.lessees.active.Load()
	if credits == nil {
		return false
	}
	reclaimed := false
	for _, c := range *credits {
		if c == self || c.per != p {
			continue
		}
		for {
			n := c.left.Load()
			if n <= 0 {
				break
			}
			if c.left.CompareAndSwap(n, 0) {
				p.sub(n)
				reclaimed = true
				break
			}
		}
	}
	return reclaimed
}
func (b *Budget) reclaim() bool { return b.reclaimIn(b.per(), nil) }

func (b *Budget) revokeLocked() {
	for s, old := range b.lessees.m {
		if old != nil {
			old.revoke()
			c := b.newCredit()
			b.lessees.m[s] = c
			for {
				list := s.credits.Load()
				next := slices.Clone(*list)
				next[slices.Index(next, old)] = c
				if s.credits.CompareAndSwap(list, &next) {
					break
				}
			}
		}
		s.recheck.Store(true)
	}
	if len(b.lessees.m) > 0 {
		b.lessees.publish()
	}
}

func (b *Budget) revoke() {
	b.lessees.mu.Lock()
	defer b.lessees.mu.Unlock()
	b.revokeLocked()
}

// A direction publishes all its credit accounts together. Only configuration
// changes acquire the registration locks, in budget address order.
type leaseSet struct {
	credits atomic.Pointer[leaseCredits]
	mu      sync.Mutex
	budgets []*Budget
	reports []*Budget
	recheck atomic.Bool
	closed  bool
}

func (s *leaseSet) set(bs, charged []*Budget) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.setLocked(bs, charged)
	}
}

func (s *leaseSet) setLocked(bs, charged []*Budget) {
	if len(s.budgets)+len(bs)+len(charged) == 0 {
		return
	}
	all := slices.Concat(s.budgets, bs, charged)
	slices.SortFunc(all, func(a, b *Budget) int { return cmp.Compare(addrOf(a), addrOf(b)) })
	all = slices.Compact(all)
	for _, b := range all {
		b.lessees.mu.Lock()
	}
	s.budgets = s.budgets[:0]
	credits := make(leaseCredits, 0, len(bs))
	for _, b := range all {
		ls := &b.lessees
		old, found := ls.m[s]
		leased := slices.Contains(bs, b)
		keep := leased || slices.Contains(charged, b)
		if old != nil && !leased {
			old.revoke()
			if b.onStep.Load() != nil {
				s.reports = append(s.reports, b)
			}
		}
		if keep {
			if ls.m == nil {
				ls.m = make(map[*leaseSet]*leaseCredit)
			}
			var c *leaseCredit
			if leased {
				c = old
				if c == nil {
					c = b.newCredit()
				}
				credits = append(credits, c)
			}
			ls.m[s] = c
			s.budgets = append(s.budgets, b)
			if !found || c != old {
				ls.publish()
			}
		} else {
			delete(ls.m, s)
			ls.publish()
		}
	}
	s.credits.Store(&credits)
	for _, b := range all {
		b.lessees.mu.Unlock()
	}
}

func (s *leaseSet) dispatch(ns *stepNotices) {
	s.mu.Lock()
	reports := s.reports
	s.reports = nil
	s.mu.Unlock()
	for _, b := range reports {
		b.reportTo(ns)
	}
}

func (s *leaseSet) close() {
	defer s.dispatch(nil)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setLocked(nil, nil)
	s.closed = true
}
