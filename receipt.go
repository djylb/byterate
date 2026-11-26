package byterate

import "sync/atomic"

// Overflow buffers stay in their slots. A concurrent operation borrows
// another slot, growing the list only at a new peak of simultaneous use.
type bufferSlot[T any] struct {
	next  *bufferSlot[T]
	busy  atomic.Bool
	items []T
}
type bufferList[T any] struct{ head atomic.Pointer[bufferSlot[T]] }

func (l *bufferList[T]) prepare(n int) {
	l.head.Store(&bufferSlot[T]{items: make([]T, 0, n)})
}
func (l *bufferList[T]) take() *bufferSlot[T] {
	for {
		head := l.head.Load()
		for s := head; s != nil; s = s.next {
			if !s.busy.Load() && s.busy.CompareAndSwap(false, true) {
				return s
			}
		}
		s := &bufferSlot[T]{next: head}
		s.busy.Store(true)
		if l.head.CompareAndSwap(head, s) {
			return s
		}
	}
}

type overflow[T any] struct {
	slot  *bufferList[T]
	buf   *bufferSlot[T]
	items []T
}

func (o *overflow[T]) append(v T) {
	if o.buf == nil && o.slot != nil {
		o.buf = o.slot.take()
		o.items = o.buf.items[:0]
	}
	o.items = append(o.items, v)
}
func (o *overflow[T]) release() {
	if o.buf != nil {
		clear(o.items[:cap(o.items)])
		o.buf.items = o.items[:0]
		o.buf.busy.Store(false)
	}
	*o = overflow[T]{}
}

// entry records one charge of a receipt: what took it and what a refund
// must check first. Its type tells a Rate's charge from a Budget's and from
// that of any other Limiter, which takes a plain Refund.
type entry struct {
	src *level        // identity for a possibly uncomparable custom Limiter
	l   Limiter       // the Rate, Budget, Counter view or other Limiter charged
	gen *generation   // a Rate's generation charged, which an Enable since voids
	id  uint64        // position of this budget admission in its period's history
	per *budgetPeriod // a Budget's period charged, which a Reset since ends
	// A Rate's charge: 1 if it added debt rather than only being metered.
	held     bool // budget usage or counter traffic awaiting completion
	aux      uint64
	laneRate int64
}

// receipt records the charges of one transfer, of the same size on every
// level, in the order they were made, so that a refund reaches each exactly
// once, also inside a Switch or a Budget's step: up to eight on the stack,
// more in extra. views are the Counter views of a hierarchy that counted the
// transfer, kept as their slice so that they take no entries.
type receipt struct {
	fixed [8]entry
	extra overflow[entry]
	n     int
	views []level
	// held marks a write's grant, charged before the bytes pass: its
	// Budgets leave OnStep until settle tells them what passed.
	held bool
	// optional marks a TryAcquire attempt above its indivisible minimum.
	optional bool
	bound    bool // Reserve requires an identifiable refund account at every level
}

func (rc *receipt) useBuffer(buffers *hierarchyBuffers) {
	if rc != nil && buffers != nil && rc.extra.slot == nil && len(rc.extra.items) == 0 {
		rc.extra.slot = &buffers.entries
	}
}

// mark is a point in a receipt to take back charges to.
type mark struct {
	n     int
	views bool
}

func (rc *receipt) mark() mark {
	if rc == nil {
		return mark{}
	}
	return mark{n: rc.n, views: rc.views != nil}
}

// reset empties rc for the next transfer, keeping extra's memory.
func (rc *receipt) reset() {
	rc.n = 0
	rc.extra.items = rc.extra.items[:0]
	rc.views = nil
}

// add records a charge.
func (rc *receipt) add(e entry) { *rc.next() = e }

// addRate records a Rate's charge in generation g, which added debt or was
// only metered, in place, as every charge of a Rate makes one.
func (rc *receipt) addRate(r *Rate, g *generation, debt bool) {
	e := rc.next()
	e.src = nil
	e.held = false
	e.id = 0
	e.laneRate = 0
	e.l, e.gen, e.per, e.aux = r, g, nil, 0
	if debt {
		e.aux = 1
	}
}

// next returns the entry for the next charge.
func (rc *receipt) next() *entry {
	rc.n++
	if rc.n <= len(rc.fixed) {
		return &rc.fixed[rc.n-1]
	}
	rc.extra.append(entry{})
	return &rc.extra.items[len(rc.extra.items)-1]
}

func (rc *receipt) at(i int) *entry {
	if i < len(rc.fixed) {
		return &rc.fixed[i]
	}
	return &rc.extra.items[i-len(rc.fixed)]
}

// count counts n bytes on views and records them.
func (rc *receipt) count(views []level, n int64) {
	if len(views) == 0 {
		return
	}
	for i := range views {
		views[i].count(n)
	}
	if rc == nil {
		return
	}
	if rc.views == nil {
		rc.views = views
		return
	}
	for i := range views {
		rc.add(entry{l: views[i].l})
	}
}

// refund gives back size bytes of every charge in rc and empties it.
func (rc *receipt) refund(size int64) { rc.refundFrom(mark{}, size) }

// refundFrom gives back size bytes of the charges made since m, latest
// first, and takes them out of rc.
func (rc *receipt) refundFrom(m mark, size int64) {
	// A nil receipt records nothing, so it has nothing to give back; it is
	// only used for whole charges to Rates alone, which never refuse.
	if rc == nil {
		return
	}
	if size > 0 {
		for i := rc.n - 1; i >= m.n; i-- {
			rc.at(i).refund(size)
		}
		if !m.views {
			for i := range rc.views {
				rc.views[i].l.Refund(size)
			}
		}
	}
	for i := m.n; i < rc.n; i++ {
		if e := rc.at(i); e.id != 0 {
			e.per.used.complete(e.id, nil, mark{})
		}
	}
	rc.n = m.n
	if len(rc.extra.items) > 0 {
		rc.extra.items = rc.extra.items[:max(m.n-len(rc.fixed), 0)]
	}
	if !m.views {
		rc.views = nil
	}
}

// settle settles a held grant of size bytes of which m passed: it refunds
// the rest and reports to OnStep the steps that the passed bytes reached.
func (rc *receipt) settle(size, m int64, ns *stepNotices) {
	rc.shrink(mark{}, rc.mark(), size-m)
	if m > 0 {
		rc.commit(m)
		rc.reportTo(ns)
	}
}

// commit publishes only the bytes that actually passed.
func (rc *receipt) commit(n int64) {
	for i := range rc.n {
		e := rc.at(i)
		if !e.held {
			continue
		}
		e.per.confirm(n)
	}
}

// reportTo records the notifications due for the settled grant.
func (rc *receipt) reportTo(ns *stepNotices) {
	for i := range rc.n {
		if b, ok := rc.at(i).l.(*Budget); ok {
			b.reportTo(ns)
		}
	}
}

// shrink gives back by bytes of each charge made between from and to, which
// stay in rc for the fewer bytes, as a charge that a later level cut.
func (rc *receipt) shrink(from, to mark, by int64) {
	if rc == nil || by <= 0 {
		return
	}
	for i := from.n; i < to.n; i++ {
		rc.at(i).refund(by)
	}
	if !from.views && to.views {
		for i := range rc.views {
			rc.views[i].l.Refund(by)
		}
	}
}

// refund gives back size bytes of the charge e records.
func (e *entry) refund(size int64) {
	switch l := e.l.(type) {
	case *Rate:
		// An Enable that retired the generation cleared the charge; while
		// disabled, only its total counts.
		if l.gen.Load() == e.gen {
			if e.laneRate > 0 {
				cost := bytesToNsCeil(size, e.laneRate)
				for {
					prev := e.gen.sparse.Load()
					if e.gen.sparse.CompareAndSwap(prev, subSat(prev, cost)) {
						break
					}
				}
			}
			l.refund(e.gen, size, e.aux != 0 && !l.disabled.Load())
		}
	case *Budget:
		// The step's Limit is refunded by the entries after this one.
		e.per.used.undo(e.id, size, !e.held)
	default:
		l.Refund(size)
	}
}
