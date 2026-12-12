package byterate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// spliceSockets reports whether the ReadFrom of a socket splices from
// another socket, which needs no copy through user space.
const spliceSockets = runtime.GOOS == "linux" || runtime.GOOS == "android"

// ErrNilConn is returned when a wrapper has no underlying connection.
var ErrNilConn = errors.New("byterate: nil connection")

var (
	errCloseReadUnsupported  = fmt.Errorf("byterate: connection does not support CloseRead: %w", errors.ErrUnsupported)
	errCloseWriteUnsupported = fmt.Errorf("byterate: connection does not support CloseWrite: %w", errors.ErrUnsupported)
)

// Option changes how a wrapper of this package, or a Group's Open, wraps a
// connection or stream.
type Option struct {
	read, write Limiter
	ctx         context.Context //nolint:containedctx // WithWait carries the caller's context until Group.Open acquires a slot.
	counters    []*Counter
	limiters    bool
	datagram    bool
	drop        bool
}

// WithLimiter charges both directions to l, the same Limiter, so that reads
// and writes share one limit. A Group's Open charges it on top of the
// Group's levels.
func WithLimiter(l Limiter) Option { return Option{read: l, write: l, limiters: true} }

// WithLimiters charges reads to read and writes to write, each limited and
// counted on its own; a nil Limiter leaves its direction unlimited.
func WithLimiters(read, write Limiter) Option {
	return Option{read: read, write: write, limiters: true}
}

// WithCounter adds the bytes of the wrapper to c, as Counter.Attach does,
// until it is closed. It may be given more than once.
func WithCounter(c *Counter) Option {
	if c == nil {
		return Option{}
	}
	return Option{counters: []*Counter{c}}
}

// WithDatagram treats every Read and Write as one whole message, which is
// never split, as for a message-oriented tunnel. UDP, IP and Unix datagram
// sockets are recognized without it.
func WithDatagram() Option { return Option{datagram: true} }

// WithDrop makes a datagram wrapper drop datagrams that would wait for its
// limit, as TryWait decides. A dropped datagram is neither charged nor
// counted in the Meter. Write and PacketConn.WriteTo report it as sent by
// returning len(b) and nil. Read and PacketConn.ReadFrom discard it and read
// the next datagram. A refusal such as ErrBudgetExhausted ends the operation
// with that error. WithDrop applies to PacketConn and to wrappers of detected
// datagram sockets or connections marked with WithDatagram.
func WithDrop() Option { return Option{drop: true} }

// WithWait makes a Group's Open wait for a connection slot, as
// AcquireContext does, until ctx is done, instead of refusing it with a
// *TooManyConnsError.
func WithWait(ctx context.Context) Option { return Option{ctx: ctx} }

// options are the Options of a wrapper, merged.
type options struct {
	read, write Limiter
	counters    []*Counter
	datagram    bool
	drop        bool
}

func mergeOptions(opts []Option) options {
	var o options
	for _, x := range opts {
		if x.limiters {
			o.read, o.write = NewHierarchy(o.read, x.read), NewHierarchy(o.write, x.write)
		}
		o.counters = append(o.counters, x.counters...)
		o.datagram = o.datagram || x.datagram
		o.drop = o.drop || x.drop
	}
	return o
}

// Meter holds the bytes read and written through one wrapper: the
// wrapper's reads and writes add to it alone, each direction on a cache line
// of its own, so counting costs an uncontended atomic add. Counter.Attach
// adds a Meter's bytes to a Counter shared by many wrappers without any
// cost to their reads and writes.
//
// A wrapper's Meter, with its leases, is kept apart from the wrapper, so
// that the Counters and Budgets that hold it do not keep the wrapper: one
// that is dropped without Close is settled once it is collected.
type Meter struct {
	read     meterSide
	written  meterSide
	leases   [2]leaseSet // of reads and writes
	accounts sync.Mutex  // serializes attaching, detaching and posting completions after Close
	node     *groupNode  // of the Group of the wrapper, nil for none
}

// meterSide keeps one direction's count on a separate cache line.
type meterSide struct {
	meterCount
	_ [(cacheLineSize - unsafe.Sizeof(meterCount{})%cacheLineSize) % cacheLineSize]byte
}
type meterCount struct {
	// The low bit retires this counter; every byte adds two. A rollover
	// carries into high so Meter retains the full int64 range.
	raw   atomic.Uint64
	high  atomic.Int64
	final atomic.Int64
}

// retire freezes this direction at its final attached count. A concurrent
// completion either precedes the CAS or sees its marker in the add result.
func (s *meterSide) retire() {
	for {
		raw := s.raw.Load()
		s.final.Store(int64(raw >> 1))
		if s.raw.CompareAndSwap(raw, 1) {
			return
		}
	}
}

// newMeter returns the Meter of a wrapper, without leases.
func newMeter() *Meter { return &Meter{} }

// Total returns the bytes read and written so far.
func (m *Meter) Total() (read, written int64) {
	if m == nil {
		return 0, 0
	}
	return m.read.count(), m.written.count()
}

// count returns the bytes of the direction.
func (s *meterSide) count() int64 {
	raw := s.raw.Load()
	if raw&1 != 0 {
		return s.high.Load() + s.final.Load()
	}
	return s.high.Load() + int64(raw>>1)
}

// rateConn is the core of every wrapper: it counts the bytes of each
// direction in its Meter, and charges them to the direction's limiter and
// leases while it has any.
type rateConn struct {
	meter       *Meter
	r           io.Reader // nil for a wrapper of writes alone
	w           io.Writer // nil for a wrapper of reads alone
	c           io.Closer // what Close closes, if anything
	read, write direction

	own     [2]Limiter   // the wrapper's own Limiters, under mu
	levels  *groupLevels // the levels of reg.group it applies, under mu
	reg     *connReg
	cleanup runtime.Cleanup // runs reg.finish if the wrapper is dropped, under mu
	// mu serializes the changes of the wrapper's limiters: its own
	// Limiters, and the levels of its Group, which it takes on at its next
	// read or write after they change.
	mu sync.Mutex
	// tree is the root of the Group's tree when the wrapper last looked
	// at its levels, and seen the root's version then.
	tree     atomic.Pointer[treeVersion]
	settles  bool // cleanup is set, under mu
	datagram bool // every Read and Write carries one whole message
	drop     bool // drop datagrams that would wait for the limiter
}

// connReg is where a wrapper is registered: its Meter in Counters, and its
// Group. It holds no reference to the wrapper, so that it can settle the
// wrapper's accounts once a wrapper dropped without Close is collected.
type connReg struct {
	meter    *Meter
	group    *Group
	counters []*Counter // given by WithCounter
	late     []*tally   // distinct former attachments eligible for a late completion
	active   atomic.Int64
	done     atomic.Bool
}

// Direction states: with none set, a direction passes its I/O straight
// through and only counts it.
const (
	dirLimited uint32 = 1 << iota // a limiter other than leases applies
	dirLeased                     // Budgets lease bytes to the direction
	// dirStale is never stored: load adds it while the levels of the
	// wrapper's Group may have changed, which keeps the I/O off its fast
	// path until recheck applies them.
	dirStale
	dirClosed
)

// direction holds the limiting of one direction of a rateConn.
type direction struct {
	reg     *connReg
	state   atomic.Uint32
	version atomic.Uint64 // odd while publishing leases and limiter
	// granted is set by the wait of NotifyReadable that found the limiter
	// ready, for the TryRead it announces; see probeRead.
	granted atomic.Pointer[readGrant]
	side    *meterSide // the Meter's count of the direction, and leases' end
	sw      Switch     // the limiter, replaced by apply
	lim     target     // sw, prepared for charging
	cancel  waitCancel // ended by Close and the deadlines
	timer   waitTimer  // reused by the waits of every Rate it charges
	// A limited stream serializes underlying writes. A rate-only stream
	// may keep the turn between chunks, since its waits call no user limiter.
	writing chan struct{}
	leases  *leaseSet // in the Meter
	// conn is the wrapper, while it is opened in a Group, for load to
	// look whether the Group's levels changed; nil otherwise.
	conn *rateConn
	mu   *sync.Mutex // the wrapper's
	// src is the Limiter apply was given; charged lists the Budgets taken
	// out of leasing because a step's Limit applies. Under mu.
	src     Limiter
	charged []*Budget
}

func (d *direction) init(s *rateConn, side *meterSide, leases *leaseSet) {
	d.reg = s.reg
	d.side, d.leases, d.mu = side, leases, &s.mu
	if s.reg.group != nil {
		d.conn = s
	}
	d.lim.init(&d.sw)
	d.cancel.init()
}

// SetLimiters replaces the Limiters of the wrapper's reads and writes, as
// WithLimiters set them, from the next read or write; a wait in progress
// ends and starts over on the new ones, and nil leaves a direction
// unlimited. A Group's levels still apply on top.
func (s *rateConn) SetLimiters(read, write Limiter) {
	s.mu.Lock()
	s.own = [2]Limiter{read, write}
	s.applyLocked()
	s.mu.Unlock()
	s.read.leases.dispatch(nil)
	s.write.leases.dispatch(nil)
	s.read.kickNotes()
}

// load returns d's state, with dirStale added while the levels of the
// wrapper's Group may have changed since they were applied.
func (d *direction) load() uint32 {
	st := d.state.Load()
	if s := d.conn; s != nil && s.stale() {
		st |= dirStale
	}
	return st
}

func (s *rateConn) stale() bool { return s.tree.Load().stale() }

// refresh applies the levels of s's Group, if its tree changed since it
// last looked.
func (s *rateConn) refresh(ns *stepNotices) {
	if !s.stale() {
		return
	}
	defer s.read.leases.dispatch(ns)
	defer s.write.leases.dispatch(ns)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watchLocked()
}

// watchLocked applies the levels of s's Group as they are now, and watches
// the version of its tree for changes. A change after it loads the version
// changes it again, so that the next read or write looks once more. s.mu
// must be held.
func (s *rateConn) watchLocked() {
	v := s.reg.group.versionedLevels()
	if v.levels != s.levels {
		s.levels = v.levels
		s.applyLocked()
	}
	s.tree.Store(v)
}

// Meter returns the Meter of the wrapper's bytes.
func (s *rateConn) Meter() *Meter { return s.meter }

// applyLocked gives each direction its Limiter: its own, within those of
// its Group's levels. s.mu must be held.
func (s *rateConn) applyLocked() {
	read, write := s.own[0], s.own[1]
	if lv := s.levels; lv != nil {
		read = NewHierarchy(append([]Limiter{read}, lv.own[0]...)...)
		write = NewHierarchy(append([]Limiter{write}, lv.own[1]...)...)
	}
	r, w := s.read.apply(read), s.write.apply(write)
	if r || w {
		s.settleWhenDroppedLocked()
	}
}

// settleWhenDroppedLocked makes sure that s, if dropped without Close, is
// settled once collected, so that its Counters, Budgets and Group do not
// keep it, nor its leases. A wrapper with none of them needs nothing
// settled, and costs the runtime no cleanup. s.mu must be held.
func (s *rateConn) settleWhenDroppedLocked() {
	if !s.settles && !s.reg.done.Load() {
		s.settles = true
		s.cleanup = runtime.AddCleanup(s, (*connReg).retire, s.reg)
	}
}

// apply makes l the direction's Limiter. The Budgets among its levels lease
// bytes to the direction rather than being charged each read and write;
// the other levels, and the Budgets in charged, are charged as a
// hierarchy. It reports whether the direction has leases, which the
// wrapper must settle even when dropped. The wrapper's mu must be held.
func (d *direction) apply(l Limiter) (leased bool) {
	if d.state.Load()&dirClosed != 0 {
		return false
	}
	d.version.Add(1)
	defer d.version.Add(1)
	if classify(l).kind == kindOther || l != d.src {
		d.charged = nil
	}
	d.src = l
	var lease []*Budget
	rest := &hierarchy{}
	for _, lv := range flatten(l) {
		if lv.kind == kindBudget && !containsBudget(d.charged, lv.l.(*Budget)) {
			lease = append(lease, lv.l.(*Budget))
			continue
		}
		rest.add(lv.l)
	}
	d.leases.set(lease, d.charged)
	lim := Limiter(nil)
	switch len(rest.lv) + len(rest.views) {
	case 0:
	case 1:
		lim = NewHierarchy(rest.levelLimiters()...)
	default:
		rest.prepareBuffers()
		lim = rest
	}
	var st uint32
	if len(lease) > 0 {
		st |= dirLeased
	}
	if lim != nil {
		// The limiter before the state, so that no I/O sees the state
		// without it; without one, the state first.
		d.sw.swap(lim)
		d.state.Store(st | dirLimited)
		return len(lease)+len(d.charged) > 0
	}
	d.state.Store(st)
	if d.sw.state().t.limiter() != nil {
		d.sw.swap(nil) // a wait in progress passes at once
	}
	return len(lease)+len(d.charged) > 0
}

// charge takes b out of the direction's leases, to charge it at every read
// and write, as a Limiter, while a step's Limit applies.
func (d *direction) charge(b *Budget, ns *stepNotices) {
	defer d.leases.dispatch(ns)
	d.mu.Lock()
	defer d.mu.Unlock()
	if slices.ContainsFunc(flatten(d.src), func(l level) bool { return l.kind == kindBudget && l.l == b }) && !containsBudget(d.charged, b) {
		d.charged = append(d.charged, b)
		d.apply(d.src)
	}
}

// recheck applies the levels of the wrapper's Group if they changed, and
// gives the Budgets that the direction charges as Limiters back to its
// leases once one of them changed, such as by a Reset that left the step
// whose Limit applied: the next lease finds out whether they may lease
// again.
func (d *direction) recheck(ns *stepNotices) {
	if d.conn != nil {
		d.conn.refresh(ns)
	}
	if !d.leases.recheck.Load() || !d.leases.recheck.Swap(false) {
		return
	}
	defer d.leases.dispatch(ns)
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.charged) > 0 {
		d.charged = nil
		d.apply(d.src)
	}
}

func containsBudget(bs []*Budget, b *Budget) bool {
	return slices.Contains(bs, b)
}

// flatten returns the levels of l, those of a hierarchy one by one.
func flatten(l Limiter) []level {
	lv := classify(l)
	switch lv.kind {
	case kindNone:
		return nil
	case kindHierarchy:
		h := lv.l.(*hierarchy)
		out := make([]level, 0, len(h.lv)+len(h.views))
		out = append(out, h.lv...)
		return append(out, h.views...)
	default:
		return []level{lv}
	}
}

// levelLimiters returns the Limiters of h's levels.
func (h *hierarchy) levelLimiters() []Limiter {
	out := make([]Limiter, 0, len(h.lv)+len(h.views))
	for _, x := range h.lv {
		out = append(out, x.l)
	}
	for _, x := range h.views {
		out = append(out, x.l)
	}
	return out
}

// Registered I/O pins its registration until the result has been accounted
// for. Close retires the registration after interrupting the underlying I/O;
// the last operation releases it, including when Close was called reentrantly.
const retired = int64(1) << 62

// begin pins operations that can acquire leases. A plain operation needs
// only its state load and the completion add to its own direction.
func (d *direction) begin() (uint32, bool) {
	st := d.load()
	if st&dirClosed != 0 {
		return dirClosed, false
	}
	if st == 0 {
		return st, false
	}
	if !d.reg.enter() {
		return dirClosed, false
	}
	return st, true
}
func (r *connReg) enter() bool {
	if r.active.Add(1) < retired {
		return true
	}
	r.leave()
	return false
}
func (r *connReg) leave() {
	if r.active.Add(-1) == retired {
		r.finish()
	}
}
func (r *connReg) retire() {
	if r.active.Or(retired) == 0 {
		r.finish()
	}
}

// finish settles the leases, takes the Meter out of the Counters and the
// wrapper out of its Group and gives back the Group's slot, once: when the
// wrapper is closed, or collected without being closed.
func (r *connReg) finish() {
	if !r.done.CompareAndSwap(false, true) {
		return
	}
	g := r.group
	m := r.meter
	m.accounts.Lock()
	m.read.retire()
	m.written.retire()
	tot := m.totals()
	for _, c := range r.counters {
		r.detach(&c.tally, tot)
	}
	if g != nil {
		r.detach(&g.node().sum, tot)
	}
	m.accounts.Unlock()
	for i := range r.meter.leases {
		r.meter.leases[i].close()
	}
	if g != nil {
		g.Release()
	}
}

// detach remembers which registrations covered the operation at Close.
func (r *connReg) detach(t *tally, tot [2]int64) {
	if t.containsMeter(r.meter) && !slices.Contains(r.late, t) {
		r.late = append(r.late, t)
	}
	t.detach(r.meter, tot)
}

// countLate posts an uncharged operation that was inside the underlying
// I/O at Close. An independently attached Counter still reads the Meter.
func (r *connReg) countLate(side *meterSide, n int64) {
	m := r.meter
	if m.node != nil {
		cycleMu.Lock()
		defer cycleMu.Unlock()
	}
	m.accounts.Lock()
	defer m.accounts.Unlock()
	side.final.Add(n)
	for _, t := range r.late {
		// detach records only non-nil addresses of counter and group tallies.
		//goland:noinspection GoMaybeNil
		if m.node != nil && t != &m.node.sum && t.countsAbove(m.node) {
			continue // the late addition to the group already reaches this counter
		}
		if !t.containsMeter(m) {
			if side == &m.read {
				t.add(n, 0)
			} else {
				t.add(0, n)
			}
		}
	}
}

// lockWrite waits for d's turn to write, or until Close or the deadline
// ends d's waits, which also ends the wait of the Write holding the turn.
func (d *direction) lockWrite() error {
	select {
	case d.writing <- struct{}{}:
		return nil
	default:
	}
	g := d.cancel.current()
	select {
	case d.writing <- struct{}{}:
		return nil
	case <-g.Done():
		return g.cause()
	}
}

func (d *direction) unlockWrite() { <-d.writing }

// grantWrite charges d's limiter for the next part of a write of size bytes
// and waits until it may be sent. It returns how many bytes it charged,
// which rc records for a refund on error: the full size when whole, as for a
// datagram, and otherwise the grant of every level.
func (d *direction) grantWrite(st *switchState, size int64, whole bool, rc *receipt) (int64, error) {
	g := d.cancel.current()
	rc.reset()
	rc.held = true
	var n int64
	var err error
	if r := st.t.one[0].rate; r != nil {
		n, err = r.grant(g, &d.timer, size, whole, rc, st.changed.channel())
	} else {
		rc.useBuffer(&d.sw.buffers)
		n, err = waitOnParent(g, st.t.one[:], &d.timer, size, cutOf(whole), rc, st.changed)
	}
	return n, g.causeOf(err)
}

// normalizeWrite clamps the underlying result and returns the bytes sent and
// the error that ends the write, io.ErrShortWrite for a short one that has
// none. A writer that reports m < 0, or more than it was given, is taken to
// have sent none, or the grant.
func normalizeWrite(size int64, m int, err error) (int, error) {
	m = min(max(m, 0), int(size))
	if int64(m) < size {
		if err == nil {
			err = io.ErrShortWrite
		}
	}
	return m, err
}

// awaitRead waits until d's limiter may let a read through and returns how
// many of size bytes the read may take: all of them when whole, as for a
// datagram, and otherwise the grant of every level. It charges nothing, so a
// reader blocked in the wrapped connection holds no share of a limit;
// The read admission charges what arrives to its original accounts.
func (d *direction) awaitRead(st *switchState, size int64, whole bool) (int64, error) {
	g := d.cancel.current()
	var n int64
	var err error
	if r := st.t.one[0].rate; r != nil {
		n, err = r.ready(g, &d.timer, size, whole, st.changed.channel())
	} else {
		n, err = readyOnParent(g, st.t.one[:], &d.timer, size, whole, st.changed, false)
	}
	return n, g.causeOf(err)
}

// allow returns how many of size bytes d's leases let pass now, all of
// them when whole, leasing more where needed: up to minLease ahead, so that
// a small credit left does not split the I/O, and at least one byte. With
// rv, as for a write, it counts them at once and records them in rv, so
// that neither another write nor a Budget taking back unused bytes can take
// them; sentReserved corrects the count by what was not sent. With a step's
// Limit applying to a Budget, it moves the Budget to d's limiter and
// returns errRecheck.
func (d *direction) allow(size int64, whole bool, rv *reservation, ns *stepNotices) (int64, error) {
	need, want := int64(1), min(size, minLease)
	if whole {
		need, want = size, size
	}
	for {
		if d.state.Load()&dirClosed != 0 {
			return 0, net.ErrClosed
		}
		snapshot := d.leases.credits.Load()
		if snapshot == nil || len(*snapshot) == 0 {
			return 0, errRecheck
		}
		if rv != nil {
			if rv.take(snapshot, size, want) {
				return rv.n, nil
			}
		} else if n := snapshot.available(size); n >= want {
			return n, nil
		}
		for _, c := range *snapshot {
			err := c.refill(want, need)
			if errors.Is(err, ErrWouldWait) {
				d.charge(c.b, ns)
				return 0, errRecheck
			}
			if err != nil {
				return 0, err
			}
		}
		want = need
	}
}

func (credits *leaseCredits) available(n int64) int64 {
	for _, c := range *credits {
		n = min(n, c.left.Load())
	}
	return n
}

// checkReadLease makes sure d's leases cover at least one byte before a
// datagram read or a readiness notification. A Budget whose step has a
// Limit or Pause moves to d's limiter.
func (d *direction) checkReadLease() error {
	for {
		d.recheck(nil)
		if d.state.Load()&dirClosed != 0 {
			return net.ErrClosed
		}
		if d.state.Load()&dirLeased == 0 {
			return nil
		}
		_, err := d.allow(1, false, nil, nil)
		if !errors.Is(err, errRecheck) {
			return err
		}
	}
}

// errRecheck makes an I/O load its direction's state again.
var errRecheck = errors.New("byterate: direction changed")

// count adds n bytes, if positive, to d's Meter.
func (d *direction) count(n int64) {
	if n <= 0 {
		return
	}
	raw := d.side.raw.Add(uint64(n) << 1)
	if raw&1 != 0 {
		d.reg.countLate(d.side, n)
	} else if raw>>1 < uint64(n) {
		d.side.high.Add(minI64)
	}
}

// reservation binds the write to exactly the budget periods it debited.
type reservation struct {
	n       int64
	credits leaseCredits
}

func (rv *reservation) take(snapshot *leaseCredits, size, want int64) bool {
	if snapshot == nil || len(*snapshot) == 0 {
		return false
	}
	credits := *snapshot
	for _, c := range credits {
		if c == nil {
			return false
		}
		size = min(size, c.left.Load())
		if size < want {
			return false
		}
	}
	for i, c := range credits {
		for {
			left := c.left.Load()
			if left < size {
				for _, prior := range credits[:i] {
					prior.per.sub(size)
				}
				return false
			}
			if c.left.CompareAndSwap(left, left-size) {
				break
			}
		}
	}
	rv.n, rv.credits = size, credits
	return true
}

func (d *direction) sentReserved(rv reservation, m int64) {
	for _, c := range rv.credits {
		if back := rv.n - m; back > 0 {
			c.per.sub(back)
		}
		if m > 0 {
			c.per.confirm(m)
		}
	}
	d.count(m)
	for _, c := range rv.credits {
		if m > 0 && c.b.onStep.Load() != nil {
			c.b.report()
		}
	}
}

// A read retains both the admitted lease accounts and the limiter while
// inside the underlying reader. Concurrent readers may use the last credit
// together, so account for the actual excess in the same period.
type readAdmission struct {
	credits *leaseCredits
	target  *switchState
	size    int64
}

func (a readAdmission) finish(d *direction, n int64, err error) error {
	d.count(n)
	if n <= 0 {
		return err
	}
	if a.credits != nil {
		for _, c := range *a.credits {
			for {
				left := c.left.Load()
				covered := min(n, max(0, left))
				if covered == 0 || c.left.CompareAndSwap(left, left-covered) {
					if covered < n {
						c.per.add(n - covered)
					}
					c.per.confirm(n)
					break
				}
			}
		}
		for _, c := range *a.credits {
			if c.b.onStep.Load() != nil {
				c.b.report()
			}
		}
	}
	if a.target != nil {
		if cerr := a.target.t.chargeFlow(n, &d.timer); err == nil {
			return cerr
		}
	}
	return err
}

func (d *direction) prepareRead(size int64, whole, probe, drop bool) (readAdmission, error) {
	for {
		d.recheck(nil)
		version := d.version.Load()
		if version&1 != 0 {
			continue
		}
		st := d.state.Load()
		if st&dirClosed != 0 {
			return readAdmission{}, net.ErrClosed
		}
		a := readAdmission{size: size}
		var err error
		if st&dirLeased != 0 {
			a.credits = d.leases.credits.Load()
			var allowed int64
			allowed, err = d.allow(size, false, nil, nil)
			if !whole {
				a.size = allowed
			}
		}
		if st&dirLimited != 0 && err == nil {
			a.target = d.sw.state()
			switch {
			case drop:
				if g := d.cancel.current(); g.ended() {
					err = g.cause()
				}
			case probe:
				a.size, err = d.probeRead(a.size, whole)
			default:
				a.size, err = d.awaitRead(a.target, a.size, whole)
			}
		}
		if version == d.version.Load() && !errors.Is(err, errRecheck) && !errors.Is(err, errSwitched) && (a.credits == nil || a.credits == d.leases.credits.Load()) {
			return a, err
		}
	}
}

func (s *rateConn) Read(b []byte) (int, error) {
	if s == nil || s.r == nil {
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
		n, err := s.r.Read(b)
		d.count(int64(n))
		return n, err
	}
	return s.readSlow(b, nil)
}

// readSlow is Read through d's leases and limiter. With u it uses TryRead
// for the underlying I/O and returns ErrWouldBlock if the limiter would
// make a read wait.
func (s *rateConn) readSlow(b []byte, u readNotifier) (int, error) {
	n, _, err := s.readMessage(b, u, nil)
	return n, err
}

func (s *rateConn) Write(b []byte) (int, error) {
	if s == nil || s.w == nil {
		return 0, ErrNilConn
	}
	d := &s.write
	st, pinned := d.begin()
	if pinned {
		defer d.reg.leave()
	}
	if st&dirClosed != 0 {
		return 0, net.ErrClosed
	}
	if st == 0 || len(b) == 0 {
		n, err := s.w.Write(b)
		n, err = normalizeWrite(int64(len(b)), n, err)
		d.count(int64(n))
		return n, err
	}
	if st == dirLeased {
		var rv reservation
		if rv.take(d.leases.credits.Load(), int64(len(b)), int64(len(b))) {
			n, err := s.w.Write(b)
			n, err = normalizeWrite(rv.n, n, err)
			d.sentReserved(rv, int64(n))
			return n, err
		}
	}

	if s.datagram {
		return s.writeDatagram(b, nil, nil)
	}
	return s.writeSlow(b)
}

// writeGrant is one chunk's two receipts and the stream's write turn.
// A limited stream keeps its turn across successive grants.
type writeGrant struct {
	notices         stepNotices
	rc              receipt
	rv              reservation
	size            int64
	limited, locked bool
	keepTurn        bool
}

func (g *writeGrant) unlock(d *direction) {
	g.rc.extra.release()
	g.releaseTurn(d)
	g.notices.dispatch()
}
func (g *writeGrant) releaseTurn(d *direction) {
	if g.locked {
		d.unlockWrite()
		g.locked = false
	}
}
func (g *writeGrant) acquire(d *direction, size int64, whole, drop bool) error {
	for {
		d.recheck(&g.notices)
		if g.notices.first.f != nil {
			g.unlock(d)
			continue
		}
		version := d.version.Load()
		if version&1 != 0 {
			continue
		}
		target := d.sw.state()
		st := d.state.Load()
		g.keepTurn = !whole && st == dirLimited && target.t.fixed.lv != nil && !target.t.fixed.others
		if !g.keepTurn {
			g.releaseTurn(d)
		}
		if st&dirClosed != 0 {
			return net.ErrClosed
		}
		g.rv = reservation{}
		g.size = size
		g.limited = st&dirLimited != 0
		var err error
		if st&dirLeased != 0 {
			g.size, err = d.allow(size, whole, &g.rv, &g.notices)
			if errors.Is(err, errRecheck) {
				continue
			}
			if err != nil {
				return err
			}
		}
		if !g.limited {
			if version != d.version.Load() {
				d.sentReserved(g.rv, 0)
				continue
			}
			return nil
		}
		if g.keepTurn && !g.locked {
			if err = d.lockWrite(); err != nil {
				d.sentReserved(g.rv, 0)
				return err
			}
			g.locked = true
		}
		if drop {
			if gen := d.cancel.current(); gen.ended() {
				err = gen.cause()
			} else {
				g.rc.held = true
				err = d.admit(g.size, &g.rc)
			}
		} else {
			g.size, err = d.grantWrite(target, g.size, whole, &g.rc)
		}
		if !whole && !g.locked && err == nil {
			err = d.lockWrite()
			g.locked = err == nil
		}
		if version != d.version.Load() || errors.Is(err, errSwitched) {
			g.releaseTurn(d)
			g.rc.refund(g.size)
			d.sentReserved(g.rv, 0)
			continue
		}
		if err != nil {
			g.rc.refund(g.size)
			d.sentReserved(g.rv, 0)
		}
		return err
	}
}
func (g *writeGrant) settle(d *direction, n int64) {
	if !g.keepTurn {
		g.releaseTurn(d)
	}
	if g.limited {
		g.rc.settle(g.size, n, &g.notices)
	}
	d.sentReserved(g.rv, n)
	if g.notices.first.f != nil {
		g.releaseTurn(d)
		g.notices.dispatch()
	}
}

// writeSlow is a stream Write through d's leases and limiter.
func (s *rateConn) writeSlow(b []byte) (int, error) {
	var g writeGrant
	d := &s.write
	defer g.unlock(d)
	n := 0
	for n < len(b) {
		if err := g.acquire(d, int64(len(b)-n), false, false); err != nil {
			return n, err
		}
		m, err := s.w.Write(b[n : n+int(g.size)])
		m, err = normalizeWrite(g.size, m, err)
		g.settle(d, int64(m))
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// copyChunk is the most that ReadFrom and WriteTo pass to the zero-copy
// path of the wrapped connection at once: a limit or lease is checked again
// after every chunk, so a change of limit applies within one, and a
// limited direction charges a chunk before the copy, refunding what does
// not arrive.
const copyChunk = 256 << 10

// copyState checks each chunk and keeps the registration once a chunk
// first needs leases or a limiter.
func (d *direction) copyState(pinned *bool) uint32 {
	if *pinned {
		return d.load()
	}
	st, held := d.begin()
	*pinned = held
	return st
}

// ReadFrom copies r to the wrapped writer until EOF, as io.Copy does. When
// the writer is a supported file or socket and r is a file or, where the system
// splices them, a socket, the copy goes to that ReadFrom in chunks, each an
// io.LimitedReader of r within the limit and leases, so that it keeps a
// zero-copy path; otherwise it goes through Write. Datagram wrappers return
// errors.ErrUnsupported because byte streams carry no message boundaries.
func (s *rateConn) ReadFrom(r io.Reader) (int64, error) {
	if s == nil || s.w == nil {
		return 0, ErrNilConn
	}
	d := &s.write
	if d.load()&dirClosed != 0 {
		return 0, net.ErrClosed
	}
	lr, outer := r.(*io.LimitedReader)
	src := r
	if outer {
		src = lr.R // one level, as the zero-copy paths unwrap it
	}
	if s.datagram {
		return 0, errors.ErrUnsupported
	}
	rf := copyEndpoint(s.w, src)
	if rf == nil {
		return copyPooled(writerOnly{s}, r)
	}
	var g writeGrant
	defer g.unlock(d)
	chunk := &io.LimitedReader{R: src}
	var n int64
	var pinned bool
	defer func() {
		if pinned {
			d.reg.leave()
		}
	}()
	for {
		st := d.copyState(&pinned)
		if st&dirClosed != 0 {
			return n, net.ErrClosed
		}
		size := int64(copyChunk)
		if outer {
			if lr.N <= 0 {
				return n, nil
			}
			size = min(size, lr.N)
		}
		if st != 0 {
			if err := g.acquire(d, size, false, false); err != nil {
				return n, err
			}
			size = g.size
		}
		chunk.N = size
		m, err := rf.ReadFrom(chunk)
		consumed := size - chunk.N
		m = min(max(m, 0), consumed)
		if err == nil && m < consumed {
			err = io.ErrShortWrite
		}
		if st != 0 {
			g.settle(d, m)
		} else {
			d.count(m)
		}
		n += m
		if outer {
			lr.N -= consumed
		}
		if err != nil || m < size {
			return n, err // short without an error at the end of r
		}
	}
}

// WriteTo copies the wrapped reader to w until EOF, as io.Copy does. When w
// has a ReadFrom of its own and is a socket, a file or a writer of this
// package, and the reader is a socket that the system splices, the copy
// goes to that ReadFrom in chunks, each an io.LimitedReader of the reader
// within the limit and leases, so that it keeps a zero-copy path; otherwise
// it goes through Read. Datagram wrappers return errors.ErrUnsupported.
func (s *rateConn) WriteTo(w io.Writer) (int64, error) {
	if s == nil || s.r == nil {
		return 0, ErrNilConn
	}
	d := &s.read
	if d.load()&dirClosed != 0 {
		return 0, net.ErrClosed
	}
	if s.datagram {
		return 0, errors.ErrUnsupported
	}
	rf := copyEndpoint(w, s.r)
	if rf == nil {
		return copyPooled(w, readerOnly{s})
	}
	chunk := &io.LimitedReader{R: s.r}
	var n int64
	var pinned bool
	defer func() {
		if pinned {
			d.reg.leave()
		}
	}()
	for {
		st := d.copyState(&pinned)
		if st&dirClosed != 0 {
			return n, net.ErrClosed
		}
		a := readAdmission{size: copyChunk}
		var err error
		if st != 0 {
			a, err = d.prepareRead(copyChunk, false, false, false)
			if err != nil {
				return n, err
			}
		}
		size := a.size
		chunk.N = size
		m, err := rf.ReadFrom(chunk)
		consumed := size - chunk.N
		m = min(max(m, 0), consumed)
		err = a.finish(d, consumed, err)
		n += m
		if err != nil || m < size {
			return n, err
		}
	}
}

// writerOnly and readerOnly hide the ReadFrom and WriteTo of a wrapper from
// io.Copy, which would call them again.
type (
	writerOnly struct{ io.Writer }
	readerOnly struct{ io.Reader }
)

// copyEndpoint is the common trust boundary for both directions: only a
// known implementation gets the LimitedReader with its unwrapped source.
func copyEndpoint(w io.Writer, r io.Reader) io.ReaderFrom {
	switch r.(type) {
	case *os.File:
	case *net.TCPConn, *net.UnixConn:
		if !spliceSockets {
			return nil
		}
	default:
		return nil
	}
	sink := zeroCopySink(w)
	if sink == nil {
		return nil
	}
	if f, ok := sink.(*os.File); ok && !fileZeroCopy(f, r) {
		return nil
	}
	rf, _ := w.(io.ReaderFrom)
	return rf
}

// zeroCopySink returns the descriptor writer that w ends in, if w may copy
// without passing the bytes through user space: w has a file descriptor, or
// it is a stream writer of this package whose ReadFrom passes chunks on to
// such a writer. It returns nil otherwise.
func zeroCopySink(w io.Writer) io.Writer {
	var s *rateConn
	switch t := w.(type) {
	case *Conn:
		s = &t.rateConn
	case *Stream:
		s = &t.rateConn
	case *net.TCPConn, *net.UnixConn, *os.File:
		return w
	default:
		return nil
	}
	if _, ok := s.w.(io.ReaderFrom); !ok || s.datagram {
		return nil
	}
	return zeroCopySink(s.w)
}

// fileZeroCopy reports whether the kernel can copy src into the file dst.
// Otherwise (*os.File).ReadFrom falls back to io.Copy, which allocates a
// 32 KiB buffer per chunk; copyPooled does the same copy without that.
//
// Assumptions, from the os package's zero_copy_*.go as of Go 1.26: a socket
// source reaches here only where spliceSockets holds, and splice(2) takes
// it into any file. A file source is copied in the kernel only by
// copy_file_range(2) (Linux, FreeBSD) or sendfile(3EXT) (Solaris), between
// regular files. Should a destination still fall back, the copy stays
// correct and only allocates as before.
func fileZeroCopy(dst *os.File, src io.Reader) bool {
	sf, ok := src.(*os.File)
	if !ok {
		return true
	}
	switch runtime.GOOS {
	case "linux", "android", "freebsd", "solaris", "illumos":
	default:
		return false
	}
	return regularFile(dst) && regularFile(sf)
}

func regularFile(f *os.File) bool {
	fi, err := f.Stat()
	return err == nil && fi.Mode().IsRegular()
}

// copyBufferSize is io.Copy's buffer size.
const copyBufferSize = 32 << 10

var copyBuffers = sync.Pool{New: func() any { b := make([]byte, copyBufferSize); return &b }}

// copyPooled is io.Copy with a pooled buffer for the case in which neither
// side has a zero-copy path of its own.
func copyPooled(w io.Writer, r io.Reader) (int64, error) {
	if f, ok := r.(*os.File); ok {
		// Its WriteTo reaches the kernel only for socket destinations, and
		// w is not one here, so hide it rather than let it allocate.
		r = readerOnly{f}
	}
	bp, _ := copyBuffers.Get().(*[]byte)
	defer copyBuffers.Put(bp)
	return io.CopyBuffer(w, r, *bp)
}

// CloseRead shuts down the reading side of the wrapped connection, as
// *net.TCPConn does, or returns an error matching errors.ErrUnsupported when
// it cannot. On success, it ends any pending read limiter wait with net.ErrClosed.
func (s *rateConn) CloseRead() error {
	if s == nil || s.c == nil {
		return ErrNilConn
	}
	cr, ok := s.c.(interface{ CloseRead() error })
	if !ok {
		return errCloseReadUnsupported
	}
	return s.read.finishClose(cr.CloseRead())
}

// CloseWrite shuts down the writing side of the wrapped connection, as
// *net.TCPConn and *tls.Conn do, or returns an error matching
// errors.ErrUnsupported when it cannot. On success, it ends any pending write
// limiter wait with net.ErrClosed and refunds the unsent bytes.
func (s *rateConn) CloseWrite() error {
	if s == nil || s.c == nil {
		return ErrNilConn
	}
	cw, ok := s.c.(interface{ CloseWrite() error })
	if !ok {
		return errCloseWriteUnsupported
	}
	return s.write.finishClose(cw.CloseWrite())
}

// finishClose stops further I/O and wakes waiters after a successful half-close.
func (d *direction) finishClose(err error) error {
	if err == nil {
		d.mu.Lock()
		d.state.Or(dirClosed)
		d.mu.Unlock()
		d.endWaits()
	}
	return err
}

// endWaits cancels this direction before retiring its private configuration,
// so waiters see the close error and shared limiters release its subscriptions.
func (d *direction) endWaits() {
	d.cancel.close()
	if st := d.sw.st.Load(); st != nil {
		st.changed.close()
	}
}

// Close ends new I/O and limiter waits with net.ErrClosed and closes the
// underlying object if it supports Close. Once all registered operations
// have accounted for their results, the wrapper settles its leases, detaches
// its Meter from its Counters and releases its Group slot.
func (s *rateConn) Close() error {
	if s == nil || s.r == nil && s.w == nil && s.c == nil {
		return ErrNilConn
	}
	s.mu.Lock()
	s.read.state.Or(dirClosed)
	s.write.state.Or(dirClosed)
	s.mu.Unlock()
	s.read.endWaits()
	s.write.endWaits()
	var err error
	if s.c != nil {
		err = s.c.Close()
	}
	s.mu.Lock()
	cleanup := s.cleanup
	s.mu.Unlock()
	cleanup.Stop()
	s.reg.retire()
	return err
}

// Stream is the wrapper of an io.Reader, io.Writer or io.ReadWriteCloser,
// made by NewReader, NewWriter and NewStream: a Conn without addresses or
// deadlines.
type Stream struct{ rateConn }

// NewStream wraps rwc as NewConn wraps a connection. Its methods return
// ErrNilConn if rwc is nil.
func NewStream(rwc io.ReadWriteCloser, opts ...Option) *Stream {
	s := &Stream{}
	_ = s.init(rwc, rwc, rwc, withDatagram(mergeOptions(opts), rwc), nil)
	return s
}

// NewReader wraps r for reading alone, as NewStream does; Close closes r if
// it is an io.Closer, and Write returns ErrNilConn.
func NewReader(r io.Reader, opts ...Option) *Stream {
	c, _ := r.(io.Closer)
	s := &Stream{}
	_ = s.init(r, nil, c, withDatagram(mergeOptions(opts), r), nil)
	return s
}

// NewWriter wraps w for writing alone, as NewStream does; Close closes w if
// it is an io.Closer, and Read returns ErrNilConn.
func NewWriter(w io.Writer, opts ...Option) *Stream {
	c, _ := w.(io.Closer)
	s := &Stream{}
	_ = s.init(nil, w, c, withDatagram(mergeOptions(opts), w), nil)
	return s
}

func (s *rateConn) messageMode() bool { return s.datagram }

func withDatagram(o options, c any) options {
	o.datagram = o.datagram || !nilValue(c) && isDatagramConn(c)
	return o
}

// Conn is the wrapper of a net.Conn made by NewConn and Group.Open. It
// reports the wrapped connection's addresses and sets its deadlines.
type Conn struct {
	rateConn
	conn net.Conn
	dl   deadlines
}

// NewConn wraps c so that its bytes are counted in the Meter, and, with
// WithLimiter or WithLimiters, limited. Without a limit, and while none
// applies, reads and writes pass straight through and only count, at the
// cost of an atomic add; SetLimiters adds or changes a limit at any time,
// also for a transfer in progress.
//
// Limited data passes in grants of what the limit lets through at once:
// its credit, up to the limit's burst after an idle period, or without
// credit a quantum of about 20 ms of traffic, no more than the credit at
// its cap. A Write sends its bytes a grant at a time, each charged before
// it goes out, so a large Write neither bursts past the credit nor holds a
// shared limit while other connections wait. A stream limited only by Rates
// serializes its writes. Other limiters allow reentry between grants.
// A Read first waits until the limit has no debt, then
// reads at most a grant and charges what arrived, so a reader in debt
// leaves the data with the sender and one blocked waiting for data holds
// no share of the limit. Readers waiting for the debt of one shared limit
// read together when it is repaid, up to a grant each.
//
// A Budget among the levels leases bytes to the connection instead of being
// charged at each read and write, as Budget.Lease describes, and while a
// step's Limit applies it is charged at every read and write as a Limiter.
// A Write reserves its bytes before it sends them, so writes, also concurrent
// ones, never pass a Budget's Stop; the bytes it does not send, also when a
// change of the Budget takes its lease back meanwhile, are not charged. A Read reads no more than the leases cover and counts what
// arrived, so concurrent Reads, and a Read in progress when its lease is
// taken back, can pass the leases by what each reads, which counts as used.
//
// Close settles the wrapper: it gives back what its leases hold unused and
// takes it out of its Counters and Group. A wrapper dropped without Close
// is settled once the garbage collector finds it, which can be much later,
// so close every wrapper for timely accounting.
//
// The result keeps the zero-copy paths of c: io.Copy to it, through its
// ReadFrom, and from it, through its WriteTo, hands c, and the connection
// or file at the other end, a chunk at a time as an io.LimitedReader, so
// that sendfile and splice still move the data between files and sockets
// where the system has them, counted and within the limit. Copies that
// cannot take such a path go through Read and Write.
//
// Close ends a wait with net.ErrClosed, and CloseRead and CloseWrite do the
// same for their side; they are passed on to c when it has them, so relays
// can half-close through the wrapper, and return an error matching
// errors.ErrUnsupported when it has not. Deadlines set through the result
// bound the waits too; one set on c before wrapping it does not. A wait that
// a deadline ends returns os.ErrDeadlineExceeded, a net.Error whose Timeout
// method reports true. A Write that is ended or fails part way returns the
// bytes it sent and refunds the rest, and one that c reports short without
// an error returns io.ErrShortWrite. A Read ended in its wait returns no
// bytes. Moving a deadline later does not end a wait. Any other error from
// a Limiter is returned as it is.
//
// UDP, IP and Unix datagram sockets, and connections given WithDatagram,
// are never split: each Write is charged and sent whole, and a Read may
// take a whole datagram. WithDrop makes these connections drop datagrams
// that would wait for the limit. For reads that wait for a Limiter other
// than a *Rate, the grant is what its Ready allows. If charging bytes after
// a read fails, Read returns the bytes it read with the limiter's error.
func NewConn(c net.Conn, opts ...Option) *Conn {
	nc, _ := newConn(c, mergeOptions(opts), nil) // no error without a Group
	return nc
}

func newConn(c net.Conn, o options, g *Group) (*Conn, error) {
	if nilValue(c) {
		c = nil
	}
	nc := &Conn{conn: c}
	o = withDatagram(o, c)
	if err := nc.init(c, c, c, o, g); err != nil {
		return nil, err
	}
	return nc, nil
}

// init sets what the wrapper reads from, writes to and closes, which a nil
// interface value leaves out, and its options, within g, whose levels limit
// the wrapper and whose Traffic counts it, unless g is nil.
//
// With g and Counters, it returns ErrCounterOverlap, and leaves the wrapper
// unusable, when a Counter is the Traffic of g or an ancestor, which counts
// the wrapper already. Without g it returns no error.
func (s *rateConn) init(r io.Reader, w io.Writer, c io.Closer, o options, g *Group) error {
	if nilValue(r) {
		r = nil
	}
	if nilValue(w) {
		w = nil
	}
	if nilValue(c) {
		c = nil
	}
	s.r, s.w, s.c = r, w, c
	s.datagram = o.datagram
	s.drop = o.datagram && o.drop
	m := newMeter()
	s.meter = m
	if !s.datagram {
		s.write.writing = make(chan struct{}, 1)
	}
	reg := &connReg{meter: m, counters: o.counters, group: g}
	s.reg = reg
	s.read.init(s, &m.read, &m.leases[0])
	s.write.init(s, &m.written, &m.leases[1])
	// Not yet shared: no lock. The Meter counts nothing yet.
	s.own = [2]Limiter{o.read, o.write}
	if g != nil {
		m.node = g.node()
		if err := attachCounters(m, reg.counters); err != nil {
			return err
		}
		g.attachMeter(m)
		s.settleWhenDroppedLocked()
		s.watchLocked() // applies the levels
		return nil
	}
	for _, c := range reg.counters {
		c.attach(m, [2]int64{})
	}
	if len(reg.counters) > 0 {
		s.settleWhenDroppedLocked()
	}
	s.applyLocked()
	return nil
}

// attachCounters attaches m, of a wrapper opened in a Group, to cs, unless
// one of them counts the Group or an ancestor already. It holds the topology lock across
// the check and attachment so SetTraffic and SetParent cannot introduce
// an overlap between them.
func attachCounters(m *Meter, cs []*Counter) error {
	if len(cs) == 0 {
		return nil
	}
	cycleMu.Lock()
	defer cycleMu.Unlock()
	for _, c := range cs {
		if c.countsAbove(m.node) {
			return ErrCounterOverlap
		}
	}
	for _, c := range cs {
		c.attach(m, [2]int64{})
	}
	return nil
}

// isDatagramConn reports whether c is a socket whose every Read and Write
// carries one datagram.
func isDatagramConn(c any) bool {
	switch v := c.(type) {
	case interface{ messageMode() bool }:
		return v.messageMode()
	case *net.UDPConn, *net.IPConn:
		return true
	case *net.UnixConn:
		if v == nil {
			return false
		}
		addr := v.LocalAddr()
		return addr == nil || addr.Network() != "unix"
	}
	return false
}

// LocalAddr returns the local address of the wrapped connection, or nil
// without one.
func (c *Conn) LocalAddr() net.Addr {
	if c.conn == nil {
		return nil
	}
	return c.conn.LocalAddr()
}

// RemoteAddr returns the remote address of the wrapped connection, or nil
// without one.
func (c *Conn) RemoteAddr() net.Addr {
	if c.conn == nil {
		return nil
	}
	return c.conn.RemoteAddr()
}

// SetDeadline sets the read and write deadlines of the wrapped connection
// and, unless it rejects them, of the waits in the limiters.
func (c *Conn) SetDeadline(t time.Time) error {
	return c.dl.set(c.conn, &c.rateConn, t, true, true)
}

// SetReadDeadline sets the read deadline of the wrapped connection and,
// unless it rejects it, of the waits in the read limiter.
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.dl.set(c.conn, &c.rateConn, t, true, false)
}

// SetWriteDeadline sets the write deadline of the wrapped connection and,
// unless it rejects it, of the waits in the write limiter.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.dl.set(c.conn, &c.rateConn, t, false, true)
}

// PacketConn is the wrapper of a net.PacketConn made by NewPacketConn and
// Group.OpenPacketConn.
type PacketConn struct {
	s  rateConn // holds the directions and Close
	pc net.PacketConn
	dl deadlines
}

// NewPacketConn wraps c so that the datagrams it reads and writes are
// counted in the Meter and, with WithLimiter or WithLimiters, limited, as
// NewConn does for a connection's datagrams: a WriteTo is charged and sent
// whole, and a ReadFrom waits until the limit has no debt, then reads a
// whole datagram and charges it. Without a limit, they pass straight
// through and only count. Close, the deadlines set through the result and
// errors end its waits as they end those of NewConn. A sender that would
// rather drop the datagrams that the limit does not let through at once
// than wait for them passes WithDrop.
func NewPacketConn(c net.PacketConn, opts ...Option) *PacketConn {
	pc, _ := newPacketConn(c, mergeOptions(opts), nil) // no error without a Group
	return pc
}

func newPacketConn(c net.PacketConn, o options, g *Group) (*PacketConn, error) {
	if nilValue(c) {
		c = nil
	}
	pc := &PacketConn{pc: c}
	o.datagram = true
	if err := pc.s.init(nil, nil, c, o, g); err != nil {
		return nil, err
	}
	return pc, nil
}

// SetLimiters replaces the Limiters of the connection's reads and writes,
// as WithLimiters set them, from the next read or write; a wait in progress
// ends and starts over on the new ones, and nil leaves a direction
// unlimited. A Group's levels still apply on top.
func (c *Conn) SetLimiters(read, write Limiter) { c.rateConn.SetLimiters(read, write) }

// SetLimiters replaces the Limiters of reads and writes. See [Conn.SetLimiters].
func (c *PacketConn) SetLimiters(read, write Limiter) { c.s.SetLimiters(read, write) }

// Meter returns the Meter of the datagrams' bytes.
func (c *PacketConn) Meter() *Meter { return c.s.meter }

// admit charges size bytes to d's limiter, recording the charge in rc, if
// it lets them through at once, as TryWait does, and otherwise charges
// nothing and returns ErrWouldWait or the refusal.
func (d *direction) admit(size int64, rc *receipt) error {
	rc.reset()
	return d.lim.tryWait(size, nowNs(), rc)
}

// ReadFrom reads a whole datagram into b, once the read limit has no debt,
// and charges it; with WithDrop, it drops the datagrams that the limit does
// not let through at once and reads the next.
func (c *PacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	if c.pc == nil {
		return 0, nil, ErrNilConn
	}
	d := &c.s.read
	st, pinned := d.begin()
	if pinned {
		defer d.reg.leave()
	}
	if st&dirClosed != 0 {
		return 0, nil, net.ErrClosed
	}
	if st == 0 || len(b) == 0 {
		n, addr, err := c.pc.ReadFrom(b)
		d.count(int64(n))
		return n, addr, err
	}
	return c.s.readMessage(b, nil, c.pc)
}

// readMessage handles stream and whole-message reads, including drop mode.
func (s *rateConn) readMessage(b []byte, u readNotifier, pc net.PacketConn) (int, net.Addr, error) {
	d := &s.read
	var rc receipt
	defer rc.extra.release()
	for {
		a, prepErr := d.prepareRead(int64(len(b)), s.datagram, u != nil, s.drop)
		if prepErr != nil {
			return 0, nil, prepErr
		}
		buf := b[:a.size]
		var n int
		var addr net.Addr
		var err error
		switch {
		case pc != nil:
			n, addr, err = pc.ReadFrom(buf)
		case u != nil:
			n, err = u.TryRead(buf)
		default:
			n, err = s.r.Read(buf)
		}
		if s.drop && a.target != nil && n > 0 {
			rc.reset()
			if aerr := a.target.t.tryWait(int64(n), nowNs(), &rc); aerr != nil {
				if !errors.Is(aerr, ErrWouldWait) {
					return 0, addr, aerr
				}
				if err != nil {
					return 0, addr, err
				}
				continue // dropped, read the next datagram
			}
			a.target = nil
		}
		return n, addr, a.finish(d, int64(n), err)
	}
}

// WriteTo charges the datagram b and sends it whole to addr; with WithDrop,
// it drops one that would wait and reports it sent.
func (c *PacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if c.pc == nil {
		return 0, ErrNilConn
	}
	d := &c.s.write
	st, pinned := d.begin()
	if pinned {
		defer d.reg.leave()
	}
	if st&dirClosed != 0 {
		return 0, net.ErrClosed
	}
	if st == 0 || len(b) == 0 {
		n, err := c.pc.WriteTo(b, addr)
		n, err = normalizeWrite(int64(len(b)), n, err)
		d.count(int64(n))
		return n, err
	}
	return c.s.writeDatagram(b, c.pc, addr)
}

// writeDatagram charges and sends one whole message, to pc for PacketConn
// and to s.w for Write. WithDrop reports success for a dropped datagram.
func (s *rateConn) writeDatagram(b []byte, pc net.PacketConn, addr net.Addr) (int, error) {
	d := &s.write
	size := int64(len(b))
	var g writeGrant
	defer g.unlock(d)
	if err := g.acquire(d, size, true, s.drop); err != nil {
		if s.drop && errors.Is(err, ErrWouldWait) {
			return len(b), nil
		}
		return 0, err
	}
	var m int
	var err error
	if pc != nil {
		m, err = pc.WriteTo(b, addr)
	} else {
		m, err = s.w.Write(b)
	}
	m, err = normalizeWrite(size, m, err)
	g.settle(d, int64(m))
	return m, err
}

// Close closes the wrapped connection and ends c's waits, as Conn's Close
// does.
func (c *PacketConn) Close() error { return c.s.Close() }

// LocalAddr returns the local address of the wrapped connection, or nil
// without one.
func (c *PacketConn) LocalAddr() net.Addr {
	if c.pc == nil {
		return nil
	}
	return c.pc.LocalAddr()
}

// SetDeadline sets the read and write deadlines of the wrapped connection
// and ends c's limit waits at them, as Conn's does.
func (c *PacketConn) SetDeadline(t time.Time) error {
	return c.dl.set(c.pc, &c.s, t, true, true)
}

// SetReadDeadline sets the read deadline, as SetDeadline does for both.
func (c *PacketConn) SetReadDeadline(t time.Time) error {
	return c.dl.set(c.pc, &c.s, t, true, false)
}

// SetWriteDeadline sets the write deadline, as SetDeadline does for both.
func (c *PacketConn) SetWriteDeadline(t time.Time) error {
	return c.dl.set(c.pc, &c.s, t, false, true)
}

// deadliner is a connection with deadlines, a net.Conn or a net.PacketConn.
type deadliner interface {
	SetDeadline(t time.Time) error
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
}

// A successful newer setter wins each direction. If an older call returns
// late, reapply the winner to the underlying connection. Setters and their
// notifications can thus reenter either wrapper in a nested connection.
type deadlines struct {
	mu          sync.Mutex
	sequence    atomic.Uint64
	read, write deadlineSetting
}
type deadlineSetting struct {
	seq uint64
	at  time.Time
}

func (dl *deadlines) set(c deadliner, s *rateConn, t time.Time, read, write bool) error {
	if c == nil {
		return ErrNilConn
	}
	next := deadlineSetting{seq: dl.sequence.Add(1), at: t}
	var err error
	switch {
	case read && write:
		err = c.SetDeadline(t)
	case read:
		err = c.SetReadDeadline(t)
	default:
		err = c.SetWriteDeadline(t)
	}
	if !limitsWaits(err) {
		return err
	}
	var rg, wg *waitGen
	dl.mu.Lock()
	if read {
		rg = dl.read.accept(next, &s.read.cancel)
	}
	if write {
		wg = dl.write.accept(next, &s.write.cancel)
	}
	rd, wd := dl.read, dl.write
	dl.mu.Unlock()
	if read && rd.seq > next.seq {
		if e := dl.repair(&dl.read, rd, c.SetReadDeadline); err == nil {
			err = e
		}
	}
	if write && wd.seq > next.seq {
		if e := dl.repair(&dl.write, wd, c.SetWriteDeadline); err == nil {
			err = e
		}
	}
	if rg != nil {
		rg.endNotes()
	}
	if wg != nil {
		wg.endNotes()
	}
	return err
}

func (current *deadlineSetting) accept(next deadlineSetting, w *waitCancel) *waitGen {
	if next.seq <= current.seq {
		return nil
	}
	*current = next
	return w.setDeadlineLocked(next.at)
}

// repair replays the latest successful setter after an older underlying
// call finished late. A further setter may run during the replay.
func (dl *deadlines) repair(current *deadlineSetting, next deadlineSetting, set func(time.Time) error) error {
	for {
		if err := set(next.at); !limitsWaits(err) {
			return err
		}
		dl.mu.Lock()
		latest := *current
		dl.mu.Unlock()
		if latest.seq == next.seq {
			return nil
		}
		next = latest
	}
}

// limitsWaits reports whether a deadline that the wrapped connection
// answered with err also bounds the waits in the limiters. A connection
// without deadline support, such as an SSH channel, rejects it, and I/O on
// it must not time out only when throttled; one that is closed, or whose peer
// closed a pipe, rejects it too, but a deadline in the past must still end a
// wait there.
func limitsWaits(err error) bool {
	return err == nil || errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe)
}
