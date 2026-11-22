package byterate

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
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
	ctx         context.Context //nolint:containedctx // WithWait carries it to Open, which uses it once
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
func WithCounter(c *Counter) Option { return Option{counters: []*Counter{c}} }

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
	ctx         context.Context //nolint:containedctx // the merged WithWait, for Open's wait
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
		if x.ctx != nil {
			o.ctx = x.ctx //nolint:fatcontext // the last WithWait replaces the others; nothing is derived
		}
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
	read    meterSide
	written meterSide
	leases  [2]leaseSet // of reads and writes
	node    *groupNode  // of the Group of the wrapper, nil for none
}

// meterSide is the count of one direction of a Meter and the count at which
// the direction's leases run out, maxI64 without any, on a cache line of
// their own.
type meterSide struct {
	total atomic.Int64
	end   atomic.Int64
	_     [(cacheLineSize - unsafe.Sizeof([2]atomic.Int64{})%cacheLineSize) % cacheLineSize]byte
}

// newMeter returns the Meter of a wrapper, without leases.
func newMeter() *Meter {
	m := &Meter{}
	for i, side := range [2]*meterSide{&m.read, &m.written} {
		side.end.Store(maxI64)
		m.leases[i].side = side
	}
	return m
}

// Total returns the bytes read and written so far.
func (m *Meter) Total() (read, written int64) {
	if m == nil {
		return 0, 0
	}
	return m.read.count(), m.written.count()
}

// count returns the bytes of the direction.
func (s *meterSide) count() int64 {
	return s.total.Load()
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
	tree     atomic.Pointer[Group]
	seen     atomic.Uint64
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
)

// direction holds the limiting of one direction of a rateConn.
type direction struct {
	state atomic.Uint32
	// granted is set by the wait of NotifyReadable that found the limiter
	// ready, for the TryRead it announces; see probeRead.
	granted atomic.Bool
	side    *meterSide // the Meter's count of the direction, and leases' end
	sw      Switch     // the limiter, replaced by apply
	lim     target     // sw, prepared for charging
	cancel  waitCancel // ended by Close and the deadlines
	timer   waitTimer  // reused by the waits of every Rate it charges
	// writing holds a token while a limited Write sends its grants, so
	// that the grants of concurrent Writes do not interleave, as the
	// writes of a *net.TCPConn do not. Made for the writes of a stream.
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

// stale reports whether the version of the tree s watches changed since
// s looked at its levels.
func (s *rateConn) stale() bool { return s.seen.Load() != s.tree.Load().ver.Load() }

// refresh applies the levels of s's Group, if its tree changed since it
// last looked.
func (s *rateConn) refresh() {
	if !s.stale() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watchLocked()
}

// watchLocked applies the levels of s's Group as they are now, and watches
// the version of its tree for changes. A change after it loads the version
// changes it again, so that the next read or write looks once more. s.mu
// must be held.
func (s *rateConn) watchLocked() {
	g := s.reg.group
	for {
		r := g.root()
		ver := r.ver.Load()
		lv := g.levels()
		if g.root() != r {
			continue // moved meanwhile: watch the tree it is in now
		}
		if lv != s.levels {
			s.levels = lv
			s.applyLocked()
		}
		s.tree.Store(r)
		s.seen.Store(ver)
		return
	}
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
		s.cleanup = runtime.AddCleanup(s, (*connReg).finish, s.reg)
	}
}

// apply makes l the direction's Limiter. The Budgets among its levels lease
// bytes to the direction rather than being charged each read and write;
// the other levels, and the Budgets in charged, are charged as a
// hierarchy. It reports whether the direction has leases, which the
// wrapper must settle even when dropped. The wrapper's mu must be held.
func (d *direction) apply(l Limiter) (leased bool) {
	if l != d.src {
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
func (d *direction) charge(b *Budget) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !containsBudget(d.charged, b) {
		d.charged = append(d.charged, b)
		d.apply(d.src)
	}
}

// recheck applies the levels of the wrapper's Group if they changed, and
// gives the Budgets that the direction charges as Limiters back to its
// leases once one of them changed, such as by a Reset that left the step
// whose Limit applied: the next lease finds out whether they may lease
// again.
func (d *direction) recheck() {
	if d.conn != nil {
		d.conn.refresh()
	}
	if !d.leases.recheck.Load() || !d.leases.recheck.Swap(false) {
		return
	}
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

// finish settles the leases, takes the Meter out of the Counters and the
// wrapper out of its Group and gives back the Group's slot, once: when the
// wrapper is closed, or collected without being closed.
func (r *connReg) finish() {
	if !r.done.CompareAndSwap(false, true) {
		return
	}
	g := r.group
	tot := r.meter.totals()
	for _, c := range r.counters {
		c.detach(r.meter, tot)
	}
	if g != nil {
		g.node().sum.detach(r.meter, tot)
	}
	for i := range r.meter.leases {
		r.meter.leases[i].close()
	}
	if g != nil {
		g.Release()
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
// which rc records for a refund on error: all of size when whole, as for a
// datagram, and otherwise the grant of every level.
func (d *direction) grantWrite(size int64, whole bool, rc *receipt) (int64, error) {
	// Capture the deadline generation before charging, just as reads do.
	g := d.cancel.current()
	rc.reset()
	// The bytes have not passed yet: settle reports the steps they reach.
	rc.held = true
	for {
		// A single Rate is charged in place; a Set of the Switch ends its
		// wait, which starts over on the new limiter.
		st := d.sw.state()
		r := st.t.one[0].rate
		if r == nil {
			n, err := d.lim.wait(g, &d.timer, size, cutOf(whole), rc)
			return n, g.causeOf(err)
		}
		n, err := r.grant(g, &d.timer, size, whole, rc, st.changed)
		if errors.Is(err, errSwitched) {
			rc.refund(n)
			rc.reset()
			continue
		}
		if err != nil {
			return n, g.cause()
		}
		return n, nil
	}
}

// sent settles a grant of size bytes that rc records, of which a write sent
// m with err: it refunds what was not sent and returns the bytes sent and
// the error that ends the write, io.ErrShortWrite for a short one that has
// none. A writer that reports m < 0, or more than it was given, is taken to
// have sent none, or the grant. A nil rc refunds nothing.
func (rc *receipt) sent(size int64, m int, err error) (int, error) {
	m = min(max(m, 0), int(size))
	if rc != nil {
		rc.settle(size, int64(m))
	}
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
// received charges what arrives.
func (d *direction) awaitRead(size int64, whole bool) (int64, error) {
	g := d.cancel.current()
	for {
		st := d.sw.state()
		r := st.t.one[0].rate
		if r == nil {
			n, err := d.lim.ready(g, &d.timer, size, whole)
			return n, g.causeOf(err)
		}
		n, err := r.ready(g, &d.timer, size, whole, st.changed)
		if errors.Is(err, errSwitched) {
			continue
		}
		if err != nil {
			return 0, g.cause()
		}
		return n, nil
	}
}

// received charges n bytes that a read received with err to d's limiter, as
// debt that the next read waits for, and returns the error that ends the
// read: err, or that of a level that refuses the bytes, such as an
// exhausted Budget. The bytes were received, so the charge stands even if
// Close or a deadline cut a wait short.
func (d *direction) received(n int64, err error) error {
	if n <= 0 {
		return err
	}
	var cerr error
	if r := d.sw.state().t.one[0].rate; r != nil {
		now := nowNs()
		r.reserveAt(n, now)
		if r.fair.Load() {
			d.timer.received(n)
			if d.timer.laneCharge() {
				r.chargeSparse(n, now)
			}
		}
	} else {
		cerr = d.lim.chargeFlow(n, &d.timer)
	}
	if err == nil {
		return cerr
	}
	return err
}

// allow returns how many of size bytes d's leases let pass now, all of
// them when whole, leasing more where needed: up to minLease ahead, so that
// a small credit left does not split the I/O, and at least one byte. With
// rv, as for a write, it counts them at once and records them in rv, so
// that neither another write nor a Budget taking back unused bytes can take
// them; sentReserved corrects the count by what was not sent. With a step's
// Limit applying to a Budget, it moves the Budget to d's limiter and
// returns errRecheck.
func (d *direction) allow(size int64, whole bool, rv *reservation) (int64, error) {
	need, want := int64(1), min(size, minLease)
	if whole {
		need, want = size, size
	}
	for {
		t := d.side.total.Load()
		if credit := d.side.end.Load() - t; credit >= want {
			n := size
			if !whole {
				n = min(size, credit)
			}
			if rv == nil {
				return n, nil
			}
			if !d.side.total.CompareAndSwap(t, t+n) {
				continue
			}
			// Counted, then checked once more, as cut expects: a Budget
			// that took the lease back between the check above and the
			// count did not see the bytes and may have lent them out.
			if t+n <= d.side.end.Load() {
				*rv = reservation{n: n}
				return n, nil
			}
			d.leases.unreserve(n)
			continue
		}
		b, err := d.leases.refill(want, need)
		if err == nil {
			// The leases cover need now, if not want.
			want = need
			continue
		}
		if errors.Is(err, ErrWouldWait) {
			d.charge(b)
			return 0, errRecheck
		}
		return 0, err
	}
}

// checkReadLease makes sure d's leases cover at least one byte before a
// datagram read or a readiness notification. A Budget whose step has a
// Limit or Pause moves to d's limiter.
func (d *direction) checkReadLease() error {
	for {
		d.recheck()
		if d.state.Load()&dirLeased == 0 {
			return nil
		}
		_, err := d.allow(1, false, nil)
		if !errors.Is(err, errRecheck) {
			return err
		}
	}
}

// errRecheck makes an I/O load its direction's state again.
var errRecheck = errors.New("byterate: direction changed")

// count adds n bytes, if positive, to d's Meter.
func (d *direction) count(n int64) {
	if n > 0 {
		d.side.total.Add(n)
	}
}

// reservation is what allow counted ahead of a write: n bytes.
type reservation struct{ n int64 }

// sentReserved corrects d's Meter for a write of which rv reserved bytes
// and m were sent, and with none reserved counts m.
func (d *direction) sentReserved(rv reservation, m int64) {
	if rv.n == 0 {
		d.count(m)
	} else if m = min(max(m, 0), rv.n); m != rv.n {
		d.leases.unreserve(rv.n - m)
	}
}

// unreserve takes n bytes that a write reserved and did not send off the
// count. It holds the locks of the leases' Budgets, which every change of a
// lease holds too. A lease still holding its bytes gets them back as
// unused. A lease taken back meanwhile settled the count with them, as
// passed: they go back to the period it charged them in, unless a Reset
// or SetUsed ended it, and the lease ends at the count again, so that
// neither the write nor a later one pays for them twice. A lease taken
// again since then holds them as unused in its own period. A Budget that
// SetLimiters took off the direction meanwhile keeps them charged.
func (s *leaseSet) unreserve(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bs := make([]*Budget, 0, len(s.ls))
	for _, l := range s.ls {
		if !slices.Contains(bs, l.b) {
			bs = append(bs, l.b)
		}
	}
	// In address order, as another direction may lock the same Budgets.
	slices.SortFunc(bs, func(x, y *Budget) int {
		return cmp.Compare(addrOf(x), addrOf(y))
	})
	for _, b := range bs {
		b.lessees.mu.Lock()
	}
	// The ends of the leases taken back go down to the count without the
	// bytes before the count does, so that no write that counts its bytes
	// meanwhile finds them free.
	t := s.side.total.Load() - n
	for _, l := range s.ls {
		if l.per != nil {
			continue // a lease in use holds them as unused
		}
		if over := l.end.Load() - t; over > 0 {
			if l.last != nil && l.last == l.b.per() {
				l.last.sub(over)
			}
			l.end.Store(t)
			if !l.charged {
				// Below the count: a lease taken back holds nothing, and
				// the count may hold bytes of writes still checking it,
				// which go to refill and lease them again.
				s.lower(t - 1)
			}
		}
	}
	s.side.total.Add(-n)
	for _, b := range bs {
		b.lessees.mu.Unlock()
	}
}

func (s *rateConn) Read(b []byte) (int, error) {
	if s == nil || s.r == nil {
		return 0, ErrNilConn
	}
	d := &s.read
	if st := d.load(); st == 0 || len(b) == 0 ||
		st == dirLeased && d.side.end.Load()-d.side.total.Load() >= int64(len(b)) {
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
	if s.drop {
		n, _, err := s.readDropping(b, u, nil)
		return n, err
	}
	d := &s.read
	for {
		d.recheck()
		st := d.state.Load()
		size := int64(len(b))
		if st&dirLeased != 0 {
			allowed, err := d.allow(size, false, nil)
			if errors.Is(err, errRecheck) {
				continue
			}
			if err != nil {
				return 0, err
			}
			if !s.datagram {
				size = allowed
			}
		}
		if st&dirLimited != 0 {
			var err error
			if u != nil {
				size, err = d.probeRead(size, s.datagram)
			} else {
				size, err = d.awaitRead(size, s.datagram)
			}
			if err != nil {
				return 0, err
			}
		}
		var n int
		var err error
		if u != nil {
			n, err = u.TryRead(b[:size])
		} else {
			n, err = s.r.Read(b[:size])
		}
		d.count(int64(n))
		if st&dirLimited != 0 {
			err = d.received(int64(n), err)
		}
		return n, err
	}
}

func (s *rateConn) Write(b []byte) (int, error) {
	if s == nil || s.w == nil {
		return 0, ErrNilConn
	}
	d := &s.write
	st := d.load()
	if st == 0 || len(b) == 0 {
		n, err := s.w.Write(b)
		d.count(int64(n))
		return n, err
	}
	if st == dirLeased {
		// Leases that cover the write: its bytes are counted first, so
		// that no other write or reclaim can take them meanwhile.
		side, size := d.side, int64(len(b))
		if side.end.Load()-side.total.Load() >= size {
			if side.total.Add(size) <= side.end.Load() {
				n, err := s.w.Write(b)
				if n != len(b) {
					d.sentReserved(reservation{n: size}, int64(n))
				}
				return n, err
			}
			// Another write of the connection, or a Budget taking the
			// lease back, came first.
			d.leases.unreserve(size)
		}
	}
	if s.datagram {
		return s.writeDatagram(b, nil, nil)
	}
	return s.writeSlow(b)
}

// writeSlow is a stream Write through d's leases and limiter.
func (s *rateConn) writeSlow(b []byte) (n int, err error) {
	d := &s.write
	locked := false
	defer func() {
		if locked {
			d.unlockWrite()
		}
	}()
	var rc receipt
	for n < len(b) {
		d.recheck()
		st := d.state.Load()
		size := int64(len(b) - n)
		var reserved reservation
		if st&dirLeased != 0 {
			if size, err = d.allow(size, false, &reserved); errors.Is(err, errRecheck) {
				continue
			} else if err != nil {
				return n, err
			}
		}
		var r *receipt
		if st&dirLimited != 0 {
			if !locked {
				if lerr := d.lockWrite(); lerr != nil {
					d.sentReserved(reserved, 0)
					return n, lerr
				}
				locked = true
			}
			r = &rc
			if size, err = d.grantWrite(size, false, r); err != nil {
				r.refund(size)
				d.sentReserved(reserved, 0)
				return n, err
			}
		}
		m, err := s.w.Write(b[n : n+int(size)])
		m, err = r.sent(size, m, err)
		d.sentReserved(reserved, int64(m))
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

// ReadFrom copies r to the wrapped writer until EOF, as io.Copy does. When
// the writer has a ReadFrom of its own and r is a file or, where the system
// splices them, a socket, the copy goes to that ReadFrom in chunks, each an
// io.LimitedReader of r within the limit and leases, so that it keeps a
// zero-copy path; otherwise it goes through Write.
func (s *rateConn) ReadFrom(r io.Reader) (int64, error) {
	if s == nil || s.w == nil {
		return 0, ErrNilConn
	}
	d := &s.write
	rf, forward := s.w.(io.ReaderFrom)
	lr, outer := r.(*io.LimitedReader)
	src := r
	if outer {
		src = lr.R // one level, as the zero-copy paths unwrap it
	}
	if !forward || s.datagram || !zeroCopySource(src) {
		return io.Copy(writerOnly{s}, r)
	}
	locked := false
	defer func() {
		if locked {
			d.unlockWrite()
		}
	}()
	var rc receipt
	chunk := &io.LimitedReader{R: src}
	var n int64
	for {
		d.recheck()
		size := int64(copyChunk)
		if outer {
			if lr.N <= 0 {
				return n, nil
			}
			size = min(size, lr.N)
		}
		st := d.state.Load()
		var err error
		var reserved reservation
		if st&dirLeased != 0 {
			if size, err = d.allow(size, false, &reserved); errors.Is(err, errRecheck) {
				continue
			} else if err != nil {
				return n, err
			}
		}
		limited := st&dirLimited != 0
		if limited {
			if !locked {
				if lerr := d.lockWrite(); lerr != nil {
					d.sentReserved(reserved, 0)
					return n, lerr
				}
				locked = true
			}
			if size, err = d.grantWrite(size, false, &rc); err != nil {
				rc.refund(size)
				d.sentReserved(reserved, 0)
				return n, err
			}
		}
		chunk.N = size
		m, err := rf.ReadFrom(chunk)
		m = min(max(m, 0), size)
		if limited {
			rc.settle(size, m)
		}
		d.sentReserved(reserved, m)
		n += m
		if outer {
			lr.N -= m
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
// it goes through Read.
func (s *rateConn) WriteTo(w io.Writer) (int64, error) {
	if s == nil || s.r == nil {
		return 0, ErrNilConn
	}
	d := &s.read
	rf, forward := w.(io.ReaderFrom)
	if !forward || s.datagram || !zeroCopySource(s.r) || !zeroCopySink(w) {
		return io.Copy(w, readerOnly{s})
	}
	chunk := &io.LimitedReader{R: s.r}
	var n int64
	for {
		d.recheck()
		size := int64(copyChunk)
		st := d.state.Load()
		var err error
		if st&dirLeased != 0 {
			if size, err = d.allow(size, false, nil); errors.Is(err, errRecheck) {
				continue
			} else if err != nil {
				return n, err
			}
		}
		limited := st&dirLimited != 0
		if limited {
			if size, err = d.awaitRead(size, false); err != nil {
				return n, err
			}
		}
		chunk.N = size
		m, err := rf.ReadFrom(chunk)
		m = max(m, 0)
		d.count(m)
		n += m
		if limited {
			err = d.received(m, err)
		}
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

// zeroCopySource reports whether the ReadFrom of a socket or a file may copy
// from r without passing its bytes through user space: r has a file
// descriptor and is a file, which sendfile and copy_file_range copy from,
// or a socket where the system splices sockets.
func zeroCopySource(r io.Reader) bool {
	if _, ok := r.(syscall.Conn); !ok {
		return false
	}
	if _, ok := r.(interface{ Stat() (fs.FileInfo, error) }); ok {
		return true
	}
	return spliceSockets
}

// zeroCopySink reports whether w may copy without passing the bytes through
// user space: it has a file descriptor, or it is a stream writer of this
// package whose ReadFrom passes chunks on to such a writer.
func zeroCopySink(w io.Writer) bool {
	var s *rateConn
	switch t := w.(type) {
	case *Conn:
		s = &t.rateConn
	case *Stream:
		s = &t.rateConn
	case syscall.Conn:
		return true
	default:
		return false
	}
	if _, ok := s.w.(io.ReaderFrom); !ok || s.datagram {
		return false
	}
	return zeroCopySink(s.w)
}

// CloseRead shuts down the reading side of the wrapped connection, as
// *net.TCPConn does, or returns an error matching errors.ErrUnsupported when
// it cannot. On success it also ends a read's limiter wait with net.ErrClosed.
func (s *rateConn) CloseRead() error {
	if s == nil || s.c == nil {
		return ErrNilConn
	}
	if cr, ok := s.c.(interface{ CloseRead() error }); ok {
		err := cr.CloseRead()
		if err == nil {
			s.read.cancel.close()
		}
		return err
	}
	return errCloseReadUnsupported
}

// CloseWrite shuts down the writing side of the wrapped connection, as
// *net.TCPConn and *tls.Conn do, or returns an error matching
// errors.ErrUnsupported when it cannot. On success it also ends a write's
// limiter wait with net.ErrClosed and refunds the unsent bytes.
func (s *rateConn) CloseWrite() error {
	if s == nil || s.c == nil {
		return ErrNilConn
	}
	if cw, ok := s.c.(interface{ CloseWrite() error }); ok {
		err := cw.CloseWrite()
		if err == nil {
			s.write.cancel.close()
		}
		return err
	}
	return errCloseWriteUnsupported
}

// Close ends the waits in progress with net.ErrClosed, gives back the
// unused bytes of the leases, takes the wrapper's bytes out of its Counters
// as counted, gives back its Group's slot and closes what it wraps. Only
// the first Close does all but the last.
func (s *rateConn) Close() error {
	if s == nil || s.r == nil && s.w == nil && s.c == nil {
		return ErrNilConn
	}
	s.read.cancel.close()
	s.write.cancel.close()
	if !s.reg.done.Load() {
		s.mu.Lock()
		cleanup := s.cleanup
		s.mu.Unlock()
		cleanup.Stop()
		s.reg.finish()
	}
	if s.c == nil {
		return nil
	}
	return s.c.Close()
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

func withDatagram(o options, c any) options {
	o.datagram = o.datagram || isDatagramConn(c)
	return o
}

// Conn is the wrapper of a net.Conn made by NewConn and Group.Open. It
// reports the wrapped connection's addresses, sets its deadlines and
// returns it from RawConn, which wrapper-aware helpers use to unwrap it.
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
// shared limit while other connections wait; concurrent limited Writes do
// not interleave. A Read first waits until the limit has no debt, then
// reads at most a grant and charges what arrived, so a reader in debt
// leaves the data with the sender and one blocked waiting for data holds
// no share of the limit. Readers waiting for the debt of one shared limit
// read together when it is repaid, up to a grant each.
//
// A Budget among the levels leases bytes to the connection instead of being
// charged at each read and write, as Budget.Lease describes, and while a
// step's Limit applies it is charged at every read and write as a Limiter.
// A Write counts its bytes before it sends them, so writes, also concurrent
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
		m.node.sum.attach(m, [2]int64{})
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
// one of them counts the Group or an ancestor already. It holds the lock
// of the topology checks for the check and the attaches alone, so that no
// SetTraffic or SetParent makes them overlap meanwhile.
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

// RawConn returns the wrapped connection.
func (c *Conn) RawConn() net.Conn {
	return c.conn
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

// SetLimiters replaces the Limiters of reads and writes, as Conn's does.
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
	if d.load() == 0 || len(b) == 0 {
		n, addr, err := c.pc.ReadFrom(b)
		d.count(int64(n))
		return n, addr, err
	}
	if c.s.drop {
		return c.s.readDropping(b, nil, c.pc)
	}
	if err := d.checkReadLease(); err != nil {
		return 0, nil, err
	}
	limited := d.state.Load()&dirLimited != 0
	if limited {
		if _, err := d.awaitRead(int64(len(b)), true); err != nil {
			return 0, nil, err
		}
	}
	n, addr, err := c.pc.ReadFrom(b)
	d.count(int64(n))
	if limited {
		err = d.received(int64(n), err)
	}
	return n, addr, err
}

// readDropping reads the next datagram that the read limiter admits at once.
// It reads from pc for PacketConn, from u for TryRead, or from s.r for Read.
func (s *rateConn) readDropping(b []byte, u readNotifier, pc net.PacketConn) (int, net.Addr, error) {
	d := &s.read
	var rc receipt
	for {
		if err := d.checkReadLease(); err != nil {
			return 0, nil, err
		}
		limited := d.state.Load()&dirLimited != 0
		if limited {
			if g := d.cancel.current(); g.ended() {
				return 0, nil, g.cause()
			}
		}
		var n int
		var addr net.Addr
		var err error
		switch {
		case pc != nil:
			n, addr, err = pc.ReadFrom(b)
		case u != nil:
			n, err = u.TryRead(b)
		default:
			n, err = s.r.Read(b)
		}
		if limited && n > 0 {
			if aerr := d.admit(int64(n), &rc); aerr != nil {
				if !errors.Is(aerr, ErrWouldWait) {
					return 0, addr, aerr
				}
				if err != nil {
					return 0, addr, err
				}
				continue // dropped, read the next datagram
			}
		}
		d.count(int64(n))
		return n, addr, err
	}
}

// WriteTo charges the datagram b and sends it whole to addr; with WithDrop,
// it drops one that would wait and reports it sent.
func (c *PacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if c.pc == nil {
		return 0, ErrNilConn
	}
	d := &c.s.write
	if d.load() == 0 || len(b) == 0 {
		n, err := c.pc.WriteTo(b, addr)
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
	for {
		d.recheck()
		st := d.state.Load()
		var reserved reservation
		if st&dirLeased != 0 {
			if _, err := d.allow(size, true, &reserved); errors.Is(err, errRecheck) {
				continue
			} else if err != nil {
				return 0, err
			}
		}
		var r *receipt
		if st&dirLimited != 0 {
			var rc receipt
			r = &rc
			if s.drop {
				if g := d.cancel.current(); g.ended() {
					d.sentReserved(reserved, 0)
					return 0, g.cause()
				}
				r.held = true
				if err := d.admit(size, r); errors.Is(err, ErrWouldWait) {
					d.sentReserved(reserved, 0)
					return len(b), nil // dropped, as a full socket buffer drops it
				} else if err != nil {
					d.sentReserved(reserved, 0)
					return 0, err
				}
			} else if _, err := d.grantWrite(size, true, r); err != nil {
				r.refund(size)
				d.sentReserved(reserved, 0)
				return 0, err
			}
		}
		var m int
		var err error
		if pc != nil {
			m, err = pc.WriteTo(b, addr)
		} else {
			m, err = s.w.Write(b)
		}
		m, err = r.sent(size, m, err)
		d.sentReserved(reserved, int64(m))
		return m, err
	}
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

// deadlines are held across setting the wrapped connection's deadline and
// the limiter's, so that concurrent setters leave both at the same one:
// otherwise an earlier setter could overwrite the limiter's deadline after
// a later one had set both. SetDeadline takes readMu first.
type deadlines struct {
	readMu, writeMu sync.Mutex
}

// set sets the deadline t of c's reads, writes or both and, unless c rejects
// it, of the waits in s's limiters of them.
func (dl *deadlines) set(c deadliner, s *rateConn, t time.Time, read, write bool) error {
	if c == nil {
		return ErrNilConn
	}
	if read {
		dl.readMu.Lock()
		defer dl.readMu.Unlock()
	}
	if write {
		dl.writeMu.Lock()
		defer dl.writeMu.Unlock()
	}
	var err error
	switch {
	case read && write:
		err = c.SetDeadline(t)
	case read:
		err = c.SetReadDeadline(t)
	default:
		err = c.SetWriteDeadline(t)
	}
	if limitsWaits(err) {
		if read {
			s.read.cancel.setDeadline(t)
		}
		if write {
			s.write.cancel.setDeadline(t)
		}
	}
	return err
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
