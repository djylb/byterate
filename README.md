# byterate

Byte rate limiting, byte budgets, traffic counting and throughput for Go
connections and streams.

## Install

```bash
go get github.com/djylb/byterate
```

## Usage

Count a connection's bytes, or limit it as well; the result is still a
`net.Conn`:

```go
counted := byterate.NewConn(conn)                                         // counts only
limited := byterate.NewConn(conn, byterate.WithLimiter(byterate.NewRate(1<<20))) // 1 MiB/s both ways

read, written := limited.Meter().Total()
```

A connection without a limit passes its reads and writes straight through
and only counts them. `SetLimiters` adds, changes or lifts a limit at any
time, also for a transfer in progress, whose wait starts over on the new
limit:

```go
counted.SetLimiters(nil, byterate.NewRate(512<<10)) // writes at 512 KiB/s from now on
counted.SetLimiters(nil, nil)                         // unlimited again
```

Nest limits, such as a connection's within its user's within a global one.
A limit changed later applies to open connections too:

```go
global := byterate.NewRate(0)      // unlimited for now
user := byterate.NewRate(10 << 20) // 10 MiB/s across the user's connections

c := byterate.NewConn(conn, byterate.WithLimiter(byterate.NewHierarchy(byterate.NewRate(2<<20), user, global)))
user.SetLimit(20 << 20)
```

Limit downloads and uploads apart:

```go
c := byterate.NewConn(conn, byterate.WithLimiters(byterate.NewRate(8<<20), byterate.NewRate(1<<20)))
```

`NewStream` does the same for an `io.ReadWriteCloser`, `NewReader` and
`NewWriter` for a plain `io.Reader` or `io.Writer`, whose `Close` ends a
wait, and `NewPacketConn` for a `net.PacketConn`. The zero value of `Rate` is
ready to use, unlimited until `SetLimit`.

A server that limits, counts and caps the connections of many users is
simplest with a `Group` per user under one for the server, below.

## More

**Groups.** A `Group` is a level of a tree, such as a server, a user, a
client and a tunnel. A connection opened in a `Group` is limited by every
level above it, counts in every level's traffic and connections, and each
level can cap its connections:

```go
server := byterate.NewGroup(nil)
user := byterate.NewGroup(server)
tunnel := byterate.NewGroup(user)

user.SetLimiters(byterate.NewRate(10<<20), byterate.NewRate(2<<20)) // reads, writes
user.SetMaxConns(100)

c, err := tunnel.Open(conn) // a *byterate.TooManyConnsError past a cap
if err != nil {
	conn.Close()
	return err
}
defer c.Close() // gives the slot back

user.Conns()                           // connections of the user and below
read, written := user.Traffic().Total() // bytes read and written below the user
readBps, writtenBps := user.Traffic().Throughput()
if err := tunnel.SetParent(otherUser); err != nil { // move the tunnel and its connections
	return err
}
```

`Close` releases the slot once operations using leases or limiters have
accounted for their results. Such an operation may finish after `Close`
returns. An unlimited operation already in the underlying I/O still
contributes its final bytes to the Meter, Group and registered Counters.

`OpenPacketConn` and `OpenStream` do the same as `NewPacketConn` and
`NewStream`. The options of the wrappers apply to `Open` too:

```go
c, err := tunnel.Open(conn,
	byterate.WithLimiters(nil, byterate.NewRate(1<<20)), // a limit of the connection's own
	byterate.WithCounter(&perConn),                       // also counted here
	byterate.WithWait(ctx))                               // wait for a slot instead of refusing
```

`errors.Is(err, byterate.ErrTooManyConns)` matches a refusal, and
`errors.As` gives the `*TooManyConnsError`, whose `Group` is the level that
refused. `Acquire`, `AcquireContext` and `Release` take, wait for and give
back a slot alone, and `Reads` and `Writes` return the limiters of a group's
reads and writes, for relays that call hooks per read and write. A level's
limiters can be any limiter, such as a `Budget` or a `NewHierarchy` of
several.

**Budgets.** A `Budget` counts the bytes used in a period and applies steps
as they grow: past each step's `After`, its `Limit` slows the traffic down,
or `Stop` ends it with `ErrBudgetExhausted`:

```go
daily := byterate.NewBudget(
	byterate.Step{After: 10 << 30, Limit: byterate.NewRate(1 << 20)},  // past 10 GiB: 1 MiB/s
	byterate.Step{After: 20 << 30, Limit: byterate.NewRate(64 << 10)}, // past 20 GiB: 64 KiB/s
	byterate.Step{After: 30 << 30, Stop: true},                        // past 30 GiB: stop
)
daily.OnStep(func(step int, used int64) { /* notify */ })

c := byterate.NewConn(conn, byterate.WithLimiter(byterate.NewHierarchy(user, daily)))

daily.Reset()        // a new period starts over
daily.SetSteps(...)  // new steps, from the next read or write; Steps() returns them
daily.Used()         // the bytes used in the period
daily.Remaining()    // the bytes left before the stop, 0 once stopped
```

A step with `Pause` holds the traffic without refusing it, such as until a
quota is confirmed: reads and writes wait, and `TryWait` returns
`ErrWouldWait`, until `SetSteps`, `Reset`, `SetUsed`, `SetExpiry` or the
expiry lets the bytes through or stops them. A paused reader's `NotifyReadable` holds no
goroutine while it waits:

```go
held := byterate.NewBudget(byterate.Step{Pause: true}) // nothing passes yet
held.SetSteps()                                         // everything waiting passes
```

None of these changes ends a connection. Periods are up to the caller, such
as each hour, day or week:

```go
var next func()
next = func() { daily.Reset(); time.AfterFunc(24*time.Hour, next) }
time.AfterFunc(time.Until(midnight), next)
```

A wrapper leases a Budget's bytes ahead instead of charging it at every
read and write, so a quota costs no more than counting. Code that passes
bytes itself can lease too:

```go
lease, err := daily.Lease(1 << 20) // up to 1 MiB, ErrBudgetExhausted once stopped
if err != nil {
	return err
}
// pass up to lease.Bytes() bytes
daily.Settle(lease, sent)          // give back what was not used
```

**Counting.** Every wrapper counts its bytes in its `Meter`. A `Counter`
adds up bytes: those of `Add`, and those of the Meters attached to it, by
`WithCounter` or `Attach`, which cost the connections' reads and writes
nothing, since the Counter adds them up when read. A wrapper stays attached
until its `Close`; one dropped without `Close` is detached, keeping its
bytes, once the garbage collector finds it, which can be much later, so close
every wrapper for timely accounting. `Swap` takes the totals
since the last `Swap`, so that each byte is reported once, and `Total` the
running totals, to persist or report as snapshots; `Restore` adds persisted
totals back after a restart and `Set` replaces the totals, neither counting
as traffic:

```go
var traffic byterate.Counter // shared by many connections
c := byterate.NewConn(conn, byterate.WithCounter(&traffic))

read, written := traffic.Swap()
```

**Throughput.** `Throughput` reports a Counter's bytes per second between
its last two samples. Counting never reads the clock: the totals are sampled
by `Throughput` itself or by `Sample`, at most once in each second of the
Counter's clock, and the bytes between two samples are averaged over the
whole seconds between them. So the first `Throughput` without a ticker only
takes the first sample and reports 0, and a later one reports the average
over the interval since the previous call, such as the whole of a long
pause, not its last second. What it reports depends on when the samples
were taken, by any caller; for the throughput of every second, independent
of how often it is read, call `SampleEverySecond`, which samples it from a
ticker that all such Counters share and drops it once it is garbage, or
call `Sample` once a second from a ticker of your own. Limiters, such as a `Rate` in a
`NewHierarchy`, measure no throughput: give the connection a `Counter` with
`WithCounter`, or open it in a `Group`, whose `Traffic` counts it:

```go
traffic.SampleEverySecond()
readBps, writtenBps := traffic.Throughput()
```

`SetClock` gives a Counter, and a Budget for its expiry, a clock of the
caller's, such as a fake one in tests: any type with `Now() time.Time`.

**Switching.** A `Switch` moves the traffic of every connection it limits to
another limiter at once, while they run:

```go
sw := byterate.NewSwitch(oldUser)
c := byterate.NewConn(conn, byterate.WithLimiter(sw))
sw.Set(newUser) // waits in progress start over on newUser
```

**Relays.** A relay that calls a hook before each read and after each write
can use any limiter's `Ready` and `Charge`: `Ready` blocks until the limit is
ready and says how many bytes may pass, and `Charge` records the bytes that
did. A `Group`'s `Reads` and `Writes` fit both, and count the bytes in its
traffic; a `Counter`'s `Add` counts them alone:

```go
type hooks struct {
	Wait func(ctx context.Context, max int64) (int64, error)
	Done func(n int64) error
}

l := byterate.NewHierarchy(connRate, user, budget)
upload := hooks{Wait: l.Ready, Done: l.Charge}
download := hooks{Wait: tunnel.Reads().Ready, Done: tunnel.Reads().Charge}
```

**Datagrams.** UDP, IP and Unix datagram sockets are never split: each
message is charged and sent whole. `WithDatagram` does the same for other
connections that carry one message per `Read` and `Write`. `NewPacketConn`
charges each `ReadFrom` and `WriteTo` of a `net.PacketConn` whole.
`WithDrop` drops datagrams that would wait for the limit, including on a
connected socket wrapped with `NewConn`. A dropped datagram is neither
charged nor counted in the Meter. `Write` and `WriteTo` report it as sent,
and `Read` and `ReadFrom` read on to the next datagram. A refusal such as
`ErrBudgetExhausted` still returns an error.

```go
pc := byterate.NewPacketConn(udp, byterate.WithLimiter(limit), byterate.WithDrop())
```

Code that sends datagrams itself asks `TryWait`, which charges the bytes only
if they may pass at once, at every level of a hierarchy or none:

```go
if err := limit.TryWait(int64(len(packet))); err != nil {
	continue // byterate.ErrWouldWait, or a refusal such as ErrBudgetExhausted
}
if _, err := pc.WriteTo(packet, addr); err != nil {
	limit.Refund(int64(len(packet))) // not sent
}
```

**Saving limits.** The package has no JSON form of its own, since what an
application stores, and under which names, is its own format;
`ExampleRate_json` shows a small wrapper that saves `Limit` and restores it
with `NewRate` or `SetLimit`.

**Direct use.** Any limiter can be charged directly: `Wait(ctx, n)` charges
`n` bytes and blocks until the limit allows them, `TryWait(n)` charges them
only if it need not block, and `Refund(n)` gives back bytes that were not
transferred.

## How it behaves

**The fast path.** A direction of a wrapper with no limiter, or none but
Budgets with leases left, reads and writes without charging anything. Which
path a read or write takes is chosen anew each time, and both give the same
results: the same bytes counted, the same limits and budgets kept.

**Limits.** Limits are in bytes per second. A nonpositive limit is unlimited. After
an idle period a `Rate` lets a burst through at once: two seconds' worth, or
what `SetBurst` sets; a smaller burst smooths traffic out.
`SetLimit` takes effect from the next charge and keeps what is owed: bytes
charged at the old limit are repaid at the new one. `Reset` instead wakes
blocked callers, drops the debt and starts over with a full burst. An
unlimited `Rate` in a wrapper's levels still costs a charge per read and
write, as it can be limited later; leave it out, or use `SetLimiters`, for
connections that should be counted alone.

**Disable is not a block.** `Disable` turns a `Rate`'s limit off until
`Enable`: traffic charged to it passes without limit and blocked callers are
woken. To cut traffic, close the connections.

**Waits are not first come, first served.** A caller that a limit makes wait
sleeps until the debt its own charge added is repaid, so callers sharing a
limit get their share in grants, but are not woken in the order they came.
`AcquireContext` wakes the callers waiting for a group's slot in order, one
per freed slot, but another `Acquire` can take the slot first.

**Connections pass data in grants.** A grant is what the limit lets through at
once: its credit, or without credit about 20 ms of traffic.

- A `Write` sends its bytes a grant at a time, so a large `Write` neither
  bursts past the limit nor holds a shared limit while other connections wait.
  A stream limited only by Rates serializes concurrent writes. Limits
  that invoke user code allow reentrant writes between grants.
- A `Read` first waits until the limit has no debt, then reads at most a grant.
  A reader in debt leaves the data with the sender, and a reader waiting for
  data holds no share of the limit. Readers waiting on one shared limit read
  together when its debt is repaid, a grant each.
- Datagrams are never split: each one is charged and sent whole.

**Fair sharing.** Connections that keep a shared limit busy take turns of a
grant each, but a connection that sends little, such as an interactive one,
still queues behind the grants already charged. `Rate.SetFair(true)` lets
such a sparse connection through first: a direction of a wrapper counts as
sparse while it has charged at most a grant since it last paused, and its
transfers then pass through a sparse lane without waiting for the busy
connections' debt. The bytes are still charged to the Rate, so the busy
connections pay for them and the limit holds over time; the lane runs at the
limit with a burst of one grant, which bounds what passes ahead of the
others, and a connection that keeps sending becomes busy and takes turns
again. Plain `Wait`, `Ready` and `Charge` calls and `TryWait` are not
connections and queue as before.

**Ending waits.** `Close` ends a wait with `net.ErrClosed`, and `CloseRead` or
`CloseWrite` do the same for their side. Deadlines set through the wrapper end
waits with `os.ErrDeadlineExceeded`; a deadline set on the connection before
wrapping it does not. A `Write` that is ended part way returns the bytes it
sent and refunds the rest; a `Read` ended in its wait returns no bytes.

**Half-close.** The wrapper always has `CloseRead` and `CloseWrite`, which
return an error matching `errors.ErrUnsupported` when the wrapped connection
lacks them, so check the error rather than the method.

**Abort.** `Abort(cause)` ends a connection so that its peer sees a cut, not an
end of data, and then closes the wrapper as `Close` does: a wrapped
connection with an `Abort(cause error)` method is aborted, and a TCP
connection, also beneath wrappers with a `NetConn() net.Conn` method, is closed
with RST (`SO_LINGER 0`). Relays that abort their ends on an error find it by
that method.

**Nested limits.** `NewHierarchy` charges every level and waits for the
strictest. `Disable` on one level ends the wait it imposes; the others still
apply. Every level is charged when the bytes are, so a looser level counts
bytes still waiting on a stricter one: it keeps its long-run limit, but when
many waits on stricter levels end together, it can pass more than its burst at
once. Pass `nil` for levels that should not limit.

**Refusals.** A level that refuses bytes, such as a stopped `Budget`, is asked
first and refuses them for the whole hierarchy: the other levels neither
take them nor make the caller wait. `Charge`, which records bytes already
transferred, keeps them on every level and returns the refusal.

**Budgets.** A `Budget` blocks by itself only at a `Pause` step; otherwise
the `Limit` of its step does. A wait at a pause ends with the change that
ends the pause, the end of its context, or a wrapper's `Close`, deadline or
`SetLimiters`, and charges nothing until it passes. Once the usage reaches a `Stop` step, it refuses everything until the next
period. Writes never take the usage past it, even concurrent ones: a
`Write` sends what fits and fails. A `Read` reads no more than is left: the
`Read` that reaches the stop returns its bytes and a nil error, and the next
one returns `ErrBudgetExhausted`; a read counts what arrived, so a datagram, read whole,
and a read in progress when its lease is taken back can pass the stop by
what they read, which counts as used: at most one datagram, or one read
buffer, per read in progress, such as up to 64 KiB for each concurrent read
of a UDP socket. Steps apply from their `After`. The
bytes used count everything
charged to the `Budget`, whichever step applied, and a step's `Limit` only
the bytes of its step; a `Limit` adds to the other limits, so it can only
slow traffic down. For steps that also speed it up, leave the base speed out
of the hierarchy and give the first step, at `After: 0`, a `Limit` as well.

**Leases.** A wrapper leases about half of what a Budget has left, between
16 KiB and 1 MiB, never past the next step or the stop, and passes that
many bytes without asking the Budget again; with less than 16 KiB of its
lease left, a read or write leases more first, so that it is not split.
While a step's `Limit` applies, or while a Budget with an expiry reads a
clock of `SetClock`, the wrapper charges the Budget at every read and write
instead, and leases again once a change, such as a `Reset`, ends that.
Leased bytes count as used when leased, so connections that share a Budget
never pass its stop together, and `Used` and `Remaining` leave out what the
leases hold unused, so they report the bytes that passed. A Budget takes
back what the other connections' leases hold unused before it refuses
bytes, so any one connection can use it up to its stop.

`Reset`, `SetUsed`, `SetSteps`, `SetExpiry` and the expiry itself take
unused credit back from the wrappers at once. The next admission uses
the new configuration. In-flight transfers settle as follows:

- a read counts what arrived after it, so concurrent reads on one
  direction of a connection, and a read in progress when its lease is taken
  back, can pass the lease by what each reads, which then counts as used;
- a short or failed write refunds its unsent bytes to the accounts and periods
  that granted them, including a Budget removed by `SetLimiters`. A new period
  keeps its own usage after `Reset` or `SetUsed`;
- the expiry takes leases back when its timer fires, so a read or write
  already admitted then completes;
- `OnStep` reports a step once the bytes that passed reach it, not when a
  lease reaches it, so a lease taken back unused reports nothing, and each
  step at most once a period. A completed chunk can trigger the callback
  before the next chunk waits on the new step.

`Close` gives back what a lease did not use; a wrapper dropped without
`Close` gives it back once the garbage collector finds it.

`Reset`, `SetUsed` and `SetSteps` take effect from the next read or write,
without ending connections; a slowed connection gets its full speed back
from its next grant. `SetUsed` takes back persisted usage after a restart,
or a total that several budgets share, and `SetExpiry` stops all bytes after
a time; `AfterExpiry` runs a function then, such as to close connections
that sit idle and so never meet the refusal. `Reset` drops the usage of the period, so keep what is billed in a
`Counter`.

**Groups.** Every read and write is limited by the limits of the group and
each ancestor at that moment, and counted in each one's `Traffic`. After
`SetParent`, a moved group's connections count in the new ancestors, their
slots too, even past a cap, which then refuses new connections until enough
close; the bytes counted before stay with the old ancestors. `SetParent` and
`SetLimiters` apply to the open connections from their next grant, which is
at most one chunk of traffic away; a wait in progress ends on the limits it
began with. `SetMaxConns` limits the connections of a level and everything
below it. `Acquire` takes a slot at every level or none. A limiter given to
several levels is charged once. A `Counter` may be the `Traffic` of
sibling groups, adding them up, but never counts the same bytes twice:
`SetTraffic`, `SetParent`, `Open` with `WithCounter` and `Counter.Attach`
return `ErrCounterOverlap`, and change nothing, where the Counter would
count a group together with an ancestor or descendant, or a connection
together with its group or an ancestor.

**Switching.** After `Switch.Set`, new charges go to the new limiter, and a
wait in progress on a `Rate` of the old one ends, is refunded there, and
starts over on the new one. A wrapper's `SetLimiters` does the same.

**Refunds.** A direct `Refund(n)` applies to the current account. A Budget
unwinds its current period's direct charges in reverse order, including
the step limiters and generations that took them. A `Lease` identifies its
issuing Budget and period. A `Grant` retains the built-in accounts that
accepted the reservation. Use their settlement methods to return unused
credit across configuration changes.

**Throughput.** `Counter.Throughput` reports the average between the last
two samples, the first reading 0: the bytes between two samples count
evenly over the whole seconds between them, so a reading lags by up to the
interval between samples, one to two seconds with a ticker calling `Sample`
each second. Refunds are taken off, those of
an earlier window off the following ones; `Restore` and `Set` are not
traffic.

## Reserving ahead

A forwarder or a batched writer often learns how much it sends only after it
has reserved room for it. Every limiter of this package is a `Reserver` for
that: `Acquire(ctx, min, max)` waits until at least `min` bytes may be taken
and takes as many of `max` as the limit allows at once; `TryAcquire(min,
max)` does the same without waiting, or takes nothing and returns
`ErrWouldWait`; `Refund` gives back what was not sent. `(n, n)` asks for all
`n` bytes or none, `(1, n)` for what the limit allows of them. Grants never
add up to more than the limit, however many goroutines share it; a
hierarchy takes them on every level or on none, and unlike `Wait`, a
canceled or refused `Acquire` keeps nothing. `NewHierarchy` and a Group's
`Reads` and `Writes` return a `Reserver`. Use `Reserve` when the limit can
change during the transfer. The grant keeps the accounts that accepted the
reservation and settles a short transfer against those accounts once.
A group grant retains the original ancestors' counters across moves. A reservation
against a custom limiter returns `errors.ErrUnsupported` because its refund
destination cannot be captured. Use `Acquire` for custom limits.

```go
l := byterate.NewHierarchy(user, global)
grant, err := byterate.Reserve(ctx, l, 1, int64(len(buf)))
if err != nil {
	return err
}
m, err := src.Read(buf[:grant.Bytes()])
grant.Settle(int64(m))
```

## Writing a Limiter

Most code combines the limiters of this package. A `Limiter` of your own needs
five methods: `Wait` charges bytes before they are sent and blocks until they
may go, or returns an error, keeping no charge, to refuse them; `TryWait`
charges them only if they may go at once and otherwise returns
`ErrWouldWait`; `Refund` gives bytes back; `Ready` blocks until the limit is
ready and says how many bytes may pass, without charging; and `Charge`
records bytes already transferred. The wrappers use `Ready` to size each
`Read` and `Write`.

## Performance

A read or write on the fast path costs an atomic load and an uncontended
atomic add on the connection's own cache line; it reads no clock and writes
nothing that other connections share, so it does not slow down with the
number of processors. Each group's `Traffic()` already includes charges to
its descendant groups' `Reads()` and `Writes()`. Sampling a hook-only tree
reads that counter directly, regardless of the number of descendants.
The first `Open` on a branch links it to the ancestor sums. A sample also
visits those linked branches and reads their attached connection Meters.
Each connection registers its Meter with its own Group.

Lease admissions and refills use atomics. Configuration changes revoke idle credit.
Uncharged completions racing with close post their final byte counts to
the original registrations. A refund applies to the timestamp and generation that own the charge. A throttled
connection reuses one timer per direction and does not allocate per `Read` or
`Write` after its timers and any overflow storage for the active hierarchy are warm. `Wait` and `Ready` called directly make
a timer for each wait that needs one. Waits of up to 200 µs are accumulated
as debt rather than slept. Callers waiting on a shared `Rate` are spread over
several channels, so that many throttled connections do not contend on one.
`Counter.Add` is an atomic add per direction; a `Counter` that many
goroutines add to at once spreads their adds over more counters as it finds
them contending, up to one per processor, so one that few add to stays
small.

`io.Copy` to and from a wrapper keeps its zero-copy paths: the wrapper hands
the connection, or the one at the other end, a chunk of at most 256 KiB at a
time as an `io.LimitedReader`, within the limit and the leases, so
`sendfile` from files and, on Linux, `splice` between sockets still move the
data; a change of limit applies from the next chunk. Other copies go through
`Read` and `Write`. Datagram wrappers return `errors.ErrUnsupported` from
stream bulk-copy methods. Use explicit packet-sized reads and writes for them.

A connection or stream that reads without blocking and tells when it becomes
readable, with methods `TryRead(p []byte) (int, error)` and
`NotifyReadable(f func()) (stop func() bool)`, such as a stream of a
multiplexed connection, keeps them through `Notifying`, so that a relay need
not hold a goroutine while it is idle. `TryRead` is charged and counted as
`Read` is; while the read limit has debt it returns `ErrWouldBlock`, whose
`WouldBlock` method reports true, and `NotifyReadable` calls back once the
debt is repaid and the source is readable. Only a goroutine waiting out that
debt is held, never one for an idle source. `Notifying` of a wrapper over any
other connection returns the wrapper unchanged, without those methods.

## Testing

`Rate`, `Budget` and `Counter` work inside `testing/synctest` bubbles, on the
bubble's clock. Create them inside the bubble that uses them. A `Counter`
and a `Budget` also take a clock of their own with `SetClock`.
