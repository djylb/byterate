# byterate

**Limit the speed of a Go connection, count its traffic, and give users a speed
and a quota across all their connections.**

Use it when

- a server should give each user 10 MB/s in total, however many connections they
  open;
- a plan includes 100 GB a month, gets slower after that, and stops at 120 GB;
- a page should show who uses how much bandwidth right now;
- a relay has to drop packets over the limit instead of holding them back.

It counts bytes, not requests: for "five requests a second" use a limiter of
events. It limits this process, not the network card or other programs. For one
download that must not fill the line, a token bucket and a loop around `Read` are
enough.

What sets it apart from a token bucket around `Read` and `Write`:

| | Token bucket in a loop | byterate |
| --- | --- | --- |
| Result | A new reader or writer type | Still a `net.Conn`, with deadlines and half-close |
| A new limit | From the next connection | At once, also for a transfer in progress |
| Connection, user and server limits | Three waits in a row | One wait for the strictest |
| A large `Write` | Goes out in one burst, or holds up the others | Sent in small pieces, so connections take turns |
| Only counting | Costs a lock or a clock read | An atomic add |
| `io.Copy` to a socket | Copies through memory | Keeps `sendfile` and `splice` |

It uses only the standard library.

```sh
go get github.com/djylb/byterate
```

Requires Go 1.26.

## Limit connections

```go
global := byterate.NewRate(0)     // unlimited for now
user := byterate.NewRate(8 << 20) // 8 MiB/s across the user's connections

client, server := net.Pipe()
defer func() { _ = server.Close() }()
conn := byterate.NewConn(client, byterate.WithLimiter(byterate.NewHierarchy(byterate.NewRate(1<<20), user, global)))
defer func() { _ = conn.Close() }()
```

`conn` runs at 1 MiB/s at most, and shares the 8 MiB/s with the user's other
connections. `global.SetLimit(100 << 20)` later limits the open connections too.

## A speed and a quota for each user

A `Group` is a level, such as the server or a user. It limits, counts and caps the
connections opened below it.

```go
server := byterate.NewGroup(nil)
user := byterate.NewGroup(server)
monthly := byterate.NewBudget(
	byterate.Step{After: 100 << 30, Limit: byterate.NewRate(1 << 20)},
	byterate.Step{After: 120 << 30, Stop: true},
)
limit := byterate.NewHierarchy(byterate.NewRate(10<<20), monthly) // 10 MiB/s
user.SetLimiters(limit, limit)
user.SetMaxConns(10)

client, peer := net.Pipe()
defer func() { _ = peer.Close() }()
go func() { _, _ = io.Copy(io.Discard, peer) }()
conn, err := user.Open(client)
if err != nil {
	_ = client.Close()
	return
}
defer func() { _ = conn.Close() }()
_, _ = conn.Write(make([]byte, 1500))
in, out := user.Traffic().Total()
fmt.Println(monthly.Used(), in, out)
// 1500 0 1500
```

| You want | Use |
| --- | --- |
| Limit or count one connection | `NewConn` |
| The same for a stream, reader, writer or packet socket | `NewStream`, `NewReader`, `NewWriter`, `NewPacketConn` |
| A speed | `Rate` |
| A quota with steps | `Budget` |
| Several limits together | `NewHierarchy` |
| Users, their devices, their connections | `Group` |
| Totals and current speed | `Counter`, `Group.Traffic` |
| Drop packets over the limit | `WithDrop`, or `TryWait` in your own code |

## Good to know

- Limits are bytes per second, not bits. Zero means unlimited.
- After a pause, a `Rate` lets two seconds' worth through at once. `SetBurst`
  makes that smaller.
- Close the wrapper, not only the connection inside it. `Close` gives back the
  group's slot and unused quota.
- A `Budget` has no calendar. Call `Reset` when a new month starts, and
  `SetUsed` after a restart.
- Current speed needs regular samples. Call `SampleEverySecond` once on the
  `Counter`.

See the [API reference](https://pkg.go.dev/github.com/djylb/byterate) for the
rest.

## License

[Apache-2.0](LICENSE)
