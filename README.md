# Event Queue: In-Memory Message Broker (Go)

An in-memory publish-subscribe message broker. Publishers write messages to a
broker, and multiple subscribers consume them at their own pace: each
subscriber keeps an independent read position, sees messages in publication
order, consumes each message at most once, and a subscriber that joins late
still receives every message published before it arrived.

Requires Go 1.24+ (built and tested on Go 1.27). No third-party dependencies.

## Quick start

```sh
go run ./cmd/broker   # runs the example sequence
go test ./...         # unit and concurrency tests
make race             # the same tests under the race detector
make vet              # static analysis
```

### Expected output

`go run ./cmd/broker` runs the example sequence: a broker, one publisher, 5
messages, subscriber 1, 5 more messages, subscriber 2, then both subscribers
read. Each subscriber prints all 10 messages in publication order (20
consumption logs total):

```text
published: id=1 payload="message-1"
...
published: id=10 payload="message-10"
--- subscriber-1 ---
subscriber-1 consumed: id=1 payload="message-1"
...
subscriber-1 consumed: id=10 payload="message-10"
--- subscriber-2 ---
subscriber-2 consumed: id=1 payload="message-1"
...
subscriber-2 consumed: id=10 payload="message-10"
```

## Design

**Model: an append-only log with per-subscriber cursors.** The broker keeps
one ordered log of messages; each subscriber owns a single integer cursor:
the index of the next message it has not consumed. This is the same shape as
a log-based broker (Kafka, NATS JetStream): one shared, ordered log; many
independent consumer offsets over it.

Why this model: it makes each requirement a small, provable property rather
than coordination logic.

| Requirement | How the model satisfies it |
|---|---|
| Order preserved | Publication order *is* log order; a fetch always returns a contiguous, increasing-ID window of the log. |
| Single consumption | Advancing the cursor and returning the batch happen under the same lock, so the same message can never be handed out twice, even to concurrent `Fetch` calls on one subscriber. |
| Independent read positions | Positions are per-subscriber cursors; one cursor never touches another. |
| Late subscribers see history | Subscribing starts the cursor at 0, a replay from the beginning of the log ("earliest offset" semantics). |
| Repeated subscribe is a no-op | The subscription registry is keyed by subscriber ID; re-subscribing returns early and never resets a position. |
| Multiple subscribers | They are just more cursors over the same log; adding one costs nothing to the others. |

**Concurrency strategy: one `sync.Mutex` on the broker.** Publishes append to
the log under the mutex (this serialization *defines* the global order);
fetches check the subscription, copy the batch out, and advance the cursor
under the same mutex. The critical sections are tiny, no lock is ever held
across a method boundary or callback, and there is exactly one lock, so the
classic deadlock traps (lock-ordering inversion, callbacks under lock) cannot
occur by construction.

**Generics (`Broker[T]`, `Message[T]`).** Strings are the common case, but the
broker stores any type (`Broker[string]` in the demo); type parameters are
inferred at construction. Messages carry a broker-assigned monotonic `ID`
(defining global order) and a UTC `PublishedAt`.

**API surface.**

```go
b := broker.NewBroker[string]()            // broker owns all state
p := broker.NewPublisher(b, "pub-1")       // thin, stateless publishing actor
msg := p.Publish("hello")                  // never blocks, cannot fail
s := broker.NewSubscriber(b, "sub-1")      // created bound, not yet receiving
b.Subscribe(s)                             // activates; replays from the beginning; idempotent
s.Fetch(n)                                 // next n messages in order; advances the cursor
s.FetchAll()                               // drain everything unconsumed
```

Design rules the API follows: methods return errors only when something can
actually fail (none of these operations can, and an always-nil error trains
callers to ignore errors); misuse fails loudly (`Fetch(-1)`, subscribing a
subscriber of another broker causes a `panic`, following stdlib precedent like
`make` with a negative length); `Fetch` returns a **copy**, never a window
into the log, because a returned slice aliasing the log's backing array would
let a caller mutate the broker's messages in place; and a payload must be
treated as immutable once published (the broker copies the `Message` struct,
which cannot deep-copy an arbitrary `T`).

## Assumptions

- **In-memory and non-persistent.** Messages live in a slice and nothing
  survives a restart. "Stores messages" means the broker's history buffer.
- **Pull, not push.** Subscribers read when they choose, so a slow subscriber
  never blocks a publisher.
- **Memory is unbounded.** There is no retention limit or compaction.
- **Payloads are immutable.** The broker copies the `Message` struct but
  cannot deep-copy an arbitrary `T`, so callers must not mutate a payload
  after publishing it.
- **Identity is caller-chosen.** A subscriber is identified by the unique ID
  given at creation; subscribing a second object with an already-registered
  ID is a no-op.

## Commands

| Command | What it does |
|---|---|
| `make run` | Runs the demo in `cmd/broker` |
| `make test` | Runs the full test suite |
| `make race` | Runs the test suite under the race detector |
| `make vet` | Runs `go vet` static analysis |
| `make tidy` | Tidies `go.mod` and `go.sum` |

## Project layout

```
cmd/broker/                  demo entrypoint (the example sequence)
internal/broker/             the broker library; `internal/` keeps the boundary compiler-enforced
internal/broker/*_test.go    14 tests including three concurrency stress tests (run with -race)
```

## Verification

The correctness story for concurrency is the test suite run under the race
detector (`make race`): `TestConcurrentPublishKeepsGlobalOrder` (8 publishers x
200 messages -> one global order, IDs exactly 1..1600),
`TestConcurrentFetchOnOneSubscriber` (4 concurrent consumers of one subscriber
partition 200 messages, each delivered exactly once, every batch ordered), and
`TestConcurrentPublishersAndSubscribers` (4 publishers writing while 5
subscribers consume concurrently -> every subscriber ends with all 600
messages exactly once, in order).
