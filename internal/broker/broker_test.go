package broker

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

// --- helpers ---

// subscribe creates a subscriber bound to b and subscribes it.
func subscribe[T any](b *Broker[T], id string) *Subscriber[T] {
	s := NewSubscriber(b, id)
	b.Subscribe(s)
	return s
}

// idsOf extracts the message IDs from a batch.
func idsOf(msgs []Message[string]) []int {
	ids := make([]int, len(msgs))
	for i, m := range msgs {
		ids[i] = m.ID
	}
	return ids
}

// seq returns 1..n, the expected ID sequence for a full replay.
func seq(n int) []int {
	ids := make([]int, n)
	for i := range ids {
		ids[i] = i + 1
	}
	return ids
}

func mustPanic(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s: expected panic, got none", name)
		}
	}()
	fn()
}

// publishN publishes n distinct messages to b.
func publishN(b *Broker[string], n int) {
	for i := 1; i <= n; i++ {
		b.Publish(fmt.Sprintf("message-%d", i))
	}
}

// --- single-goroutine behaviour ---

func TestPublishAssignsSequentialIDs(t *testing.T) {
	b := NewBroker[string]()
	for i := 1; i <= 5; i++ {
		msg := b.Publish(fmt.Sprintf("message-%d", i))
		if msg.ID != i {
			t.Fatalf("publish %d: got ID %d, want %d", i, msg.ID, i)
		}
	}
}

// TestLateSubscriberReplaysFullLog covers the example sequence: 5 messages,
// subscribe subscriber 1, 5 more messages, subscribe subscriber 2; both must
// receive all 10 messages in publication order.
func TestLateSubscriberReplaysFullLog(t *testing.T) {
	b := NewBroker[string]()

	publishN(b, 5)
	s1 := subscribe(b, "subscriber-1")
	publishN(b, 5) // publishes messages 6..10
	s2 := subscribe(b, "subscriber-2")

	for _, s := range []*Subscriber[string]{s1, s2} {
		got := s.FetchAll()
		if len(got) != 10 {
			t.Fatalf("%s: fetched %d messages, want 10", s.ID(), len(got))
		}
		if !slices.Equal(idsOf(got), seq(10)) {
			t.Fatalf("%s: out-of-order delivery: got %v", s.ID(), idsOf(got))
		}
	}
}

func TestSubscribeIsIdempotentAndPreservesPosition(t *testing.T) {
	b := NewBroker[string]()
	publishN(b, 10)

	s := subscribe(b, "subscriber-1")
	s.Fetch(3) // consume messages 1..3

	// Repeated subscription attempts: no-op, so position must not reset.
	b.Subscribe(s)
	b.Subscribe(s)

	got := s.FetchAll()
	if want := []int{4, 5, 6, 7, 8, 9, 10}; !slices.Equal(idsOf(got), want) {
		t.Fatalf("position changed after repeated subscribe: got %v, want %v", idsOf(got), want)
	}
}

func TestSubscriberConsumesEachMessageAtMostOnce(t *testing.T) {
	b := NewBroker[string]()
	publishN(b, 5)
	s := subscribe(b, "subscriber-1")

	if got := s.Fetch(3); !slices.Equal(idsOf(got), []int{1, 2, 3}) {
		t.Fatalf("first batch: got %v, want [1 2 3]", idsOf(got))
	}
	if got := s.Fetch(10); !slices.Equal(idsOf(got), []int{4, 5}) {
		t.Fatalf("second batch must clamp to what is available: got %v", idsOf(got))
	}
	if got := s.FetchAll(); len(got) != 0 {
		t.Fatalf("caught-up subscriber must fetch nothing: got %v", idsOf(got))
	}
}

func TestIndependentReadPositions(t *testing.T) {
	b := NewBroker[string]()
	publishN(b, 5)
	s1 := subscribe(b, "subscriber-1")
	s2 := subscribe(b, "subscriber-2")

	s1.Fetch(2)   // subscriber 1 consumes 1..2
	s2.FetchAll() // subscriber 2 consumes everything

	if got := s1.FetchAll(); !slices.Equal(idsOf(got), []int{3, 4, 5}) {
		t.Fatalf("subscriber 1 position was affected: got %v", idsOf(got))
	}
	if got := s2.FetchAll(); len(got) != 0 {
		t.Fatalf("subscriber 2 position was affected: got %v", idsOf(got))
	}
}

func TestEverySubscriberSeesEveryMessage(t *testing.T) {
	b := NewBroker[string]()
	publishN(b, 4)

	subs := make([]*Subscriber[string], 3)
	for i := range subs {
		subs[i] = subscribe(b, fmt.Sprintf("subscriber-%d", i+1))
	}
	for _, s := range subs {
		if got := s.FetchAll(); !slices.Equal(idsOf(got), seq(4)) {
			t.Fatalf("%s: got %v, want %v", s.ID(), idsOf(got), seq(4))
		}
	}
}

func TestUnsubscribedSubscriberFetchesNothing(t *testing.T) {
	b := NewBroker[string]()
	publishN(b, 1)

	s := NewSubscriber(b, "subscriber-1")
	if got := s.FetchAll(); len(got) != 0 {
		t.Fatalf("unsubscribed subscriber must fetch nothing: got %v", idsOf(got))
	}

	b.Subscribe(s)
	if got := s.FetchAll(); len(got) != 1 {
		t.Fatalf("after subscribe, full replay expected: got %v", idsOf(got))
	}
}

// A second Subscriber object reusing a registered ID must not consume:
// only the registered object may fetch, so single consumption holds.
func TestDuplicateIDSubscriberFetchesNothing(t *testing.T) {
	b := NewBroker[string]()
	publishN(b, 3)

	s1 := NewSubscriber(b, "subscriber-1")
	b.Subscribe(s1)

	s2 := NewSubscriber(b, "subscriber-1") // same ID, different object
	b.Subscribe(s2)                        // no-op: ID already registered

	if got := s2.FetchAll(); len(got) != 0 {
		t.Fatalf("second subscriber with same ID must not consume: got %v", idsOf(got))
	}
	if got := s1.FetchAll(); len(got) != 3 {
		t.Fatalf("registered subscriber must be unaffected: got %v", idsOf(got))
	}
}

// Fetch must hand out copies, not windows into the log: mutating a returned
// message must not corrupt the broker's state.
func TestFetchReturnsCopies(t *testing.T) {
	b := NewBroker[string]()
	b.Publish("original")

	s := subscribe(b, "subscriber-1")
	msg := s.Fetch(1)[0]
	msg.Payload = "corrupted"

	observer := subscribe(b, "subscriber-2") // replays the log from the start
	got := observer.FetchAll()
	if got[0].Payload != "original" {
		t.Fatalf("fetch returned an alias into the log: payload is now %q", got[0].Payload)
	}
}

func TestPublisherDelegatesToBroker(t *testing.T) {
	b := NewBroker[string]()
	p := NewPublisher(b, "publisher-1")

	msg := p.Publish("hello")
	if msg.ID != 1 || msg.Payload != "hello" {
		t.Fatalf("got %+v, want ID 1 payload \"hello\"", msg)
	}
	if p.ID() != "publisher-1" {
		t.Fatalf("ID() = %q, want %q", p.ID(), "publisher-1")
	}
}

// --- misuse fails loudly ---

func TestMisusePanics(t *testing.T) {
	b := NewBroker[string]()
	s := NewSubscriber(b, "subscriber-1")

	mustPanic(t, "Fetch with negative limit", func() { s.Fetch(-1) })
	mustPanic(t, "NewPublisher with nil broker", func() { NewPublisher[string](nil, "p") })
	mustPanic(t, "NewSubscriber with nil broker", func() { NewSubscriber[string](nil, "s") })
	mustPanic(t, "Subscribe with foreign subscriber", func() {
		other := NewBroker[string]()
		other.Subscribe(s) // s belongs to b
	})
}

// --- concurrency ---

// Many publishers writing at once must still produce one log in which every
// message appears exactly once, in increasing ID order.
func TestConcurrentPublishKeepsGlobalOrder(t *testing.T) {
	b := NewBroker[string]()
	const publishers, perPublisher = 8, 200
	total := publishers * perPublisher

	var wg sync.WaitGroup
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perPublisher; i++ {
				b.Publish(fmt.Sprintf("publisher-%d-message-%d", p, i))
			}
		}(p)
	}
	wg.Wait()

	got := idsOf(subscribe(b, "observer").FetchAll())
	if len(got) != total {
		t.Fatalf("fetched %d messages, want %d", len(got), total)
	}
	if !slices.Equal(got, seq(total)) {
		t.Fatal("global publication order violated")
	}
}

// Concurrent consumers of the SAME subscriber must partition the messages
// between them: every message delivered exactly once, every batch in order.
func TestConcurrentFetchOnOneSubscriber(t *testing.T) {
	b := NewBroker[string]()
	const total = 200
	publishN(b, total)

	s := subscribe(b, "subscriber-1")
	const fetchers = 4

	var (
		mu      sync.Mutex
		ids     []int
		batches [][]int
		wg      sync.WaitGroup
	)
	for f := 0; f < fetchers; f++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				batch := s.Fetch(7)
				if len(batch) == 0 {
					return
				}
				mu.Lock()
				ids = append(ids, idsOf(batch)...)
				batches = append(batches, idsOf(batch))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	for i, batch := range batches {
		if !slices.IsSorted(batch) {
			t.Fatalf("batch %d out of order: %v", i, batch)
		}
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	if !slices.Equal(sorted, seq(total)) {
		t.Fatalf("delivery is not exactly-once: %d messages seen, want %d each exactly once", len(ids), total)
	}
}

// The end-to-end storm: several publishers write while several subscribers
// consume concurrently. Every subscriber must end up with every message
// exactly once, in publication order.
func TestConcurrentPublishersAndSubscribers(t *testing.T) {
	b := NewBroker[string]()
	const (
		publishers  = 4
		messages    = 150
		subscribers = 5
	)
	total := publishers * messages

	subs := make([]*Subscriber[string], subscribers)
	for i := range subs {
		subs[i] = subscribe(b, fmt.Sprintf("subscriber-%d", i+1))
	}

	seen := make([][]int, subscribers)
	var pubWG, subWG sync.WaitGroup

	for i, s := range subs {
		subWG.Add(1)
		go func(i int, s *Subscriber[string]) {
			defer subWG.Done()
			for {
				batch := s.Fetch(13)
				if len(batch) == 0 {
					return // caught up for now; publishers may still be writing
				}
				seen[i] = append(seen[i], idsOf(batch)...)
			}
		}(i, s)
	}

	for p := 0; p < publishers; p++ {
		pubWG.Add(1)
		go func(p int) {
			defer pubWG.Done()
			for i := 0; i < messages; i++ {
				b.Publish(fmt.Sprintf("publisher-%d-message-%d", p, i))
			}
		}(p)
	}
	pubWG.Wait()
	subWG.Wait() // consumers are done; no more messages will be published

	// Drain whatever the concurrent consumers did not yet consume.
	for i, s := range subs {
		seen[i] = append(seen[i], idsOf(s.FetchAll())...)
	}

	for i, got := range seen {
		if len(got) != total {
			t.Fatalf("subscriber %d received %d messages, want %d", i, len(got), total)
		}
		sorted := slices.Clone(got)
		slices.Sort(sorted)
		if !slices.Equal(sorted, seq(total)) {
			t.Fatalf("subscriber %d: delivery is not exactly-once and in order", i)
		}
	}
}
