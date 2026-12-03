// Package broker implements an in-memory publish-subscribe message broker:
// an append-only log with one read cursor per subscriber, guarded by a mutex.
//
// Messages are delivered in publication order and at most once per subscriber.
// Subscribing starts at the beginning of the log, so late subscribers replay
// history, and subscribing the same subscriber twice is a no-op.
package broker

import (
	"sync"
	"time"
)

// Message is one entry in a Broker's log; it is immutable once published.
type Message[T any] struct {
	// ID is the broker-assigned sequence number, starting at 1. It defines
	// the global publication order.
	ID int

	// Payload carries the message content; treat it as immutable once published.
	Payload T

	// PublishedAt records when the broker accepted the message, in UTC.
	PublishedAt time.Time
}

// Broker is an in-memory publish-subscribe message broker, safe for
// concurrent use. The zero value is not usable; create one with NewBroker.
type Broker[T any] struct {
	mu   sync.Mutex
	log  []Message[T] // append-only; the entry at index i has ID i+1
	subs map[string]*Subscriber[T]
}

// NewBroker returns an empty Broker ready to use.
func NewBroker[T any]() *Broker[T] {
	return &Broker[T]{subs: make(map[string]*Subscriber[T])}
}

// Publish appends one message to the log and returns the stored Message.
func (b *Broker[T]) Publish(payload T) Message[T] {
	b.mu.Lock()
	defer b.mu.Unlock()

	msg := Message[T]{
		ID:          len(b.log) + 1,
		Payload:     payload,
		PublishedAt: time.Now().UTC(),
	}
	b.log = append(b.log, msg)
	return msg
}

// Subscribe registers s and starts delivery from the beginning of the log.
// It is idempotent: a repeated subscribe preserves the read position.
func (b *Broker[T]) Subscribe(s *Subscriber[T]) {
	if s.broker != b {
		panic("broker: Subscribe called with a subscriber that does not belong to this broker")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.subs[s.id]; exists {
		return // already subscribed: no-op, position preserved
	}
	b.subs[s.id] = s
}

// Publisher is a thin, stateless named actor that writes messages to a Broker.
type Publisher[T any] struct {
	id     string
	broker *Broker[T]
}

// NewPublisher creates a publisher bound to b.
func NewPublisher[T any](b *Broker[T], id string) *Publisher[T] {
	if b == nil {
		panic("broker: NewPublisher requires a non-nil broker")
	}
	return &Publisher[T]{id: id, broker: b}
}

// ID returns the publisher's identifier.
func (p *Publisher[T]) ID() string { return p.id }

// Publish delegates to Broker.Publish.
func (p *Publisher[T]) Publish(payload T) Message[T] {
	return p.broker.Publish(payload)
}

// Subscriber is one consumer position on a Broker's log, safe for concurrent use.
type Subscriber[T any] struct {
	id     string
	broker *Broker[T]
	cursor int // index of the next log entry this subscriber has not consumed
}

// NewSubscriber creates a subscriber bound to b. It receives nothing until
// Broker.Subscribe activates it.
func NewSubscriber[T any](b *Broker[T], id string) *Subscriber[T] {
	if b == nil {
		panic("broker: NewSubscriber requires a non-nil broker")
	}
	return &Subscriber[T]{id: id, broker: b}
}

// ID returns the subscriber's identifier.
func (s *Subscriber[T]) ID() string { return s.id }

// Fetch returns up to n messages in publication order and advances the cursor.
// It returns fewer than n when fewer are unconsumed, and nothing when the
// subscriber is caught up or not subscribed.
func (s *Subscriber[T]) Fetch(n int) []Message[T] {
	if n < 0 {
		panic("broker: Fetch requires a non-negative limit")
	}

	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	return s.fetchLocked(n)
}

// FetchAll returns every unconsumed message and advances the cursor to the end
// of the log.
func (s *Subscriber[T]) FetchAll() []Message[T] {
	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	return s.fetchLocked(-1)
}

// fetchLocked returns up to limit unconsumed messages (limit < 0: all) and
// advances the cursor. Callers must hold s.broker.mu.
//
// The membership check compares pointers: a second Subscriber object reusing
// a registered ID is not the registered one, so it fetches nothing.
func (s *Subscriber[T]) fetchLocked(limit int) []Message[T] {
	if s.broker.subs[s.id] != s {
		return nil // not subscribed (or another subscriber owns this ID)
	}

	available := len(s.broker.log) - s.cursor
	if available == 0 {
		return nil // fully caught up
	}
	if limit >= 0 && limit < available {
		available = limit
	}

	// Return a fresh copy, never a window into the log: aliasing the log's
	// backing array would let callers mutate broker state in place.
	batch := make([]Message[T], available)
	copy(batch, s.broker.log[s.cursor:s.cursor+available])
	s.cursor += available
	return batch
}
