// Demo: a publisher writes messages to a broker, and two subscribers read
// them back.
package main

import (
	"fmt"

	"github.com/jayjaychukwu/broker/internal/broker"
)

func main() {
	// Create the broker and publisher
	b := broker.NewBroker[string]()
	p := broker.NewPublisher(b, "publisher-1")

	// Publish 5 messages
	for i := 1; i <= 5; i++ {
		msg := p.Publish(fmt.Sprintf("message-%d", i))
		fmt.Printf("published: id=%d payload=%q\n", msg.ID, msg.Payload)
	}

	// Subscribe subscriber-1
	s1 := broker.NewSubscriber(b, "subscriber-1")
	b.Subscribe(s1)

	// Publish 5 more
	for i := 6; i <= 10; i++ {
		msg := p.Publish(fmt.Sprintf("message-%d", i))
		fmt.Printf("published: id=%d payload=%q\n", msg.ID, msg.Payload)
	}

	// Subscribe subscriber-2
	s2 := broker.NewSubscriber(b, "subscriber-2")
	b.Subscribe(s2)

	// Print what each subscriber consumed
	for _, s := range []*broker.Subscriber[string]{s1, s2} {
		fmt.Printf("--- %s ---\n", s.ID())
		for _, msg := range s.FetchAll() {
			fmt.Printf("%s consumed: id=%d payload=%q\n", s.ID(), msg.ID, msg.Payload)
		}
	}
}
