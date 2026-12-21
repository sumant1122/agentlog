package broker

import (
	"sync"

	"github.com/agentlog/agentlog/pkg/events"
)

const defaultBufferSize = 100

// Subscription represents a live subscriber to a topic.
// If the subscriber falls behind and Events fills up, Lagged is signaled
// so the caller can catch up from the durable event log.
type Subscription struct {
	Events chan events.Event
	Lagged chan struct{}
}

type Broker struct {
	mu          sync.RWMutex
	bufferSize  int
	subscribers map[string]map[*Subscription]struct{}
}

func NewBroker() *Broker {
	return NewBrokerWithBuffer(defaultBufferSize)
}

func NewBrokerWithBuffer(bufferSize int) *Broker {
	if bufferSize <= 0 {
		bufferSize = defaultBufferSize
	}
	return &Broker{
		bufferSize:  bufferSize,
		subscribers: make(map[string]map[*Subscription]struct{}),
	}
}

func (b *Broker) Subscribe(topic string) *Subscription {
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.subscribers[topic]; !exists {
		b.subscribers[topic] = make(map[*Subscription]struct{})
	}

	sub := &Subscription{
		Events: make(chan events.Event, b.bufferSize),
		Lagged: make(chan struct{}, 1),
	}
	b.subscribers[topic][sub] = struct{}{}
	return sub
}

func (b *Broker) Unsubscribe(topic string, sub *Subscription) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if subs, exists := b.subscribers[topic]; exists {
		if _, ok := subs[sub]; ok {
			delete(subs, sub)
			close(sub.Events)
		}
		if len(subs) == 0 {
			delete(b.subscribers, topic)
		}
	}
}

func (b *Broker) Broadcast(topic string, event events.Event) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if subs, exists := b.subscribers[topic]; exists {
		for sub := range subs {
			select {
			case sub.Events <- event:
			default:
				select {
				case sub.Lagged <- struct{}{}:
				default:
				}
			}
		}
	}
}
