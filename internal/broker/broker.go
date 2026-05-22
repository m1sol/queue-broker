package broker

import (
	"context"
	"sync"
	"time"
)

// Broker is an in-memory message broker with named FIFO queues and long-polling consumers.
//
// Delivery semantics:
//   - messages are delivered at most once;
//   - messages inside one queue are delivered in FIFO order;
//   - waiting consumers are served in FIFO order;
//   - data is not persisted and is lost when the process stops.
type Broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

type queue struct {
	messages []string
	waiters  []*waiter
}

type waiter struct {
	ch  chan struct{}
	msg string
	ok  bool
}

// New creates an empty Broker.
func New() *Broker {
	return &Broker{
		queues: make(map[string]*queue),
	}
}

// Put appends msg to the named queue or immediately delivers it to the oldest waiting consumer.
func (b *Broker) Put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueueLocked(name)

	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		w.msg = msg
		w.ok = true
		close(w.ch)
		return
	}

	q.messages = append(q.messages, msg)
}

// Get returns the oldest available message from the named queue.
// If the queue is empty and timeout is positive, Get waits until a producer publishes a message,
// the timeout expires, or ctx is cancelled.
func (b *Broker) Get(ctx context.Context, name string, timeout time.Duration) (string, bool) {
	b.mu.Lock()

	q := b.getQueueLocked(name)

	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		b.mu.Unlock()
		return msg, true
	}

	if timeout <= 0 {
		b.mu.Unlock()
		return "", false
	}

	w := &waiter{ch: make(chan struct{})}
	q.waiters = append(q.waiters, w)

	b.mu.Unlock()

	t := time.NewTimer(timeout)
	defer t.Stop()

	select {
	case <-w.ch:
		return w.msg, true
	case <-t.C:
		return b.cancelWaiter(name, w)
	case <-ctx.Done():
		return b.cancelWaiter(name, w)
	}
}

// Stats returns current broker counters. It is intended for tests and diagnostics.
func (b *Broker) Stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()

	stats := Stats{Queues: len(b.queues)}
	for _, q := range b.queues {
		stats.Messages += len(q.messages)
		stats.Waiters += len(q.waiters)
	}

	return stats
}

// Stats contains current in-memory broker counters.
type Stats struct {
	Queues   int
	Messages int
	Waiters  int
}

func (b *Broker) getQueueLocked(name string) *queue {
	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (b *Broker) cancelWaiter(name string, w *waiter) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// A producer can win the race against timeout/cancellation and deliver the message
	// before the waiter attempts to remove itself from the queue.
	if w.ok {
		return w.msg, true
	}

	q := b.queues[name]
	if q == nil {
		return "", false
	}

	for i, candidate := range q.waiters {
		if candidate == w {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return "", false
		}
	}

	return "", false
}
