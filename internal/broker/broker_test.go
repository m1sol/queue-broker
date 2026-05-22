package broker

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestPutGetFIFO(t *testing.T) {
	b := New()
	b.Put("events", "first")
	b.Put("events", "second")

	assertGet(t, b, "events", "first")
	assertGet(t, b, "events", "second")

	if _, ok := b.Get(context.Background(), "events", 0); ok {
		t.Fatal("expected empty queue")
	}
}

func TestLongPollingDeliversToWaitingConsumer(t *testing.T) {
	b := New()
	result := make(chan string, 1)

	go func() {
		msg, ok := b.Get(context.Background(), "events", time.Second)
		if !ok {
			result <- ""
			return
		}
		result <- msg
	}()

	waitForWaiters(t, b, 1)
	b.Put("events", "payload")

	select {
	case got := <-result:
		if got != "payload" {
			t.Fatalf("expected payload, got %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("consumer was not released")
	}

	if stats := b.Stats(); stats.Messages != 0 || stats.Waiters != 0 {
		t.Fatalf("unexpected stats after delivery: %+v", stats)
	}
}

func TestTimeoutRemovesWaiter(t *testing.T) {
	b := New()

	if _, ok := b.Get(context.Background(), "events", 10*time.Millisecond); ok {
		t.Fatal("expected timeout")
	}

	if stats := b.Stats(); stats.Waiters != 0 {
		t.Fatalf("expected no waiters after timeout, got %+v", stats)
	}
}

func TestContextCancellationRemovesWaiter(t *testing.T) {
	b := New()
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan bool, 1)
	go func() {
		_, ok := b.Get(ctx, "events", time.Second)
		done <- ok
	}()

	waitForWaiters(t, b, 1)
	cancel()

	select {
	case ok := <-done:
		if ok {
			t.Fatal("expected cancelled waiter to return false")
		}
	case <-time.After(time.Second):
		t.Fatal("consumer was not cancelled")
	}

	if stats := b.Stats(); stats.Waiters != 0 {
		t.Fatalf("expected no waiters after cancellation, got %+v", stats)
	}
}

func TestConcurrentProducersConsumersNoMessageLoss(t *testing.T) {
	b := New()
	const n = 200

	var producers sync.WaitGroup
	producers.Add(n)
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer producers.Done()
			b.Put("events", fmt.Sprintf("msg-%03d", i))
		}()
	}
	producers.Wait()

	seen := make(map[string]bool, n)
	for i := 0; i < n; i++ {
		msg, ok := b.Get(context.Background(), "events", 0)
		if !ok {
			t.Fatalf("expected message %d", i)
		}
		if seen[msg] {
			t.Fatalf("duplicate message: %q", msg)
		}
		seen[msg] = true
	}

	if len(seen) != n {
		t.Fatalf("expected %d messages, got %d", n, len(seen))
	}
}

func BenchmarkPutGet(b *testing.B) {
	br := New()
	ctx := context.Background()

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		br.Put("bench", "payload")
		if _, ok := br.Get(ctx, "bench", 0); !ok {
			b.Fatal("expected message")
		}
	}
}

func assertGet(t *testing.T, b *Broker, queue, want string) {
	t.Helper()
	got, ok := b.Get(context.Background(), queue, 0)
	if !ok {
		t.Fatalf("expected %q", want)
	}
	if got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}
}

func waitForWaiters(t *testing.T, b *Broker, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if b.Stats().Waiters == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("expected %d waiters, got %+v", want, b.Stats())
}
