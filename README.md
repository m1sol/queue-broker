# queue-broker

`queue-broker` is a small in-memory HTTP message broker written in Go. It is designed as a compact backend engineering exercise around FIFO queues, long polling, cancellation, timeouts, and concurrent correctness.

## Features

- Named in-memory queues.
- FIFO message delivery inside one queue.
- Long-polling consumers with timeout support.
- Request cancellation via `context.Context`.
- Concurrent producers and consumers.
- Unit tests, HTTP handler tests, race-detector friendly implementation, and a benchmark.

## API

Start the server:

```bash
go run ./cmd/queue-broker 8080
```

Put a message into a queue:

```bash
curl -X PUT 'http://localhost:8080/events?v=hello'
```

Get a message from a queue:

```bash
curl 'http://localhost:8080/events'
```

Long-poll for up to 10 seconds:

```bash
curl 'http://localhost:8080/events?timeout=10'
```

## Delivery semantics

This broker intentionally keeps the semantics simple:

- **At-most-once delivery**: once a message is returned to a consumer, it is removed from memory.
- **FIFO per queue**: queued messages are returned in insertion order.
- **FIFO waiters**: if consumers are waiting, the oldest waiter receives the next produced message.
- **No persistence**: messages are lost when the process stops.
- **No acknowledgement protocol**: this is not a durable queue and does not try to provide exactly-once delivery.

## Architecture

The implementation uses a single broker-level mutex and per-queue slices for pending messages and waiting consumers.

The important race-sensitive path is long polling:

1. `Get` creates a waiter and releases the mutex.
2. The goroutine waits for either a producer, timeout, or request cancellation.
3. If timeout/cancellation wins, the waiter removes itself from the queue.
4. If a producer wins at the same time, the waiter detects that the message was already delivered and returns it instead of dropping it.

This design favors correctness and readability over maximum scalability. A production-grade version would likely use sharded locks, queue cleanup, metrics, limits, persistence, and an acknowledgement protocol.

## Project layout

```text
cmd/queue-broker/       HTTP server entrypoint
internal/broker/        In-memory broker implementation and tests
internal/httpapi/       HTTP API adapter and tests
.github/workflows/      CI configuration
```

## Development

Run tests:

```bash
go test ./...
```

Run tests with the race detector:

```bash
go test -race ./...
```

Run benchmark:

```bash
go test -bench=. ./internal/broker
```

Format code:

```bash
gofmt -w ./cmd ./internal
```

## Why this project exists

The goal is to demonstrate practical Go backend skills on a focused problem:

- concurrency primitives;
- synchronization;
- HTTP API design;
- timeout and cancellation handling;
- deterministic behavior under concurrent producers and consumers;
- test coverage for race-sensitive logic.
