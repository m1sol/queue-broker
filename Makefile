.PHONY: test race bench run fmt

test:
	go test ./...

race:
	go test -race ./...

bench:
	go test -bench=. ./internal/broker

run:
	go run ./cmd/queue-broker 8080

fmt:
	gofmt -w ./cmd ./internal
