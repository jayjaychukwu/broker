.PHONY: run test race vet tidy

run:
	go run ./cmd/broker

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

tidy:
	go mod tidy
