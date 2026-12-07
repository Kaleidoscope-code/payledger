export GOWORK=off

.PHONY: proto tidy build test test-race bench-sql run-rpc run-api run-mock docker-up docker-down

proto:
	PATH="$$HOME/go/bin:$$PATH" protoc \
		--proto_path=api/proto \
		--go_out=api/gen --go_opt=paths=source_relative \
		--go-grpc_out=api/gen --go-grpc_opt=paths=source_relative \
		api/proto/ledger/v1/ledger.proto

tidy:
	go mod tidy

build:
	mkdir -p bin
	go build -o bin/order-api ./cmd/order-api
	go build -o bin/ledger-rpc ./cmd/ledger-rpc
	go build -o bin/mock-paygw ./cmd/mock-paygw
	go build -o bin/seed-bench ./cmd/seed-bench

test:
	go test -v ./...

test-race:
	go test -race -count=1 ./...

bench-sql:
	go run ./cmd/seed-bench -driver=sqlite -dsn=/tmp/payledger_bench.db -rows=100000

run-rpc:
	PAYLEDGER_DB_DRIVER=sqlite PAYLEDGER_DB_DSN=payledger_local.db go run ./cmd/ledger-rpc

run-api:
	PAYLEDGER_DB_DRIVER=sqlite PAYLEDGER_DB_DSN=payledger_local.db PAYLEDGER_KAFKA_ENABLED=false PAYLEDGER_RATELIMIT_ENABLED=false go run ./cmd/order-api

run-mock:
	go run ./cmd/mock-paygw

docker-up:
	docker compose -f deploy/docker-compose.yml up --build -d

docker-down:
	docker compose -f deploy/docker-compose.yml down -v
