.PHONY: up down server worker scheduler test test-integration lint build

REDIS_ADDR    ?= localhost:6379
POSTGRES_DSN  ?= postgres://queued:queued@localhost:5432/queued?sslmode=disable
WORKER_COUNT  ?= 4
MAX_RETRIES   ?= 3
LOG_LEVEL     ?= info

export REDIS_ADDR
export POSTGRES_DSN
export WORKER_COUNT
export MAX_RETRIES
export LOG_LEVEL

up:
	docker compose up -d

down:
	docker compose down

build:
	go build ./...

server:
	go run ./cmd/server

worker:
	go run ./cmd/worker

scheduler:
	go run ./cmd/scheduler

test:
	go test ./...

test-integration:
	INTEGRATION=true go test -tags=integration ./...

lint:
	golangci-lint run

tidy:
	go mod tidy
