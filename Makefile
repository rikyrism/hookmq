.PHONY: up down logs test test-integration lint build e2e kind-up kind-down chaos

up:
	docker compose up -d --build --wait

down:
	docker compose down -v

logs:
	docker compose logs -f api relay worker

test:
	go test -race ./...

test-integration:
	go test -tags integration -count=1 -timeout 15m ./...

lint:
	golangci-lint run ./...

build:
	go build ./...

e2e:
	./scripts/e2e.sh

kind-up:
	./scripts/kind-up.sh

kind-down:
	kind delete cluster --name hookmq

chaos:
	./test/chaos/run.sh
