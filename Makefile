.PHONY: tidy test test-race lint run-mock run-gateway up down logs smoke

# 额外启用的 compose profile，逗号分隔，例如 make up PROFILES=obs,data
PROFILES ?=
COMPOSE = COMPOSE_PROFILES=$(PROFILES) docker compose -f deploy/docker-compose.yml

tidy:
	go mod tidy

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

lint:
	go vet ./...

run-mock:
	go run ./cmd/mockllm

run-gateway:
	GATEWAY_LOG__FORMAT=text go run ./cmd/gateway -config configs/gateway.yaml

up:
	$(COMPOSE) up --build -d

# down 总是包含全部 profile，避免遗留容器
down:
	COMPOSE_PROFILES='*' docker compose -f deploy/docker-compose.yml down

logs:
	$(COMPOSE) logs -f

smoke:
	./scripts/smoke.sh
