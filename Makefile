.PHONY: tidy test test-race test-integration test-rules lint run-mock run-gateway migrate up down logs smoke

# 额外启用的 compose profile，逗号分隔，例如 make up PROFILES=obs,data
PROFILES ?=
COMPOSE = COMPOSE_PROFILES=$(PROFILES) docker compose -f deploy/docker-compose.yml

tidy:
	go mod tidy

# 单元测试：不需要 Docker
test:
	go test ./...

test-race:
	go test -race -count=1 ./...

# 集成测试：testcontainers 启动 PG/Redis。-p 2 限制同时运行的测试进程（即同时存在的容器套数）
test-integration:
	go test -tags integration -race -count=1 -p 2 ./...

# 告警与记录规则：promtool check + test（用 Prometheus 镜像里的 promtool，不需要本机安装）
PROMTOOL = docker run --rm -v $(CURDIR)/deploy/prometheus:/prom -w /prom --entrypoint promtool prom/prometheus:v3.5.0
test-rules:
	$(PROMTOOL) check rules rules/slo.yml rules/alerts.yml
	$(PROMTOOL) test rules tests/slo_test.yml tests/alerts_test.yml

lint:
	go vet ./...
	go vet -tags integration ./...

run-mock:
	go run ./cmd/mockllm

run-gateway:
	GATEWAY_LOG__FORMAT=text go run ./cmd/gateway -config configs/gateway.yaml

migrate:
	go run ./cmd/gateway -config configs/gateway.yaml migrate up

up:
	$(COMPOSE) up --build -d

# down 总是包含全部 profile，避免遗留容器
down:
	COMPOSE_PROFILES='*' docker compose -f deploy/docker-compose.yml down

logs:
	$(COMPOSE) logs -f

smoke:
	./scripts/smoke.sh
