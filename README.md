# llm-gateway

高性能 LLM 推理网关与可观测性平台（Go）。当前进度：**Phase 1 —— 项目骨架、OpenAI 兼容接口、流式转发、Mock 上游、指标框架**。设计文档见 [docs/DESIGN.md](docs/DESIGN.md)。

## 快速开始

需要 **Go 1.26+**（`go.mod` 的 go 指令，由 prometheus/client_golang 等依赖决定）与 Docker Compose v2。

```bash
make tidy          # 拉取依赖并生成 go.sum
make test-race     # 单元测试 + 竞态检测

# 本地运行（两个终端）
make run-mock
make run-gateway
make smoke         # 冒烟测试

# 或者 Docker 启动（后台运行；make logs 查看日志，make down 停止全部）
make up                    # gateway + mockllm
make up PROFILES=obs       # 再加 Prometheus(:9090) + Grafana(:3000)
# 宿主机端口冲突时可覆盖：MOCK_HOST_PORT / GATEWAY_HOST_PORT / PROMETHEUS_HOST_PORT / GRAFANA_HOST_PORT
MOCK_HOST_PORT=19000 make up PROFILES=obs && MOCK=http://localhost:19000 make smoke
```

指标：`curl localhost:8080/metrics`（`llm_*`、`gateway_inflight_requests`、Go runtime 指标）。

接入真实上游：`export DEEPSEEK_API_KEY=...` 后启动，模型名使用 `chat-default`。

## 目录

| 路径 | 说明 |
|---|---|
| `cmd/gateway` | 网关入口：加载配置、组装依赖、信号处理 |
| `cmd/mockllm` | 模拟上游（延迟、错误率、429、挂起均可配置，运行时可改） |
| `internal/openai` | OpenAI 协议类型；未知字段透传；统一错误格式 |
| `internal/provider` | Provider/Stream 接口、错误分类、注册表 |
| `internal/provider/openaicompat` | DeepSeek / OpenAI / mock 共用的适配器与 SSE 解析器 |
| `internal/router` | 模型别名 → 有序目标列表（fallback 链） |
| `internal/api` | `/v1/chat/completions`、`/v1/models`、SSE 写出、错误映射 |
| `internal/server` | 中间件（request_id、访问日志、panic 恢复）、健康检查、`/metrics`、优雅关闭 |
| `internal/observability` | slog 日志、request_id、Prometheus 指标（全部指标集中定义） |
| `deploy/` | Dockerfile、compose（按 profile 分组）、Prometheus 与 Grafana provisioning |
| `internal/config` | YAML + 环境变量 |
