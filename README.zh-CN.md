> 中文版本。English version: [README.md](README.md)

# llm-gateway

高性能 LLM 推理网关与可观测性平台（Go）。当前进度：**Phase 7a —— 经 Kafka 写入 PostgreSQL 账本的用量计量**（Phase 1：OpenAI 兼容接口、流式转发、Mock 上游、指标框架；Phase 2：多租户、API Key 认证、Admin API；Phase 3：分布式限流与上游保护；Phase 4：Key 池、熔断、重试与 Fallback；Phase 5：指标、SLO 告警与 Grafana dashboard；Phase 6：响应缓存——精确缓存、singleflight 与语义缓存，阈值经实测评估）。设计文档见 [docs/DESIGN.md](docs/DESIGN.md)。

## 快速开始

需要 **Go 1.26+**（`go.mod` 的 go 指令，由 prometheus/client_golang 等依赖决定）与 Docker Compose v2。

```bash
make tidy               # 拉取依赖
make test-race          # 单元测试 + 竞态检测（不需要 Docker）
make test-integration   # 集成测试：testcontainers 启动 PG/Redis（需要 Docker）

# Docker 启动：gateway + mockllm + postgres + redis-stack，migrate 容器先执行迁移
export ADMIN_TOKEN=$(openssl rand -hex 32)   # 不设置则不启动 Admin API
make up                    # 后台运行；make logs 查看日志，make down 停止全部
make up PROFILES=obs       # 再加 Prometheus(:9090) + Grafana(:3000)
make up PROFILES=metering  # 再加 Kafka + 计量消费服务；网关随之开始记录用量
make smoke                 # 冒烟测试：通过 Admin API 建租户和 key，再验证认证、流式、故障注入等
make metering-e2e          # 有破坏性：暂停 Kafka、给网关发 SIGTERM，检查每个请求恰好计一次

# make down 保留数据卷：租户和 key（Postgres）、配额用量、上游 key 冷却和去重状态（主 Redis，AOF）、
# Prometheus 数据，下次 make up 都会延续。响应缓存（redis-cache）不持久化。
make reset                 # 从干净状态开始：删除 Postgres、Redis、Prometheus、Kafka 和计量磁盘缓冲数据卷，
                           # 保留已下载的 embedding 模型
make reset-all             # 删除全部数据卷，包括 embedding 模型缓存（下次启动需重新下载约 470MB）

# 宿主机端口冲突时可覆盖：GATEWAY_HOST_PORT / ADMIN_HOST_PORT / MOCK_HOST_PORT / MOCK_B_HOST_PORT /
# POSTGRES_HOST_PORT / REDIS_HOST_PORT / PROMETHEUS_HOST_PORT / GRAFANA_HOST_PORT，例如：
MOCK_HOST_PORT=19000 MOCK_B_HOST_PORT=19001 REDIS_HOST_PORT=16379 make up
MOCK=http://localhost:19000 MOCK_B=http://localhost:19001 make smoke
```

本地直接运行（PG/Redis 用 compose 起的）：`make migrate && make run-gateway`，另一个终端 `make run-mock`。

## 使用

```bash
# 1. 管理员创建租户和 key（Admin API 只监听 127.0.0.1:8081；写操作必须带 X-Admin-Actor）
A=(-H "Authorization: Bearer $ADMIN_TOKEN" -H "X-Admin-Actor: alice")
curl -s "${A[@]}" localhost:8081/admin/tenants -d '{"name":"acme"}'
curl -s "${A[@]}" localhost:8081/admin/keys -d '{"tenant_id":"<id>","name":"ci","allowed_models":["*"],"rpm_limit":60,"tpm_limit":100000}'
#    响应中的 api_key 只出现这一次

# 2. 任何 OpenAI SDK 改 base_url 即可接入
curl -s localhost:8080/v1/chat/completions -H "Authorization: Bearer sk-gw-..." \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}'
```

Admin API：`/admin/tenants`、`/admin/keys`、`/admin/keys/{id}/quota`、`/admin/usage`、`/admin/usage/upstream`、`/admin/audit`，详见 DESIGN.md §10.5。

用量计量（DESIGN.md §17）：每个进入缓存查询或路由的请求都产生一个用量事件，以不阻塞请求的方式发往 Kafka；`cmd/metering` 把它们累加进 `usage_daily`（按 key、模型和单价快照）和 `upstream_usage_daily`（按上游 key 记录每次上游尝试，用来和上游账单对账）。
- 恰好计一次：事件带网关生成的 `event_id`（不用客户端的 `X-Request-ID`，它可能重复）；消费端在一个 PostgreSQL 事务里完成整批的去重和累加，事务提交后才提交 Kafka offset。
- Kafka 不可用时：事件写入数据卷上的磁盘缓冲（每个实例 1 GiB），Kafka 恢复后补发；broker 挂起而不是拒绝连接时，看门狗同样会把事件转入磁盘缓冲。关闭时，队列里的事件在关闭超时内发出，发不出的写入磁盘缓冲。
- 已用真实的 Kafka 和 PostgreSQL 验证：发送过程中 broker 挂起、消费者在事务提交后、offset 提交前被杀、内存里还有事件时收到 SIGTERM——每个请求都恰好计一次。
禁用 key 后亚秒级生效；Pub/Sub 消息丢失时最坏 30s（L1 TTL），Redis 删除失败时最坏 5min（L2 TTL），见 §10.3。

限流（DESIGN.md §11）：每个 key 的 RPM、TPM 与日/月 token 配额在一个 Redis Lua 脚本里原子检查，被拒绝的请求不消耗任何额度。
每个响应都带 OpenAI 格式的 `x-ratelimit-{limit,remaining,reset}-{requests,tokens}`，429 带 `Retry-After`。
TPM 按“prompt 估算 + 输出上限”预扣，请求结束后按上游真实 usage 多退少补；上游侧有 Redis 令牌桶（速率）和本地信号量（并发），打满时最多等 2s，之后返回 503。
Redis 故障时（50ms 超时，连续 5 次失败后短路 5s）默认退化为进程内令牌桶（每实例 1/N 额度）。

多实例准确性（集成测试）：3 个实例、3 秒内发起 32422 次请求（约为上界的 180 倍），放行 179 次，理论上界 180。
容错（DESIGN.md §14）：每个 provider 可配置多把上游 key（平滑加权轮询，401/402/429 冷却并透明换 key）；
每个目标一个滑动窗口熔断器（失败率 + 流式按 TTFT 的慢调用率）；5xx/连接错误在首个 chunk 之前重试一次（full jitter，重试流量 ≤ 10%），超时直接 fallback；
fallback 按别名的目标链进行，按请求所需能力（tools / json_schema / vision）跳过不支持的目标。
响应头 `X-Gateway-Provider`、`X-Gateway-Fallback`、`X-Gateway-Attempts`（如 `mock/mock-1#m1:500,mock-b/mock-1#b0:ok`）便于排查。

prompt 估算对 DeepSeek 的实测偏差：英文 估算/实际 ≈ 1.17，中文 ≈ 1.36（DeepSeek 对中文更省 token），均为高估、对账时退还，详见 DESIGN.md §11.3。

指标：`curl localhost:8080/metrics`（`llm_*`、`gateway_auth_*`、`gateway_redis_*`、`gateway_processing_seconds`、`gateway_resilience_wait_seconds`、Go runtime 指标）。

可观测性（DESIGN.md §15）：`make up PROFILES=obs` 后 Grafana（:3000）自动加载 “LLM Gateway” dashboard（总览 / 成本 / 缓存 / 容错，`model`、`provider`、`tenant` 变量）。
dashboard 由 `tools/dashgen` 生成（`make dashboards`），`go run ./tools/dashgen -check http://localhost:9090` 检查每个面板都有数据。
告警按多窗口、多燃烧率定义 SLO（可用性 99.5%：只统计网关最终没能救回的失败；网关处理开销 99% < 50ms；流式 TTFT 95% < 3s），规则测试 `make test-rules`。

接入真实上游：`export DEEPSEEK_API_KEY=...` 后启动，模型名使用 `chat-default`。

## 目录

| 路径 | 说明 |
|---|---|
| `cmd/gateway` | 网关入口：`serve`（默认）与 `migrate up/down/status` 子命令 |
| `cmd/mockllm` | 模拟上游（延迟、错误率、429、挂起均可配置，运行时可改） |
| `internal/openai` | OpenAI 协议类型；未知字段透传；统一错误格式 |
| `internal/provider` | Provider/Stream 接口、错误分类、注册表、Key 池（SWRR + Redis 共享冷却） |
| `internal/provider/openaicompat` | DeepSeek / OpenAI / mock 共用的适配器与 SSE 解析器 |
| `internal/router` | 模型别名 → 有序目标列表；编排器：能力匹配、熔断、选 key、重试、fallback |
| `internal/resilience` | 滑动窗口熔断器、full jitter 退避、重试预算 |
| `internal/api` | `/v1/chat/completions`、`/v1/models`、SSE 写出、错误映射 |
| `internal/server` | 中间件（request_id、访问日志、panic 恢复）、健康检查、`/metrics`、优雅关闭 |
| `internal/observability` | slog 日志、request_id、Prometheus 指标（全部指标集中定义） |
| `deploy/` | Dockerfile、compose（按 profile 分组）、Prometheus 与 Grafana provisioning |
| `internal/config` | YAML + 环境变量 |
| `internal/auth` | API Key 生成与校验、L1/L2 认证缓存、Pub/Sub 失效、延迟双删 |
| `internal/admin` | Admin API：静态 token、X-Admin-Actor、审计 |
| `internal/store` | PostgreSQL 访问层（pgx）、事务内审计、goose 迁移 |
| `internal/ratelimit` | 令牌桶 Lua 脚本、TPM 预扣与对账、配额、Redis 短路与降级、上游速率/并发保护 |
| `internal/tokenize` | tiktoken（o200k_base，离线编码表）估算 prompt tokens |
| `tools/dashgen` | 生成 Grafana dashboard JSON，并检查面板表达式与数据 |
| `deploy/prometheus/rules`、`tests` | SLO 记录规则与告警、promtool 规则测试 |
| `tools/tokencheck` | 对比 tiktoken 估算与上游真实 prompt_tokens（需要真实 API key） |
| `internal/metering`、`cmd/metering` | 用量事件：带磁盘缓冲的发送端（网关侧）、批量写入 PostgreSQL 账本的消费端 |
| `internal/cache` | 响应缓存：精确缓存、singleflight、语义缓存（RediSearch HNSW、TEI 向量、语言白名单、embedding 并发上限） |
| `tools/semeval` | 语义缓存阈值评测：数据集下载与生成、句对与检索评测、语言识别检查 |
| `tools/cachereplay` | 负载下的 embedding 延迟、放弃请求与并发上限实验 |
| `loadtest/` | 压测：compose 覆盖文件（CPU 绑核、内存上限、Nginx）、k6 脚本、各场景执行脚本、已提交的结果 |
| `tools/loadreport` | 根据已提交的压测结果生成 `docs/loadtest-report.md` |
| `tools/clockcheck` | 测量前检查 WSL2 虚拟机时钟（相对宿主机的速率、墙上时钟跳变、调度停顿） |
| `internal/testinfra` | 集成测试用的 testcontainers（每个测试独立 schema / Redis 前缀） |
| `migrations/` | goose SQL 迁移，embed 进二进制 |

## 语义缓存评测使用的数据集与模型

语义缓存阈值使用公开数据集加少量自建数据评测（DESIGN.md §16.10）。本仓库不再分发公开数据：`go run ./tools/semeval/fetch` 在评测时下载留出划分，仓库只提交校验和（`tools/semeval/data/public_manifest.json`）。

| 数据集 | 用途 | 来源与许可 |
|---|---|---|
| Quora Question Pairs (QQP) | 英文句对；检索评测的填充问题 | Quora，经 GLUE 基准（`nyu-mll/glue`，配置 `qqp`）获取。使用受 Quora 服务条款约束（非商业用途）。 |
| PAWS（`labeled_final`） | 英文对抗句对 | Google Research，[google-research-datasets/paws](https://github.com/google-research-datasets/paws)。"可用于任何目的"，数据来源：Google LLC。Zhang, Baldridge and He, *PAWS: Paraphrase Adversaries from Word Scrambling*, NAACL 2019。 |
| PAWS-X（`zh`） | 中文句对 | Google Research，条款同 PAWS。Yang, Zhang, Tar and Baldridge, *PAWS-X: A Cross-lingual Adversarial Dataset for Paraphrase Identification*, EMNLP 2019。 |
| 自建难负例（`tools/semeval/data/anchors.jsonl`） | 英文实体 / 数字 / 时间单位难负例 | 本项目用 DeepSeek 生成；提示词见 `tools/semeval/gen/main.go`。 |

Embedding 模型：[intfloat/multilingual-e5-small](https://huggingface.co/intfloat/multilingual-e5-small)（MIT，默认）与 [BAAI/bge-small-en-v1.5](https://huggingface.co/BAAI/bge-small-en-v1.5)（MIT，仅英文对比），由 [text-embeddings-inference](https://github.com/huggingface/text-embeddings-inference) 提供服务。注意 multilingual-e5 的训练数据包含 Quora 重复问题，QQP 上的结果可能偏乐观。

## 语义缓存评测结果

multilingual-e5-small，test 划分，阈值在 tune 划分上选定；索引为 2 万条的 RediSearch HNSW。完整说明见 DESIGN.md §16.10；报告与逐阈值数据见 [`tools/semeval/results/`](tools/semeval/results/)。

| 数据集 | 阈值 | 正确命中 | 错误命中 | 误命中 |
|---|---:|---:|---:|---:|
| 英文，QQP + 自建（合并） | **0.993** | 19.6% | 0.9% | 0.9% |
| QQP（公开） | 0.993 | 6.8% | 1.4% | 0.7% |
| 自建难负例 | 0.993 | 44.7% | 0.0% | 1.7% |
| PAWS / PAWS-X 中文（公开，对抗） | 到 0.999 也没有阈值能把错误类命中压到 1% 以内 | | | |

- **正确命中**（correct hit）：改写问题命中了自己对应的缓存问题。**错误命中**（wrong hit）：改写问题命中了*另一个*缓存问题（用户拿到别的问题的答案）。**误命中**（false hit）：不应命中的问题（措辞相同，但实体 / 数字 / 单位不同）命中了任意缓存条目。阈值要求（错误命中 + 误命中）占全部查询不超过 1%。
- 网关默认 `semantic_threshold` 为 0.993。默认只有英文查询使用语义缓存（`cache.embedding.semantic_languages: [en]`），其他语言一律只用精确缓存：PAWS-X 上没有任何阈值能让中文安全，未评测的语言同样无法证明安全。embedding 服务运行的不是评测过的模型时，网关启动时会给出警告。
- 英文阈值不计入 PAWS：e5-small 分不开只交换了角色或语序的句子，这是已知局限。
- 自建数据为 LLM 盲审，另一 LLM 会话交叉复核，作者确认（最后一轮 89 对一致率 96.6%），不是人工审核的数据集。
- QQP 的错误命中偏悲观：所选阈值下的 38 条中有 37 条命中的是同义但 QQP 未标为重复的问题（LLM 审核，未交叉复核；数字未据此调整）。
- **bge-small-en-v1.5**（仅英文的备选模型，阈值 0.988）：英文合并正确命中 22.4%，错误类命中 1.03%；自建集正确命中 52.2%（e5 为 44.7%）；PAWS 在 0.999 时误命中 8.2%（e5 为 24.8%）。阈值因模型而异，每个模型都要单独评测。详见 DESIGN.md §16.10。
- **Embedding 延迟**（multilingual-e5-small，text-embeddings-inference 纯 CPU，4 vCPU）：单个问题约 15ms，吞吐上限约 90 次/秒；语义查找在 50 次/秒以内时 P99 不超过 150ms 预算。默认每个网关实例最多 8 个 embedding 调用同时在途：到 120 次/秒时超时率仍 ≤ 0.6%（不设上限时 97% 超时），超出上限的查找立即跳过语义缓存。详见 DESIGN.md §16.11 与 [`tools/cachereplay/results/`](tools/cachereplay/results/)。

![检索评测：各比率随阈值的变化](tools/semeval/results/intfloat_multilingual-e5-small_retrieval.svg)

## 压测

在一台开发机上测量网关本身的开销和负载下的行为（DESIGN.md §18）。核心指标是网关增加的延迟：以网关自身的处理耗时直方图为准，并用同样的负载分别经过网关和直连 mock 上游做交叉验证。每轮都用固定到达速率（k6 `constant-arrival-rate`，避免协同遗漏），开启 Kafka 计量，至少重复 3 次，并检查用量账本记录的请求数与 k6 完成的请求数完全一致。压测机、网关和依赖服务绑在同一台 4 vCPU WSL2 虚拟机的不同核上，因此测出的上限属于这台机器，而不是网关。

完整结果见 [`docs/loadtest-report.md`](docs/loadtest-report.md)，由 `go run ./tools/loadreport` 根据 [`loadtest/results/`](loadtest/results/) 生成，附 Grafana 截图。摘要（3 轮中位数，范围见报告；mock 上游固定延迟 50 ms）：

| 项目 | 结果 | 条件 |
|---|---|---|
| 网关开销，非流式 | P50 1.3 ms；P99 5.3 / 8.1 / 13.2 ms | 150 / 300 / 450 请求/秒，单实例绑 2 个 vCPU，开启计量，关闭缓存；网关处理耗时直方图，每个窗口 1.7 万–5.2 万个请求 |
| 网关开销，流式（50 token） | P50 1.4–1.6 ms；P99 6.4 / 7.5 / 10.5 ms | 25 / 50 / 100 条流/秒；在 mock 能支撑的范围内未观察到网关的流式拐点 |
| 客户端增加的延迟 | P50 +2.2 ms（非流式），+2.5–3.0 ms（流式） | 经过网关与直连 mock 对比；P99 差值以本机的测量噪声底线为参照（见报告） |
| 并发流 | 约 1000 条 SSE 流同时进行，全部完成；RSS 峰值 281 MiB | 单实例，内存上限 768 MiB；goroutine 和 fd 回到运行前水平，强制 GC 后堆内存也回落 |
| 三实例限流 | RPM：放行 2399，上限 2400；TPM：放行 239,496 token，上限 240,000 | Nginx 后 3 个实例，100 请求/秒持续 3 分钟，3 轮结果相同 |
| 上游 50% 失败 | 客户端成功率 100%；熔断打开，回退接管 | 150 请求/秒，注入错误 120 秒；50% 挂起时同样 100% 成功，每个挂起请求要等该场景所用的 5 秒总超时（DESIGN §12 第 18–19 条） |
| 计量 | 每一轮的用量账本都与完成的请求数一致（累计超过一百万个请求） | Kafka 发布、批量消费、PostgreSQL 账本 |
| 缓存回放 | Zipf s = 1.0：命中 85.5%（语义命中 23.2%）；语义命中 P50 27 ms，未命中 80 ms | 974 个问题、50% 请求为改写、从空缓存开始——只说明机制有效，不代表生产命中率 |

测出的上限属于这台 4 vCPU 的 WSL2 虚拟机（压测机、网关、mock 和所有依赖同在一台），而不是网关本身。复现方法：

```bash
METERING_BROKERS=kafka:9092 ADMIN_TOKEN=... docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.loadtest.yml \
  --profile metering --profile obs up -d
loadtest/calibrate.sh                                   # 先确认 mock 不是瓶颈（§18.4）
MODE=unary RATES="150 300 450" loadtest/baseline.sh     # 经过网关和直连 mock，各 3 轮
loadtest/streams.sh; KIND=error loadtest/fault.sh; PART=rpm loadtest/multi.sh
go run ./tools/loadreport
```
