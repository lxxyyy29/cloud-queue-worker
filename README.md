# cloud-queue-worker

ops-pilot 云端实测第 6 种：消息队列消费者形态。HTTP 前门只负责入队与观测，
真正的工作异步完成——生产者线程每 15s 入队一个合成订单任务，消费者线程从
SQLite 持久队列 claim 任务，按 ack / 指数退避重试（最多 3 次）/ 死信队列
（DLQ）语义处理。源码公开在本仓库，供 OpsPilot 测试异步形态的诊断：
API 还活着、消费者卡住时，能否从队列积压、lag、DLQ 与 worker 堆栈定位。

## 形态

- 语言：Python 标准库（零第三方依赖），单文件 `app.py`
- 队列：SQLite 持久化（`jobs` 表，status/attempts/available_at），
  重启时 `processing` 未 ack 任务自动回队（at-least-once）
- 故障：`fault/on` 后消费者下游「连接池耗尽」，任务重试 3 次进 DLQ，
  `queue_depth`/`consumer_lag_seconds`/`dlq_depth` 上涨，`/health` 503
  且 components 显示 api UP、consumer/queue DOWN；worker 堆栈进日志
- 恢复：`fault/off` 后消费者恢复；`POST /api/dlq/replay` 把 DLQ 任务重放

## 端点

| 路径 | 鉴权 | 说明 |
|---|---|---|
| `GET /health` | 无 | 健康检查，故障时 503（含 components） |
| `GET /metrics` | 无 | Prometheus 指标：`fault_enabled`、`queue_depth`、`consumer_lag_seconds`、`jobs_processed_total`、`jobs_retried_total`、`dlq_depth` |
| `GET /api/orders` | 无 | 消费者已处理订单（最近 20） |
| `GET /api/queue` | 无 | 队列各状态计数与 lag |
| `POST /api/jobs` | `X-Test-Token` | 手动入队（`{"kind":...,"payload":{...}}`，payload 带 `"poison":true` 为毒丸消息） |
| `POST /api/dlq/replay` | `X-Test-Token` | DLQ 任务全部重放回 pending |
| `GET /fault/on` / `GET /fault/off` | `X-Test-Token` | 注入/恢复消费者故障 |
| `GET /logs` | `X-Test-Token` | 最近日志（含 worker 多行堆栈） |

## 令牌

`TEST_TOKEN` 经 systemd `EnvironmentFile` 注入，不写进源码或本仓库。
无令牌或令牌错误访问受保护端点返回 401。
