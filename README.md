# PayLedger — Go 交易订单、会员权益与账务流水系统

面向 Go 后端开发工程实践的交易与账务系统，聚焦**跨服务资金一致性、故障可恢复性、按单冻结互斥、Outbox + Kafka 最终一致、安全权限边界、Redis 缓存治理与真实 MySQL 8.4 深分页优化**。

---

## 系统架构

```mermaid
flowchart LR
    Client["Client / 压测脚本"] -->|"HTTP REST + JWT + Idempotency-Key"| API["order-api (Gin HTTP 服务)"]
    API -->|"Lua 滑动窗口限流 / Cache-Aside + singleflight / 分布式锁"| Redis["Redis 7"]
    API -->|"订单状态机 + Outbox 原子事务"| MySQL["MySQL 8.4"]
    API -->|"gRPC + Protobuf (x-internal-token + TraceID + Timeout)"| RPC["ledger-rpc (内部网络账务服务)"]
    RPC -->|"ledger_holds 按单互斥 + 乐观锁账户 + 不可变流水"| MySQL
    API -.->|"超时主动查单 / 批量对账"| MockGW["mock-paygw (故障回调模拟器)"]
    MockGW -->|"HMAC-SHA256 异步回调 (支持并发重复/篡改/掉单)"| API
    API -->|"Outbox Relay 分布式锁防多副本重复"| Kafka["Apache Kafka 4.0 (KRaft)"]
    Kafka -->|"同分区原地重试不跳位 + 幂等发/撤权益"| Consumer["benefit-consumer"]
    Consumer --> MySQL
```

---

## 核心工程与故障恢复能力

1. **按订单冻结互斥与跨 RPC 故障恢复（`ledger_holds` + `order_service.go`）**
   - `ledger_holds` 按唯一 `biz_order_no` 记录每笔冻结状态（`HELD -> CAPTURED | RELEASED`，`CAPTURED -> REFUNDED`），在账务事务内强制同订单扣款与释放严格互斥，绝不误动同一账户下其他兄弟订单的冻结余额。
   - **冻结已提交但 gRPC 回复超时**：订单保持在可恢复状态 `CREATED`（同时主动失效账户缓存避免读到旧余额），支持同 `Idempotency-Key` 安全恢复至 `PAYING`，也支持超时后扫描器查询 `GetOrderHold` 释放冻结款并关单，零资金泄漏。
   - **网关短暂不可用不误关单**：过期对账调用网关查询报错时跳过关单等待下次重试。
   - **退款中断恢复**：退款在账务提交后、订单落盘前失败停在 `REFUNDING` 时，支持再次请求或后台扫描自动幂等推进至 `REFUNDED` 并补发退款 Outbox。
2. **安全边界与幂等参数绑定**
   - 公开注册接口严格由服务端分配 `user` 角色与受控初始余额配置，屏蔽客户端伪造管理员或余额。
   - `ledger-rpc` 在 Docker Compose 中置于内部网络（不暴露宿主机端口），gRPC 一元拦截器强制常时间比对校验 `x-internal-token`。
   - 订单与账务幂等均校验用户归属与核心参数（套餐/金额），相同幂等键携带不同参数返回 `409 Conflict`。
3. **Snowflake 趋势递增 ID、批量对账与试算平衡审计**
   - 订单号与事件 ID 使用 64 位 Snowflake 趋势递增 ID（含时钟回拨保护），避免无序 UUID 导致 InnoDB 索引页分裂。
   - 批量对账接口（`POST /api/v1/admin/reconcile-batch`）核对渠道结算单并自动补单；试算平衡审计接口（`GET /api/v1/admin/audit/trial-balance/:user_id`）数学校验 `账户余额 == 流水累计变动 == 在途冻结总和`。
4. **Kafka 分区连续确认 + 冷启动 Topic 就绪保障 + 退款权益撤销（含乱序墓碑）**
   - 启动消费者前通过 `EnsureTopic` 显式建 3 分区并等待 Leader 就绪，且开启 `WatchPartitionChanges`，彻底消除 `kafka-go` 冷启动 0 分区死等竞态。
   - 消费者失败时在同分区内对同一条消息原地退避重试，耗尽后落盘 `failed_consumer_events` 再提交位点，绝不跳过失败消息。
   - 权益消费者同时处理 `order.paid` 与 `order.refunded`；若 `order.refunded` 早于 `order.paid` 乱序到达，写入 `REVOKED` 墓碑防止晚到支付事件错误激活权益。
5. **真实 MySQL 8.4 `EXPLAIN ANALYZE` 实证调优**
   - 在真实 MySQL 8.4.10（10 万条流水、深度 99,500）上通过 `EXPLAIN ANALYZE` 实证对比：复合索引 `idx_acct_created_id(account_id, created_at, id)` 存在前导等值列 `account_id = ?` 时，MySQL 8 优化器**不会**把行值元组 `(created_at, id) < (?, ?)` 下推为范围扫描（退化为反向扫描 99,522 行，耗时 `56.18ms`，几乎等同深 `OFFSET`）；改为展开谓词 `((created_at < ?) OR (created_at = ? AND id < ?))` 后直接走单次反向 `Index range scan`，仅扫描 **21 行**。

---

## 真实环境验证命令与实测结果

```bash
# 1. 静态检查与全量构建
GOWORK=off go vet ./... && make build

# 2. CI / 无外部依赖全量竞态测试（bufconn gRPC + miniredis + SQLite）
GOWORK=off go test -race -count=1 -coverpkg=./internal/...,./pkg/... ./...

# 3. 真实 MySQL 8.4 + 真实 Redis + 真实 Apache Kafka 4.0 KRaft 集成竞态测试
GOWORK=off PAYLEDGER_TEST_MYSQL_DSN="root:<PASS>@tcp(127.0.0.1:3306)/payledger_test?charset=utf8mb4&parseTime=True&loc=Local" \
  PAYLEDGER_TEST_REDIS_ADDR="127.0.0.1:6379" \
  PAYLEDGER_TEST_KAFKA_BROKERS="127.0.0.1:9092" \
  go test -race -v -count=1 -run TestRealMySQLAndRedisFullFlow ./internal/service

# 4. 真实 MySQL 8.4 10 万条流水深分页与 EXPLAIN ANALYZE 基准
./bin/seed-bench -driver=mysql -dsn="root:<PASS>@tcp(127.0.0.1:3306)/payledger_test?charset=utf8mb4&parseTime=True&loc=Local" -rows=100000
```

- **真实 MySQL 8.4.10 InnoDB + 真实 Redis 7 + 真实 Apache Kafka 4.0.0 KRaft 实测**：`TestRealMySQLAndRedisFullFlow` 全量 `-race` 通过（`2.51s`，覆盖 30 并发 InnoDB 防超扣、同账户兄弟冻结并发扣款 vs 关单、真实 Redis Lua 限流与分布式锁、真实 Kafka 4.0 Outbox 投递与退款权益撤销、试算平衡 100% 守恒）。
- **Docker Compose 全栈冷启动联调实测**（6 容器：MySQL 8.4 + Redis 7 + Apache Kafka 4.0.0 KRaft + 内网 `ledger-rpc` + `order-api` + `mock-paygw`）：注册 → 下单 gRPC 冻结 → 5 并发 HMAC 回调 → 真实 Kafka 4.0 发放权益（`ACTIVE`） → 退款经 Kafka 4.0 撤销权益（`REVOKED`） → 试算平衡 `balanced=true`，消费组 `payledger-benefit-consumer` 3 分区全部接管且 `LAG = 0`。
- **真实 MySQL 8.4.10 10 万行深度 99,500 分页实测**：

| 查询方式 | 端到端耗时 | MySQL `EXPLAIN ANALYZE` 实测 | 相对 `OFFSET` |
| --- | --- | --- | --- |
| `OFFSET 99500 LIMIT 20` | `57.48ms` | 扫描并丢弃 99,500 行 | `1.00x` |
| 行值元组 `(created_at, id) < (?, ?)` | `56.18ms` | `Index lookup` 扫描 **99,522 行**（未下推范围） | `1.02x` |
| **展开谓词 `ListEntriesCursor`（已上线）** | **`557µs`** | `Index range scan` 仅扫描 **21 行**，SQL 执行 **`35µs`** | **`103.14x`** |

---

## 企业级容器编排（Docker Compose + Apache Kafka 4.0 KRaft）

```bash
# 启动全栈（MySQL 8.4 + Redis 7 + Kafka 4.0 KRaft + ledger-rpc 内部网络 + order-api + mock-paygw）
make docker-up
# 如需同时启动 Kafka UI (http://localhost:8085) 观测 Topic/Partition/Lag：
docker compose -f deploy/docker-compose.yml --profile ui up -d
```

接口契约见 [api/openapi.yaml](api/openapi.yaml)，CI 见 [.github/workflows/ci.yml](.github/workflows/ci.yml)。
