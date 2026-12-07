# PayLedger — Go 交易订单、会员权益与账务流水系统

面向 Go 后端开发工程实践的交易与账务系统，聚焦**跨服务资金一致性、故障可恢复性、按单冻结互斥、Outbox + Kafka 最终一致、安全权限边界、Redis 缓存治理与深分页优化**。

---

## 系统架构

```mermaid
flowchart LR
    Client["Client / 压测脚本"] -->|"HTTP REST + JWT + Idempotency-Key"| API["order-api (Gin HTTP 服务)"]
    API -->|"Lua 滑动窗口限流 / Cache-Aside + singleflight / 分布式锁"| Redis["Redis 7"]
    API -->|"订单状态机 + Outbox 原子事务"| MySQL["MySQL 8"]
    API -->|"gRPC + Protobuf (x-internal-token + TraceID + Timeout)"| RPC["ledger-rpc (内部网络账务服务)"]
    RPC -->|"ledger_holds 按单互斥 + 乐观锁账户 + 不可变流水"| MySQL
    API -.->|"超时主动查单 / 批量对账"| MockGW["mock-paygw (故障回调模拟器)"]
    MockGW -->|"HMAC-SHA256 异步回调 (支持并发重复/篡改/掉单)"| API
    API -->|"Outbox Relay 分布式锁防多副本重复"| Kafka["Kafka (KRaft)"]
    Kafka -->|"同分区原地重试不跳位 + 幂等发/撤权益"| Consumer["benefit-consumer"]
    Consumer --> MySQL
```

---

## 核心工程与故障恢复能力

1. **按订单冻结互斥与跨 RPC 故障恢复（`ledger_holds` + `order_service.go`）**
   - `ledger_holds` 按唯一 `biz_order_no` 记录每笔冻结状态（`HELD -> CAPTURED | RELEASED`，`CAPTURED -> REFUNDED`），在账务事务内强制**同订单扣款与释放严格互斥**，绝不误动同一账户下其他兄弟订单的冻结余额。
   - **冻结已提交但 gRPC 回复超时**：订单保持在可恢复状态 `CREATED`（同时主动失效账户缓存避免读到旧余额），既支持客户端携带相同 `Idempotency-Key` 安全恢复至 `PAYING`，也支持超时后由对账扫描器查询 `GetOrderHold` 释放冻结款并关单，零资金泄漏。
   - **网关短暂不可用不误关单**：过期对账调用网关查询报错时跳过关单等待下次重试。
   - **退款中断恢复**：退款若在账务提交后、订单落盘前失败停在 `REFUNDING`，支持再次请求或后台扫描自动幂等推进至 `REFUNDED` 并补发退款 Outbox。
2. **安全边界与幂等参数绑定**
   - 公开注册接口严格由服务端分配 `user` 角色与受控初始余额配置，屏蔽客户端伪造管理员或余额。
   - `ledger-rpc` 在 Docker Compose 中置于内部网络（不暴露宿主机端口），gRPC 一元拦截器强制常时间比对校验 `x-internal-token`。
   - 订单与账务幂等均校验用户归属与核心参数（套餐/金额），相同幂等键携带不同参数明确返回 `409 Conflict`。
3. **Snowflake 趋势递增 ID、批量对账与试算平衡审计**
   - 订单号与事件 ID 使用 64 位 Snowflake 趋势递增 ID（含时钟回拨保护），避免无序 UUID 导致 InnoDB 索引页分裂。
   - 提供批量对账接口（`POST /api/v1/admin/reconcile-batch`）核对第三方渠道结算单并自动补单，提供试算平衡审计接口（`GET /api/v1/admin/audit/trial-balance/:user_id`）数学校验 `账户余额 == 流水累计变动 == 在途冻结总和`。
4. **Kafka 分区连续确认 + 退款权益撤销（含乱序墓碑）**
   - 消费者失败时在同分区内对**同一条消息原地退避重试**，耗尽后落盘 `failed_consumer_events` 再提交位点，绝不跳过失败消息。
   - 权益消费者同时处理 `order.paid` 与 `order.refunded`；若 `order.refunded` 早于 `order.paid` 乱序到达，写入 `REVOKED` 墓碑防止晚到支付事件错误激活权益。
5. **Redis 分布式锁、缓存治理与深分页优化**
   - Cache-Aside + 随机 TTL + `__NULL__` 哨兵 + `singleflight` 防击穿；Lua 滑动窗口限流；Lua 原子解锁的分布式锁保护多副本 Outbox/超时扫表。
   - 流水查询基于复合索引 `(account_id, created_at, id)` 使用游标分页，提供 `seed-bench` 基准工具对比 `OFFSET`、元组游标与展开 `OR` 谓词（MySQL 8 上支持自动打印两者的 `EXPLAIN ANALYZE`）。

---

## 验证命令与实测结果

```bash
# 1. 静态检查与全量构建
GOWORK=off go vet ./... && make build

# 2. 全量竞态测试与覆盖率（零外部依赖，含 bufconn gRPC 与 miniredis）
GOWORK=off go test -race -count=1 -coverpkg=./internal/...,./pkg/... ./...

# 3. 10 万条流水深分页 3 路基准对比（SQLite 本地 / 支持切换 MySQL 8 EXPLAIN ANALYZE）
make bench-sql
```

- **竞态测试与覆盖率**（Go 1.27.3）：全量通过，零数据竞争，`internal/...` & `pkg/...` 语句覆盖率 **53.6%**（覆盖冻结超时恢复、同账户兄弟冻结并发扣款 vs 关单、网关故障不误关单、退款中断恢复、越权与非法 RPC 拦截、Kafka 原地重试不跳位、乱序退款墓碑、40 并发幂等下单、20 并发防超扣、批量对账与试算平衡）。
- **10 万条流水深度 99,500 实测（SQLite 本地基线）**：
  - `OFFSET 99500 LIMIT 20`：`24.66ms`
  - 展开 `OR` 谓词：`19.68ms`
  - 行值元组 `(created_at, id) < (?, ?)`：**`118.6µs`**（提速 **208x**，`EXPLAIN QUERY PLAN`: `SEARCH ledger_entries USING INDEX idx_acct_created_id`）
  - *注*：MySQL 8 优化器对行值构造器的行为与 SQLite 存在差异，项目内 `cmd/seed-bench` 提供了 `-driver=mysql` 模式，在目标 MySQL 8 上直接输出元组与展开谓词的 `EXPLAIN ANALYZE` 以便实证对比。

---

## 正常链路 & 故障恢复演示

### 本地快速启动（无 Docker）
```bash
make run-rpc   # 启动 ledger-rpc (:9090，带内部 token 鉴权)
make run-mock  # 启动 mock-paygw (:8089，支持故障/掉单/并发回调模拟)
make run-api   # 启动 order-api (:8080，含 /metrics 与 /debug/pprof)
```
全栈容器启动（MySQL 8 + Redis 7 + Kafka KRaft，Dockerfile 已对齐 `golang:1.26-alpine`）：
```bash
make docker-up
```

### 正常路径 + 故障恢复路径示例
```bash
# 1. 注册普通用户（服务端强制分配 role=user）并充值 10000 分
curl -s -X POST http://127.0.0.1:8080/api/v1/auth/register \
  -H "Content-Type: application/json" -d '{"username":"alice","password":"password123"}'
curl -s -X POST http://127.0.0.1:8080/api/v1/accounts/topup \
  -H "Authorization: Bearer <TOKEN>" -H "Content-Type: application/json" \
  -d '{"amount_cents":10000,"biz_order_no":"TOPUP-001"}'

# 2. 携带 Idempotency-Key 创建订单并冻结余额
curl -s -X POST http://127.0.0.1:8080/api/v1/orders \
  -H "Authorization: Bearer <TOKEN>" -H "Idempotency-Key: idem-001" \
  -H "Content-Type: application/json" -d '{"plan_code":"PRO_MONTHLY"}'

# 3. 模拟掉单（网关已扣款但回调丢失），然后由管理员触发批量对账自动补单并做试算平衡审计
curl -s -X POST http://127.0.0.1:8089/simulate/callback \
  -H "Content-Type: application/json" -d '{"order_no":"<ORDER_NO>","status":"PAID","amount_cents":2900,"skip_callback":true}'
curl -s -X POST "http://127.0.0.1:8080/api/v1/admin/reconcile-batch?auto_heal=true" -H "Authorization: Bearer <ADMIN_TOKEN>"
curl -s "http://127.0.0.1:8080/api/v1/admin/audit/trial-balance/2" -H "Authorization: Bearer <ADMIN_TOKEN>"
```

接口契约见 [api/openapi.yaml](api/openapi.yaml)，CI 见 [.github/workflows/ci.yml](.github/workflows/ci.yml)。
