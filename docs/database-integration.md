# 数据库集成路线：REST/PostgREST 桥接先于原生 JDBC/ODBC/CDC

> 定位：决定数据库类系统的接入顺序与边界，避免把“HTTP 能读到表”说成“原生数据库连接器”。
> 依据：README 决策 257（本决定），以及决策 252 的 `http_api`、决策 253 的写侧桥接、决策 255/256 的外部 CDC 承载面。
> 边界：本文件是路线决策和桥接使用说明；不实现 JDBC/ODBC 驱动、数据库事务或 CDC 引擎。

## 1. 结论

- **现在采用 REST/PostgREST 桥接**：数据库读取通过已有的 `{"type":"http_api"}` 读取 PostgREST/REST 端点，不新增一个名为“database”的源类型。它是**数据库桥接**，不是原生数据库连接器。
- **本阶段不实现原生 JDBC/ODBC/CDC**。这三条路线需要不同的驱动/运行时、事务与隔离级别、类型映射、快照/日志位点和 schema 演进门槛；不能用“HTTP 能连 DB”替代。
- **数据库写入不在本路线内**：`http_api` 是 source；现有 HTTP sink 不是事务型数据库写入器。PostgREST 写操作（upsert/PATCH/事务）留作独立设计。
- **CDC 只作为未来外部路线评估**：Debezium/Kafka Connect 等外部 CDC 先把变更写入 Kafka，再由现有 Kafka source/consumer group 消费；但它不是当前已宣称的数据库 connector，而且当前 Kafka source 每个源固定一个分区，多分区 CDC 还需按分区部署或补多分区源能力。
- 外部系统事件走已有 `webhook` 入站桥（决策 253）属于应用级 outbox/通知模式，也不是数据库事务 CDC。

## 2. 不可绕开的约束

1. 平台依赖方向是 `core ← adapters ← apps`；core 不引入 IO 或第三方驱动。
2. 原生 JDBC 需要 JVM、JDBC 驱动和一层跨语言桥；原生 ODBC 需要 unixODBC/驱动管理器及各平台驱动；两者都会引入新的部署前提和版本矩阵。
3. 原生 CDC 需要数据库特定的复制协议（WAL/binlog/redo）、初始快照的一致性、位点持久化、DDL/schema 演进、删除与事务边界。它是一套 connector/协议工程，不是 HTTP 参数。
4. 数据库语义（事务/隔离级别、类型、约束、upsert、外键）在 HTTP 响应里通常已经丢失；JSON 行与数据库行不是同一个类型系统。

## 3. 决策矩阵

| 路线 | 读取 | 写入与事务 | CDC | 依赖/工作量 | 本阶段 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| REST/PostgREST → `http_api` | GET/POST、headers、TLS CA、token endpoint、JSON items、page/offset/cursor、请求节流 | 不提供数据库事务/upsert；写侧不在本路线 | 无 | 低：复用现有 `http_api`；无需新驱动 | **采用** |
| 原生 JDBC | 需要 JVM/JDBC 驱动与桥接层；结果集类型映射 | 可承载事务，但需连接/隔离/池与错误语义设计 | 无（JDBC 本身不是 CDC） | 高：JVM/驱动/FFI/平台矩阵 | 不做 |
| 原生 ODBC | 需要 ODBC 驱动管理器与各平台驱动；FFI | 可承载事务，但需连接/隔离/池与类型矩阵 | 无（ODBC 本身不是 CDC） | 高：系统库、驱动、后端矩阵 | 不做 |
| 原生 CDC | 直接读数据库日志/复制协议，另有初始快照 | 可捕获事务边界，但需位点/事务/DDL 设计 | 需要 WAL/binlog、位点和 schema 演进 | 很高：数据库特定协议与持久状态 | 不做 |
| 外部 CDC → Kafka → Kafka source | 通过 Debezium 等外部组件产生变更主题 | 事务/变更语义由外部 CDC 决定；moonflux 仍至少一次 | 事实上的 CDC（外部实现） | 中高：需外部组件；当前 Kafka source 每源固定单分区 | 候选，未实现 |
| 应用 outbox → webhook | 现有 `webhook` 接收者把 POST append 到主题 | 事务由应用/数据库 outbox 自己保证 | 不是 DB 日志 CDC | 中：应用改造 | 应用模式，不是 connector |

## 4. 选定路线：`http_api` 读取 PostgREST

PostgREST 的最小读取配置直接落在现有 `http_api` 字段上：

```json
{
  "type": "http_api",
  "url": "http://127.0.0.1:3000/items?select=id,value&order=id.asc&limit={size}&offset={offset}",
  "method": "GET",
  "headers": {
    "Accept": "application/json",
    "Accept-Profile": "public"
  },
  "interval_ms": 0,
  "response": {"format": "json", "key": "id"},
  "pagination": {"mode": "offset", "start": 0, "size": 2, "max_pages": 10}
}
```

- `Accept-Profile` 是 PostgREST 的 schema 选择头；缺失时真实 PostgREST 返回 404，而不是空结果。`http_api` 的静态 headers 会原样发送它。
- `response.items` 为空表示响应根是数组；每个数组项序列化为 record value，`response.key` 可取 `id` 作为 key。
- page/offset 占位符只替换精确的 `{size}`/`{offset}`/`{page}`/`{cursor}`；空页或短页停止。`max_pages` 是上界。
- token 获取/刷新可走 `http_api.auth`（`${VAR}` 只在 auth headers/body 于请求时展开）；PostgREST 的 JWT 也可由受控网关或 token endpoint 签发。静态 `Authorization` 会随 spec 落入 `topology.json`，优先用 token endpoint 或受信网关。
- **不是数据库连接器**：不解析 PostgREST 的 `Content-Range`/`Prefer: count=exact`，不做 keyset/next-link 自动推导，不提供事务、快照一致性、upsert 或 DDL。offset 分页在有并发写入时可能漏读/重读；必须配合稳定 `order`、append-only/不变表或应用提供的 keyset 视图。
- `http_api` 是 source；本路线不提供“数据库写入 sink”。表写入需要另立事务/幂等/错误语义设计。

## 5. CDC 与外部队列（候选，不是已实现连接器）

- **Debezium/Kafka Connect → Kafka**：外部 CDC 负责数据库日志捕获、快照和 schema，moonflux 只消费 Kafka 主题。当前 Kafka source 每个源固定一个 topic/partition（决策 256 的组协议也是单分区协议）；多分区 CDC 主题需要每个分区一个 source/pipeline，或先实现多分区 Kafka source。当前不把这条路线称为已交付的 CDC connector。
- **应用 outbox → webhook**：应用在自己的数据库事务里写 outbox，再由发布器 POST 到 `moonflux webhook`。事务保证在应用侧；webhook 的 `202` 仅在 append 到主题后返回，仍不提供发送端幂等。
- 这两条都是集成模式，不是 JDBC/ODBC/原生 CDC。

## 6. 将来重新评审原生驱动的最小门槛

若业务需要原生数据库事务、类型系统、CDC 或高吞吐直连，必须另立设计和门禁，至少覆盖：

1. 选择单一路线（JDBC/ODBC/原生 CDC）并说明依赖/运行时/平台矩阵，不混用“HTTP 桥接”冒充；
2. 连接/事务/隔离/超时/重试与连接池生命周期；
3. 类型与 schema 映射（NULL、JSON、时间、二进制、DDL）；
4. CDC 的初始快照、位点、事务边界、DDL、删除、重放和至少一次/恰好一次取舍；
5. 安全（TLS、凭据、轮换、mTLS/SCRAM 等）与可观测性（lag、错误、检查点）；
6. 至少两个后端的构建/测试矩阵和可复现对拍门禁。

## 7. 证据与边界

- `scripts/e2e-p169-postgrest-bridge.sh` **2 腿**：独立 PostgREST-shaped fixture（`scripts/postgrest_fixture_server.py`）要求 `Accept-Profile` 与 bearer token，按 `limit`/`offset` 返回根 JSON 数组；`http_api` 以 5 行/3 页读取，fixture 日志断言每页携带 `Accept-Profile`、Authorization、`select`/`order` 以及 `(limit,offset)=(2,0),(2,2),(2,4)`。
- `scripts/e2e-p163-http-api-source.sh` 证明 token 获取/刷新、POST/body、JSON items 与 page/cursor；`scripts/e2e-p44-http-headers.sh`、`scripts/e2e-p45-http-tls.sh` 证明 PostgREST-shaped headers 与 HTTPS 的现有 HTTP 面；`scripts/e2e-p165-file-sink.sh` 证明本地文件写入，但不是数据库写入。
- 没有新增 source/sink 类型；没有 JDBC/ODBC/CDC 依赖或实现。

## 8. 不做清单

- 不新增 `database`/`jdbc`/`odbc`/`cdc` source 类型；
- 不声称 `http_api` 支持数据库事务、数据库快照、DML/DDL、原生 CDC；
- 不把 Kafka consumer group、webhook 或 outbox 说成数据库连接器；
- 不在本阶段实现 PostgREST 写 sink、keyset 自动分页、Content-Range 解析或连接池。
