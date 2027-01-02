# Result Bus：结果日志、Projection Gate 与 MQTT 投影（R1）

> **定位**：把「数据源 → 规则/算法 → 结果」这一段做成可靠的**事实生产线**：全部结果写入 append-only 结果日志，只有通过 **Projection Gate** 的结果才投影到 MQTT 结果总线。外部通知系统（短信、Mesa 站内信、IM）自行订阅 MQTT、找收件人、渲染模板、重试与审计——**不在 moonflux 内**。
>
> **决策依据**：README 决策 293；用户确认的推荐组合 **A-A / B-A / C-A / D-A / E-A**（混合通知开关、全量结果日志、声明式门禁、策略变更只影响新事件、沿用 `results` topic 但只出现通知合格的事件）。
>
> **状态**：R1 实现。范围 = Result Event v1、FlowSpec `result_bus`、Projection Gate、MQTT 投影、投影账本、本地 MQTT 消费者桩与端到端门禁。未实现部分见 §12。

```text
数据源 → 规则/算法 → Result Event v1
                       → 结果日志（append-only，全部结果，唯一事实源）
                       → Projection Gate（通知与否的可配置策略）
                            ├─ 不通知：只保留在结果日志
                            └─ 通知：MQTT Result Bus
                                  → 外部通知系统 → 短信 / Mesa 站内信 / IM
```

## 1. 边界

| 能力 | 归属 |
| :--- | :--- |
| 结果事件契约、结果日志、通知与否的判定、MQTT 投影、投影账本 | **moonflux（本文）** |
| 订阅 MQTT、持久消费、按 `event_id` 去重、按 `alert_id + sequence` 处理顺序 | 外部消费者 |
| 收件人、角色、组、群、模板、短信/IM/Mesa 通道、通知重试/升级/回执 | 外部通知系统，**不在 moonflux** |
| 阈值、窗口等影响计算的配置 | moonflux 计算侧（配置表 / `as-of` 等，另见配置方案） |

硬约束：

1. **结果日志保存全部结果**，包括 `notify=false`、被策略排除、以及 `backtest/test` 环境的结果。
2. **MQTT 上只出现通过 Projection Gate 的结果**；投影只做过滤与搬运，**不改写 payload**。
3. 结果日志中的记录字节与 MQTT payload **逐字节一致**。
4. Result Event **不携带**收件人、手机号、IM open_id、模板或通道路由。
5. 端到端语义是**至少一次**（at-least-once），不是 exactly-once；重复由外部按 `event_id` 去重。
6. 策略/配置变更默认**只影响新事件**；不自动回溯历史结果。

## 2. 组件

| 组件 | 位置 | 职责 |
| :--- | :--- | :--- |
| `core/result` | 纯内核 | Result Event 构建/校验、Projection Policy 解析/求值、`event_id`/策略版本哈希、MQTT URL 与账本记录生成 |
| `result-event` 变换 | `pipeline run` 宿主链路上的一个变换 | 把规则/算法的业务结果包装成 Result Event v1；FlowSpec 的 `result_bus` 会自动在计算链路末尾追加它 |
| `result-projection` 汇 | `pipeline run` 宿主侧的一个 sink | 读取结果日志记录：校验信封、过 Projection Gate、发布 MQTT（QoS 1 / `retain=false`）、写投影账本 |
| 结果日志 | 既有 topic 日志 | FlowSpec 的 `results.<name>.store`（append-only result topic）；开启 `result_bus` 后存 Result Event v1 |
| 投影任务 | `flow apply` 生成的运行时任务 `<flow-id>-p<i>` | 一个 topic-source + `result-projection` sink 的普通 PipelineSpec 任务；`flow run` 以 `--resume` 拉起，游标持久化在 `<name>-state` |
| MQTT 结果总线 | 外部 broker | moonflux 只发布；消费方的持久会话/ACL/TLS/保留期由外部平台负责 |

## 3. Result Event v1

`event_type` 是业务事件类型（兼容旧消费方可按 `schema`/`event_type` 分派）；`schema` 标识信封版本。FlowSpec 的告警结果默认 `event_type` 取旧平铺记录里的 `schema`（`moonflux.alert.v1`），业务事件名保留在 `data.type`。

```json
{
  "schema": "moonflux.result.v1",
  "event_id": "evt-6f1c0a2d9b7e4a3c8d5f6e7a8b9c0d1e",
  "event_type": "moonflux.alert.v1",
  "event_time": "2026-12-27T15:00:00.000Z",
  "emitted_at": "2027-01-01T07:00:00.123Z",
  "env": "prod",
  "tenant": "stock",
  "source": {
    "pipeline": "cod-alert",
    "rule_id": "cod_run",
    "rule_version": "sha1:1a2b3c4d5e6f",
    "config_version": "sha1:1a2b3c4d5e6f"
  },
  "entity": {"type": "point", "id": "CN_in_COD"},
  "alert_id": "CN_in_COD:1798383600000",
  "kind": "alert",
  "status": "FIRING",
  "severity": "warning",
  "sequence": 1798383600000,
  "title": "COD 连续超标预警",
  "message": "",
  "data": {
    "schema": "moonflux.alert.v1",
    "alertId": "CN_in_COD:1798383600000",
    "type": "COD_CONSECUTIVE_EXCEED",
    "status": "FIRING",
    "point": "CN_in_COD",
    "metric": "COD",
    "value": 342,
    "threshold": 300,
    "count": 8,
    "firstAt": "2026-12-27T08:00:00.000Z",
    "lastAt": "2026-12-27T15:00:00.000Z"
  },
  "labels": {"market": "cn"},
  "trace_id": "",
  "notify": true,
  "notify_reason": "critical-cod"
}
```

### 3.1 字段

| 字段 | 类型 | 必填 | 语义 |
| :--- | :--- | :--- | :--- |
| `schema` | string | 是 | 固定 `moonflux.result.v1`（信封版本） |
| `event_id` | string | 是 | 稳定、可重复的幂等键；见 §3.3 |
| `event_type` | string | 是 | 业务事件类型；FlowSpec 告警默认取旧记录的 `schema`（`moonflux.alert.v1`），可用 `event.event_type` 覆盖 |
| `event_time` | string | 是 | 事件发生时间（ISO-8601 UTC，毫秒）；由 `event_time_field`/`event_time_format` 从业务字段取（FlowSpec 告警默认 `lastAt`、聚合默认 `window_end`），未配置或字段不存在时取结果记录的协议时间戳。FlowSpec 告警的 `lastAt` 是**最后一个超标样本**时间：同一告警的 FIRING 与随后恢复的 RESOLVED 因此可能共享同一 `event_time`（恢复样本时间不在旧告警记录里；`emitted_at` 记录实际写出时刻） |
| `emitted_at` | string | 是 | 宿主写出该信封的墙钟时间；**不参与 `event_id`**，重算同一事件时允许不同 |
| `env` | string | 是 | `prod` / `staging` / `backtest` / `test` 等；`backtest`、`test` 默认不投影 |
| `tenant` | string | 是 | 租户；进入 MQTT topic 与环境一起构成隔离边界 |
| `source` | object | 是 | `{pipeline, rule_id, rule_version, config_version}`；`pipeline` 是计算任务名 |
| `entity` | object | 否 | `{type, id}`；FlowSpec 默认取 `point`，否则取结果 key 字段 |
| `alert_id` | string | 否 | 告警/实体级稳定 ID；默认取记录里的 `alertId` |
| `kind` | string | 是 | `alert` / `result` 等；缺省时记录有 `status` 则 `alert`，否则 `result` |
| `status` | string | 否 | `FIRING` / `RESOLVED` 等；来自业务记录的 `status` |
| `severity` | string | 是 | 业务/映射配置提供；缺省时 `alert` 为 `warning`，其它为 `info` |
| `sequence` | int | 是 | 生产者给出的单调排序值，等于本次 `event_time` 的 epoch ms（不是宿主写入时间）；同一 `alert_id` 非递减。同一 `(alert_id, sequence)` 的 FIRING 与 RESOLVED 视为同一生命周期时刻，**RESOLVED 覆盖 FIRING**（外部去重/陈旧判定的并列规则，见 §10） |
| `title` / `message` | string | 是 | 展示用短文本；FlowSpec 默认 `title` 取记录 `type`，`message` 为空串 |
| `data` | object | 是 | 完整业务事实（原始结果记录，含旧平铺字段） |
| `labels` | object | 是 | 字符串标签；可空对象 |
| `trace_id` | string | 是 | 从记录 `traceparent` 头提取；无则空串 |
| `notify` | bool | 否 | 事件级提示/否决；缺席等价于不否决 |
| `notify_reason` | string | 否 | 规则/算法给出的通知/不通知原因 |

### 3.2 派生与默认值（`result-event`）

按输入记录 `R`、协议时间戳 `T`（ms）、宿主发射时间 `E`（ms）：

- **事件时间**：若映射给了 `event_time_field`，从 `R[field]` 取值（`event_time_format="iso8601"` 默认，或 `"epoch_ms"`）；缺失/类型/解析错误按名失败。缺省取结果记录的协议时间戳 `T`。`event_time = iso8601(事件时间 ms)`，`sequence = 事件时间 ms`。注意 FlowSpec 的 file 等源会把记录协议时间戳设为**摄取时间**，因此 FlowSpec `result_bus` 自动配置：结果 schema 有 `lastAt` 时用 `lastAt`/`iso8601`，有 `window_end` 时用 `window_end`/`epoch_ms`，并允许 `result_bus.event` 显式覆盖。`emitted_at = iso8601(E)` 才是宿主写出信封的墙钟时间。
- `event_type`：映射配置 `event_type` → `R.schema`（非空字符串）→ `R.type` → `"result"`。
- `kind`：映射配置 `kind` → `R.status` 存在则 `"alert"`，否则 `"result"`。
- `status`：`R[status_field]`（默认 `status`）为非空字符串时写入；否则省略。
- `severity`：映射配置 `severity` → `R.severity` → `kind=="alert"` 时 `"warning"`，否则 `"info"`。
- `alert_id`：`R[alert_id_field]`（默认 `alertId`）为非空字符串时写入；否则省略。
- `entity`：`entity_field` = 映射配置的值 → 若有 `R.point` 字符串则 `point` → `key_field`（FlowSpec 结果 key）。`entity.type` = 映射配置的 `entity_type` → `entity_field`；`entity.id` 取该字段字符串（数字转十进制文本）；字段缺失则省略 `entity`。
- `title`：映射配置 `title` → `R.type` → `""`；`message`：映射配置 `message` → `""`。
- `data`：**完整原始记录对象**（因此旧平铺字段可继续从 `data` 读取）。
- `labels`：映射配置 `labels`（字符串→字符串），默认空对象。
- `notify`：`R.notify`（bool）→ 映射配置/规则 `notify` → `true`；`notify_reason`：`R.notify_reason` → 配置值 → 仅在 `notify=false` 且未给出原因时写 `"rule-notify"`。
- `trace_id`：`R` 的 `traceparent` 头按 W3C 格式提取 32 位十六进制 trace-id；无效则 `""`。
- 只有明确给出的可选字段才出现（`status`/`alert_id`/`entity`/`notify_reason`）；其余字段总是出现。

### 3.3 `event_id`

```
event_id = "evt-" + sha1( canonical_json(信封去掉 event_id 与 emitted_at) )[0:32]
```

- 内容是确定性的：同一业务结果重试、重算、重放得到同一 `event_id`。
- `emitted_at` 不参与哈希：宿主时钟不影响幂等键。
- `canonical_json` 对对象键排序、数组保序、字符串用标准 JSON 转义，因此不依赖 Map 迭代顺序或平台。
- 两个内容完全相同的不同事件会得到同一 ID，外部会去重为一条；需要区分时生产者在业务记录里加入区分字段（如时间戳/序号）。

### 3.4 校验

`result-projection` 对结果日志中的每条记录做严格校验：`schema == "moonflux.result.v1"`、必填字段存在且类型正确、`source`/`data` 为对象、`notify` 若为布尔、`sequence` 若为数值。未知的**新增**顶层字段被忽略（向后兼容）。非 `moonflux.result.v1` 的记录（例如未开启 `result_bus` 的旧平铺告警）**不投影、不写账本**，并在一批里给出一次 stderr 警告；`moonflux.result.v1` 但字段损坏的记录按名报错并让该批失败重试（fail-closed）。

## 4. FlowSpec `result_bus`

在 FlowSpec 顶层增加可选的 `result_bus`，按**流**声明一次：

```json
{
  "version": 1,
  "id": "cod-alert",
  "mode": "stream",
  "schemas": { "...": "..." },
  "sources": { "...": "..." },
  "rules": {
    "cod_run": {
      "kind": "consecutive",
      "...": "...",
      "notify": {"enabled": true, "reason": "critical-cod"}
    }
  },
  "steps": [{"id": "cod-alerts", "rule": "cod_run"}],
  "results": {
    "cod-alerts": {
      "schema": "CodAlert",
      "key": "alertId",
      "store": [{"type": "topic", "name": "cod-alert.alerts"}],
      "subscriptions": []
    }
  },
  "execution": {"state": {"topic": "cod-alert-state"}},
  "result_bus": {
    "env": "prod",
    "tenant": "stock",
    "mqtt": {
      "url": "mqtt://127.0.0.1:1884",
      "ca": "",
      "topic_prefix": "moonflux/v1/results"
    },
    "policy": {
      "include": [
        {"name": "alerts", "match": {"kind": ["alert"], "status": ["FIRING", "RESOLVED"]}}
      ],
      "exclude": [
        {"name": "no-backtest", "match": {"env": ["backtest", "test"]}}
      ],
      "default": false,
      "on_policy_change": "new-events-only"
    },
    "event": {
      "kind": "alert",
      "severity": "warning",
      "title": "COD 连续超标预警",
      "labels": {"market": "cn"}
    },
    "ledger_topic": "cod-alert.alerts.projection"
  }
}
```

字段：

| 字段 | 必填 | 说明 |
| :--- | :--- | :--- |
| `env` / `tenant` | 是 | 段名 `[A-Za-z0-9._-]+`；`env` 为 `backtest`/`test` 时门禁默认拒绝投影 |
| `mqtt.url` | 是 | broker 基地址：`mqtt://[user:pass@]host[:port]` 或 `mqtts://...`；**不得带 topic 或查询串** |
| `mqtt.ca` | `mqtts://` 必填 | CA bundle 路径；作为 `?ca=` 传给既有 MQTT 客户端 |
| `mqtt.topic_prefix` | 否 | topic 前缀，默认 `moonflux/v1/results`；每段 `[A-Za-z0-9._-]+` |
| `policy` | 否 | 省略 = 空策略（`default:false`）：**一条都不投影**；见 §5 |
| `event` | 否 | 事件映射覆盖：`kind`、`severity`、`event_type`、`title`、`message`、`alert_id_field`、`entity_type`、`entity_field`、`status_field`、`event_time_field`、`event_time_format`（`iso8601` 默认或 `epoch_ms`）、`notify`、`notify_reason`、`labels`；未知字段拒绝。FlowSpec 缺省按结果 schema 选择 `lastAt`（告警）或 `window_end`（聚合窗口），都不存在时用结果记录时间戳 |
| `ledger_topic` | 否 | 投影账本 topic；默认 `<result-topic>.projection`（必须通过 topic 名校验） |

规则级 `notify`：

- `"notify": false` / `"notify": true`，或 `"notify": {"enabled": false, "reason": "informational"}`；
- 规则级 `notify` 覆盖 `result_bus.event.notify`；映射后的 `notify`/`notify_reason` 写进事件，门禁仍可被 `result_bus.event.notify=false` 或记录自带的 `notify` 否决；
- 规则只有 `result_bus` 开启时才能影响投影；未开启时 `notify` 字段被忽略（但仍被校验）。

编译与运行：

- 开启 `result_bus` 后，**计算任务**末尾追加 `result-event` 变换：结果日志中的每条记录都是 Result Event v1；原有 `store` 仍是 append-only 结果日志。webhook 订阅仍消费该结果日志（此时 payload 也是信封）。
- 每个计算任务生成一个投影任务 `<flow-id>-p<index>`：`source.topic = 结果 topic`、`from = beginning`、`state.topic = <name>-state`、`sink = result-projection`。它不写结果日志，只读日志并按门禁发布。
- `flow plan` 列出投影任务与 topic/策略版本/账本 topic；`flow apply` 写入任务集并记录 `projections`；`flow run` 同时拉起计算、webhook dispatch 与投影任务（投影任务带 `--resume`）。
- 投影任务与 webhook dispatch 可以同时读取同一结果 topic（都无变换）；`validate_tasks` 只对带变换的任务要求数据主题唯一。
- **限制**：`result_bus` 要求每个计算任务恰好一个结果输出（一个规则对应多个 result 时拒绝并说明）；**`result_bus` 与 FlowSpec 顶层 `dag` 互斥**（决策 338：一条 DAG 任务有多个结果 sink，首版不生成投影任务，按 `result_bus` 拒绝）；结果 topic 与账本 topic 不得相同；投影任务与 webhook dispatch 一样是**本地 data-dir** 形态（FlowSpec 的 cluster-data 形态尚未实现，见 §12）。
- MQTT topic 的 `<pipeline>` 段 = 计算任务名：单规则流是 `<flow-id>`，无 `dag` 的多规则流是 `<flow-id>-r<i>`，带顶层 `dag` 的单任务 DAG 是 `<flow-id>`（`result_bus`+`dag` 被拒，因此实际不支持 DAG 投影）；事件的 `source.pipeline` 同值。

## 5. Projection Gate

### 5.1 策略

```json
{
  "include": [
    {"name": "alerts", "match": {"kind": ["alert"], "status": ["FIRING", "RESOLVED"], "severity": ["critical", "warning"]}},
    {"name": "explicit-signals", "match": {"kind": ["signal"], "notify": [true]}}
  ],
  "exclude": [
    {"name": "no-backtest", "match": {"env": ["backtest", "test"]}},
    {"name": "quiet-label", "match": {"labels.channel": ["digest-only"]}}
  ],
  "default": false,
  "on_policy_change": "new-events-only"
}
```

- `include` / `exclude` 是规则数组，每项 `{name?, match}`；`name` 缺省为 `include[i]` / `exclude[i]`；`match` 必须非空对象。
- `match` 的键是**字段**，值是**允许值数组**；同一规则内多个字段是 AND，同一字段的多个值是 OR。
- 支持的字段：`env`、`tenant`、`pipeline`、`kind`、`status`、`severity`、`event_type`、`notify`（布尔）、`alert_id`、`labels.<key>`。其它字段/错误类型在 plan/apply 期按名拒绝。
- `default` 缺省 `false`：没有任何 `include` 规则命中时不投影。
- `on_policy_change` 缺省且仅支持 `"new-events-only"`。
- 策略版本 `policy_version = "sha1:" + 前 12 位十六进制`，对象为规范化后的策略（含缺省值）；策略任何字段变化都会改变版本。

### 5.2 求值顺序与原因

对通过信封校验且与投影任务配置的 `env`/`tenant`/`pipeline` 一致的每条事件：

1. `env ∈ {backtest, test}` → 不投影，`reason = "env:backtest"` / `"env:test"`（内置安全闸，**不可**被策略绕过）；
2. `notify == false` → 不投影，`reason = "event:notify-false"`；
3. 任一 `exclude` 规则命中 → 不投影，`reason = "exclude:<name>"`；
4. 任一 `include` 规则命中 → 投影，`reason = "include:<name>"`（按声明顺序取第一条）；
5. 否则若 `default == true` → 投影，`reason = "default"`；否则不投影，`reason = "default-false"`。

投影条件等价于：**环境不在内置排除列表 + 事件未否决 + 命中 include + 不命中 exclude**。

### 5.3 版本与变更

- 策略是投影任务 spec 的一部分，`flow apply` 把当前策略版本写进任务；`flow plan` 显示 `policy <version>` 与账本 topic。
- `flow run` 以 `--resume` 拉起投影任务，游标在状态里；**重新 apply 修改策略后，投影任务从上次游标继续**，只对新到达结果应用新策略。
- 历史结果不会被自动重评；需要补投时走显式回放（R2，见 §12）。
- 账本记录每条有效事件使用的 `policy_version` 与 `projected`/`reason`。

## 6. 结果日志

- FlowSpec 的 `store` 仍是 append-only topic（不压实）；开启 `result_bus` 后每条记录是 Result Event v1。
- 未开启 `result_bus` 的流保持旧平铺业务记录与旧 webhook payload：**不破坏现有消费方**。
- 全部结果都写入结果日志：`notify=false`、策略拒绝、`backtest/test` 均保留，供审计、查询、回放与重新评估。
- 投影任务不改写结果日志；日志是唯一事实源，MQTT 是它的过滤投影。
- 结果日志可包含混合记录（开启 `result_bus` 之前的历史平铺记录 + 之后的事件信封）：投影任务跳过非 `moonflux.result.v1` 记录，不投影也不写账本。
- 结果日志与 MQTT 的字节一致性：`result-projection` 把结果日志记录的 `value` 原字节交给 MQTT 发布，不解析再序列化。

## 7. MQTT 结果总线

| 约定 | 值 |
| :--- | :--- |
| topic | `moonflux/v1/results/<env>/<tenant>/<pipeline>`（前缀可配；`pipeline` = 计算任务名） |
| QoS | **1**（发布等待 PUBACK；`result-projection` 在 apply 期拒绝其它 QoS） |
| retain | **false**（事件不靠 retained message；拒绝 `retain=true`） |
| payload | 结果日志记录的 `value` 原字节（JSON 信封），不附加 headers |
| 事件类型/严重级别/状态 | 放在 payload，不拆 topic |
| 顺序 | 单个结果 topic 由单个投影任务按日志顺序发布；外部按 `alert_id + sequence` 判断陈旧事件，同 `sequence` 时 `RESOLVED` 覆盖 `FIRING`（§10） |
| 语义 | 至少一次：投影游标在 sink 成功（MQTT PUBACK 且账本写入成功）后由 pipeline 提交；崩溃/重试可能重复发布 |
| 离线 | broker 不可用时 sink 失败，pipeline 指数退避重试且不推进游标；结果日志持续保留，恢复后从游标继续 |

- 投影任务的持久游标来自 `pipeline run --resume` 的状态主题 `<name>-state`；`flow run` 自动带 `--resume`。
- 不要用 retained message 保存告警事件：新订阅者会收到已过期的 `FIRING`。
- MQTT 3.1.1 无 headers/properties，`event_id`、`tenant` 等全部在 JSON 里；外部按 `event_id` 去重。
- 外部平台的 MQTT 消费者应使用自己的持久会话/QoS 1 订阅；moonflux 的 MQTT source 是 clean session=1，**不**适合作为通知侧持久消费者。
- 凭据：MQTT URL 内嵌凭据会随生成的 PipelineSpec 落入 `topology.json`（与现有 MQTT sink 相同）；生产使用受信网络、broker ACL/TLS，或用 `mqtts` + `ca`。不实现 mTLS。

## 8. 投影账本

投影任务在每次成功处理一批后，把**每条有效结果事件**的判定写入账本 topic（append-only；默认 `<result-topic>.projection`，`result_bus.ledger_topic` 可改；通用 sink 可省略 `ledger_topic` 关闭账本）：

```json
{
  "schema": "moonflux.projection.v1",
  "event_id": "evt-6f1c0a2d9b7e4a3c8d5f6e7a8b9c0d1e",
  "event_type": "moonflux.alert.v1",
  "event_time": "2026-12-27T15:00:00.000Z",
  "env": "prod",
  "tenant": "stock",
  "pipeline": "cod-alert",
  "projected": true,
  "reason": "include:alerts",
  "policy_version": "sha1:9f8e7d6c5b4a",
  "mqtt_topic": "moonflux/v1/results/prod/stock/cod-alert",
  "decided_at": "2027-01-01T07:00:00.123Z"
}
```

- 账本记录键 = `event_id` 的 UTF-8 字节；值 = 上述 JSON；记录时间 = 决策墙钟。
- 未通过门禁的有效事件同样记账（`projected:false` + `reason`），用于回答“为什么没通知”。
- 写入顺序：先发布 MQTT（若有投影），再 append 账本；任一失败则该批失败重试。因此账本与 MQTT 都可能重复，消费方按 `event_id` + `reason` 去重。
- 账本不含事件 payload；按 `event_id` 回查结果日志。
- 非 `moonflux.result.v1` 记录不写账本。

## 9. 通用 PipelineSpec 组合

不经过 FlowSpec 的算法/流水线可显式组合两个构件。

**结果事件化**（计算链路末尾）：

```json
{
  "type": "result-event",
  "env": "prod",
  "tenant": "stock",
  "pipeline": "nf-factors-std",
  "rule_id": "bias5",
  "rule_version": "sha1:...",
  "config_version": "sha1:...",
  "kind": "alert",
  "severity": "warning",
  "event_type": "bias5.threshold",
  "title": "bias5 触发阈值",
  "alert_id_field": "alertId",
  "entity_field": "symbol",
  "entity_type": "stock",
  "status_field": "status",
  "key_field": "symbol",
  "notify": true,
  "notify_reason": "bias5-alert",
  "labels": {"market": "cn"}
}
```

`env`、`tenant`、`pipeline` 必填；其余字段可选（缺省规则见 §3.2）。变换把每条记录的 value 替换为 Result Event v1，保留 key/timestamp/headers，供结果 topic sink 写入日志。

**结果投影**（独立的投影任务）：

```json
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "nf-factors-projection"},
  "spec": {
    "source": {"type": "topic", "name": "nf-factors.results", "from": "beginning"},
    "topic": {"name": "nf-factors.results"},
    "state": {"topic": "nf-factors-projection-state"},
    "sink": {
      "type": "result-projection",
      "url": "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=1&retain=0",
      "env": "prod",
      "tenant": "stock",
      "pipeline": "nf-factors-std",
      "policy": {"include": [{"name": "alerts", "match": {"kind": ["alert"], "status": ["FIRING", "RESOLVED"]}}], "default": false},
      "ledger_topic": "nf-factors.results.projection"
    }
  }
}
```

- `url` 必须含 topic 与 `qos=1&retain=0`（apply 期校验）；`env`/`tenant`/`pipeline` 必须与事件内字段一致，否则该批按名失败（防止把 A 租户的事件发到 B 租户的 topic）。
- 用 `pipeline run --name <name> --resume` 长期运行；不要忘记 `--resume`，否则每次都从头开始（重放）。
- 账本写入需要本地 data-dir（`--data-dir`）；本形态不支持 cluster-data（见 §12）。

## 10. 外部通知系统消费契约

1. 用自身 MQTT 凭据/TLS/持久会话订阅 `moonflux/v1/results/<env>/<tenant>/+`；只消费 `prod`（或需要通知的 `staging`），**不要**对 `backtest`/`test` 触发真实通知。
2. 按 `schema` 解析；只接受 `moonflux.result.v1`；兼容旧的先按 `event_type`/`data` 做过渡映射。
3. 按 `event_id` 去重；按 `alert_id`（或 `entity`）+ `sequence` 处理乱序与陈旧事件：`sequence` 小的是旧事件；**同一 `(alert_id, sequence)` 的 FIRING 与 RESOLVED 是同一生命周期时刻，RESOLVED 覆盖 FIRING**（FlowSpec 告警的 FIRING/RESOLVED 共享 `lastAt` 事件时间，恢复样本时间不单独出现；`emitted_at` 是写出墙钟，只作审计，不用于事件排序）。同一结果 topic 内 MQTT 发布顺序与结果日志一致。`RESOLVED` 不应无条件发短信。
4. 业务字段从 `data` 读取；`title`/`message` 仅作展示提示，模板由外部系统负责。
5. 外部系统自行维护收件人/角色/组/群、路由、模板、限流、重试、升级与审计；moonflux 不提供这些配置，也不接收收件人信息。
6. 外部系统离线超过 broker 保留期时，依赖结果日志做回放（R2 提供显式回放命令；R1 可导出结果日志人工核对），而不是要求 moonflux 维护通知状态。
7. 不要依赖 MQTT retained message 或 broker 重放来获得完整历史；结果日志才是事实源。

## 11. 兼容与迁移

- 未开启 `result_bus` 的 FlowSpec 流：结果日志、webhook payload、行为均不变。
- 开启 `result_bus` 的流：
  - 新结果写入 Result Event v1；
  - webhook 订阅（若仍配置）收到的也是信封；
  - 旧平铺记录留在同一结果日志中，投影任务跳过（不重发历史通知）；
  - 外部旧消费者可继续从 `data` 读取旧字段，或留在未开启 `result_bus` 的流上；迁移完成后再切换 MQTT 消费。
- `result_bus` 要求每个计算任务一个结果输出；共享一个规则的多 result 流暂不开启，保持旧形态或拆流。

## 12. 边界与后续

R1 **不做**：

- 通知 Hub、目录/角色/组/群、模板、短信/IM/Mesa 适配、通知重试/升级/回执（明确在 moonflux 之外）。
- 显式回放/补投命令与 dry-run（R2）；R1 不自动重评历史，但失去投影游标会导致从头重放（至少一次），外部必须按 `event_id` 去重。
- exactly-once、事务、MQTT 持久会话/共享订阅/MQTT 5/mTLS。
- cluster-data 形态的投影任务与账本（R1 投影任务与 webhook dispatch 一样是本地 data-dir；FlowSpec 的 cluster-data 本身也尚未实现）。
- `pipeline batch` 离线结果桥接到 Result Bus；动态/热更新计算配置（阈值来自配置表）；结果日志查询 CLI/SDK。
- 结果 payload 加密、PII 脱敏/大小限制、Schema Registry。

后续：R2 = 显式回放/补投（dry-run、区间、强制确认）、batch 桥接、cluster 投影、结果查询/导出与投影 lag 指标；R3 = 消费者 SDK/示例、Schema 迁移工具。

## 13. 验证（R1）

- 门禁 `scripts/e2e-p189-result-bus.sh` **16/16**：plan/非法配置拒绝；FlowSpec `result_bus` 端到端（计算 + 投影任务）；结果日志保留全部结果；include/exclude/default/notify=false/backtest；MQTT topic/QoS 1/retain=false；结果日志与 MQTT 逐字节一致；账本字段与策略版本；策略变更只影响新事件；重启不重复；broker 离线补投；独立 stdlib MQTT 消费者桩 `scripts/mqtt_result_consumer.py` 经 `scripts/mqtt_test_broker.py --route` 实时订阅并按 `event_id` 去重。`--route` 默认关闭，p19 **5/5**、p166 **3/3** 回归证明既有 MQTT 路径不变。
- 单测：`core/result` **34**（事件默认/event_time 映射/`event_id` 与策略版本 golden、门禁求值、解析拒绝、URL/账本）、`core/spec` **54**、`core/pipeline` **13**（result-event/result-projection 的 plan 描述）、`core/flow_test` **21**（`result_bus`/`notify`/单结果约束/账本约束/`event_time_field` 校验）；核心定向 **122/122** native 与 wasm-gc；`apps/moonflux` **133/133**（`result-event` 变换与投影分类、FlowSpec 映射默认值 whitebox）。
- 回归：p37/p37b 任务集；p61 8/8、p73 3/3、p77 3/3 FlowSpec；p19 5/5、p166 3/3 MQTT。
- 干净提交 `273c8d2` 上 `fast` **19/19**、完整 `full` **208 passed, 0 failed**（native **604/604**、wasm-gc **396/396**、js **14/14**；p188 7/7、p189 16/16、p42 动态 8/8、p49 动态 13/13；无容器残留）。合并 p190 后的 main 头 `542b323` 再次完整 `full` **209 passed, 0 failed**（native 604/604、wasm-gc 396/396、js 14/14；p188 7/7、p189 16/16、p42 动态 8/8、p49 动态 13/13）。完整记录见 README 决策 293。
