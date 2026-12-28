# FlowSpec v1：声明式流水线（M1）

> **定位**：Mesa/数据平台插件面向作者的高层 Pipeline DSL：一份文档声明数据源、数据结构、规则、规则到算子的编译、步骤、结果、结果保存与结果事件订阅。**规约依据**：AGENTS.md §1（spec-first）、§8.1（算子沙箱）；**边界声明**：本文描述的是 M1 已实现的范围（单源、`consecutive` 规则、单步、append-only topic 结果、webhook 订阅）；视图/Mesa bridge、多步 DAG、`flow`/`mesa-command` 订阅、batch 模式、聚合与 join 均未实现，遇到时按名拒绝。

## 1. 一份文档

文件可由 `moonflux flow plan|apply --file <flow.json>` 读取；`apply` 把编译得到的运行时任务写入 `<data-dir>/topology.json`，并把 flow 修订写入 `<data-dir>/flows/<id>.json`。

| 段 | 作用 | M1 支持 |
| :--- | :--- | :--- |
| `id/title/mode` | 身份与模式 | `id` 为 DNS-1123 label；`mode` 仅 `stream` |
| `connection` | 连接名（预留） | 可选字符串，M1 不读取连接表 |
| `schemas` | 数据结构（字段/类型/可选/key） | 类型：`string/float/int/int64/number/bool/datetime/enum/object`；未知类型拒绝 |
| `sources` | 数据源与触发方式 | 恰好一个；`connector.type` ∈ `http/file/mqtt/kafka`；`schema`、`key`（一个字符串字段）、`eventTime`、`timeFormat`（`iso8601` 默认 / `epoch_ms`） |
| `rules` | 声明式规则 | 恰好一个，`kind:"consecutive"`：`condition{field,op,value}`、`by`（等于 source key）、`bucket`（`1h`/`60m`/`3600s`/毫秒数）、`count`、`gap:"break"`、`late:"reject"`、可选 `quality{field,good}`、`emits{firing,resolved}` |
| `steps` | 计算步骤 | 恰好一个 `{id, rule}`；步骤 id 是结果名 |
| `results` | 结果结构、保存与事件 | 键必须等于步骤 id；`schema/key`；`store` 恰好一个 `{type:"topic",name}`（**append-only 结果日志**）；`subscriptions[]` 仅 `{on:"transition",to:{type:"webhook",url,headers?,ca?}}` |
| `execution` | 运行语义 | `state.topic` 必填；必须与数据主题、结果主题不同 |

未知字段一律拒绝（`unknown-field`）；错误通过 `flow plan` 以路径 + code + message 报出，非零退出。

## 2. 规则 → 算子编译

编译是纯函数（`core/flow`），结果是确定的算子 `id@version` + config 列表；宿主再用 `apps/operator-*/operator.json` 生成的嵌入式 catalog 解析到 wasm，并把模块路径记录进生成的运行时任务。

| rule `kind` | 编译结果（M1） |
| :--- | :--- |
| `consecutive` | `std.keyfield@1.0.0`（`field=by[0]`） → `std.threshold-run@1.0.0` |

`std.threshold-run` 语义：记录 key（点位）为状态键；事件时间按 `bucket` 分桶；条件为 `gt/ge/lt/le`；连续桶内命中达到 `count` 时发一次 `FIRING`；连续段被非命中/坏质量样本结束且此前已告警时发一次 `RESOLVED`；同一桶的重复样本忽略；旧桶的迟到记录拒绝（`late:"reject"`）；缺桶打断连续段。状态在 `execution.state.topic`，编码带版本 `v=1`。算子不读时钟、不读随机源。

结果事件 schema 使用 `moonflux.alert.v1` 形状：`alertId/type/status/point/metric/value/threshold/count/firstAt/lastAt`；`alertId` 由点位与连续段起点决定，供接收端幂等。

## 3. 结果保存与事件

- **结果日志是唯一真相**：计算结果写入 `store.name` 指向的 topic（append-only，不压实），每条是 `FIRING` 或 `RESOLVED` 事件。
- **订阅是派生投递**：`flow apply` 为每个 webhook 订阅生成一个运行时 dispatch 任务（`<id>-d<i>`）：消费结果 topic（`--resume` 持久进度）、POST 到 URL。投递语义是**至少一次**，接收端按 `alertId` 幂等。
- **headers 的 `${VAR}` 在 `flow apply` 时从环境展开**；未设置的变量按名拒绝。`https` webhook 必须提供 `ca`。
- **不做**：结果日志与 Mesa 业务库双写、`view`、`mesa-command` 订阅、跨 flow 事件链、wall-clock 定时告警（无数据不触发；需要下一批数据到达才知道断档）。

## 4. 运行

```bash
moonflux flow plan  --file examples/flows/cod-alert/flow.json
ALERT_TOKEN=... moonflux flow apply --file examples/flows/cod-alert/flow.json --data-dir D
moonflux flow list --data-dir D
moonflux flow run --name cod-alert --data-dir D --cli /path/to/moonflux
```

`flow run` 是轻量监督者：**复用现有 `pipeline run` 子进程**执行计算与 dispatch，自己不实现第二套执行循环。`flow apply` 的任务与既有 `pipeline` 任务同处 `<data-dir>/topology.json`，因此 `pipeline list`/runner 同样看得见。dispatch 任务带 `--resume`；计算任务的状态从 `state.topic` 重放，跨进程/跨 `flow apply` 续算。

## 5. 示例与证据

- 示例：[`examples/flows/cod-alert/flow.json`](../examples/flows/cod-alert/flow.json)（8 次连续 `COD>300` 的 1 小时桶，第 8 次 FIRING，下一条 `<=300` RESOLVED）。
- 编译单测：`core/flow_test`（valid 编译 + 未知字段/状态与结果主题相同/非 `consecutive`/非 webhook 拒绝）。
- 端到端门禁：`scripts/e2e-p61-flow-cod.sh`（8 条场景：plan、非法字段、catalog、真实 webhook 两次事件、重启不重发、跨 `apply` 续算、缺桶不报、同桶重复与坏质量不推进）。
- 算子 catalog：`tools/gen_operator_catalog.py`（源 = `apps/operator-*/operator.json`；`--check` 进入 `gates.sh` 生成物步）。

## 维护规则

- 新增 rule kind / 结果 store / 订阅目标时，先更新本文与 `core/flow` 的拒绝路径，再开放 schema 字段；M1 未支持的形态必须继续按名拒绝，不得静默忽略。
- 算子 manifest 是 catalog 的唯一来源；改 `apps/operator-*/operator.json` 后必须重跑生成器。
- 结果日志的 append-only 语义不得改成压实：压实会抹掉 `FIRING` 历史，订阅者将永远看不到中间告警。需要“每键最新”时另建派生视图（M2）。
