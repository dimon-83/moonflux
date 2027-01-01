# FlowSpec v1：声明式流水线（M1）

> **定位**：Mesa/数据平台插件面向作者的高层 Pipeline DSL：一份文档声明数据源、数据结构、规则、规则到算子的编译、步骤、结果、结果保存与结果事件订阅。**规约依据**：AGENTS.md §1（spec-first）、§8.1（算子沙箱）；**边界声明**：M1 已实现单源、`consecutive` 规则、单步、append-only topic 结果、webhook 订阅；M3 在此基础上允许**多个 `sources`**（规则 `input` 选主/左源，其余为 join 右源）与可选顶层 **`transforms`**（仅 `mbel-record`/`join`，按顺序在规则算子之前）。后续已实现多规则/多结果、共享多 sink、topic/group source、`aggregate` 规则（含 sliding/collect/stddev/HAVING）、`absent` 缺失/超时规则、`sequence` 规则（含 `absent` 终止步、`patterns` 多模式、有限 `repeat` 量词）、join topic/group 附加源、**Result Bus**（顶层 `result_bus`：结果日志保存全部 Result Event v1，只有通过 Projection Gate 的事件投影到 MQTT，见 [`result-bus.md`](result-bus.md)）；FlowSpec 已暴露顶层 `watermark`（`idle_ms`/`eof_flush`/`event_time`，与 PipelineSpec 同一校验与语义；`event_time` 见决策 321）与 `delivery.outbox`；仍未实现 `view`/Mesa bridge、多步 DAG、`flow`/`mesa-command` 订阅、batch 模式、完全无本地 `data-dir` 的 cluster-data FlowSpec。

## 1. 一份文档

文件可由 `moonflux flow plan|apply --file <flow.json>` 读取；`apply` 把编译得到的运行时任务写入 `<data-dir>/topology.json`，并把 flow 修订写入 `<data-dir>/flows/<id>.json`。

| 段 | 作用 | M1 支持 |
| :--- | :--- | :--- |
| `id/title/mode` | 身份与模式 | `id` 为 DNS-1123 label；`mode` 仅 `stream` |
| `connection` | 连接名（预留） | 可选字符串，M1 不读取连接表 |
| `schemas` | 数据结构（字段/类型/可选/key） | 类型：`string/float/int/int64/number/bool/datetime/enum/object/array`；未知类型拒绝 |
| `sources` | 数据源与触发方式 | 至少一个；规则 `input` 选主（左）源，其余为 join 右源；`connector.type` ∈ `http/file/mqtt/kafka/topic/group`；`topic` connector 需 `name`（可选 `from`），主源为 topic 时 flow 的 data topic 等于该 `name`；`group` connector 需 `name`（topic）与 `group`（消费组），主源为 group 时 data topic 同样等于 `name`，且 `flow run` 必须带 `--control <sc>`（group 协调者在控制面）；`schema`、`key`（一个字符串字段）、`eventTime`、`timeFormat`（`iso8601` 默认 / `epoch_ms`） |
| `transforms` | 规则前预变换（M3，可选） | 仅 `mbel-record` / `join`，按文档顺序执行；经合成 PipelineSpec 用 `@spec.parse_spec` 同一规则校验；`join.right` 必须指向 `sources` 中声明的源 |
| `dead_letter` | 死信主题（C，可选） | `{"topic":"..."}`；供预变换 `mbel-record` 的 `on_error:"dead_letter"` 使用；必须区别于 data/result/state topic；多 result 多任务 flow 的每个任务派生 `<base>-r<idx>` DLQ topic |
| `rules` | 声明式规则 | 单任务（有 `steps`）时必须恰好一个；`kind` 为 `consecutive`、`aggregate`、`absent` 或 `sequence`；所有 kind 均可选 `when`（mbel 布尔表达式，规则任务前置 filter，未命中的记录不进入该规则任务；见 §2.6）。`absent`：`timeout`（正毫秒数或带 `ms/s/m/h` 的时长串，如 `30s`）、可选 `key_ttl`（事件时间键回收，须 ≥ `timeout`；到达后写 tombstone 删除该 key 状态）、`late:"reject"/"drop"`（默认 `reject`）、`emits.schema`；按源声明的 `eventTime`/`timeFormat` 与主键检测每个 key 的静默期，超时输出 `moonflux.timeout.v1` 的 `TIMEOUT`，恢复输出 `RECOVERED`（见 §2.5）。`consecutive`：`condition{field,op,value}`、`by`（等于主源 key）、`bucket`（`1h`/`60m`/`3600s`/毫秒数）、`count`、`gap:"break"`、`late:"reject"/"drop"`（默认 `reject`）、可选 `quality{field,good}`、可选 `key_ttl`（事件时间键回收，编译为 `std.threshold-run` 的 `key_ttl_ms`，缺省不回收）、`emits{firing,resolved}`；`condition/by/quality` 字段按**主源 schema** 校验（预变换投影出的新字段暂不能作这些字段）。`aggregate`：见 §2.3（另可带可选 `key_ttl`，编译为 `std.aggregate` 的 `key_ttl_ms`；count 窗口拒绝）；`sequence`：`within`（正毫秒数或带 `ms/s/m/h` 的时长串）、可选 `key_ttl`（事件时间键回收，启用时须 ≥ `within`；缺省不回收）、可选 `late`（默认 `reject`）、`maxActive`（1..64，默认 8）、`maxStateBytes`（16384..262144，默认 16384）、二选一：`steps`（1..16 步）或 `patterns`（1..8 个 `{steps:[...]}` 模式，与 steps 互斥）；每步 `where` 1..8 个谓词与可选 `capture` 0..8 字段；最后一步可设 `"absent":true` 作为否定终止步（该步不得有 `capture`）；任一步可设 `"repeat":{"min":N,"max":M}`（1..8 的有限重复量词，见 §2.7）、`emits.schema`；源 `eventTime`/`timeFormat` 与主键自动传给 `std.sequence`（见 §2.7）。两种规则都可带可选 `notify`（`true`/`false` 或 `{"enabled":bool,"reason":"..."}`），只有 `result_bus` 开启时影响投影；事件级否决仍写进事件与账本 |
| `steps` | 计算步骤 | 恰好一个 `{id, rule}`；步骤 id 是结果名 |
| `results` | 结果结构、保存与事件 | 键必须等于步骤 id；`schema/key`；`store` 恰好一个 `{type:"topic",name}`（**append-only 结果日志**）；`subscriptions[]` 仅 `{on:"transition",to:{type:"webhook",url,headers?,ca?}}` |
| `delivery` | 投递语义（可选） | `{"outbox": <bool>}`；`outbox:true` 启用每 sink 的 outbox/幂等进度（仍在至少一次语义下，要求接收端幂等；需要 `execution.state.topic`）；未知字段拒绝，`exactly_once` 等不在本对象 |
| `execution` | 运行语义 | `state.topic` 必填；必须与数据主题、结果主题不同 |
| `result_bus` | Result Bus 投影（R1，可选） | `env`/`tenant`/`mqtt{url,ca?,topic_prefix?}`/`policy{include,exclude,default,on_policy_change}`/`event{...}`/`ledger_topic?`；开启后计算任务末尾追加 `result-event` 变换（结果日志存 `moonflux.result.v1`），每个计算任务生成一个投影任务 `<flow-id>-p<i>`（`topic` 源 + `result-projection` 汇）+ 账本 topic；要求每个计算任务恰好一个结果输出；完整语义见 [`result-bus.md`](result-bus.md) |

未知字段一律拒绝（`unknown-field`）；错误通过 `flow plan` 以路径 + code + message 报出，非零退出。

**水位配置**：FlowSpec 顶层可选 `watermark`，形状与 PipelineSpec 完全一致：`{"idle_ms": <正整数>, "eof_flush": <bool>, "event_time": {"field": <字符串>, "format": "epoch_ms"|"iso8601", "max_out_of_orderness_ms": <非负整数>}}`（至少一项，未知字段拒绝；与 PipelineSpec 共用同一校验与语义，决策 165/293/321）。`idle_ms` 由宿主在空闲时发送墙钟水位；`eof_flush:true` 在有限输入结束时发送 finish；`event_time` 由宿主从主源记录的事件时间推进水位（`max_event_ts - max_out_of_orderness_ms`），用于忙流上的 TTL/absent（不依赖空闲，不需要 EOF；事件时间字段必须显式声明，缺字段/坏格式整批失败）。它对所有水位能力的规则生效：`aggregate` 关闭已完成的窗口，`absent` 在 deadline 到达时输出超时事件。事件时间水位与 `idle_ms` 共享单调高水位；`sources.eventTime` 不会自动编译为 `watermark.event_time`。没有 `watermark` 时 `absent` 只在宿主水位到达（如 idle）时触发；普通文件源在 EOF 且无 `eof_flush` 时不产生超时事件。

## 2. 规则 → 算子编译

编译是纯函数（`core/flow`），结果是确定的算子 `id@version` + config 列表；宿主再用 `apps/operator-*/operator.json` 生成的嵌入式 catalog 解析运行时：catalog 条目声明 `runtime` 为 `native`/`both` 且该 id@version 确实编译进二进制时，生成 `{"type":"builtin","operator":"id@version","config":...}`（不解析 wasm 路径）；其余条目解析到 wasm 并把模块路径记录进生成的运行时任务。目前 `std.keyfield`、`std.threshold-run` 与 `std.aggregate` 都已自动走 native：`consecutive` 与 `aggregate` 两种规则都不需要 wasm 产物（决策 269–272）。显式写 `type:"wasm"` 的 PipelineSpec 路径不变。

| rule `kind` | 编译结果（M1） |
| :--- | :--- |
| `consecutive` | `std.keyfield@1.0.0`（`field=by[0]`） → `std.threshold-run@1.0.0` |
| `aggregate` | `std.keyfield@1.0.0` → `std.aggregate@1.0.0` →（可选 HAVING）`mbel-record` filter |
| `absent` | `std.keyfield@1.0.0`（源 `key`） → `std.timeout@1.0.0`（native builtin） |
| `sequence` | `std.keyfield@1.0.0`（源 `key`） → `std.sequence@1.0.0`（wasm catalog 算子） |

M3 的顶层 `transforms` 不经过算子 catalog：它们在 `flow_build` 中原样成为运行时 PipelineSpec 的 `transforms` 前缀（`mbel-record`/`join` 与 PipelineSpec 同一实现），随后才是上述规则算子。`join` 的输出 payload 是 `{"left":…,"right":…}`，通常接一个 `mbel-record` 投影回平面字段供 `consecutive` 使用。

`std.threshold-run` 语义：记录 key（点位）为状态键；事件时间按 `bucket` 分桶；条件为 `gt/ge/lt/le`；连续桶内命中达到 `count` 时发一次 `FIRING`；连续段被非命中/坏质量样本结束且此前已告警时发一次 `RESOLVED`；同一桶的重复样本忽略；旧桶的迟到记录默认拒绝（`late:"reject"`），`late:"drop"` 时跳过该行并把每键 `dropped` 计数写入状态（不中断批、不产生输出）；缺桶打断连续段。状态在 `execution.state.topic`，编码带版本 `v=2`（仍解析 `v=1`）。算子不读时钟、不读随机源。

结果事件 schema 使用 `moonflux.alert.v1` 形状：`alertId/type/status/point/metric/value/threshold/count/firstAt/lastAt`；`alertId` 由点位与连续段起点决定，供接收端幂等。

## 2.1 多规则与多结果（B）

- 旧形态（有 `steps`）保持单规则、单步骤、单结果、单任务。
- 多规则/多结果形态**省略 `steps`**：
  - `rules.<r>` 可多个（`kind` 为 `consecutive` 或 `aggregate`）。
  - `results.<name>` 必须带 `input` 指向某个规则；同一规则可被多个 result 引用；每个 result 仍只允许一个 `store` 与任意 webhook 订阅。
  - 结果按 `input` 规则分组：**每个规则编译为一个 compute task**（`<flow>-r<ruleIndex>`，规则按首次出现排序）；task data topic `<task>-in`、state topic `<execution.state.topic>-r<ruleIndex>`、derived dead_letter `<base>-r<ruleIndex>`；同一规则的多个 result 成为该任务的多个 output（各自 result topic/key/subscriptions），运行时写入多个 `sinks`（fanout）。
  - 每条规则必须被至少一个 result 引用，未引用规则在 plan 期拒绝。
  - `flow plan` 打印每个 task；`flow apply` 在 flow record 中记录 `computes`；`flow run` 监督所有 compute 与 dispatch 子进程。
  - 示例与门禁：`scripts/e2e-p73-flow-orchestration.sh`（同一 source + 两规则 + 三结果：hot-a/hot-b 同规则共享一个任务、hotter-a 另一任务）。

### 2.2 规则经结果 topic 串联

Flow A 的 `results.<r>.store` 写结果 topic；Flow B 把 `sources.<s>.connector` 设为 `{"type":"topic","name":"<该结果 topic>","from":"beginning"}`，即以该 topic 作为 B 的主源；`flow plan` 会显示 `source {"type":"topic",...} -> topic <name>`。无需内存 DAG：每条规则仍是独立任务，上下游由 topic 日志联系（沿用 topic source 的偏移/重放语义）。示例门禁 `scripts/e2e-p74-flow-chain.sh`。

### 2.3 `aggregate` 规则（窗口聚合 + 可选 HAVING）

```json
"stats": {
  "kind": "aggregate",
  "input": "samples",
  "window": {"type": "tumbling", "ms": 1000},
  "aggregates": [
    {"op": "count", "as": "cnt"},
    {"op": "avg", "field": "value", "as": "avgValue"}
  ],
  "having": "payload.avgValue > 20",
  "emits": {"schema": "WindowStats"}
}
```

- `window.type`：`tumbling`（`ms`）、`hopping`（`ms` 窗口长、`hopMs` 步长）、`session`（`gapMs`、`maxMs`）、`count`（`size`、可选 `interval` ≤ size，按行序 `[start,end)` 窗口，无时间字段）、`sliding`（`ms`，事件触发：每行对 `[ts-ms, ts]` 保留区间的数据求值并输出，`window_start` 下限 0）；`ms/gapMs/maxMs/size/interval` 为正整数。`time_field`/`time_format` 取自源声明的 `eventTime`/`timeFormat`；`late` 可选 `reject`（默认：迟到记录使批结构化拒绝）或 `drop`（跳过晚到行并计数；输出窗口带 `late_dropped`，计数同时写入每键状态）。
- `aggregates`：`op` ∈ `count/sum/avg/min/max/collect/stddev`（`collect` 输出按到达顺序的数值数组，需 schema `array` 字段；`stddev` 是总体标准差）；`as` 是合法且唯一的别名（标识符）；非 `count` 必须带 `field`，且该字段必须存在于主源 schema 且为数值类型（`float/int/int64/number`）。
- `having`（可选）：表达式字符串，编译成规则算子**之后**的 `mbel-record.filter`；上下文是聚合结果记录（`payload`），如 `payload.avgValue > 20`。HAVING 由节点发布期表达式校验 + 运行时 mbel 执行。
- `emits` 仅 `{"schema": "..."}`；结果 schema 应包含 `window_start/window_end/group` 与各别名列（结果 `key` 必须是该 schema 字段）。结果记录 `key` 由聚合算子产生，形如 `<group>@<window_start>`。
- 窗口关闭是**数据驱动**的：只有后续窗口的记录到达才会关闭已完成窗口（无时钟/idle 定时器）；未关闭的尾部窗口不产出。
- 门禁：`scripts/e2e-p77-flow-aggregate.sh`（3 腿）、`scripts/e2e-p92-late-drop.sh`（late:drop 3 腿）；单测 `core/flow_test` 覆盖聚合编译与窗口/字段拒绝。

### 2.4 group source 的 FlowSpec 运行方式

FlowSpec 可以把集群 topic 作为 `group` 主源或 join 右源。`flow plan/apply` 只做纯编译与本地 task set 记录；真正运行时由 `flow run --control <sc>` 把控制面参数（以及 token/TLS 参数）传给每个计算子进程：

```text
flow run --name <flow> --data-dir <local-dir> --control <sc> --cli <moonflux>
```

- group 源从集群 topic 的已分配分区读取，组进度由控制面提交；
- sink/结果 topic 和 state topic 是否在集群上，仍由是否提供本地 `--data-dir` 和 `execution.state.topic` 等配置决定；当前 `flow run` 的 task set 与 flow record 在本地 `--data-dir`；
- 若 flow 的任务含 group 主源/附加源但 `flow run` 未给 `--control`，在启动子进程前按名拒绝；
- 完全无本地 `data-dir` 的 cluster-data FlowSpec 执行目标尚未实现。

门禁：`scripts/e2e-p88-flow-group-source.sh`（plan group、缺 control 拒绝、group 主源聚合并写本地结果）。

### 2.5 `absent` 规则（缺失/超时触发）

```json
"heartbeat": {
  "kind": "absent",
  "input": "devices",
  "timeout": "30s",
  "late": "drop",
  "emits": {"schema": "DeviceTimeout"}
}
```

- 语义：每个记录 key（由源 `key` 字段经 `std.keyfield` 得到）维护事件时间上的静默期。水位 `W` 到达且 `last_ts + timeout_ms <= W` 时输出一次 `TIMEOUT`；该 key 再次有记录且未被判迟到时输出一次 `RECOVERED` 并开始新的静默期；`finish`（`watermark.eof_flush:true` 的有限输入结束）为所有尚未触发的 key 输出一次 `TIMEOUT`（`trigger:"finish"`）。缺数据不会自己产生事件——必须有水位：`watermark.idle_ms`（宿主空闲水位）或 `eof_flush`（有限输入结束）。
- 输入要求：记录 key 必须是源 `key` 字段；每条记录值是 JSON 对象，事件时间字段采用源的 `eventTime`/`timeFormat`；迟到（事件时间低于该 key 已见水位）按 `late:"reject"` 整批失败或 `late:"drop"` 跳过并计数。
- 输出字段：`schema/group/status/last_ts/deadline/watermark/trigger`（`TIMEOUT`）或 `schema/group/status/last_ts/deadline/watermark/previous_ts`（`RECOVERED`）；结果 `schema` 至少应声明 `group` 字段，`results.<name>.key` 通常为 `"group"`。记录 key 为 `group`，时间戳为触发水位（`finish` 时为 deadline）。
- 不接受从未出现过任何记录的 key —— 「超时」是已见 key 的静默期，不是从清单生成缺失事件。需要发现从未上报的设备时，先用清单/维表产生基准记录或由上游补心跳。
- `timeout` 接受正毫秒数或带单位的字符串（`ms`/`s`/`m`/`h`）；`key_ttl` 同形（可选，缺省不回收）；`late` 缺省 `reject`；未知字段按 `unknown-field` 拒绝。`key_ttl` 触发时 `std.timeout` 写空值 tombstone 删除该 key 的状态（宿主视图与状态主题重放都移除），之后该 key 再出现按新静默期重新计时。
- 门禁：`scripts/e2e-p205-flow-absent.sh`（5 腿：plan、`eof_flush` 超时、无水位不伪造超时、非法 timeout、非法 watermark）；纯逻辑白盒测试在 `apps/operator-timeout`（另有 `key_ttl_ms` 回收/tombstone 测试）。

### 2.6 规则级 `when`（条件分流的第一片）

每个规则可选 `when`：一个 mbel 布尔表达式，编译为该规则任务在预变换之后、规则算子之前的 `mbel-record` filter（同一 `@spec.parse_spec` 校验，发布期编译检查仍在 apply 时执行）。`when` 为假/缺失字段的记录被该规则任务丢弃，其他规则任务不受影响；FlowSpec 多规则时每个规则是独立 compute task（不是单任务 DAG、没有分支状态/汇合/原子提交），因此用 `when` 可以把同一源按记录条件分流到不同规则任务与结果 topic。限制：没有跨规则汇合，不能在同一任务内按条件走不同算子链；`when` 的空串在 plan 期拒绝，非法表达式在 apply 期拒绝；结果仍是至少一次。门禁 `scripts/e2e-p207-flow-when.sh`（3 腿：两规则按条件分流到各自结果 topic、空串拒绝、非法表达式拒绝）。

### 2.7 `sequence` 规则（有界有序序列/CEP 第一版接入 FlowSpec）

`kind:"sequence"` 把 FlowSpec 规则编译为 `std.keyfield → std.sequence`（wasm catalog 算子），复用 `std.sequence@1.0.0` 的既有语义：每实例 1..8 个有序模式（`steps` 单模式或 `patterns` 多模式 OR）、有序事件时间步骤、`within_ms` 总时长、`max_active` 有界尝试、`max_state_bytes` 状态上限、`late:"reject"/"drop"`、`capture` 字段、`moonflux.sequence.match.v1` 输出与组内 `seq` 计数；记录 key、事件时间字段/格式来自源的 `key`/`eventTime`/`timeFormat`。FlowSpec 负责结构校验并组装配置（`steps` 1..16、每步 `where` 1..8、每步 `capture` 0..8、谓词 op 在闭集内、`key_ttl` ≥ `within`、`maxActive`/`maxStateBytes` 范围）；算子自身在 init 仍做完整校验，未知/非法配置在 apply 或运行前按名拒绝。结果 schema 需声明 `group` 字段与所需输出列，`results.<name>.key` 通常为 `"group"`。

**否定终止步（`absent`）**：最后一步可写 `"absent":true`，其 `where` 描述**禁止出现**的事件；前面的正向步骤完成后尝试保持等待，若在 `within_ms` 内有匹配事件到达则该尝试被否决，若 watermark 到达 `first_ts+within_ms` 截止点仍无匹配事件则输出一次 `moonflux.sequence.match.v1`，额外带 `absent:{step,deadline,at}`（`steps` 只列正向事件；`finish` 也会在截止点输出尚未被否决的尝试）。支持 watermark 空闲水位与 `eof_flush`；不输出“被否决”记录。**有限量词（`repeat`）**：`repeat:{min,max}`（min/max 1..8，max≥min；absent 步拒绝）在配置解析期展开为「该步重复 k 次」的固定长度模式 OR（k=min..max），共享多模式语义（`pattern` 输出字段、全局 `seq`、`max_active` 全局）；展开后的模式数/步数受 8 模式/16 步上限约束，超出按名拒绝。它表达的是「存在 k 次重复」的有限量词，不是贪婪/最少匹配语义；重叠尝试仍按 eager overlap 输出。仍不支持乱序缓冲/allowed lateness、相邻 step 时间约束、跨分区全局顺序；`key_ttl` 已暴露。宿主事件时间水位由 `watermark.event_time` 提供（决策 321，A0 已实现；见 [`event-time-watermark-design.md`](event-time-watermark-design.md)）。`sequence` 是 wasm 算子，需要 wasm 产物。门禁 `scripts/e2e-p208-flow-sequence.sh`（3 腿：正向匹配/非法谓词/`key_ttl` 边界）与 `scripts/e2e-p200-flow-sequence-absent.sh`（2 腿：A 后无 B 在 finish 输出 absent match、A 后 B 不输出；非末步 absent 拒绝）与 `scripts/e2e-p203-flow-sequence-repeat.sh`（2 腿：repeat min=1 max=2 的 A→B 匹配、repeat min=0 拒绝）+ `core/flow_test` 28 条。

## 3. 结果保存与事件

- **结果日志是唯一真相**：计算结果写入 `store.name` 指向的 topic（append-only，不压实），每条是 `FIRING` 或 `RESOLVED` 事件。
- **订阅是派生投递**：`flow apply` 为每个 webhook 订阅生成一个运行时 dispatch 任务（`<id>-d<i>`）：消费结果 topic（`--resume` 持久进度）、POST 到 URL。投递语义是**至少一次**，接收端按 `alertId` 幂等。
- **headers 的 `${VAR}` 在 `flow apply` 时从环境展开**；未设置的变量按名拒绝。`https` webhook 必须提供 `ca`。
- **Result Bus（R1，决策 293）**：顶层 `result_bus` 开启后，计算任务在规则/后变换之后追加 `result-event` 变换，结果日志中的每条记录是 `moonflux.result.v1` 信封（`data` 保留完整原始业务记录，`event_time`/`sequence` 取业务事件时间：告警 `lastAt`、窗口聚合 `window_end`，可由 `event.event_time_field`/`event.event_time_format` 覆盖）。`flow apply` 为每个计算任务生成一个投影任务 `<flow-id>-p<i>`（`topic` 源 + `result-projection` 汇，状态主题 `<name>-state` 持久游标）：逐条校验信封 → Projection Gate（内置 `backtest`/`test` 排除 → 事件 `notify=false` 否决 → `exclude` → `include` → `default`）→ 只把通过的事件原字节以 QoS 1 / `retain=false` 发布到 `moonflux/v1/results/<env>/<tenant>/<pipeline>` → 写投影账本（默认 `<result-topic>.projection`，`moonflux.projection.v1`，记录 `event_id`/`projected`/`reason`/`policy_version`）。**不通知的结果仍完整保留在结果日志**；非 `moonflux.result.v1` 的历史平铺记录被投影任务跳过。策略变更随 re-apply 进入投影任务，游标不重置，因此只影响新事件。投影任务与 webhook dispatch 一样是本地 data-dir 形态，至少一次（重复按 `event_id` 去重）；完整契约、边界与 R2 回放路线见 [`result-bus.md`](result-bus.md)。
- **不做**：结果日志与 Mesa 业务库双写、`view`、`mesa-command` 订阅、跨 flow 事件链、wall-clock 定时告警（无数据不触发；需要下一批数据到达才知道断档）。

## 4. 运行

```bash
moonflux flow plan  --file examples/flows/cod-alert/flow.json
ALERT_TOKEN=... moonflux flow apply --file examples/flows/cod-alert/flow.json --data-dir D
moonflux flow list --data-dir D
moonflux flow run --name cod-alert --data-dir D --cli /path/to/moonflux
```

`flow run` 是轻量监督者：**复用现有 `pipeline run` 子进程**执行计算、webhook dispatch 与 Result Bus 投影，自己不实现第二套执行循环。`flow apply` 的任务与既有 `pipeline` 任务同处 `<data-dir>/topology.json`，因此 `pipeline list`/runner 同样看得见。dispatch 与投影任务带 `--resume`；计算任务的状态从 `state.topic` 重放，跨进程/跨 `flow apply` 续算。`result_bus` 开启时 `flow plan` 额外打印 `event result-event ...` 与 `projection <name> -> mqtt <topic> (policy <version>, ledger <topic>)`。

## 5. 示例与证据

- 示例：[`examples/flows/cod-alert/flow.json`](../examples/flows/cod-alert/flow.json)（8 次连续 `COD>300` 的 1 小时桶，第 8 次 FIRING，下一条 `<=300` RESOLVED）。
- 编译单测：`core/flow_test`（valid 编译 + 未知字段/状态与结果主题相同/非 `consecutive`/非 webhook 拒绝）。
- 端到端门禁：`scripts/e2e-p61-flow-cod.sh`（8 条场景：plan、非法字段、catalog、真实 webhook 两次事件、重启不重发、跨 `apply` 续算、缺桶不报、同桶重复与坏质量不推进）；`scripts/e2e-p68-flow-multi.sh`（4 条：多源 + join/record 预变换 plan、join→record→consecutive 双文件源产出 FIRING、未声明 join 右源拒绝、非 mbel-record/join 预变换拒绝）。
- Result Bus 端到端门禁：`scripts/e2e-p189-result-bus.sh`（plan/拒绝、日志与 MQTT 逐字节一致、Projection Gate 的 include/exclude/default/notify=false/backtest、账本与 `policy_version`、策略变更只影响新事件、重启不重复、broker 离线补投、独立 MQTT 消费者桩按 `event_id` 去重）。
- 算子 catalog：`tools/gen_operator_catalog.py`（源 = `apps/operator-*/operator.json`；`--check` 进入 `gates.sh` 生成物步）。

## 维护规则

- 新增 rule kind / 结果 store / 订阅目标 / 预变换类型时，先更新本文与 `core/flow` 的拒绝路径，再开放 schema 字段；未支持的形态必须继续按名拒绝，不得静默忽略。预变换校验必须继续复用 `@spec.parse_spec`，不得在 FlowSpec 另写一套字段规则。
- Result Bus 相关改动先更新 [`result-bus.md`](result-bus.md)（事件/门禁/MQTT/账本契约）；FlowSpec `result_bus` 的解析与校验在 `core/result`/`core/flow`，宿主构建在 `apps/moonflux/flow_result_bus.mbt`；结果事件化与投影在 `apps/moonflux/result_runtime.mbt`。
- 算子 manifest 是 catalog 的唯一来源；改 `apps/operator-*/operator.json` 后必须重跑生成器。
- 结果日志的 append-only 语义不得改成压实：压实会抹掉 `FIRING` 历史，订阅者将永远看不到中间告警。需要“每键最新”时另建派生视图（M2）。
