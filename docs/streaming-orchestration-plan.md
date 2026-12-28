# 持久 join、多规则编排、topic 附加源与 dead-letter 方案

> **定位**：针对 M1–M3 落地后评审出的四项缺口给出统一方案：持久 join 状态、eKuiper 常见的多规则/多结果/流水线编排、topic/group 作为附加源、`mbel-record` 运行期错误策略（dead-letter）。**状态**：部分落地——实施顺序阶段 0（统一 SourceFeed/BatchDelivery/RuntimePlane）已实现（决策 160）；阶段 1（ClusterTopicFeed + 集群 DLQ writer + 统一 DLQ 顺序）已实现（决策 161，门禁 `e2e-p85-cluster-topic-extra-dlq.sh` / `e2e-p86-cluster-topic-extra-failover.sh`）；实施顺序阶段 2（fanout 每 sink 记录本批进度）已实现（决策 162，门禁 `e2e-p87-fanout-retry.sh`）；实施顺序阶段 3（FlowSpec group connector + flow run --control 传递 + group 主源解耦）已实现（决策 163，门禁 `e2e-p88-flow-group-source.sh`）；实施顺序阶段 4（std.aggregate sliding + collect/stddev + FlowSpec/schema 映射）已实现（决策 164，门禁 `e2e-p89-aggregate-sliding-ops.sh`）；实施顺序阶段 5（end-of-input + 显式 watermark 通道 + 宿主 idle 水位）已实现（决策 165，门禁 `e2e-p90-watermark-close.sh`）；实施顺序阶段 6（每 sink outbox + 幂等键 + 接收端去重）已实现（决策 166，门禁 `e2e-p91-outbox-idempotency.sh`）；§1 持久 join 状态已实现（决策 146，门禁 `e2e-p70-join-state.sh`）；§3 的本地 topic 主源/附加源 join 与附加 topic 游标持久化已实现（决策 147，门禁 `e2e-p71-topic-join.sh`），group 附加源已实现（决策 158，门禁 `e2e-p83-group-extra-join.sh`），cluster topic/group 主源 join 与 cluster-data 状态主题已实现（决策 159，门禁 `e2e-p84-cluster-primary-join.sh`）；§4 mbel-record dead-letter 已实现（决策 148，门禁 `e2e-p72-dead-letter.sh`）；§2 的多规则/多结果（每 result 一个独立 compute task，决策 149，门禁 `e2e-p73-flow-orchestration.sh`）与 FlowSpec topic source / 规则经结果 topic 串联（决策 150，门禁 `e2e-p74-flow-chain.sh`）已实现；多 result 的 dead_letter 已按任务派生（决策 153）；共享多 sink 已实现（决策 155，门禁 `e2e-p73-flow-orchestration.sh`）；规则 kind 扩展已实现 `aggregate`（决策 156，门禁 `e2e-p77-flow-aggregate.sh`）；日期 2026-12-28。**规约依据**：AGENTS.md §5（内核红线）、§8.1（算子沙箱/状态均走状态主题）、§10（文档与留痕）。**边界**：本文不新增 ABI；状态存储只用既有状态主题（键控压实日志）。

## 0. 决策摘要

| 问题 | 决定 |
| :--- | :--- |
| 持久 join 用中间 topic 还是文件？ | **用 `spec.state.topic`（键控压实状态主题）**；不用临时 topic，不用文件 |
| 多规则/多结果/流水线 | 每条规则是一个独立计算任务；规则可有多个 result/store；规则间编排走结果 topic 作为下游 source；共享变换不隐式共享状态 |
| 附加源 topic/group | 抽出统一的 `SourceFeed`（连接器 / 本地 topic / 集群 topic / group），主源与附加源用同一套拉取、偏移与恢复语义 |
| mbel-record 坏记录 | 默认继续 `fail`（整批 fail-closed）；显式 `on_error:"dead_letter"` + `spec.dead_letter.topic` 时按条写 DLQ、好记录继续；DLQ 失败仍 fail 整批 |

## 1. 持久 join：状态主题，不新建临时 topic / 文件

### 1.1 为什么不用临时 topic 或文件

- **文件**：只在单机有意义，破坏节点独立性；多副本不能共用；崩溃写半截与清理策略都要再造一套；节点数据目录有"一个进程一个写入者"的硬前提（P16）。
- **临时 topic**：会引入第二套状态/排序/保留语义（谁读、谁压、偏移怎么算、何时删），而状态主题已经承担"键控压实 + 重放恢复 + 状态视图"的职责。
- **状态主题**：与 `std.aggregate`/`std.analytic` 的状态同一真相、同一提交路径、同一重放机制；可按既有保留/压实策略维护，集群中随状态主题复制。

### 1.2 状态键与值

join 作为**宿主侧受控状态**写入状态主题，键使用保留前缀（guest 不得写此前缀；宿主在 `StateContext.stage` 处拒绝 guest 冲突）：

```text
__moonflux_host__/join/<pipeline>/<node-index>/wm
__moonflux_host__/join/<pipeline>/<node-index>/buf/<hex(join_key)>
```

- `<node-index>` 是编译后 `join` 在 transforms 链中的序号；配置签名（`right/how/on/window_ms/time_fields/time_format/functions`）包含在状态值里，配置变化或节点重排后旧状态按名拒绝，不静默重解释。更稳妥的实现可在签名里包含 transform 源文本哈希。
- `join` 新增可选 `left_key` / `right_key`（mbel 字符串表达式，分别对左右 payload 求值）；两键相等才进入同一缓冲桶。未配置时使用常量键 `""`（所有事件进一个桶，保持现有 `on` 任意表达式的语义，但受单条状态记录上限约束）。`cross` 没有等值键，固定使用常量键。
- `wm` 值：`{"v":1,"sig":"...","watermark":<int64>,"hasWatermark":bool}`。
- `buf/<hex>` 值：`{"v":1,"sig":"...","left":[<row>...],"right":[<row>...]}`；每行包含 `ts`、`value`（原始 JSON 文本）、`key`、`timestamp`、`headers`、`matched`。保留原始值文本，恢复后不需要重新猜类型。
- 单条状态记录遵循 `MAX_RECORD_BYTES`（4 MiB）上限：写前检查，超限按名拒绝并说明"未写入任何状态"，绝不截断或静默淘汰。状态视图总键数沿用 `MOONFLUX_STATE_KEYS` 上限。

### 1.3 载入、提交与恢复

1. `pipeline run` 启动时打开状态主题（既有 `StateContext`），扫描保留前缀，重建每个 join 节点的水位和两侧缓冲（按桶键重组 `JoinState`）。
2. 运行时 join 的水位、缓冲和 `matched` 标记的变更进入本批 `staged` 列表，与 guest 状态更新在**同一批状态 append** 中提交；求值/协议错误时本批不提交、sink 无输出（沿用 ABI v3 每批一次事务）。
3. 只有状态成功载入后才处理新记录；状态损坏/签名不符/超限按名拒绝，不带病运行。
4. 过期（水位推过 `t + window_ms`）与 outer finish 仍在内存计算后产生状态更新；恢复后的输出顺序按状态中的插入顺序，保证同输入重放一致。
5. **交付口径**：持久状态本身不自动等于 exactly-once。当前 `apply_nodes` 在 sink flush 之前提交状态，崩溃可能丢失最后一批；若要保证至少一次，需要把状态提交移到 sink 成功后（允许重放重复），或引入待发送 outbox。这是独立决策，须与所有 stateful 算子统一，不只在 join 上悄悄改。

### 1.4 与 topic/group 主源的关系

当前 join 只在连接器主源的循环里工作；topic/group 主源循环必须同样向 `apply_nodes` 传入 join 右侧输入与 finish 处理。统一由 §3 的 `SourceFeed` 解决后：

- 主源 `topic/group` + 附加源 `topic/group` 的流-流 join 可用；
- `--resume` 与主源 topic 的组合可用，但必须同时恢复 join 状态和右源游标（见 §3）；未持久化右源游标时不得声称可恢复。

## 2. 多规则、多结果与流水线编排

### 2.1 模型

FlowSpec 的一个 flow 可以声明**多条规则**；每条规则编译成一个独立计算任务（一个 `pipeline run --name <flow>.<rule>`），共享同一组已声明 sources。

```json
"rules": {
  "hot":  {"kind": "consecutive", "input": "left", ...},
  "cold": {"kind": "consecutive", "input": "left", ...}
},
"results": {
  "alerts-hot":  {"input": "hot",  "schema": "Alert", "key": "alertId",
                  "store": [{"type": "topic", "name": "alerts.hot"}]},
  "alerts-cold": {"input": "cold", "schema": "Alert", "key": "alertId",
                  "store": [{"type": "topic", "name": "alerts.cold"}]}
}
```

- **向后兼容**：现有 `rules` + `steps` + `results`（结果键=步骤 id）保留为语法糖；编译器先归一化成"规则名 → 结果列表"模型。旧 flow 重编译行为不变。
- **多结果**：`results.<name>.input` 指向规则名（旧 flow 也可是 step 名）；同一规则可挂多个 result。`store` 允许数组多个目标；运行时每个计算任务可带多个 sink（PipelineSpec 增加加法字段 `sinks`，旧 `sink` 仍是单 sink 简写）。同一规则的多 result 共享一次计算，不复制算子/状态。
- **多规则**：每条规则独立任务、独立状态主题、独立结果 topic/store。规则之间不共享内存状态。
- **流水线编排**：规则间通过结果 topic 串联：`results.<r>.store` 写 topic，下游 flow/规则的 `sources` 用 `connector.type:"topic"` 读取它（`from` 语义与现有 topic source 相同，或由消费组承担进度）。这是既有 topic 中继能力的复用，不引入内存 DAG runtime。
- **共享变换的边界**：`transforms`（mbel-record/join）属于声明它的规则任务；两条规则都要同一 join 时各自计算（各自状态），或把 join 结果写成 topic 给下游规则复用。选择哪个由 flow 作者显式决定，不做隐式共享状态（隐式共享会让两个规则的 backpressure 与恢复互相牵连）。
- **状态主题**：规则任务的状态主题由 `execution.state.topic` 派生为 `<base>.<rule>`（满足 topic 命名约束），避免多个规则在同主题上键冲突；`results`/sink topic 与所有输入/状态 topic 互斥校验保留。
- **fail-closed 校验**：每条规则的结果 schema/key 校验、结果 store 名称唯一、规则名与结果名 DNS label 校验、未知字段按名拒绝。规则引用不存在的 result input / 规则 input 不存在均在 `flow plan` 阶段报错。

### 2.2 实现顺序

1. `core/flow` 归一化 IR（多规则/多结果）+ 编译器产出多 task；保留旧 `steps` 兼容解析。
2. `flow_build` 生成多条计算任务与多个 dispatch（每个订阅一个 dispatch）；`flow run` 监督这些子进程。
3. `PipelineSpec` 增加多 sink（与旧 `sink` 并存），`pipeline run`/apply_nodes 支持多 sink 原子输出（sink 失败重试语义沿用现有每批重试）。
4. 门禁：同一 source 两规则两结果、同一规则两结果、规则一结果 topic 作规则二 source 的链式编排、旧 p61/p68 不回归。

## 3. topic / group 作为附加源（与主源同构）

### 3.1 SourceFeed 抽象

把当前 `pipeline_run` 里"连接器主源 / topic 主源 / group 主源 / cluster"的拉取逻辑统一为宿主接口：

```text
SourceFeed.pull() -> Records(array) | Quiet | Exhausted
SourceFeed.position() -> cursor / offset?   // 供状态/恢复记录
SourceFeed.retryable -> Bool
```

实现四种：`ConnectorFeed`（现有 file/http/stdin/mqtt/kafka）、`TopicFeed`（本地或集群 leader fetch）、`GroupFeed`（group 成员 fetch/commit）。所有源（主源与每个附加源）都是 `SourceFeed`。

- 主源循环与附加源循环合成一个多源循环：每轮每个 feed 至多拉一次（公平、不饿死）、独立重试状态、独立 `Exhausted`；全部有限源耗尽后退出，流式源 `Quiet` 时休眠/心跳。`join` 右侧输入按 §1 与左源按事件时间归并。
- 连接器 `file/http/...` 作为附加源的行为不变；spec 校验只对**类型**检查，不再对附加源一律禁止 topic/group。

### 3.2 额外 topic/group 的语义

- **Topic 附加源**（`spec.sources.<name>: {"type":"topic","name":...,"from":...}`）：从本地日志或集群分区拉取；没有提交进度，起始位置按 `from`。作为持久 join 右源时，把该源游标（offset）存入同一条状态主题的宿主保留键 `__moonflux_host__/source/<pipeline>/<source-name>`，与 join 状态在同批提交；启动时若存在该游标，从游标继续而不退回 `from`。若游标不存在按 `from` 初始化。
- **Group 附加源**（`{"type":"group","name":...,"group":...}`）：成员身份按"任务+source 名"派生，自己的 group 进度由组协调者提交；join 状态在组 fetch 之后更新。组语义是至少一次，崩溃/再平衡可能重放已处理批次：join 输出可能重复，结果接收端必须幂等（或接受重复）。不要承诺 group 附加源的 exactly-once。
- **FlowSpec**：`sources.<name>.connector.type` 增加 `topic` / `group`，规则链和 join 输入可直接引用平台内的流；`flow apply` 生成的运行时 PipelineSpec 原样写入 `sources` 部分。
- **校验**：`topic` 附加源名/`from`、`group` 的 group 名沿用现有 topic/group source 校验；`sources` 名字唯一；`join.right` 必须引用已声明源；`spec.topic` 仍是主数据 topic，附加 topic 不重复作为主 topic 的写入点。

## 4. mbel-record 运行期错误策略：dead-letter 立项

### 4.1 配置

PipelineSpec 顶层可选：

```json
"dead_letter": {"topic": "orders.dlq"}
```

`mbel-record` transform 新增字段：

```json
{"type": "mbel-record", "on_error": "dead_letter", ...}
```

- `on_error` 缺省为 `"fail"`（保持当前：任何一条记录出错，整批失败、sink 无输出、状态不提交）。只有显式 `"dead_letter"` 才改变行为。
- 使用 `on_error:"dead_letter"` 时必须声明 `dead_letter.topic`；topic 必须合法且不能等于 `spec.topic`、`spec.state.topic`、任何 sink topic 或 `spec.source` 指向的 topic；未知/空 topic 在 apply 期拒绝。
- 只对 `mbel-record` 开放；其他 transform 出现 `on_error` 在 spec 解析期按未知字段拒绝，避免"以为 whole pipeline 都保护了"的误解。

### 4.2 语义

- **错误记录**：JSON 解析失败、值不是 JSON 对象、`filter` 返回非 bool、`project` 表达式求值/编码失败、`unnest` 非数组、`key` 非字符串等运行时错误，按记录隔离：该记录不进入下游；同批其他好记录继续处理。
- **不是错误的丢弃**：`filter=false`、`unnest` 返回空数组是正常过滤/展开，不写 DLQ。
- **DLQ 写入失败**：整批失败（不提交状态、不写正常 sink）；不能因为 DLQ 不可写而丢坏记录或部分输出。DLQ 正常写入后若正常 sink 重试，允许重复（至少一次），接收端按 envelope 内 record 身份/操作幂等。
- **事务顺序**：`transform → DLQ append（若有）→ 正常 sink flush → 状态提交`；崩溃窗口可能造成重复，按至少一次口径记录，不声称 exactly-once。

### 4.3 DLQ 记录格式

DLQ topic 中一条记录：

```json
{
  "version": 1,
  "pipeline": "<metadata.name>",
  "transform": "mbel-record#<index>",
  "error": "<有界错误文本>",
  "record": {
    "key_b64": "<原始 key 字节 base64>",
    "timestamp": 1234567890,
    "headers": [["<name b64>", "<value b64>"]],
    "value_b64": "<原始 value 字节 base64>"
  }
}
```

- 实际实现（README 决策 148）用 `key_b64`/`value_b64` 与 base64 header 对，保证非 UTF-8 字节无损；DLQ 记录的 key 使用原记录 key，timestamp 使用原记录 timestamp，value 为该 JSON envelope。列对齐与 offset 不由 DLQ 承担（DLQ 是诊断/重放输入，不替代来源日志）。
- 提供 `moonflux consume --topic <dlq> --from 0` 检查；保留/压实策略由运维按主题配置。

### 4.4 门禁（立项验收）

- 一坏一好两条记录同批：好记录正常输出、坏记录进 DLQ，DLQ 含原始 value/key/错误文本；
- `filter=false` 与空 `unnest` 不进 DLQ；
- 无 `dead_letter` 配置或 DLQ 写失败：整批失败、正常 sink 无输出、状态无提交；
- 缺省 `on_error:"fail"` 行为与当前完全一致；
- `on_error` 出现在非 mbel-record / 未知值 / DLQ topic 与数据/状态/sink 冲突，在 apply 前拒绝。

## 5. 分阶段落地与验收

| 阶段 | 内容 | 验收门禁 |
| :--- | :--- | :--- |
| A（P0，持久状态与源） | §1 join 状态持久化（状态主题、键分区、恢复/提交/上限/签名）；§3 SourceFeed 统一，topic/group 主源与附加源、游标恢复、`--resume` | 重启恢复窗口（无丢/不重复已提交批次）、配置变更拒绝、状态超限拒绝、topic 源 join、group 附加源至少一次、p67 回归 |
| B（P1，编排） | §2 多规则/多结果/多 sink、旧 steps 兼容、规则经结果 topic 串联 | 同源两规则、同规则两结果、链式编排门禁 + p61/p68 回归 |
| C（P1，dead-letter） | §4 配置、DLQ 格式、按记录隔离、写入失败整批失败 | 坏/好混合批、过滤不进 DLQ、DLQ 失败 fail-closed、配置冲突拒绝 |

每阶段完成后更新 `docs/feature-matrix.md`、README 决策记录与对应操作文档。状态提交与 sink 顺序已确认采用 **B（sink flush 成功后再提交，至少一次）**，见 README 决策 145；后续持久 join 与多 sink 实现沿用同一口径。
