# 事件时间水位（A0）设计稿

> **状态**：已实现（2027-01-01，A0；决策 321）。配套：[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md) A0。
>
> 本文记录 A0 的问题、选定的宿主侧模型、已落地语义与边界。`watermark` 现在接受 `idle_ms`、`eof_flush` 与 `event_time`；`event_time` 是 opt-in，不写它的旧管道语义不变。

## 1. 问题

当前宿主的 watermark 只有两个来源：

- `watermark.idle_ms`：宿主在一段时间没有新批时，用**墙钟**发出一个 watermark；
- `watermark.eof_flush` / EOF：有限输入结束时发 finish。

后果：

1. **忙流没有水位**：只要记录一直到达，`idle_ms` 不触发，8 个键控算子的 `key_ttl_ms` 和 `absent` 超时都不会推进。
2. **`eof_flush` 不回收 TTL**：`finish` 是收尾信号；算子的 TTL 路径明确不在 finish 回收。
3. **idle 是墙钟**：它适合 liveness，不适合「同输入重放得到同输出」的确定性要求；而 CEP 的 allowed lateness 必须以事件时间进度为依据。
4. 窗口关闭虽然主要由后续记录数据驱动，但尾部窗口与超时类语义仍等待水位；忙流下这是可观察的行为差异。

`scripts/e2e-p211-event-time-watermark.sh` 是落地门禁（由 A0 前的忙流复现脚本转绿提升）：持续有记录的 topic 源、无 `idle_ms`、无 EOF；配置 `event_time` 后，TTL tombstone 与 `absent` TIMEOUT 都在忙流中触发；缺字段/坏格式/负 `max_out_of_orderness_ms` 被按名拒绝。

## 2. A0 必须满足的性质

- **可选（opt-in）**：不写新配置的管道语义不变；旧 `idle_ms`/`eof_flush` 行为不变。
- **事件时间驱动**：水位是记录事件时间/显式水位的函数，不读墙钟、不读随机源；同输入重放得到相同结果。
- **单调、有界**：水位只前进；发送频率/步长有界；不因单个异常时间戳无限跳变（由配置和校验约束）。
- **不破坏算子边界**：guest 仍无导入、仍不读时钟；沿用现有 watermark 控制记录与 `mf_op_watermark_abi_version` 路径，不要求第三方算子改造。
- **可失败关闭**：时间字段缺失/非 JSON/格式非法、配置非法、水位无界时按名拒绝或明确策略；不静默丢弃记录。
- **批大小独立性**：在 A2 的允许迟到场景必须能证明；至少明确 A0 的水位发布点与「同一输入不同批切分」的关系。
- **与 finish 分离**：事件时间水位用于「事件时间进度」，finish 用于有限输入收尾；`finish` 是否回收 TTL 保持现有语义（不回收），除非另立决策。

## 3. 候选模型与建议

### 3.1 方案 A（已采用）：宿主侧显式事件时间水位策略

`PipelineSpec.watermark` 增加可选事件时间配置：

```json
"watermark": {
  "event_time": {
    "field": "ts",
    "format": "epoch_ms",
    "max_out_of_orderness_ms": 1000
  },
  "idle_ms": 200,
  "eof_flush": false
}
```

已落地语义：

- `field` 与 `format` 必填（`format` 仅 `epoch_ms` / `iso8601`）；`max_out_of_orderness_ms` 为非负安全整数；未知字段/缺失字段按名拒绝（决策 321）。
- 宿主从**主源**记录中提取 `field`（顶层 JSON 字段；`epoch_ms` 整数或 `iso8601` 文本，复用 operator-sdk 的时间解析器），维护运行期 `max_event_ts`。
- 批次边界计算候选水位 `W = max_event_ts - max_out_of_orderness_ms`；仅当 `W` 超过上次已发水位时向水位能力算子发送 watermark。墙钟 `idle_ms` 仍可独立用于空闲 liveness。
- 算子仍按现有规则响应 watermark（TTL：`last_ts + ttl <= W`；absent：deadline <= W；aggregate：关闭完成窗口等）；host 不解释单个算子的 TTL/窗口。
- `eof_flush` 仍发 finish；同批同时有 finish 时 `apply_nodes_watermark` 以 finish 优先（当前 EOF 批通常没有新记录/事件时间水位）；TTL 的 finish 不回收语义不变。
- 事件时间字段/格式由 spec 显式声明，不由宿主猜；与 FlowSpec `sources.<s>.eventTime`/`timeFormat` 可对齐，但 FlowSpec 是否自动编译到该配置另定。
- **失败关闭**：配置了 `event_time` 后，主源记录值必须是 JSON 对象且带合法时间字段；缺失/非 JSON/非整数/坏 ISO 会使整批失败，不静默跳过。事件时间水位只在主源（不含 join 右源）上计算。
- **列式路径**：配置 `event_time` 时自动流式列式路径按名回退行式；显式 `--engine columnar` 按名拒绝（与 idle/EOF 相同）。
- **单调性**：本轮先在运行内维护 `event_time_max_ms` 与 `last_emitted_watermark_ms`；event-time 与 idle 的水位共享同一个高水位，后发水位不得小于已提交水位。**运行期字段不持久化**：重启后从新批事件时间重新推进（见 §7 边界）。
- **提交时机**：水位只在 sink flush 成功且状态提交成功后推进；失败/重试的批不会丢掉它应触发的水位（`event_time_progress` 只计算、不提前提交）。

**为什么推荐宿主侧**：水位是所有水位能力算子共享的进度；如果让每个算子各自从记录推导，窗口、TTL、absent 和 CEP 会各自看到不同的水位，且多算子链没有一致的完成边界。宿主侧还能保持算子无导入/无时钟的红线，并复用现有 watermark 控制通道。

**代价**：宿主需要解析事件时间字段并校验；`max_out_of_orderness_ms` 与 A2 的 `allowed_lateness_ms` 可能重叠，需要定义谁负责什么（建议 A0 定义「发出水位」的延迟，A2 定义「算子容忍的乱序」，避免双重扣减）；批边界发布意味着输出时机可能依赖批切分，A2 必须验证最终语义/输出顺序。

### 3.2 方案 B：源提供事件时间水位

由 source 在读取记录时发出事件时间水位（或 source 配置声明时间字段并由宿主转发）。优点是与源语义绑定；缺点是每种 source 都要理解事件时间，MQTT/HTTP/文件/Kafka 的语义不一致，且源与算子的 `time_field` 可能不同。

### 3.3 方案 C：算子自推导

每个算子从自己看到的记录推进水位。无需宿主解析，但会形成多个不一致的进度；absent/窗口/CEP 跨算子不可比拟；不推荐。

**建议 A**，B/C 仅作为对照。

## 4. 与 A2（允许迟到）和 TTL 的关系

- **TTL**：A0 只负责让水位在忙流中推进；TTL 的 `last_ts + ttl <= W` 语义不变。TTL 的 `key_ttl_ms` 仍由各算子配置；A0 不自动为所有算子启用 TTL。
- **A2**：`allowed_lateness_ms` 需要「水位越过 `event_ts + lateness` 才释放缓冲」；定义上建议 **A0 的 `max_out_of_orderness_ms` 是宿主发出水位的保守度，A2 的 `allowed_lateness_ms` 是算子重排窗口**；两者不能简单相加或重复扣减，A2 设计时必须固定公式与测试。
- **absent**：`std.timeout` 的 deadline 由水位推进；忙流下 A0 使其可在 deadline 到达时输出，而不是只能等 idle/EOF。
- **finish**：仍是显式收尾；A0 不改变 `finish` 的 TTL 不回收语义（若产品要改，另立决策）。

## 5. 事件时间水位与「跨分区/多源」

- 首期建议只定义**主源**的事件时间水位；附加源/join 的水位语义不在 A0 内，按名拒绝或保持旧行为。
- 分区并行下不存在全局顺序；A0 的水位是**本管道处理实例所见到的事件时间进度**，不是跨分区全局水位。跨分区全局顺序继续不在本期（见计划）。
- 同一 key 的水位与多 key 水位：宿主发出的是实例级水位；算子按自己的 key/尝试使用。若需要 per-key 水位，另立设计。

## 6. 已落地验证与剩余门禁

已落地：`scripts/e2e-p211-event-time-watermark.sh`（3/3，进 `gates.sh`）覆盖 ① 忙流 TTL（`epoch_ms`，tombstone + 状态水位 9000）；② 忙流 absent（`iso8601`，deadline 2000 的一次 TIMEOUT）；③ 缺 field/坏 format/负 `max_out_of_orderness_ms`/未知键按名拒绝。

已回归：`p194`/`p195`/`p196`/`p198`/`p202`（idle TTL）、`p90`（idle/EOF 窗口关闭）、`p205`（FlowSpec absent/eof）、`p188`（列式回退/显式拒绝）。未开启 `event_time` 的旧行为不变。

仍需后续门禁（不阻塞 A0 交付，但不能假装已覆盖）：

1. **批大小/确定性**：同一输入以不同批切分，最终水位/状态/输出一致；若输出时机允许差异，必须写出边界并由 A2 门禁约束。当前只验证了忙流语义与单次运行。
2. **跨重启水位**：当前运行期 `max_event_ts`/已提交水位不持久化；重启后从新批重新推进，可能延迟旧 key 的过期/absent。A2 或后续状态设计需要决定是否持久化，以及较低水位对缓冲状态的影响。
3. **FlowSpec 映射**：FlowSpec 顶层 `watermark` 已透传并通过同一 PipelineSpec 校验（`core/flow_test` 新增用例）；`sources.eventTime` 自动编译成 `event_time` 仍未做。
4. **多源/分区**：仅主源；join 右源、多分区全局水位不在 A0 内。
5. **边界值**：`max_out_of_orderness_ms` 的精确边界、极小/极大时间戳、2010 年前负时间等尚无专门门禁；`p211` 覆盖常规正时间。

## 7. 已决定的取舍与仍待设计的问题

**A0 已决定（决策 321）**：

1. spec 字段：`watermark.event_time: {field, format, max_out_of_orderness_ms}`；`field`/`format` 必填，`format` 仅 `epoch_ms`/`iso8601`，`max_out_of_orderness_ms` 非负安全整数。理由：显式声明、失败关闭，不让宿主猜时间字段。
2. 解析：宿主侧复用 operator-sdk 的 ISO-8601 解析器（join/as-of 已用）与严格 epoch_ms 整数检查；解析失败整批拒绝。
3. 发布点：每批处理后、按 `max_event_ts - max_out_of_orderness` 计算，只有跨过已提交高水位才发；水位只在 sink/状态提交成功后推进。`idle_ms` 与 `event_time` 共享单调高水位；可与 `eof_flush` 共存（`finish` 优先，TTL 仍不回收）。
4. 多源/分区：仅主源；A0 不定义 join 右源或跨分区全局水位。
5. FlowSpec：顶层 `watermark` 透传；`sources.eventTime` 自动映射到 `event_time` 暂不做，需显式写 `watermark.event_time`（或后续另立映射）。

**仍待 A2/后续设计**：

1. 与 `allowed_lateness_ms` 的公式（A2 定）：A0 的 `max_out_of_orderness_ms` 是发出水位的保守度，A2 的允许迟到是算子重排窗口，不能重复扣减。
2. 上一条“批大小/确定性”和“跨重启水位持久化”：A2 若需要在重启后维持缓冲/水位，必须补持久化与回退语义。
3. 多源/分区全局水位、FlowSpec 自动映射、边界值门禁。

**结论**：A0 不是给每个算子加 TTL，也不是再加一个 wall-clock 定时器；它把「事件时间进度」变成一个可选、运行期可重放、所有水位算子共享的宿主输入。没有它，允许迟到/忙流 TTL/absent 都缺一个可靠的水位来源。
