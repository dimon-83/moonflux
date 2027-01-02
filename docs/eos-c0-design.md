# EOS C0 设计稿：首期内部窄闭环事务

> **状态**：C0 决策已成文；C1 主路径（MFB v2 + 能力协商 + serve/SC/数据节点幂等生产）已实现（2027-01-02，README 决策 323/324），**C2 事务协调者 + 分区标记 + LSO 视图已实现（README 决策 340）**，**C3 `read_committed`/LSO 读可见性与状态重放已提交视图已实现（README 决策 341；同批补 C2 零记录 marker 复制，commit `882c245`）——C2/C3 都是原语，不是 EOS**；**C4 事务化流水线窄闭环已实现（README 决策 342，opt-in；首个可对外说明的 EOS 窄闭环）**，**C5a 多内部 topic sink + 单 lane 事务图已实现（README 决策 343，同一 opt-in 窄闭环；`dag_atomicity=supported` 仅限该闭包）——仍不是通用 EOS**；**C5b Kafka 事务 producer + read_committed Fetch 已实现（README 决策 344，connector 级边界；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）**；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 等未实现。配套：[`eos-primer.md`](eos-primer.md)、[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)、[`rules-roadmap-ii-decisions.md`](rules-roadmap-ii-decisions.md)。
>
> **范围（已拍板 A）**：`group/topic 源 → 有/无状态算子 → 单个内部 topic sink`；消费 offset + 状态 + 输出同一事务；先单状态分片/单分区；其余组合按名拒绝。**C1/C2/C3 已落幂等生产、事务协调/标记与读侧可见性原语；C4 已落 opt-in 的事务化流水线窄闭环（声明范围：topic/group 源 → 行式 transforms → 单内部 topic sink + 可选单分区 state）；C5a 已把同一 opt-in 闭包扩到 1..N 个内部 topic sink 与单 lane `spec.graph` 事务图（README 343）**；默认路径仍至少一次，**默认 `pipeline plan` 仍写 `exactly_once=unsupported; transactions=unsupported`**；**C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（README 344；无 2PC、不是通用 EOS、事务流水线仍拒绝 Kafka sink）**；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 与通用 EOS 未做，`p172` 仍钉住默认声明（5 passes，C4 起 `delivery.transactional` 不再是 unknown-field）。
>
> 本文是 C0 的工作稿：把必须回答的问题、推荐选择与门禁列清楚，供实现前评审；不把设计稿当能力声明。

## 0. C0 已定决策（2027-01-02，README 决策 322）

按 2027-01-02「按推荐执行下一步」采用以下推荐项；**C1/C2/C3 已实现原语，C4 已实现 opt-in 窄闭环，默认 EOS 声明仍不变**：

1. **协议版本**：`HELLO`/`WELCOME` 追加可选能力尾段（旧对端忽略尾段，新端只在双方协商后使用事务能力）；数据批引入 **MFB v2**（显式 `version=2`，携带 `producer_id`/`producer_epoch`/`base_sequence` 与事务属性位；旧节点见 v2 按 `UnsupportedVersion` 拒绝；新节点继续读 v1）。事务命令用新 CMD；旧节点按未知命令拒绝。
2. **协调者位置**：首期 SC/serve 宿主协调者，事务状态持久化到独立状态文档（原子写 + fsync；active 租约/见证围栏，与 `groups.json` 同一套 HA 模型）；提交决定先持久化，再补写分区标记。**不新增 leader epoch**作为首期前提；依赖 active SC 租约 + partition leader 租约自围栏 + producer/事务 epoch。C1/C2 必须证明旧协调者/旧 leader 不能提交；若证明失败，**暂停 C1/C4 并单独立项 leader epoch/fencing**，不半套加入。
3. **offset**：首期 **T1**——事务协调者持有已提交 offset；组协调者从事务型管道读取 TC 的已提交 offset；非事务组继续用 `groups.json`。T2（内部 offset 日志）作为跨 SC/多成员演进；不采纳 T3 缩小已拍板范围。
4. **首期配置/范围**：事务模式 opt-in；**C4 已定稿**为 `delivery.transactional: true`（只接受窄闭包；不支持形态按 `[unsupported-transactional]` 按名拒绝）；只支持 topic/group 源 → 行式 transforms → 单个内部 topic sink + 可选单分区 state；DLQ/callout/outbox/watermark/额外 sources/cursors/join-as-of/外部 sink/多 state 分片/多分区按名拒绝。默认 `pipeline plan` 保持 `transactions=unsupported`；只有被接受的事务 spec 打印 `delivery=transactional; exactly_once=supported; transactions=supported` + detail 行（见 §6）。**C5a 补注（README 343）**：该 opt-in 闭包已扩到 1..N 个内部 topic sink 与单 lane `spec.graph` 事务图（merge 仅 union/keyed、无 DLQ、外部 sink/join-as-of/callout/watermark/outbox/额外 sources/cursors/持久 barrier/多 lane 仍拒）；C4 单 sink 行为与 plan 行不变；Kafka/外部 sink/多分区/并行 lane/leader epoch 当时归 C5b。**C5b 补注（README 344）**：Kafka connector 自身的 `?transactional=true&transactional_id=ID`（sink）与 `?isolation=read_committed`（source）已落地为 connector 级边界（Kafka 自己的事务：InitProducerId(transactional_id) → AddPartitionsToTxn → Produce v3 事务位 → EndTxn commit/abort；Fetch v4 isolation_level=1）；**无 2PC、与 Moonflux 内部事务不合一；`delivery.transactional: true` 闭包不变、仍拒绝 Kafka sink**；外部 sink 原子性/多分区/并行 lane/leader epoch/TxnOffsetCommit 仍待。
5. **范围外**：Kafka 标准消费组互操作（D3）本期延后；在线键空间再均衡延后；**Kafka connector 自身的事务边界已由 C5b/README 344 落地（connector 级、无 2PC；事务流水线仍拒绝 Kafka sink、Kafka 源 `isolation=read_committed` 只改 broker 返回）**；外部 HTTP/MQTT/WS/file/DB sink 的原子性仍按各自边界（outbox + 接收端幂等）处理。

## 1. 当前事实（设计起点）

- 协议：MFS v2 帧 + MFB v1 批；批头只有 base offset、CRC、count、records 等既有字段；**没有** producer_id / epoch / base_sequence / transaction id / batch attributes 事务标记。
- 读模式：现有 `Uncommitted = LEO`、`Committed = HW`（HW 是副本确认水位，不是事务可见性）；没有 LSO，也没有事务中止索引。
- 写入路径：一批的 sink 输出、状态主题追加、消费组 offset 是分开的；`delivery.outbox` 只是可选每 sink 进度（至少一次下的恢复/幂等），不是事务。
- 状态：`spec.state.topic` 是键控主题；单分片时 state + progress 的宿主提交可同帧，但远端多分片是每 shard 独立追加；状态读取是普通读，没有事务可见性。
- offset：内部消费组 offset 由 `GroupRegistry` 持久到 `groups.json`（SC/serve）；Kafka 源 offset 在 Kafka broker；topic 源用 `--resume`/状态进度标记。**没有一种统一的事务内 offset 提交**。
- 协调：消费组协调者在 SC/serve；SC HA 是共享目录租约 + 见证锁，不是共识；数据面没有 leader epoch，只有 leader 租约自围栏（本地时钟；决策 167）。
- 现有外部近似：Kafka sink `?idempotent=true` 只做同一进程内 producer 的重试去重，producer id 不跨进程持久化；`outbox` 需要接收端幂等。

这些事实决定了首期不能同时覆盖 Kafka 源/汇、外部 sink、多状态分片和多 sink；先把一个内部闭环做成可证伪的事实。

## 2. 首期必须成立的不变量

以下不变量要通过 C1–C4 的崩溃/故障门禁；任何一项不成立，就不能声明该闭环的 EOS：

1. **提交可见性点**：一个事务的提交标记（commit marker）是输出和状态可见的唯一点；提交之前 `read_committed` 消费者看不到该事务的任何数据记录。
2. **全有/全无**：一批输入对应的输出记录、状态记录、消费 offset/进度，要么全部在提交后可见，要么全部不可见；不存在「输出可见但状态未提交」或「状态可见但 offset 未提交」。
3. **重试不重复可见**：同一 producer 对同一批的重复写入（丢应答、换连接、重试）不会产生第二条可见记录；旧 producer/epoch 不能写入或提交。
4. **中止不可见/不复活**：中止事务（显式 abort 或超时）的数据对 `read_committed` 不可见；协调者/leader 重启、截断、超时后不能把它当已提交。
5. **状态重放遵守可见性**：复算状态时只读已提交的状态；未提交/中止事务的状态不能进入视图。
6. **旧读模式不变**：`Uncommitted=LEO`、`Committed=HW` 的旧语义不变；新读模式 opt-in。
7. **不支持就拒绝**：任何不在首期闭包内的源、汇、状态分片、DLQ/外部 callout 必须在 apply/启动时按名拒绝，不能悄悄退回至少一次。

## 3. 协议与 producer 身份（C1）

### 3.1 必须新增的字段

- 批级：`producer_id`、`producer_epoch`、`base_sequence`（每分区）、事务身份/属性（`txn_id`）与「是否事务批」的显式标记。
- 控制/命令：生产者初始化/epoch 获取（等价 `InitProducerId`）、事务 begin/add partitions/commit/abort；或把相关动作放进现有 produce/fetch 的可选尾段和专门控制记录。**不做隐式可选字段**。
- 读侧：fetch 必须能返回/使用 LSO 与中止索引；事务标记不能被当作用户记录。

**版本策略**：新增字段不能靠“旧解码器读不到就忽略”的隐式兼容。C0 需要选：
- MFB 批版本升级（新 `version` 字节/字段，旧节点按名拒绝事务批）；
- 或 MFS 新帧版本/能力协商（HELLO 声明、事务命令按能力门控）。
推荐：**显式能力协商 + 数据批版本升级**；旧节点收到不支持的事务批/命令必须结构化拒绝，不能按至少一次写入。握手能力位与混合版本探针是 C1 的前置。

### 3.2 producer 状态

- 每个分区需要记录每个 producer 的 epoch、最后 sequence/offset、以及重试去重所需信息；重试同 `(producer_id, epoch, sequence)` 返回原 base offset，不追加。
- 状态必须能在 leader 变更、节点重启、日志截断后一致恢复；去重窗口必须定义（有限窗口/保留策略/compaction 边界），不能无限增长，也不能静默丢失后宣称幂等。
- 旧 epoch 写入必须被拒；新 epoch 提升后旧 producer 不能提交。
- 推荐第一实现把 producer 状态放在分区日志的可恢复控制记录/快照中，随复制走；若用旁路状态，则它本身必须可复制/可恢复，并定义与日志截断的顺序。

**C1 门禁**：丢 Produce 应答重试去重；追加后应答前 kill；换主/截断恢复；旧 epoch 拒绝；乱序/空洞按名拒绝；未开启时旧路径回归；混版拒绝。**C1 不是 EOS。**

### 3.3 C1 协议（MFB v2；serve / SC / 数据节点已实现；C2 事务位定义见下）

采用显式版本升级而不是把新字段塞进 v1 尾段：

```text
0   3  magic "MFB"
3   1  version = 0x02
4   4  batch_length (bytes after this field)
8   8  base_offset: i64, -1 = unassigned; EXCLUDED from CRC
16  4  crc32: over bytes 20..end
20  4  record_count: u32
24  4  records_len: u32 (records blob byte length)
28  8  producer_id: i64 (-1 = non-idempotent)
36  4  producer_epoch: i32
40  4  base_sequence: i32 (-1 = non-idempotent)
44  1  txn_flags: u8 (bit0 transactional; other bits must be 0)
45  …  txn_id: uleb128 length + bytes (0 = none)
…   N  records blob (same record format as v1)
```

- `batch_length` 覆盖到帧尾；`records_len` 只算 records blob；CRC 覆盖 `record_count` 之后的全部字段（含 producer/txn 字段）。v1 解码路径不变，新解码器同时支持 v1/v2；v1 在新逻辑中映射为 `producer_id=-1`、非事务。
- **旧节点**：v1 解码器看到 `version=2` 返回 `UnsupportedVersion(2)`，不会把事务批当普通批写入；新命令（如 producer init）在旧节点按未知命令拒绝。
- **producer 身份**：首期由 SC/serve 协调者发出 `producer_id`/`producer_epoch`（持久化，重新初始化提升 epoch）；per-partition 校验 `producer_id/epoch/base_sequence`：旧 epoch 拒绝、空洞/乱序拒绝、同 `(producer, epoch, base_sequence)` 在去重窗口内返回原 base offset、窗口外按名拒绝而不是静默重写。producer 状态从分区日志中的 v2 批恢复；去重窗口大小与回收由 C1 门禁固定并写入文档。
- **事务字段（C2 已定义，README 340）**：v2 的 `txn_flags` 位为 `MFB_TXN_FLAG_DATA=1`（事务数据，`txn_id` 非空）、`COMMIT=2`、`ABORT=4`；标记是零记录 v2 帧（不消耗偏移、不是用户记录）；`txn_id` 为 uleb128 长度 + 字节（1..256，协调者 id 为十进制），flag/txn_id 都在 CRC 覆盖内。`HELLO_CAP_TRANSACTIONS=2` 与幂等位一起宣告 `caps=3`（C3 起再加 `HELLO_CAP_READ_COMMITTED=4`，serve/SC/数据节点 `caps=7`；C4 起再加 `HELLO_CAP_TXN_PIPELINE=8`，serve/SC/数据节点与客户端 HELLO 均 `caps=15`）；C1 的 `flags=0` 幂等批语义不变。C2 只定义写入侧原语与 LSO 视图，不做读过滤（读过滤是 C3 的 opt-in 新命令，见 §5）。
- **顺序**：`HELLO`/`WELCOME` 的能力尾段先协商；未协商事务能力的连接不得发送事务批/命令。能力尾段为 additive，旧对端忽略尾部，新端收到无尾段即视为不支持。

### 3.4 C1 实现状态（2027-01-02，README 决策 323/324）

**已实现（standalone `serve`，以及 SC + 数据节点集群）**：

- MFB v2 编解码（`core/protocol`）：v2 的 producer/epoch/sequence 与预留 txn 字段、CRC 覆盖完整 v2 体；`decode_frame_legacy` 明确返回 `UnsupportedVersion(2)`；v1 帧语义不变。
- 能力协商：`HELLO`/`WELCOME` 可选 4 字节尾段；`serve`、SC 与数据节点都宣告 `HELLO_CAP_IDEMPOTENT_PRODUCER`（C2 起再加 `HELLO_CAP_TRANSACTIONS`，`caps=3`；C3 起再加 `HELLO_CAP_READ_COMMITTED`，`caps=7`；p212/p213 的能力断言按位检查）；客户端无能力时 `init_idempotent` 按名拒绝，不发送 v2、不降级。
- 身份分配：`CMD_INIT_PRODUCER` 由 `serve` 或 SC 处理（`producers.json` 原子写；id 单调、带已有 id 重新 init 提升 epoch；未知 id/损坏文件按名失败；读-写/根凭据可用；SC-HA 保存前复检 active 租约）；数据节点对 InitProducerId 返回 `ERR_WRONG_ROLE` 并指向协调者。
- 分区状态：`SegmentedLog::append_idempotent` 维护每 `(producer_id, epoch)` 最近 5 个批次；精确重试返回原 base/count，不追加；空洞、窗口外旧序号、旧 epoch 分别按名拒绝；状态从日志 v2 帧惰性重建（重启/换主可恢复）。
- 即时 epoch 围栏：`serve` 追加前读 `producers.json`；集群 leader 追加前用 Node-only `CMD_PRODUCER_EPOCH` 向 SC 查询当前 epoch。未知 id、从未签发的 epoch、旧 epoch 均在追加前按名拒绝；SC 不可达 fail-closed。
- 集群恢复：leader 迁移后新 leader 从复制到的 v2 帧重建窗口；旧 leader 因租约自围栏拒绝写入；SC 重启后从 `producers.json` 恢复身份与 epoch。
- 兼容与保护：v1 生产路径不变；v2 段跳过 compaction、含 v2 段的 retention 按名拒绝，避免抹掉身份/序号证据。
- 门禁：`scripts/e2e-p212-idempotent-producer.sh` 3/3（serve）、`scripts/e2e-p213-cluster-idempotent-producer.sh` 3/3（集群/换主/SC 重启）；`core/protocol` 19/19（C2 新增事务帧编码）、`core/log_test` 36/36（C2 新增日志扫描/标记）、`core/client` 33/33。

**明确未做 / 后续**：

- 追加后应答前 kill、截断/对抗性换主、混版节点二进制矩阵、SC-HA 专项 producer 门禁（HA 保存前复检已接线，但未由 p213 覆盖）。
- producer 状态快照/回收；当前恢复靠扫描日志、保护靠跳过 compaction/拒绝 retention，长期空间回收待设计。
- 性能口径：`serve` 每个 v2 批读 `producers.json`，集群 leader 每个 v2 批同步查询一次 SC；首期优先正确性，未做缓存/推送/批量化，也未引入 leader epoch。
- C3 `read_committed`/LSO 读可见性与状态重放已提交视图已落地（README 341，见 §5）；C4 offset/状态/输出同事务与 `delivery.transactional` 已落地为 opt-in 窄闭环（README 342，见 §6）；**C5a 多内部 topic sink + 单 lane 事务图已落地（README 343，见 §6.4）**；**C5b connector 级 Kafka 事务 producer + read_committed Fetch 已落地（README 344，见 §6.5）**；仍剩 C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch/2PC，见 §6 / §9。

这是实现状态，不是 EOS 能力声明；C1 剩余门禁见 [`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)。

## 4. 事务协调者与标记（C2）

### 4.1 协调者位置

候选：

| 方案 | 优点 | 风险/代价 |
| :--- | :--- | :--- |
| **SC/serve 内事务协调者（推荐首期评估）** | 复用现有 SC/serve 生命周期、共享目录租约与 HA；组协调也在这里 | SC 不是共识；共享目录租约只能围栏旧 active（本地时钟），要定义事务状态恢复和旧协调者围栏 |
| 分区 leader 兼任 | 与分区日志同址，少一跳 | 多分区事务需要选主/协调；分区换主时事务状态迁移复杂 |
| 独立协调服务/内部日志 | 边界最清晰，可扩展 | 新增服务、选主、协议与部署；首期过重 |

推荐 C0 先按「SC/serve 协调者 + 持久事务状态 + 提交/中止标记写入各分区 + 可恢复扫描」设计，并把「旧协调者/旧 leader 围栏不足时先补 leader epoch/fencing token」作为显式前置，而不是隐藏假设。**如果评审认为共享目录租约不能提供所需围栏，C0 必须阻止 C4，单独立项 leader epoch/fencing——不能边做事务边偷偷加半套 epoch。**

### 4.2 事务状态（C2 已实现，README 340）

**状态文档**：`<data-dir>/transactions.json`（serve 单机或 SC 的 data dir），由一个协调者独占写入；原子写 = 临时文件 `@fs.write_file`（内含 fsync）→ rename。字段：`next_id` + `transactions[{txn_id, producer_id, producer_epoch, txn_epoch, state: open|committed|aborted, timeout_ms, created_ms, updated_ms, reason: ""|"explicit"|"timeout", partitions:[{topic, partition}]}]`。文件缺失视为空；损坏、重复 `txn_id`、`next_id` 会复用已有 id、非法 state/reason 组合、未知字段、非法参与者一律按 `TxnStorage`（wire `ERR_STORAGE`）拒绝且**绝不重置**（静默重置事务状态不可接受）。

**提交/中止与 fsync 时序**：`commit`/`abort` 先把决定持久化（fsync）为 committed/aborted，再允许任何分区写 commit/abort marker——**决定先于 marker**，所以崩溃恢复总能补完已提交事务，且不会复活已中止事务；重复 commit/abort 幂等（返回同一事务记录），对 aborted/timeout 的 commit 或对 committed 的 abort 被拒。`reason` 取值：open/committed 为 `""`，aborted 为 `"explicit"` 或 `"timeout"`（其它组合按损坏拒绝）。

**协调者记录的最小事实**：只持久化决定与参与者；**各分区事务首偏移与 marker 不落协调者**——它们从分区日志帧推导（`CMD_TXN_LOG_STATE`），重启/换主后仍可重建；新 epoch 不能接管旧 epoch 下开始的事务（事务属于 producer epoch），旧 epoch 的 open 事务只能由超时退役。

**超时**：默认 60000ms；`begin` 可请求 1..3600000ms（0=默认）。**无后台定时器**：下一条协调者命令或 `CMD_TXN_STATUS` 观察到 `now - updated_ms >= timeout_ms` 时持久化 aborted/timeout；`AddPartitions` 刷新 `updated_ms`。

**HA/围栏**：首期沿用 C1 的 SC-HA active 租约围栏（`producer_fence`）与分区 leader 租约自围栏，不引入 leader epoch；p229 覆盖 SC 重启与旧 producer epoch 围栏，**未覆盖 SC-HA leader-move / 旧协调者接管专项门禁**（沿用既有租约模型，仍是显式剩余项，C4 前继续评估）。

### 4.3 标记与 LSO

- 每个参与分区需要 commit/abort 标记记录；事务数据批带有 txn id/属性。
- `LSO = min(尚未决事务的首偏移, LEO)`（无未决事务时为 LEO；具体以 C0 定义的读模式为准）。`read_committed` 只读到 LSO 以下已提交记录，并跳过 aborted 事务的数据。
- 标记/事务状态不能被普通消费者当数据读走；不能进入用户输出。
- **retention/compaction 必须尊重未决事务和标记**：不能删掉仍需要的 marker/producer 状态；需要定义 floor/保留策略与 LSO 的关系，以及截断后未决事务的处置。

**C2 门禁（已落地，README 340；marker 复制补口 2027-01-02，commit `882c245`）**：`scripts/e2e-p229-eos-transactions.sh` **5 passes**（注册在 p213 之后）——serve 两参与者 + commit + 幂等 marker + marker 不可见 + LSO 前进；超时/显式 abort、冲突、伪造 marker、旧 epoch、未注册分区、produce 上的 marker flags、坏 JSON/未知字段、旧读路径仍见 aborted/committed 数据；重启（open 存活、已决定未写 marker 收尾、LSO 回 LEO、损坏状态拒绝不重写）；集群（SC 协调者 + 数据节点校验、角色边界、SC 宕机 fail-closed、SC 重启保留状态、旧/新 epoch）；`pipeline plan` 仍 unsupported + `delivery.transactional` unknown-field。白盒 `apps/moonflux/txn_wbtest.mbt` 6 条；`core/protocol` 19/19、`core/log_test` 41/41（C2 当时 36/36；C3 读可见性 +3、marker 复制补口 +2）。**重要限制**：**p229 的集群段是 RF=1**，**不证明 marker 复制**；零记录 marker 的复制与换主后可见性由 C3 的 `e2e-p230` 第 4 段（RF=2 + SC）验证（修复与验证见 §4.4、§5 补注）。**未覆盖**：SC-HA leader-move 专项、旧 leader 接管专项、每个数据/标记写入点的 kill -9 崩溃矩阵、提升期 marker 自动补拉（见 §4.4 与 §7）。

### 4.4 C2 实现状态（2027-01-02，README 决策 340）

**这是内部原语，不是 EOS 能力声明**；`pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`，`p172` 不变。

**已实现**：
- 协议：MFB v2 `txn_flags` 位（DATA=1/COMMIT=2/ABORT=4）与 `txn_id`；事务数据帧与零记录 commit/abort marker 帧；标记不消耗偏移、不是用户记录，v2 段沿用 C1 的 retention/compaction 保护。
- 协调者（`apps/moonflux/txn.mbt`/`txn_wire.mbt`）：`transactions.json` 原子写（fsync + rename）与严格读取；`CMD_TXN_BEGIN`/`ADD_PARTITIONS`/`COMMIT`/`ABORT`/`STATUS`；`producer_fence`；无后台超时定时器（按需观察并持久化 timeout abort）。
- 分区侧：`CMD_TXN_MARKER`（经分区 leader，校验参与者 + 协调者持久决定，幂等）与 `CMD_TXN_LOG_STATE`（`leo`/`lso`/`markers`/`open`；LSO = min(open 事务首偏移, LEO)，纯帧推导）；`append_transactional` 复用 C1 的 producer 去重/epoch/sequence 状态机；produce 上 marker/未知 flags、`flags=0` 带 `txn_id`、已决定事务的数据、未注册分区均按名拒绝，epoch 检查先于事务检查。
- 标记复制（2027-01-02 补口，commit `882c245`；C3 的 RF=2 换主门禁暴露）：`read_replication_window`（零记录 marker 帧纳入复制窗口，含 `from == next_offset` 的 LEO marker）/`append_replicated_window`（数据 `append_raw` 逐字节、marker `append_txn_marker` 幂等应用、空洞前缀语义不变）；`tail_anchor`/`remember_frames_tail` 跳过零记录帧；follower 以 `frames.length() > 0` 应用窗口（LEO 上 marker-only 窗口被接受）；线形不变、无新命令/能力位；follower-pull，旧对端需升级。`e2e-p230` 第 4 段（RF=2）验证 marker 随复制到达 follower、两次换主可见性，以及**提升期补完**：marker 从未写入的已提交事务在换主后由新 leader 上的 `CMD_TXN_MARKER` 幂等补完。
- 角色/授权：serve 本地处理 7 条命令；SC 处理协调者命令并拒绝 MARKER/LOG_STATE（`ERR_WRONG_ROLE`）；数据节点处理 MARKER/LOG_STATE 并拒绝协调者命令；`TXN_STATUS` 为 Node-only（tenant-bound Node 凭据被拒），协调者不可达 fail-closed 为 `ERR_STORAGE`；`BEGIN/ADD/COMMIT/ABORT/MARKER`=ReadWrite，`TXN_LOG_STATE`=数据读；metrics 预注册 7 条命令。**无新 CLI 动词**（`scripts/txn_probe.py` 独立探针驱动）。
- 门禁：`e2e-p229` 5 passes（RF=1，不证明 marker 复制）；`e2e-p230` 6 passes（第 4 段 RF=2：marker 复制 + 换主 + 提升期 marker 补完；两跑）；p212/p213 能力断言按位（仍 3/3）；`txn_wbtest` 6 条；protocol 19/19、log_test 41/41；复制/换主回归 p3-replication/p3-failover/p4-readmodes/p7-partitions/p8-storage/p12-security/p14-compaction/p28-maintenance/p34-sc-ha/p105-prefix-chain/p114-prefix-binary-localize/p132-survivor-proof/p144-move-leader 全过。

**明确未做/后续**：
- C3：`read_committed` / LSO 读过滤与状态重放可见性——**C2 当时不做读过滤**；**C3 已由 README 341/§5 落地**（opt-in 新命令/CLI/状态重放），但旧读路径（含旧二进制）仍能读到 open/committed/aborted 事务的数据（aborted 数据仍可读）；marker 不会作为用户记录出现。
- C4：消费 offset/算子状态/输出同一事务、`delivery.transactional` 与 pipeline opt-in——**C4 已由 README 342 落地为 opt-in 窄闭环（见 §6）**；`delivery.transactional` 不再是 unknown-field，不支持形态按 `[unsupported-transactional]` 按名拒绝。
- C5a：多内部 topic sink + 单 lane 事务图——**C5a 已由 README 343/§6.4 落地**；C5b：Kafka 事务 API + read_committed Fetch——**C5b 已由 README 344/§6.5 落地（connector 级、无 2PC；事务流水线仍拒绝 Kafka sink）**；仍未做：TxnOffsetCommit/组 offset 入 Kafka 事务、外部 sink 原子性、跨系统 2PC、多分区/并行 lane、leader epoch。
- 无 leader epoch；无 SC-HA leader-move/旧 leader 接管专项门禁（p229 只覆盖 SC 重启与旧 producer epoch 围栏；p230 覆盖 RF=2 marker 复制与两次换主，但不是 SC-HA leader-move/旧协调者接管；沿用 C1 租约/围栏）；**marker 传播是 follower-pull；leader 提升本身不做 marker 补拉握手——未到达新 leader 的 marker 由生产者重发 `CMD_TXN_MARKER` 幂等补完；marker 复制需升级后的 leader+follower（旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker）**；协调者不做每写入点崩溃注入矩阵（仅关键恢复路径在 p229/p230）；无后台超时定时器；C2 本身无 CLI 动词；参与者上限 64、事务 id 十进制。

## 5. read_committed 与状态可见性（C3，已实现，README 341）

**这是读侧可见性原语，不是 EOS 能力声明**；默认 `pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`（C4/C5a opt-in 事务 spec 打印 supported + detail 行），`p172` 不变；C4（offset/状态/输出同事务）已落地（README 342），C5a 已落内部多 sink + 单 lane 事务图（README 343），C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（README 344；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 未做。

**已实现**：
- 协议/客户端：`CMD_FETCH_READ_COMMITTED=63`、`CMD_FETCH_PARTITION_READ_COMMITTED=64`（载荷/应答同旧 fetch；旧命令与帧逐字节不变；旧节点按未知命令拒绝）；`HELLO_CAP_READ_COMMITTED=4`，serve/SC/数据节点 `caps=7`（C2 时 3）；客户端 `Consumer` 记录 caps，新增 `supports_read_committed()` 与 `fetch_read_committed(_window)`/`fetch_partition_read_committed(_window)`，服务端无 bit2 时按结构化 Protocol 错误 fail-closed。两条命令是数据读（Node 不允许、handler 内 topic 读授权），metrics 预注册，SC 返回 `ERR_WRONG_ROLE`；CLI 唯一新增开关 `consume --read-committed`。
- 日志原语（`core/log`）：`CommittedWindow{entries, scan_end}` 与 `SegmentedLog::read_committed_bounded(from, max_records, max_bytes)`；可见性纯由帧推导（C2 marker + `txn_log_state` 的 LSO）：非事务记录与**有 commit marker 的事务记录**、且 `< LSO`；open/aborted/`>= LSO` 全部跳过；marker 不是 entry；手工日志同事务同时有 commit+abort marker 按 hidden。`max_records` 计已检查的原始记录（含 hidden），`max_bytes` 限应答体积、首条可见记录总能放下；`scan_end` 跨越 hidden 记录前进且不越过 LSO——自然扫完报 LSO（跳过空洞/marker），因记录/字节预算停下报精确下一偏移；`from` 低于首个保留偏移/超过 LEO/负 max 按 `OffsetOutOfRange`；旧 `read_bounded` 与旧读路径不变。
- 宿主/CLI：serve 与数据节点按 leader 过滤读服务两条新命令，可见记录仍过同一规则链（`frame_window` 只作用于可见 entry），应答仍是既有 fetch 应答（batch 帧 + `scan_end` + 可选 high_watermark 尾段 = 本地 LEO）；`scan_end` 在全部可见 entry 成帧时取原始 committed `scan_end`，否则取规则链停点（不跳过未成帧 entry）。旧 `CMD_FETCH`/`CMD_FETCH_PARTITION`/`CMD_FETCH_COMMITTED` 路径完全不变——旧未提交读与 `--committed`（HW 上界）仍暴露 open/committed/aborted 事务数据（旧二进制亦同）。`consume --read-committed`：远程非组与 `--group`（每游标）走新命令、本地 `--data-dir` 走 `read_committed_bounded`；`--committed` 与 `--read-committed` 互斥；**组 offset 仍至少一次/非事务（直到 C4）**；pipeline topic 源、benchmark、ws-push、MCP/FlowSpec/编辑器不 opt-in。
- 状态重放：本地 `StateContext::open` 与远程 `replay_state_partition` 改走已提交视图（`read_committed_bounded` / `fetch_partition_read_committed_window`）；非事务状态记录照旧重放，open/aborted 事务状态记录不加载，空可见窗口凭 `scan_end` 前进。`state migrate --dry-run` 证据：open 时 1 个算子 key，commit 后 2 个，aborted 事务后仍 2 个。**状态写、offset 与输出仍不在同一事务**（C4）。
- retention/compaction：`read_committed_storage_floor` 在 LSO < floor 时把 floor 降到 LSO（日志 `... floor N lowered to LSO M: an open transaction holds visibility`）；事务状态读不到 fail-closed 到 floor 0（不删任何东西）；retention 仅在有策略上界时、compaction 仅在 >1 段时付事务扫描成本；C1 的 v2 段保护仍在。p230 第 3 段证明 floor 降到 LSO 1、前缀段被删（低于首个保留偏移读 `OffsetOutOfRange`）、open 事务数据仍隐藏且旧路径可读。

**C2 marker 复制补口（同批，commit `882c245`；C3 的 RF=2 换主门禁暴露）**：C3 的第 4 段（RF=2）暴露 C2 零记录 marker 未复制——marker 不推进 LEO，原按偏移复制读在 LEO 后读不到它；换主后新 leader 缺 commit marker，`read_committed` 仍隐藏已提交数据（p229 为 RF=1，未覆盖）。修复见 §4.4：`read_replication_window`/`append_replicated_window`、anchor 跳过零记录帧、follower 按 `frames.length() > 0` 应用窗口；**C3 语义不变**（可见性仍由帧推导、无 marker 索引）。p230 第 4 段同时覆盖 (a) marker 随复制窗口到达 follower 后再换主、(b) 提升期补完：已提交事务 C 的 marker 从未写入，换主后新 leader 从日志重建 open C（LSO=4、隐藏），写 `CMD_TXN_MARKER`（offset 5）即暴露 `f1` 且旧读不变；提升本身不做 marker 补拉握手。

**并发/窗口语义**：不同 offset 的并发读者各自从自己的 offset 得到同一帧推导的可见集（一致）；`scan_end` 跨 hidden 前进，窗口因记录/字节预算停下时绝不跳过可见记录；达到 LSO 后的等待/重新 fetch 由调用方循环处理（无后台推进）。

**C3 门禁（已落地）**：`scripts/e2e-p230-eos-read-committed.sh` **6 passes**（注册在 p229 之后）——① serve 基础（open 隐藏、无 marker 的已提交决定仍隐藏、marker 后可见、aborted 跳过、LSO/scan_end、marker 非 entry、旧 consume/`--committed` 不变、`--committed --read-committed` 拒绝）；② LSO 扣住 LSO 之后非事务记录、窗口跨 hidden aborted 前缀前进、并发读者一致；③ 单机重启可见性保持 + 本地读一致 + retention floor 降到 LSO；④ 集群 RF=2 换主：从复制帧重建已提交视图、open 跨两次换主与 abort 后仍隐藏、旧读不变；**含 (a) marker 复制（换主前等 follower 自己的 `read_committed` 视图出现已提交事务，证明零记录 marker 已随复制窗口到达；p229 为 RF=1，不证明 marker 复制）与 (b) 提升期 marker 补完（commit 已持久化、数据 `f1` 已复制但 marker 从未写入 → 再次换主后新 leader 重建 open C 于 LSO 4 → 写 `CMD_TXN_MARKER` offset 5 后 `f1` 可见、旧读不变）**；⑤ 状态重放已提交视图（1→2→2 keys）；⑥ 契约守门（`pipeline plan` 仍 unsupported、`delivery.transactional` 仍 unknown-field）。测试 `core/log_test` 41/41（C3 +3、marker 复制补口 +2）、`apps/moonflux` 149/149（+2 `c3_wbtest`）、`core/client` 35/35、`core/protocol` 19/19；p212/p213/p229 不变、p172 4/4；回归 p31/p36/p28/p14/p159 全过；p230 两跑 6 passes；复制/换主回归 p3-replication/p3-failover/p4-readmodes/p7-partitions/p8-storage/p12-security/p34-sc-ha/p105-prefix-chain/p114-prefix-binary-localize/p132-survivor-proof/p144-move-leader/p213/p229 全过；`gates.sh fast` 19/19（native 725/725、wasm-gc 499/499、js 17/17）、audit-gate-hygiene 230 gates clean。

**明确未做/限制**：
- C4：offset/算子状态/输出同一事务、`delivery.transactional`、pipeline/FlowSpec opt-in、组 offset 事务化——**C4 已由 README 342 落地为 opt-in 窄闭环（见 §6）**；非事务 pipeline/FlowSpec/MCP/编辑器读面与通用 EOS 仍不做。
- C5a 已由 README 343/§6.4 落地内部多 sink + 单 lane 事务图；C5b 已由 README 344/§6.5 落地 connector 级 Kafka 事务 producer + read_committed Fetch（无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；仍未做：TxnOffsetCommit/组 offset 入 Kafka 事务、外部 sink 原子性、跨系统 2PC、多分区/并行 lane、leader epoch。
- 旧未提交读与 HW 上界 `--committed` 读保持原语义并仍暴露 open/committed/aborted 事务数据（旧二进制亦然）；C3 不给旧命令/旧二进制加读过滤。
- 无 FlowSpec/编辑器/MCP/pipeline 读面；无 leader epoch；无新超时行为。
- 无 marker 索引：每次 read_committed fetch 扫描分区日志求事务状态（无性能声明）。
- 状态重放可见性不使状态写成为事务；组 offset 仍至少一次。
- 混版：客户端对无 bit2 服务器结构化拒绝、旧节点对 63/64 按未知命令拒绝，因此集群尚有旧数据节点时状态重放 fail-closed 直到节点升级。
- 损坏事务状态把存储 floor 降到 0；C1 仍拒绝/跳过 v2 段的 retention/compaction。

## 6. offset / 进度进入同一事务（C4 已实现，README 342；C5a 扩展见 §6.4；C5b 独立见 §6.5）

**C4 已实现为首个可对外说明的 EOS 窄闭环（opt-in）**：只接受 `delivery.transactional: true` 的窄闭包（topic/group 源 → 行式 transforms → 单个内部 topic sink + 可选单分区 state）；默认路径仍至少一次，默认 `pipeline plan` 语义行不变；**C5a（README 343）把同一 opt-in 闭包扩到 1..N 个内部 topic sink 与单 lane `spec.graph` 事务图（不是通用 EOS）；C5b（README 344）落 connector 级 Kafka 事务 producer + read_committed Fetch（Kafka 自己的事务、无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink；不是通用 EOS）；通用 EOS 未做**。实现状态见 §6.1（C4）/§6.4（C5a）/§6.5（C5b），门禁见 §6.2/§6.4/§6.5，范围/拒绝见 §6.3。

这是「窄闭环」真正的难点。不同源不能混为一谈：

- **topic 源 / `--resume`**：进度标记本来就在状态主题（`__moonflux_progress__`），C4 把该键与状态、输出放进同一事务；要求 `--resume` + `spec.state.topic`。
- **内部 group 源**：offset 不再等 `groups.json` 提交——C4 采用 **T1**：已提交 offset 的权威在事务协调者的已提交事务记录（`offsets` 字段，每 `(group,topic,partition)` 单调）；`groups.json` 对事务组只保留成员/世代（`committed: []`）；要求 `--control <sc>` + `--cluster-data`，state 可选。
- **Kafka 源**：offset 在 Kafka broker，首期不在窄闭环；不要假装把它纳入 Moonflux 事务。

候选 offset 方案（C0 拍板；C4 已采用 T1）：

| 方案 | 做法 | 优点 | 风险/代价 |
| :--- | :--- | :--- | :--- |
| **T1 事务协调者持 offset（C4 已采用）** | TC 把提交 offset 作为事务状态的一部分；组协调者/事务流水线从 TC 读已提交 offset；`groups.json` 只在非事务组继续用 | 不需要新 offset 主题；与 TC 提交决定同一持久点 | TC 与组协调者耦合；需定义故障恢复、非事务组迁移、旧 groups.json 的清理/权威关系；跨 SC 共享需考虑 |
| **T2 内部 offset 日志** | 新增事务型 offset topic（类 `__consumer_offsets`），offset 记录在事务中提交；组协调者读取/缓存它 | 长期最清晰，可复制/审计；事务与数据共用日志模型 | 新增内部主题与迁移；组协议、保留/压实、首个 offset 语义；工作量更大 |
| **T3 仅 topic 源首期** | 先只做 topic 源（`--resume` 进度在 state），group 源后置 | 最小闭环，避免 offset 存储改造 | 不满足已拍板的「group/topic 源 + 消费 offset」；只能作为内部原型，不能作为对用户的首期 EOS |

**推荐（已落地）**：C4 已按 **T1** 实现（TC 持已提交 offset；事务流水线从 TC 读已提交 offset）；T2 留作跨 SC/多成员演进，T3 未采用。p231 ③ 证明 group 源从协调者已提交 offset 续读（`groups.json` `committed: []`）；p231 ⑤ 证明已提交决定无 marker 在 SC 重启 + 换主后由新 leader 补完、open txn 被 abort、不重不丢。

**事务化流水线的批次边界**：
- 每批（或一个明确的子批）一个事务；批内状态可见性/批间提交顺序、失败重试、背压与 liveness 泵都要纳入设计。C4 实现：一批输入 = 一个事务；空批（无输出/状态/offset）不建事务。
- C4 首期只接受单分区 source/sink/state（多分区运行时按名拒绝）；多分区/多 shard 事务留 C5b。
- DLQ、callout、outbox、watermark、额外 sources、cursors、join/as-of 首期不纳入事务：解析期按 `[unsupported-transactional]` 按名拒绝；外部接收端只能走 outbox/幂等。
- 默认路径不变：事务模式 opt-in；不支持的源/汇/state 分片按名拒绝。

### 6.1 C4 实现状态（2027-01-02，README 决策 342）

**C4 是 opt-in 窄闭环，不是通用 EOS**；默认 `pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`；仅被接受的事务 spec 打印 `delivery=transactional; exactly_once=supported; transactions=supported; ...` + `transactional: opt-in; ...` detail 行。

**已实现**：
- **opt-in 与窄闭包（C4 口径；C5a 已扩到 1..N 内部 topic sink + 单 lane 事务图，见 §6.4；C4 单 sink 行为/行不变）**：`delivery.transactional: true` 仅接受 topic/group 源 → 行式 transforms（无状态内置/mbel/有状态内置）→ 单个内部 topic sink + 可选单分区 state；source/sink/state 两两不同且各单分区；解析期 `[unsupported-transactional]` 按名拒绝所有其它形态（非 topic/group 源、非 topic sink、≠1 sink、`sources`、`cursors`、`dead_letter`、与 `outbox` 同用、任何 `watermark`、callout/join/as-of、state==sink、source==sink；state==source 由通用 `bad-value` 规则），非布尔 `[bad-type]`；`spec.graph` 携带该标记在 graph 解析期按名拒绝（“transactional mode supports linear pipelines only; delivery.transactional cannot be combined with spec.graph”——**C4 口径；C5a 已取代，见 §6.4**）。运行期启动前拒绝：`--engine columnar`、topic 源无 `--resume`/无 state、`--control` + 本地 `--data-dir` 但无 `--cluster-data`、多分区 source/sink/state、group 源无控制面；被拒绝 spec 永不 apply。
- **语义与 plan/apply**：`pipeline apply` 在 topology.json 存 `"transactional": true`，支持 `--name` 运行；默认 semantics 行逐字节不变；`p172` 5 passes（新增第 5 段：`delivery.transactional` 不再是 unknown-field，不支持形态按名拒绝；默认语义行保持 at-least-once）；`p229`/`p230` 契约守门改为按名拒绝（pass 数不变）。
- **一批一事务（机制）**：`begin(owner=pipeline:<name>)` → `AddPartitions(output[0], state[0] if 有状态/进度记录)` → 输出与状态（topic 源另含 `__moonflux_progress__`）以 MFB v2 DATA 帧写入 → `commit`（group 源携带 `group`/`member`/`generation` + `offsets`，协调者持久提交前先做 group fence）→ 各参与者写 commit marker；输出/状态/进度/offset 一起在 commit marker 处对 `read_committed` 可见；旧读仍见原始帧；提交前失败 abort + 恢复内存 state 快照；提交后失败绝不 abort。
- **协调者扩展（T1）**：`TxnRecord` 增 `owner`/`group`/`offsets`（JSON 可选，旧 `transactions.json` 以 `""`/`[]` 加载）；`txn_begin_owned`、`txn_commit_with_offsets`（有 offsets 必须命名 group、每个 offset 的 group 匹配、≤256 offsets、重复 `(topic,partition)` 拒绝、只有 offsets 且 `participants=[]` 合法；每 `(group,topic,partition)` 已提交 offset 单调，回退 `ERR_SEQUENCE`；已提交重复但 offsets/group 不同拒绝）、`txn_list_owned(data_dir, owner, state all|open|committed|aborted)`、`txn_offsets_for_group(group)`；新命令 `CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、能力位 `HELLO_CAP_TXN_PIPELINE=8`（serve/SC/数据节点与客户端 HELLO `caps=15`）；两命令 ReadWrite（不按租户隔离），数据节点返回 `ERR_WRONG_ROLE`；group fence 失败 `ERR_GROUP=8`（“generation moved”）。
- **group 源**：加入 `source_topic` 的 group（恰好一个被分配分区，否则 fail-closed）；初始游标来自协调者已提交 offset（无则 0）；每批前心跳（generation/assignment 变化 fail-closed）；`--drain` 离开 group；被杀成员保留席位至存活清扫（`NODE_TIMEOUT_MS=3000ms`）；单写者/owner 独占（不支持同 owner 并发）；`groups.json` 对事务组只留成员/世代（`committed: []`）；`group list` 仍显示组，但 T1 offset 不在 `group describe`/`--committed` 读到的 `groups.json` 里。
- **启动恢复/故障注入**：启动时（打开 state/分配新 producer id 之前）列出本 owner 事务——committed/aborted 幂等补写等价 markers；open 用旧 producer 身份 abort + 写 abort markers；每次运行分配新 producer id。`MOONFLUX_TXN_FAULT=<after-output|after-state|before-commit|after-commit|after-markers>` 是测试钩子（stderr `txn-fault: <point> (waiting for the harness)` + sleep 8s；非生产特性）。
- **运行路径边界**：C4 runner 是 CLI `pipeline run`（本地 `--data-dir`，或 group 源 `--control <sc>` + `--cluster-data`）。SC task-set 的 plan/apply 复用同一解析器，会接受并保存被接受的事务 spec（`pipeline plan --remote` 打印 transactional 语义 + detail 行，p231 ③ 验证）；但 `runner` 以普通任务 spawn `pipeline run --name ... --data-dir ...`（不带 `--resume`），事务 topic 源任务在启动时 fail-closed（`transactional topic source needs --resume`），group 源任务除非 worker 形状带 `--cluster-data` 也会失败——**SC 调度/runner 托管执行 transactional spec 不是 C4 声明（fail-closed，不支持）**；`pipeline apply --remote` 存下 spec 不等于调度器能运行它。
- **门禁/测试**：`scripts/e2e-p231-eos-transactional-pipeline.sh` **13 passes**（注册在 p230 之后；legs 见 §6.2）；native **731/731**（`apps/moonflux` 152、`core/client` 36、`core/spec` 57、`core/pipeline` 34）；p172 5 passes；p229/p230 pass 数不变；`gates.sh fast` **19/19**（native **731/731**、wasm-gc **502/502**、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**（C5a 后：native 732/732、wasm-gc 502/502、js 17/17，p231 仍 13 passes、新增 p232 14 passes；见 §6.4。）**

### 6.2 C4 门禁（已落地，README 342）

`scripts/e2e-p231-eos-transactional-pipeline.sh` **13 passes**：① topic 源 plan/apply/run（plan 两行、topology.json `transactional: true`、read_committed 输出/状态/进度、旧读不变、1 个 committed 事务、owner=`pipeline:<name>`、参与者 out:0+st:0）；①b 空跑不提交、追加输入为下一事务且进度到 5；①c 有状态内置算子 output/state/progress 同事务；①d 运行期拒绝（仅 row 引擎、topic 源需 `--resume`+state、单分区 source/sink/state）；①e `mbel-record` 投影变换在事务行式链内（输出 `{"x":"a"},{"x":"b"}`、进度 2、参与者 out:0+st:0）；② 本地崩溃矩阵（after-output/after-state/before-commit：read_committed 隐藏输出+状态、旧读见数据、txn open → 重启 abort 旧 txn+abort markers、新事务重放一次（read_committed 一次；旧读两次；进度=next）；after-commit：决定已提交但无 marker → 重启只补 markers、不重处理、事务数仍 1；after-markers：已可见 → 重启 no-op）；③ 集群 RF=2 group 源（offset 在协调者、owner=group；`groups.json` committed 为空；新 data dir 从协调者 offset 续读；有状态 group 同事务提交算子状态），并验证 `pipeline plan --remote` 打印 transactional 语义 + detail 行；④ 再平衡 fence（暂停在 before-commit 的成员被清扫/被新成员超越 → commit 被拒 `ERR_GROUP=8` “generation moved”，其数据永不可见且无 offset 提交；后来成员提交）；④b 仅存活清扫移动 generation → 暂停成员 commit 被拒、后续成员提交一次；⑤ 集群恢复（已提交决定无 marker 在 SC 重启 + 换主后由新 leader 补完：输出一次可见、状态可见、不重处理；被杀 after-output 的 open txn 被 abort + abort markers，下一成员重放一次并提交 offset 3）；⑥ 契约守门（默认 semantics 行逐字节不变；事务 plan 声明 delivery=transactional + detail 行；每种不支持形态按名拒绝且未 apply；graph 携带 flag 亦拒）。`p172` **5 passes**；`p229`/`p230` 契约守门更新为按名拒绝（pass 数不变）。**未覆盖/仍缺**：SC-HA leader-move/旧协调者接管专项、每写入点 kill -9 矩阵（SC 重启 + 换主恢复由 p231 ⑤ 覆盖）、通用/多 sink/DAG/C5。

### 6.3 C4 明确拒绝/边界

- 仅 opt-in 窄闭包：默认至少一次路径不变；C5 多 sink/DAG 跨分支原子、Kafka 源/汇与外部 sink EOS 未做；无 leader epoch；无跨 topic/分支事务。**（C5a 补注：内部 1..N topic sink 与单 lane 事务图已由 C5a/§6.4 落地；Kafka 事务 API/外部 sink/多分区/并行 lane/leader epoch 留 C5b。C5b 补注：connector 级 Kafka 事务 producer + read_committed Fetch 已由 C5b/§6.5 落地（无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 仍留。）**
- 多状态分片/多分区 state、DLQ、callout、outbox（与 transactional 同用）、watermark、额外 sources、cursors、join-as-of、非 topic sink、columnar 引擎：解析期或启动期按名拒绝；**`spec.graph` 在 C4 按名拒绝，C5a 起接受单 lane 事务图（merge 仅 union/keyed、无 DLQ、无外部 sink 节点；持久 barrier/多 lane 按名拒绝）**。
- 非事务 pipeline/FlowSpec/MCP/编辑器仍无 `read_committed` 读面；FlowSpec 与编辑器不表达/渲染 `delivery.transactional`；MCP 的 `pipeline plan` 机器可读 semantics 与文本一致（事务 spec 报 `delivery=transactional`、`exactly_once`/`transactions=supported`），但 MCP 没有事务 runner 或 `read_committed` 读面，仍不是 C4/C5a 执行面；**C5a 起 MCP 图 JSON 对事务图报 `delivery=transactional`/`exactly_once`/`transactions`/`dag_atomicity=supported`，线性 MCP JSON 事务 spec 报 `delivery=transactional` 且 `sinks=N`（默认路径不变）**。
- C4 运行路径仅 CLI `pipeline run`；SC 调度/runner 托管执行 fail-closed 不支持；`apply --remote` 存 spec 不等于可调度运行。
- `CMD_TXN_LIST`/`CMD_TXN_OFFSET_FETCH` 为 ReadWrite 且不按租户隔离；单写者/owner 独占；被杀 group 成员保留席位至存活清扫；`groups.json` 不保存事务组 offset；SC-HA leader-move/旧协调者接管专项与每写入点崩溃矩阵非 C4 门禁覆盖对象。

### 6.4 C5a 实现状态（2027-01-02，README 决策 343；多内部 topic sink + 单 lane 事务图）

**C5a 是同一 opt-in 窄闭环内的内部多 sink + 单 lane 事务图原子性，不是通用 EOS**；默认 `pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`；仅被接受的事务 spec 打印 transactional 行（默认 semantics 行逐字节不变，默认图仍 `dag_atomicity=unsupported`）。

**已实现**：
- **闭包（线性）**：`delivery.transactional: true` 接受 **1..N 个内部 `topic` sink**（`sink` 或 `sinks` 数组，全部 `{"type":"topic"}`），同一批变换后记录 fan-out 到每个 sink；sink 彼此不同且与 source、state 不同。按名拒绝：外部/file/stdout/MQTT/WS/Kafka/result sink（单独或混合；“transactional mode supports only internal topic sinks (sink.type = "topic"); external/file/stdout/MQTT/WS/Kafka/result sinks are not transactional”）、重复 sink（“transactional mode requires distinct sink topics; '<name>' is declared more than once”）、0 个 sink（“requires at least one internal topic sink”）、source==sink（“cannot read and write the same topic”）、state==sink（“requires the state topic and sink topic to differ”）；仍只接受 topic/group 源，仍拒绝额外 `sources`、join/as-of、callout、`cursors`、`dead_letter`、`outbox` 同用、任何 `watermark`。
- **闭包（图）**：`spec.graph` + `delivery.transactional: true` 被接受（**C4 的“graph 携带该标记一律拒绝”被 C5a 取代**）：行式图运行时、**仅单 lane**（`graph.partitions` 必须为 1，`partition_by` 拒绝；`$.spec.graph.partitions: [unsupported-transactional]`“transactional mode supports single-lane graphs only; graph.partitions must be 1”）、`edge_routing` first-match/all、merge 仅 **union 与 keyed**（**持久 barrier merge 拒绝**：`$.spec.graph.nodes: [unsupported-transactional]`“transactional mode does not include persistent barrier merges; use union or keyed merge”）、`on_no_match=dead_letter` 拒绝（`$.spec.graph.on_no_match: [unsupported-transactional]`“transactional mode does not write dead letters; graph on_no_match must be drop”；若同时设 `dead_letter.topic`，闭包先在 `$.spec.delivery.transactional` 以“does not include dead-letter writes”拒绝）、外部 sink 节点/join-as-of/callout/watermark/outbox 仍按原有规则拒绝。
- **运行期闭包**：每个 sink 主题单分区（“transactional mode requires a single-partition internal sink topic; <topic> has <N> partition(s)”）、source/state 单分区、`--engine columnar` 拒绝、topic 源需 `--resume`+state、group 源需 `--control`+`--cluster-data`、`--control` + 本地 `--data-dir` 但无 `--cluster-data` 拒绝；有状态事务图无 state topic 在创建任何事务前 fail-closed（`needs a state topic`）；无状态图允许无 state（group 源可运行）。非事务线性/图行为与 semantics 行逐字节不变。
- **plan/apply/MCP 词汇**：事务线性 N>1 打印 `semantics: ...; sinks=<N>; outbox=off` + detail `transactional: opt-in; source=<src>; sinks=topic:<a>,topic:<b>; state=<state>; engine=row; outcome visible only at the commit marker (read_committed); progress/state/all sinks committed in one transaction`；**C4 单 sink 行逐字节不变**（`sink=topic:<name>`、`progress/state/sink committed in one transaction`）。事务图打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=<all|first-match>; general_dag=supported; dag_atomicity=supported; extra_sources=0; sinks=<N>; outbox=off` + detail `transactional: opt-in; topology=general-dag; edge_routing=<...>; source=<src>; sinks=topic:<a>,...; state=<state>; engine=row; outcome visible only at the commit marker (read_committed); progress/branches/state/all sinks committed in one transaction`；`dag_atomicity=supported` 仅对该 opt-in 闭包声明。`pipeline plan --remote <sc>` 也打印事务图两行（p232 ⑤）。MCP `pipeline_semantics_graph_json` 对事务图报 `delivery=transactional`、`exactly_once`/`transactions`/`dag_atomicity=supported`；线性 MCP JSON 事务 spec 报 `delivery=transactional` 且 `sinks=N`；MCP 仍无事务 runner/`read_committed` 读面。
- **runner 语义**：线性整批 fan-out 到每个 sink；图由行式运行时按分支/合并产出**按 `spec.sinks` 对齐**的每 sink 记录（sink 节点声明序）；**只有非空 sink 输出成为参与者**（只命中 hi 分支的追加记录不让 lo sink 进该事务）；union 合并按 merge 入边/记录序；keyed merge 在 p232 ③d 验证（两分支汇入一个 keyed merge → 一个 sink；输出 `{"x":1},{"x":2},{"x":1},{"x":2}`；进度 2；参与者 out-a:0+st:0）。参与者顺序：非空 sink 按声明序，然后 state（若有 state 记录）。topic 源把进度行 `__moonflux_progress__` 写入 state；group 源**没有**进度 state 行（只有 offsets）。`begin(owner=pipeline:<name>)` → `AddPartitions`（每个非空 sink 分区 + 有 state 记录时 state[0]）→ 每个 sink 的 DATA 按序（每个 sink 各自的生产者序号槽、state 独立槽）→ state DATA → `commit`（group 源携带 group/member/generation+offsets）→ 按序 commit markers。**原子性精度**：只有一个持久提交决定；每个参与者在自己 commit marker 处暴露记录；markers 顺序写，中途崩溃令较早 sink 已可见、较晚 sink/state 仍隐藏，直到下次运行恢复幂等补完剩余 markers；open 事务对所有参与者写 abort markers；任何参与者都不暴露决定未提交的数据；提交前失败恢复内存 state 快照，提交后绝不 abort。C4 不变量全部沿用（T1 offset 在协调者、group fence `ERR_GROUP=8`、owner 独占恢复、单写者、被杀成员存活清扫、`groups.json` 对事务组 `committed: []`、`read_committed` 按分区可见、旧读不变）。
- **故障注入**：`MOONFLUX_TXN_FAULT` 新增 `after-first-output`（首个非空 sink 写入之后）与 `after-first-marker`（首个 commit marker 之后）；既有 `after-output`（现在在所有 sink 写入之后）/`after-state`/`before-commit`/`after-commit`/`after-markers` 覆盖全部 sink；仍为 stderr `txn-fault: <point> (waiting for the harness)` + sleep 8s 的测试钩子，非生产特性。
- **门禁/测试**：`scripts/e2e-p232-eos-transactional-multi-sink-dag.sh` **14 passes**（注册在 p231 之后）；`scripts/e2e-p231` 更新为 **13 passes**（契约守门允许内部多 topic sink + 事务图；仍拒外部/混合 sink、重复 sink、图 DLQ、图 lane；C4 单 sink 行精确）；`p172` 5 passes、`p229` 5、`p230` 6 实质不变；native **732/732**（`apps/moonflux` 153、`core/client` 36、`core/spec` 57、`core/pipeline` 34）、wasm-gc **502/502**、js **17/17**；`gates.sh fast` **19/19**（native **732/732**、wasm-gc **502/502**、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。

**p232 14 passes**：1 线性多 sink（plan/apply/run、两 sink 在 read_committed 可见、state/progress、参与者、plan 声明 `sinks=2`）；1b 空跑不提交、追加输入是下一事务并到达两 sink；1c 有状态算子 fan-out 的 output/算子状态/进度同事务；1d 多 sink 运行期拒绝（逐个检查单分区；`out-b` 有 2 分区被拒）；2 多 sink 崩溃矩阵（after-first-output 部分写、after-state、before-commit、after-first-marker 部分 marker、after-commit、after-markers）；3 事务 DAG 分支过滤 + union merge 写每 sink 输出、三个 sink 与 state 同事务可见；3b DAG 空跑不提交、追加输入下一事务、只有非空 sink 是参与者；3c 有状态事务 DAG（逐分支计数 state、每 sink 与进度同事务）；3d 事务 DAG + keyed merge（两分支汇入一个 keyed merge → 一个 sink；输出 `{"x":1},{"x":2},{"x":1},{"x":2}`；进度 2；参与者 out-a:0、st:0）；4 DAG 崩溃矩阵（after-first-output、before-commit、after-first-marker、after-commit，含状态回滚/重放一次）；5 集群 RF=2 有状态 DAG group 源（提交三 sink + state + offset 2；after-commit + SC 重启 + 四次换主后恢复补完所有 markers、不重处理、事务数仍 1；追加 x=3 → offset 3，`gout-a` `1,1`、`gout-b` `1`、`gout-c` `1,1,1`、state `1,1,1`），并验证远程 plan 打印事务图两行；5b 无 state 的无状态事务 DAG（只有三个 sink 主题进事务；group offset 提交到 2）；5c 有状态事务 DAG 无 state 在创建任何事务前 fail-closed、sink 不变；6 契约守门（默认线性/图行逐字节不变；C4 单 sink 行精确；多 sink/DAG 行精确；graph-only 闭包拒绝（DLQ、lane、外部 sink、join、callout、watermark、outbox）与多 sink 区分性按名拒绝；被拒 spec 永不 apply）。

**6.4 边界（C5b 补注见 §6.5）**：C5a = opt-in 窄闭环内的内部多 sink + 单 lane 事务图原子性，**不是通用 EOS**；默认路径仍至少一次。**（C5b 补注：C5b/README 344 已落 connector 级 Kafka 事务 producer + read_committed Fetch；仍是 connector 边界、不是通用 EOS、无 2PC、与 Moonflux 事务不合一；事务流水线闭包不变、仍拒绝 Kafka sink；Kafka sink 事务只在 Kafka 自己的事务内，不含 Moonflux offset/state）**；仍未做：外部 HTTP/MQTT/WS/file/DB sink 原子性（仍只有 outbox + 接收端幂等）；Kafka/外部 sink 与 Moonflux 事务的端到端 EOS（无 2PC）；TxnOffsetCommit/组 offset 入 Kafka 事务；多分区 Kafka 事务；多分区 state/sink/source；分布式/并行图 lane（`graph.partitions>1` 拒绝）；分布式 stage 改动；join-as-of/额外 sources、callout、DLQ、outbox、watermark、cursors、持久 barrier merge、列式引擎、leader epoch；FlowSpec/编辑器/MCP 的事务执行/`read_committed` 读面；SC 调度/runner 托管执行（fail-closed；runner 不带 `--resume` spawn，group 源任务需 worker 带 `--cluster-data`）。可见性按分区在 commit markers 处达成、恢复补完缺失 markers，**不是**并发读者视角的瞬时跨分区快照；无 marker 索引/性能声明。仍单写者/owner 独占 group 源；T1 offset 在协调者；`CMD_TXN_LIST`/`CMD_TXN_OFFSET_FETCH` 为 ReadWrite 且不按租户隔离。**无新协议命令/能力位/CLI 动词**；版本仍 0.1.9，本项尚未 bump/发版。

### 6.5 C5b 实现状态（2027-01-02，README 决策 344；Kafka 事务 producer + read_committed Fetch，connector 级）

**C5b 是 connector 级边界：Kafka 自己的事务，不是与 Moonflux 内部事务合成一个原子事务——无 2PC、两系统不共享提交点。`delivery.transactional: true` 的 opt-in 闭包不变，仍只接受内部 topic sink、仍按名拒绝 Kafka sink；Moonflux offset/state 与 Kafka 输出不原子；外部 HTTP/MQTT/WS/file/DB sink 仍只经 `delivery.outbox` + 接收端幂等。默认路径与声明不变。**

**URL 选项（apply 期 `core/spec` 与运行期 `apps/connectors` 双校验）**：
- sink-only：`transactional=true&transactional_id=ID`（ID 1..255 非空；需 `acks=all`（或 `-1`）；`transactional=true` 蕴含 idempotent producer 协议）。`transactional_id` 不带 `transactional=true` → `kafka transactional_id requires transactional=true`；`transactional=true` 不带 id → `kafka transactional=true requires transactional_id=NAME`；`transactional` + `acks!=all` → `kafka transactional producer requires acks=all (use acks=all&transactional=true)`；空/超长 id 按名拒绝。示例 `kafka://127.0.0.1:21210/out?acks=all&transactional=true&transactional_id=tx-p233-a`。
- source-only：`isolation=read_committed|read_uncommitted`（默认 read_uncommitted；Fetch v4 isolation_level 1/0）；非法值 → `kafka isolation must be read_committed or read_uncommitted (got ...)`。
- 角色拒绝（apply 期，exact）：kafka source 带 `transactional`/`transactional_id` → `$.spec.source.url` [bad-value] “kafka ?transactional= and ?transactional_id= are only valid for a sink, not a source”；kafka sink 带 `isolation` → `$.spec.sink.url` [bad-value] “kafka ?isolation= is only valid for a source, not a sink”。坏形状走既有 `kafka urls look like ...`（source 消息提及 `&isolation=read_committed|read_uncommitted`，sink 消息提及 `&transactional=true&transactional_id=ID`；前缀 `kafka urls look like` 不变）。运行期 sink flush 仍拒 `?isolation=`，`?partitions=` 仍拒。

**协议（锁定非 flexible 版本；无新 CLI 动词/能力位/命令）**：
- InitProducerId v0 (key 22)：发送非空 transactional_id（此前恒为 null）；transaction_timeout_ms 60000。
- AddPartitionsToTxn v0 (key 24)：每次事务 Produce 之前发送 transactional_id、producer_id、producer_epoch、topics[{name, partitions:[0]}]（sink 的单分区）；响应逐分区错误检查。
- Produce v3 (key 0)：transactional_id 字段置位；batch attributes bit 4（0x10）置位（attributes = codec bit | 0x10；无压缩事务批 attributes 偏移 21..22 大端字节 0x0010）；producer_id/epoch/base_sequence 同 idempotent producer。
- EndTxn v0 (key 26)：commit 或 abort。
- Fetch v4 (key 1)：`isolation=read_committed` 时 isolation_level=1。
- 连接探针：事务 sink 额外要求 AddPartitionsToTxn v0 与 EndTxn v0；缺失在 connect 按名拒绝（`broker does not advertise AddPartitionsToTxn v0`）；普通 kafka sink 不要求（验证）。
- **未实现**：TxnOffsetCommit (key 28)、Kafka consumer-group offset 放入 Kafka 事务、control-batch 解析（broker 过滤已提交记录）、SASL/TLS/压缩/acks/消费组协议的任何改动。

**sink 语义（每次 flush = 该 sink 单分区上的一个 Kafka 事务；URL 的 partition，默认 0）**：
1. 打开时（首次 flush，或 reset 后）：InitProducerId(transactional_id) → 从 broker 取 producer id/epoch。
2. Flush：AddPartitionsToTxn → Produce v3（transactional_id + 事务位）→ EndTxn(commit)。只有 EndTxn(commit) 成功才返回 Ok。批在 Produce 时已存但只有 read_committed 在 commit 后可见；默认（read_uncommitted）读返回 open/aborted 记录。
3. AddPartitions/Produce 的 broker error code（47 除外）：同连接 best-effort EndTxn(abort)、关连接、忘掉 producer 身份、返回 Err；pipeline 用既有重试/退避（metric `moonflux_pipeline_sink_retries_total`）；下一次 flush 重新 InitProducerId（epoch+1；broker 中止旧 epoch 的未完成事务；序号空间重置）并把批作为新事务重发。
4. AddPartitions/Produce 的传输失败：关连接、忘身份、返回 Err；重试重新 init（epoch+1，旧事务被 broker 中止）并重发（丢失 Produce 应答的批在 read_committed 下是 aborted，不是重复）。
5. EndTxn(commit) 的传输失败：结果不确定；sink 不经 InitProducerId 重新连接并用同一 producer id/epoch 重复 EndTxn（coordinator 对同一结果幂等重放；fixture fact `endtxn repeated`，一次 Produce、一次 commit），既不丢也不重复；若重连或重复 EndTxn 失败 → reset 后重发（至少一次）。
6. Error 47（fenced）在 Produce/AddPartitions/EndTxn：sink 设 fenced 标志、关连接、返回 `produce: producer fenced (error 47): another producer took over the transactional_id; this sink stops until restart`；之后 flush 立即失败且不发任何 broker 请求（run 大声重试）；不 commit、无记录；重启的 pipeline（新 sink 实例）以 next epoch 重新 init 并可提交。Error 48：`... invalid transaction state (error 48)`；其它码保持 `...: broker error code N`。
7. 一个 transactional id 只能属于一个 live producer；两个 live producer 用同一 id 相互 fence（被 fence 的一方停到重启）。

**`read_committed` source**：`isolation=read_committed` 只把 Fetch v4 isolation_level 设为 1；broker 隐藏 aborted 与 open 事务批；默认 read_uncommitted 仍返回它们；`?group=` Kafka source 的 OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）。

**测试 fixture 与故障腿**：`scripts/kafka_test_broker.py` 扩展——InitProducerId 带 transactional id（第二次 init fence 旧 epoch 并中止其 open 事务、epoch+1、序号空间重置）；AddPartitionsToTxn v0；EndTxn v0（commit/abort；同结果重复幂等；其它状态 48）；事务 Produce v3（校验 txn id/epoch/已加入分区；批状态 open/committed/aborted）；Fetch isolation_level 过滤（1=仅 committed，0=全部）；fault flags `--reject-txn-produce-once`（append 后答 45）、`--drop-first-produce-response`（现也覆盖事务）、`--drop-first-endtxn-response`（commit 已应用、丢弃应答）、`--fence-txn-produce-once`（提升 epoch、Produce 答 47）、`--hide-txn-apis`（ApiVersions 无 24/26）。facts 含 `initproducer-txn`/`addpartitions`/`produce ... txn=... state=open`/`endtxn`/`txn aborted-by-fence`/`endtxn repeated`/`produce fenced-simulated`/`produce rejected-after-append`/`endtxn dropped-response`。外部锚点（仅开发期、隔离在 /tmp、不是依赖）：kafka-python 3.0.11 解码我们 dump 的请求帧——InitProducerId v0 `{transactional_id=tx-anchor, transaction_timeout_ms=60000}`；AddPartitionsToTxn v0 `{transactional_id=tx-anchor, producer_id=1000, producer_epoch=0, topics=[out, partitions=[0]]}`；Produce v3 `{transactional_id=tx-anchor, acks=-1}`、batch attributes 0x0010、producer id/epoch/seq 1000/0/0；EndTxn v0 `{transactional_id=tx-anchor, producer_id=1000, producer_epoch=0, committed=True}`；Fetch v4 `{isolation_level=1, fetch_offset=0 then 3}`。

**C5b 门禁与验证**：`scripts/e2e-p233-kafka-transactions.sh` **6 passes**（注册在 p232 之后）——1 txn commit（InitProducerId(txn) → AddPartitionsToTxn → 事务 Produce → EndTxn(commit)；3 条记录只存一次；read_committed 与默认读都可见）；2 rejected-after-append（45；EndTxn(abort) → epoch 1 重发 → commit；read_committed 3、默认读 6=3 aborted+3 committed）；3 dropped Produce response（重 init epoch 1，broker 中止 open 事务 → 重发 → commit；read_committed 3、默认 6）；4 dropped EndTxn commit response（不经 InitProducerId 重连、同 epoch 重复 EndTxn；一次 Produce、一次 commit；两读均 3、无重复）；5 fencing（47；sink 停止（无后续 broker 请求、无 commit、无记录），重启 run 以新 epoch 接管并提交一次）；6 拒绝（6 项 URL/角色在 apply 期拒绝；缺 AddPartitionsToTxn v0 的旧 broker 在 connect 按名拒绝，普通 kafka sink 仍工作）。`apps/connectors` **34/34**（+1 C5b：URL 选项/拒绝 + batch attributes 位）、`core/spec` **58/58**（+1 apply 期角色/形状）；full native **734/734**（`apps/moonflux` 153、`apps/connectors` 34、`core/client` 36、`core/spec` 58、`core/pipeline` 34）、wasm-gc **503/503**、js **17/17**；四目标构建/fmt 干净、`moon info` 无 .mbti 变化、静态审计干净（audit-gate-hygiene 233 gates、audit-shell-vars 253 scripts）；`gates.sh fast` **19/19**；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。

**6.5 边界（仍不做）**：**C5b 是 connector 级边界，不是通用 EOS，也不是与 Moonflux 内部事务合一的 atomic commit；无 2PC**。**`delivery.transactional: true` 的 opt-in 事务流水线闭包不变，仍只接受内部 topic sink、仍按名拒绝 Kafka sink**（C4/C5a 闭包未变）；Moonflux 的 offset/state 与 Kafka 输出不原子；外部 HTTP/MQTT/WS/file/DB sink 仍只经 outbox + 接收端幂等。Kafka source `isolation=read_committed` 只改变 broker 返回什么；`?group=` Kafka source 的 OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）。一次 flush 一个 Kafka 事务（每批一个）；无多批/跨 flush 事务；单分区；无多分区 Kafka 事务；无 Kafka transaction coordinator 实现（仅 producer 侧，broker 侧是 fixture）。仍未做：TxnOffsetCommit/Kafka consumer offset 入事务；外部 sink 原子性；跨系统 2PC；多分区 state/sink/source；分布式/并行图 lane（事务图 `graph.partitions>1` 仍拒）；leader epoch；FlowSpec/编辑器/MCP 事务执行或 `read_committed` 读面；SC 调度/runner 托管事务执行（fail-closed）；Kafka 标准 consumer 组互操作（D3）不变；版本仍 0.1.9，本项尚未 bump/发版。

## 7. 恢复、围栏与截断（C0 必须给结论）

当前租约自围栏是本地单调时钟上的角色围栏，不是 leader epoch/fencing token。首期事务至少需要：

- **协调者恢复**：重启/换主后读回持久事务状态，补写/确认标记，不把未决事务当提交。**C2 已实现**：重启读 `transactions.json`；已持久化的 committed/aborted 决定在无 marker 时可由后续 `CMD_TXN_MARKER` 收尾；open 事务保留；LSO 由分区日志帧重建；损坏状态按名拒绝不重置。**仍缺**：SC-HA leader-move/旧协调者接管专项门禁（首期沿用 active 租约 `producer_fence`，未由 p229 覆盖）。**C4 现状**：启动时按 owner 列事务——committed/aborted 幂等补 markers、open 用旧 producer 身份 abort + abort markers；group fence 在协调者宿主持久提交前检查（`ERR_GROUP=8`）；p231 ⑤ 覆盖 SC 重启 + 换主后的已提交无 marker 补完与 open txn abort；SC-HA leader-move/旧协调者接管专项仍未覆盖。
- **分区 leader 换主/截断**：新 leader 依据事务日志/marker 与协调者状态恢复可见性；若 leader 的 LEO 小于已提交事务标记，需定义失败/回滚/丢弃报告，而不是默默让数据“消失”。**C4 现状**：p231 未注入截断与 LEO 回退场景；C4 仍只覆盖换主后的 marker 补完/abort（p231 ⑤），截断后的未决事务处置仍未做。
- **旧 leader 写入**：事务批/标记在旧 leader 上被拒或不可见；若现有租约不能覆盖“控制面失联 + 旧 leader 分区”窗口，必须新增 fencing token/leader epoch 或明确限制首期部署前提。**C4 现状**：未新增 leader epoch/fencing token；旧 leader 仍靠既有租约自围栏；group fence 只围栏组世代，不替代 leader epoch。
- **producer/txn epoch**：即使没有 leader epoch，producer epoch + 事务 epoch + 协调者权威也可以围栏旧 producer；但要证明旧 epoch 无法在换主后被接受。**C2 已实现**：`producers.json` 的未知/未签发/旧 epoch 立即拒绝（`ERR_SEQUENCE`），新 epoch 不能接管旧 epoch 的事务（旧 open 事务只由超时退役）；SC 重启后从持久化状态恢复。SC-HA leader-move 专项仍未覆盖。
- **retention/compaction 与未决事务**：定义 floor、标记保留、producer 状态保留与回收；不能删掉恢复所需的证据。**C2 现状**：沿用 C1 保护（v2 段跳过 compaction、含 v2 段的 retention 按名拒绝），marker 与 v2 段同保护。**C3 现状**：retention/compaction 调用方 floor 在 LSO < floor 时降到 LSO（`read_committed_storage_floor`；事务状态不可读 fail-closed 到 0），C1 的 v2 段保护仍在；marker 回收/索引与更精细的保留策略仍留待后续。

**结论**：C4 不是“加几个命令”，而是「事务状态、offset 状态、数据标记、读侧可见性、故障恢复」同时成立。C0 的退出条件就是上述问题都有明确选择与可证伪门禁；若需要 leader epoch，另立项。

## 8. 首期明确拒绝/不覆盖

- Kafka 源/汇与 Moonflux 事务的端到端原子（Kafka offset 在 broker、Kafka 事务是另一套系统；**C5b 只落 Kafka connector 自己的事务边界（connector 级、无 2PC）；外部 HTTP/MQTT/WS/file/DB sink 原子性仍不行**）。
- 外部 HTTP/MQTT/WS/file/stdout/DB sink 的原子性；它们只能用 outbox + 接收端幂等。
- 多分区/多 shard state、分布式/并行图 lane（`graph.partitions>1`）与分布式 stage 改动、外部 sink 原子性、Kafka 事务与 Moonflux 事务的端到端原子（无 2PC）。**C5a 已把内部 1..N topic sink 与单 lane 事务图纳入 opt-in 窄闭环（§6.4）；C5b（README 344，§6.5）已把 Kafka connector 的 Kafka 事务 producer 与 read_committed Fetch 落地（connector 级边界、非通用 EOS）；TxnOffsetCommit/外部 sink/多分区/并行 lane/leader epoch 仍未做**。
- 多状态分片/多分区 state（首期按名拒绝；C5b 评估）。
- DLQ/callout 等额外副作用（首期拒绝事务模式或另定义）。
- 旧读模式保持原语义（未提交读与 `--committed` HW 上界仍暴露事务数据）；`read_committed` 是 C3 已交付的 opt-in 可见性；**C4 事务流水线内部以自己的窄闭环使用它**，非事务 pipeline/FlowSpec/MCP/编辑器仍不 opt-in。
- **C4 明确不覆盖（C4 记录；C5a 补注如下）**：多 sink/DAG 跨分支原子（C5）、Kafka 源/汇、外部 sink、多状态分片/多分区 state（首期按名拒绝）、DLQ/callout/outbox/watermark/额外 sources/cursors/join/as-of（解析期按名拒绝）、`spec.graph`、columnar 引擎、跨 topic/分支事务；**SC 调度/runner 托管执行 transactional spec 不是 C4 声明（fail-closed 不支持）**；FlowSpec 与编辑器不表达/渲染 `delivery.transactional`。**C5a 已把内部 1..N topic sink 与单 lane `spec.graph` 事务图纳入同一 opt-in 闭包（README 343；§6.4）；仍不覆盖：外部 sink 原子性、Kafka/外部 sink 与 Moonflux 事务的端到端原子（无 2PC）、TxnOffsetCommit、多分区 Kafka 事务、多分区 state/sink/source、并行图 lane、DLQ、持久 barrier merge、列式引擎、跨 lane/stage 事务、leader epoch、FlowSpec/编辑器/MCP 事务执行/`read_committed` 读面、SC 调度/runner 托管执行（fail-closed）**；**C5b（README 344；§6.5）已落 connector 级 Kafka 事务 producer + read_committed Fetch；仍是 connector 边界、不是通用 EOS、无 2PC，`delivery.transactional: true` 闭包仍拒绝 Kafka sink。**
- 跨分区全局顺序、跨集群镜像、DB 原生事务。

## 9. C1–C4/C5a/C5b 门禁与交付顺序（草案）

| 阶段 | 交付 | 核心门禁 |
| :--- | :--- | :--- |
| C1（主路径已实现 2027-01-02） | producer_id/epoch/sequence、分区去重、epoch 围栏、恢复 | 丢应答/追加后 kill/换主/截断；旧 epoch 拒绝；混版 |
| C2（已实现 2027-01-02，README 340；marker 复制补口 commit `882c245`；原语非 EOS） | 事务协调者、begin/add/commit/abort/status、分区标记（follower-pull 复制）、LSO 视图、恢复 | `e2e-p229` 5 passes（**RF=1，不证明 marker 复制**）：serve/集群协调者、事务数据与幂等 marker、超时/abort/冲突/伪造 marker/旧 epoch、重启恢复、损坏状态拒绝、旧读路径回归；`e2e-p230` 第 4 段（RF=2）验证 marker 复制 + 两次换主 + 提升期 `CMD_TXN_MARKER` 补完；**仍缺**：SC-HA leader-move 专项、每写入点 kill -9 矩阵、提升期 marker 自动补拉 |
| C3（已实现 2027-01-02，README 341；读侧可见性原语，非 EOS） | `CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）+ caps=7；`consume --read-committed`；`read_committed_bounded`（LSO 下可见集、`scan_end` 跨 hidden）；状态重放已提交视图；retention/compaction floor 降到 LSO | `e2e-p230` **6 passes**：open 隐藏 / commit 可见（marker 后）/ abort 跳过、LSO 与窗口前进、旧读回归、重启、换主（RF=2 marker 复制 + 提升期 marker 补完）、并发读者、状态重放 dry-run、retention floor、契约守门；**仍缺**：marker 索引/性能声明、非事务 pipeline/FlowSpec/MCP/editor 读面（C4 只在其事务流水线内部使用）、组 offset 事务化（C4 事务组 T1 已落地；非事务组仍 groups.json） |
| C4（已实现 2027-01-02，README 342；**首个可对外说明的 EOS 窄闭环，opt-in**） | `delivery.transactional: true` 窄闭包（topic/group 源 → 行式 transforms（含 `mbel-record` 投影，p231 ①e）→ 单内部 topic sink + 可选单分区 state）；一批一事务（output/state/progress/offsets 在 commit marker 处对 `read_committed` 可见）；T1 offset 在协调者（`owner`/`group`/`offsets`、`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、`HELLO_CAP_TXN_PIPELINE=8`、caps=15）；启动恢复/abort+markers；group fence `ERR_GROUP=8`；`MOONFLUX_TXN_FAULT` 测试钩子 | `e2e-p231` **13 passes**：topic 源闭环（plan/apply/run、空跑、有状态、运行期拒绝）；本地崩溃矩阵（after-output/after-state/before-commit/after-commit/after-markers）；集群 RF=2 group 源与有状态 group；再平衡 fence（清扫/竞争成员）；仅存活清扫 fence；SC 重启 + 换主恢复；open txn 集群恢复；契约守门；`p172` 5 passes；`p229`/`p230` 守门更新为按名拒绝；**仍缺**：SC-HA leader-move/旧协调者接管专项、每写入点 kill -9 矩阵（SC 重启+换主恢复由 p231 ⑤ 覆盖）、SC 调度/runner 托管执行（fail-closed 不支持） |
| C5a（已实现 2027-01-02，README 343；同一 opt-in 窄闭环；**非通用 EOS**） | 线性 1..N 内部 topic sink（`sink`/`sinks` fan-out，彼此与 source/state 不同）；单 lane `spec.graph` 事务图（行式图运行时、`graph.partitions` 必须为 1、`partition_by` 拒绝、edge_routing first-match/all、merge union/keyed、持久 barrier/DLQ/外部 sink/join-as-of/callout/watermark/outbox 拒绝）；`dag_atomicity=supported` 仅该闭包；`transactional_detail_line`/`transactional_graph_detail_line`；MCP 图 JSON 事务化（仍无事务 runner/读面）；runner：每 sink 独立生产者序号槽、只有非空 sink 是参与者、按序 commit markers、`after-first-output`/`after-first-marker` 故障点；C4 单 sink 行不变 | `e2e-p232` **14 passes**：线性多 sink/空跑/有状态/运行期拒绝；多 sink 崩溃矩阵；DAG 分支过滤+union merge、**keyed merge（3d）**、有状态 DAG、DAG 崩溃矩阵；集群 RF=2 有状态 DAG（SC 重启 + 四次换主恢复、offset 2→3）、无 state 无状态 DAG、有状态无 state fail-closed；契约守门；`e2e-p231` 13 passes（契约守门更新）；native **732/732**（`apps/moonflux` 153、`core/client` 36、`core/spec` 57、`core/pipeline` 34）、wasm-gc **502/502**、js 17/17；`gates.sh fast` 19/19；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）；**（C5b 补注：Kafka 事务 producer + read_committed Fetch 已由下行 C5b 落地（connector 级、无 2PC；事务流水线仍拒绝 Kafka sink）；仍缺：外部 sink 原子性/多分区/并行 lane/leader epoch/SC 调度）** |
| C5b（已实现 2027-01-02，README 344；connector 级边界；**非通用 EOS、无 2PC**） | Kafka connector 事务 producer（`?acks=all&transactional=true&transactional_id=ID`：InitProducerId(transactional_id) → AddPartitionsToTxn v0 → Produce v3 事务位 → EndTxn v0 commit/abort；broker error abort/reset/epoch+1 重发；Produce/AddPartitions 传输失败 reset 重发；EndTxn(commit) 传输失败不 init 同 epoch 重复 EndTxn；47 fenced 停止到重启；48 invalid transaction state）+ source `?isolation=read_committed\|read_uncommitted`（Fetch v4 isolation_level）；apply 期角色/形状拒绝（`$.spec.source.url`/`$.spec.sink.url`）；事务 sink connect 探针要求 AddPartitionsToTxn v0 + EndTxn v0；无新 CLI 动词/能力位/命令；`delivery.transactional: true` 闭包不变（仍拒 Kafka sink）、无 2PC | `e2e-p233` **6 passes**：txn commit；rejected-after-append（45，abort→epoch 1 重发）；dropped Produce response（epoch 1 中止 open txn→重发）；dropped EndTxn commit response（不 init 同 epoch 重复 EndTxn，无重复）；fencing（47，停到重启，重启新 epoch 一次提交）；URL/角色/旧 broker 拒绝 + plain kafka sink 仍工作；`apps/connectors` 34/34、`core/spec` 58/58、native **734/734**（apps/moonflux 153、apps/connectors 34、core/client 36、core/spec 58、core/pipeline 34）、wasm-gc **503/503**、js 17/17；`gates.sh fast` 19/19；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）；外部锚点 kafka-python 解码请求帧。**边界**：connector 级 Kafka 事务，无 2PC、与 Moonflux 事务不合一；TxnOffsetCommit/组 offset 入事务未做；单分区/每 flush 一个事务；多分区/并行 lane/外部 sink 原子性/leader epoch/FlowSpec·编辑器·MCP 事务执行与 read_committed 读面/SC 调度·runner 托管事务执行仍未做 |
| C5b 之后（未实现） | TxnOffsetCommit/Kafka consumer offset 入事务；外部 HTTP/MQTT/WS/file/DB sink 原子性（或 outbox+幂等）；跨系统 2PC；多分区 Kafka 事务；多分区 state/sink/source；分布式/并行图 lane（`graph.partitions>1`）；leader epoch；FlowSpec/编辑器/MCP 事务执行/`read_committed` 读面；SC 调度/runner 托管执行；Kafka 标准 consumer 组互操作（D3） | 待独立立项与可证伪门禁；不得以 C5b 措辞暗示通用 EOS/跨系统原子 |

C1/C2/C3 已落地（内部原语；C3 是读侧可见性原语）；**C4 已实现为首个可对外说明的 EOS 窄闭环（仅声明范围：opt-in 的 `delivery.transactional: true` 窄闭包）**；**C5a 已把同一 opt-in 闭包扩到 1..N 内部 topic sink 与单 lane `spec.graph` 事务图（README 343；`dag_atomicity=supported` 仅该闭包）**；**C5b 已实现 connector 级 Kafka 事务 producer + read_committed Fetch（README 344；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）**；通用 EOS 与 C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 未做；默认 `pipeline plan` 仍保持 `exactly_once=unsupported; transactions=unsupported`（只有被接受的事务 spec 打印 supported + detail 行）。

## 10. C0 已决定与后续仍需落细的项

**已决定（README 322）**：

1. 协议：能力协商 + MFB v2（§3.3）；旧节点按 `UnsupportedVersion`/未知命令拒绝，绝不降级。
2. 协调者：SC/serve + 持久事务状态 + 租约/见证与 producer/事务 epoch；首期不引入 leader epoch，但 C1/C2 门禁必须证明旧协调者/旧 leader 不能提交；否则暂停并另立 leader epoch/fencing 项目。
3. offset：T1（TC 持已提交 offset），T2 留作演进；不用 T3 缩小范围。
4. 首期范围/配置：`delivery.transactional: true`（C4 定稿），仅 group/topic 源 + 状态 + 单状态分片/单分区；其余按名拒绝；C4 前 `pipeline plan` 仍 unsupported（C4 已落：默认仍 unsupported，仅被接受的事务 spec 打印 supported + detail 行；见 §6）。**C5a 已把闭包扩到 1..N 个内部 topic sink + 单 lane `spec.graph` 事务图（README 343；见 §6.4）；C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（README 344；无 2PC、事务流水线仍拒绝 Kafka sink；见 §6.5）；C5b 之后的 TxnOffsetCommit/外部 sink/多分区/并行 lane/leader epoch 仍未做**。
5. Kafka D3 与在线键空间再均衡延后；**Kafka connector 自身事务边界已由 C5b 落地（connector 级、无 2PC、事务流水线仍拒绝 Kafka sink；外部 sink 仍按各自边界/outbox+幂等）**。

**C1/C2/C3/C4/C5a/C5b 已落细（README 323/324/340/341/342/343/344）与仍待落细项**：

1. ~~producer 状态与去重窗口的持久化/复制/回收；截断后的恢复语义（§3.2/§3.3）~~ **C1 已落**（producer 状态从日志 v2 帧重建；窗口=每分区 5 批；**回收/快照仍待**）。
2. ~~LSO 与 `Committed=HW`、retention/compaction 的精确关系（§4.3/§5）~~ **已落**：C2 的 LSO 视图（min(open 首偏移, LEO)，纯帧推导）+ C3 的 `read_committed` 可见集与 retention/compaction floor 降到 LSO（`read_committed_storage_floor`，状态不可读 fail-closed 到 0）；**仍待**：marker 索引/回收与更精细的保留策略。
3. ~~事务状态文档的具体格式、fsync 时序、协调者故障恢复与 HA 接管步骤（§4.2）~~ **C2 已落格式/fsync 时序/重启恢复**（`transactions.json`，`@fs.write_file` fsync + rename，决定先于 marker）；**SC-HA leader-move / 旧协调者接管专项门禁仍待**。
4. 事务模式配置定稿与 `pipeline plan` 词汇——**C4 已落**：`delivery.transactional: true` 定稿为 opt-in 窄闭包；事务 spec 打印 `delivery=transactional; exactly_once=supported; transactions=supported` + `transactional: opt-in; ...` detail 行；默认 semantics 行不变；不支持形态解析期 `[unsupported-transactional]` 按名拒绝（`p172` 5 passes）。**C5a 已落**：闭包扩到 1..N 内部 topic sink（`sinks=<N>`）与单 lane 事务图（`dag_atomicity=supported` 仅该闭包）；C4 单 sink 行逐字节不变；图-only 闭包不做 DLQ/持久 barrier/多 lane/外部 sink 节点，按名拒绝（§6.4）。
5. 混版兼容窗口与回滚策略：旧二进制遇到 v2 帧/事务命令/事务状态/配置按 `UnsupportedVersion`/未知命令/按名拒绝——**C1/C2/C3/C4 的 v2 与命令边界已由协议/门禁钉住**；**marker 复制补口需升级后的 leader+follower**（旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker；提升期未到达的 marker 由重发 `CMD_TXN_MARKER` 补完）；**C4 需升级后的协调者与数据节点**（旧协调者无 `HELLO_CAP_TXN_PIPELINE`、对 `CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66` 按未知命令拒绝；`txn_commit_with_offsets`/`owner`/`group`/`offsets` 字段旧版不认）；**旧二进制读事务数据仍无可见性保护**（C3 是 opt-in 新命令/CLI/状态重放，不改旧读）；**旧 reader 的 group offset 仍看 groups.json**（事务组不在其中）——**C5b 的 Kafka URL 选项需要新二进制**：旧二进制的 `kafka_url_ok` 不认 `?transactional=`/`?transactional_id=`/`?isolation=`（apply 期按 `kafka urls look like ...` 拒绝）；事务 sink 连接旧 broker（无 AddPartitionsToTxn v0/EndTxn v0）在 connect 按名拒绝，普通 Kafka sink 仍可用。完整混版矩阵与回滚策略仍未做。
6. **C4 落细（README 342）**：`delivery.transactional: true` opt-in 窄闭环、T1 offset、若干批量/崩溃/恢复/group fence 见 §6；**C5a 落细（README 343）**：1..N 内部 topic sink、单 lane 事务图、keyed/union merge、按 sink 独立序号槽、非空 sink 参与者、`after-first-output`/`after-first-marker` 故障点与 p232 14 passes 见 §6.4；**C5b 落细（README 344）**：connector 级 Kafka 事务 producer（`?acks=all&transactional=true&transactional_id=ID`：InitProducerId(transactional_id) → AddPartitionsToTxn v0 → Produce v3 事务位 → EndTxn v0 commit/abort；broker error abort/reset/epoch+1 重发；Produce/AddPartitions 传输失败 reset 重发；EndTxn(commit) 传输失败不 init 同 epoch 重复 EndTxn；47 fenced 停到重启；48 invalid transaction state）与 source `?isolation=read_committed|read_uncommitted`（Fetch v4 isolation_level）；apply 期角色/形状拒绝；事务 sink connect 探针要求 AddPartitionsToTxn v0 + EndTxn v0；`e2e-p233` 6 passes；apps/connectors 34/34、core/spec 58/58、native 734/734、wasm-gc 503/503、js 17/17；见 §6.5。**仍待**：SC-HA leader-move/旧协调者接管专项、每写入点 kill -9 矩阵、SC 调度/runner 托管执行（fail-closed 不支持）、C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区 Kafka 事务/多分区 state·sink·source/分布式并行图 lane/leader epoch 与 FlowSpec/编辑器/MCP 事务执行/读面。

---

**一句话总结**：C0 的结论是——首期把事务限制在「group/topic 源 + 单状态分片 + 单内部 topic sink + offset」这个闭环（**C5a 已把 opt-in 闭包扩到多内部 topic sink 与单 lane 事务图，README 343/§6.4；C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch，README 344/§6.5；无 2PC，事务流水线仍拒绝 Kafka sink**）；先把 producer 身份、协调者/标记、read_committed、offset 入事务和恢复围栏分别做成可证伪的原语；任何需要 leader epoch 或 offset 存储迁移的决定，先显式立项，不用事务补丁掩盖。
