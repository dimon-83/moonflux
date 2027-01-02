# EOS C0 设计稿：首期内部窄闭环事务

> **状态**：C0 决策已成文；C1 主路径（MFB v2 + 能力协商 + serve/SC/数据节点幂等生产）已实现（2027-01-02，README 决策 323/324），**C2 事务协调者 + 分区标记 + LSO 视图已实现（README 决策 340）**，**C3 `read_committed`/LSO 读可见性与状态重放已提交视图已实现（README 决策 341；同批补 C2 零记录 marker 复制，commit `882c245`）——C2/C3 都是原语，不是 EOS**；C4 事务化流水线与 C5 未实现。配套：[`eos-primer.md`](eos-primer.md)、[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)、[`rules-roadmap-ii-decisions.md`](rules-roadmap-ii-decisions.md)。
>
> **范围（已拍板 A）**：`group/topic 源 → 有/无状态算子 → 单个内部 topic sink`；消费 offset + 状态 + 输出同一事务；先单状态分片/单分区；其余组合按名拒绝。**C1/C2/C3 已落幂等生产、事务协调/标记与读侧可见性原语，但还不是 EOS**：`pipeline plan` 仍写 `exactly_once=unsupported; transactions=unsupported`，`p172` 不变。
>
> 本文是 C0 的工作稿：把必须回答的问题、推荐选择与门禁列清楚，供实现前评审；不把设计稿当能力声明。

## 0. C0 已定决策（2027-01-02，README 决策 322）

按 2027-01-02「按推荐执行下一步」采用以下推荐项；**C1/C2/C3 已实现原语，EOS 声明仍不变**：

1. **协议版本**：`HELLO`/`WELCOME` 追加可选能力尾段（旧对端忽略尾段，新端只在双方协商后使用事务能力）；数据批引入 **MFB v2**（显式 `version=2`，携带 `producer_id`/`producer_epoch`/`base_sequence` 与事务属性位；旧节点见 v2 按 `UnsupportedVersion` 拒绝；新节点继续读 v1）。事务命令用新 CMD；旧节点按未知命令拒绝。
2. **协调者位置**：首期 SC/serve 宿主协调者，事务状态持久化到独立状态文档（原子写 + fsync；active 租约/见证围栏，与 `groups.json` 同一套 HA 模型）；提交决定先持久化，再补写分区标记。**不新增 leader epoch**作为首期前提；依赖 active SC 租约 + partition leader 租约自围栏 + producer/事务 epoch。C1/C2 必须证明旧协调者/旧 leader 不能提交；若证明失败，**暂停 C1/C4 并单独立项 leader epoch/fencing**，不半套加入。
3. **offset**：首期 **T1**——事务协调者持有已提交 offset；组协调者从事务型管道读取 TC 的已提交 offset；非事务组继续用 `groups.json`。T2（内部 offset 日志）作为跨 SC/多成员演进；不采纳 T3 缩小已拍板范围。
4. **首期配置/范围**：事务模式 opt-in；最小配置形状建议 `delivery.transactional: true`（C4 落地时定稿，未知字段拒绝）；只支持 group/topic 源 + 状态 + 单个内部 topic sink + 单状态分片/单分区；DLQ/callout/外部 sink/多 sink/多 state 分片按名拒绝。`pipeline plan` 在 C4 门禁前保持 `transactions=unsupported`；C4 后只对支持组合声明事务模式。
5. **范围外**：Kafka 标准消费组互操作（D3）本期延后；在线键空间再均衡延后；Kafka 源/汇、外部 sink 的 EOS 另按 C5/各自边界处理。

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
- **事务字段（C2 已定义，README 340）**：v2 的 `txn_flags` 位为 `MFB_TXN_FLAG_DATA=1`（事务数据，`txn_id` 非空）、`COMMIT=2`、`ABORT=4`；标记是零记录 v2 帧（不消耗偏移、不是用户记录）；`txn_id` 为 uleb128 长度 + 字节（1..256，协调者 id 为十进制），flag/txn_id 都在 CRC 覆盖内。`HELLO_CAP_TRANSACTIONS=2` 与幂等位一起宣告 `caps=3`（C3 起再加 `HELLO_CAP_READ_COMMITTED=4`，serve/SC/数据节点 `caps=7`）；C1 的 `flags=0` 幂等批语义不变。C2 只定义写入侧原语与 LSO 视图，不做读过滤（读过滤是 C3 的 opt-in 新命令，见 §5）。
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
- C3 `read_committed`/LSO 读可见性与状态重放已提交视图已落地（README 341，见 §5）；仍剩 offset/状态/输出同事务与 `delivery.transactional`（C4）、多 sink/DAG 原子与外部边界（C5），见 §5 / §6 / §9。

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
- C4：消费 offset/算子状态/输出同一事务、`delivery.transactional` 与 pipeline opt-in——`delivery.transactional` 仍按 `unknown-field` 拒绝。
- C5：多 sink/DAG 跨分支原子、Kafka/外部 sink EOS。
- 无 leader epoch；无 SC-HA leader-move/旧 leader 接管专项门禁（p229 只覆盖 SC 重启与旧 producer epoch 围栏；p230 覆盖 RF=2 marker 复制与两次换主，但不是 SC-HA leader-move/旧协调者接管；沿用 C1 租约/围栏）；**marker 传播是 follower-pull；leader 提升本身不做 marker 补拉握手——未到达新 leader 的 marker 由生产者重发 `CMD_TXN_MARKER` 幂等补完；marker 复制需升级后的 leader+follower（旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker）**；协调者不做每写入点崩溃注入矩阵（仅关键恢复路径在 p229/p230）；无后台超时定时器；C2 本身无 CLI 动词；参与者上限 64、事务 id 十进制。

## 5. read_committed 与状态可见性（C3，已实现，README 341）

**这是读侧可见性原语，不是 EOS 能力声明**；`pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`，`p172` 不变；C4（offset/状态/输出同事务）与 C5 未实现。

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
- C4：offset/算子状态/输出同一事务、`delivery.transactional`、pipeline/FlowSpec opt-in、组 offset 事务化——`delivery.transactional` 仍按 `unknown-field` 拒绝。
- C5：多 sink/DAG 跨分支原子、Kafka/外部 sink EOS。
- 旧未提交读与 HW 上界 `--committed` 读保持原语义并仍暴露 open/committed/aborted 事务数据（旧二进制亦然）；C3 不给旧命令/旧二进制加读过滤。
- 无 FlowSpec/编辑器/MCP/pipeline 读面；无 leader epoch；无新超时行为。
- 无 marker 索引：每次 read_committed fetch 扫描分区日志求事务状态（无性能声明）。
- 状态重放可见性不使状态写成为事务；组 offset 仍至少一次。
- 混版：客户端对无 bit2 服务器结构化拒绝、旧节点对 63/64 按未知命令拒绝，因此集群尚有旧数据节点时状态重放 fail-closed 直到节点升级。
- 损坏事务状态把存储 floor 降到 0；C1 仍拒绝/跳过 v2 段的 retention/compaction。

## 6. offset / 进度进入同一事务（C4）

这是「窄闭环」真正的难点。不同源不能混为一谈：

- **topic 源 / `--resume`**：进度标记本来就在状态主题（`__moonflux_progress__`），把它和本批状态、输出放进同一事务是自然的。
- **内部 group 源**：offset 目前在 `groups.json`（SC/serve 的 `GroupRegistry`）。必须把 offset 提交纳入事务可见性，不能先写 groups.json 再等事务提交。
- **Kafka 源**：offset 在 Kafka broker，首期不在窄闭环；不要假装把它纳入 Moonflux 事务。

候选 offset 方案（C0 必须选并写出门禁）：

| 方案 | 做法 | 优点 | 风险/代价 |
| :--- | :--- | :--- | :--- |
| **T1 事务协调者持 offset** | TC 把提交 offset 作为事务状态的一部分；组协调者在事务型管道上从 TC 读已提交 offset；`groups.json` 只在非事务组继续用 | 不需要新 offset 主题；与 TC 提交决定同一持久点 | TC 与组协调者耦合；需定义故障恢复、非事务组迁移、旧 groups.json 的清理/权威关系；跨 SC 共享需考虑 |
| **T2 内部 offset 日志** | 新增事务型 offset topic（类 `__consumer_offsets`），offset 记录在事务中提交；组协调者读取/缓存它 | 长期最清晰，可复制/审计；事务与数据共用日志模型 | 新增内部主题与迁移；组协议、保留/压实、首个 offset 语义；工作量更大 |
| **T3 仅 topic 源首期** | 先只做 topic 源（`--resume` 进度在 state），group 源后置 | 最小闭环，避免 offset 存储改造 | 不满足已拍板的「group/topic 源 + 消费 offset」；只能作为内部原型，不能作为对用户的首期 EOS |

**推荐**：C4 若必须按已拍板范围覆盖 group 源，先选 **T1（TC 持 offset）** 做窄闭环，把 T2 作为跨 SC/多成员演进；并且必须有一个独立门禁证明「`read_committed` 下 offset 不会越过未提交输出、崩溃重放不重复、再平衡/换主后不丢不重」。若 T1 的恢复/围栏在 C0 评审中不成立，则退回 T3 并显式改写范围——不能悄悄把 group 源排除在声明之外。

**事务化流水线的批次边界**：
- 每批（或一个明确的子批）一个事务；批内状态可见性/批间提交顺序、失败重试、背压与 liveness 泵都要纳入设计。
- 输出 topic 可以是单分区；如果多分区，事务要包含多个分区标记；首期可先按单分片/单分区验证，但代码结构不能假设单分区永远成立。
- DLQ、callout、额外副作用首期不纳入事务：若 spec 含这些，按名拒绝事务模式；外部接收端只能走 outbox/幂等。
- 默认路径不变：事务模式 opt-in；不支持的源/汇/state 分片按名拒绝。

**C4 门禁**：
- 在「输出写后、状态写后、offset 写入后、commit 后、应答前」等每个点 kill -9；read_committed 消费者只看到完整提交的批，状态与 offset 一致，不重不漏。
- 并发/重试/再平衡：组源在事务进行中发生 rebalance/lease 失效；旧成员不能提交。
- 换主/截断：状态/输出分区 leader 变化、日志截断后恢复；提交决定不复活也不丢失。
- 混合版本：旧节点/旧客户端拒绝事务批/命令；不开事务的旧路径回归。
- 不支持组合按名拒绝；`pipeline plan` 只有在支持组合且 opt-in 时显示事务能力，默认仍至少一次。

## 7. 恢复、围栏与截断（C0 必须给结论）

当前租约自围栏是本地单调时钟上的角色围栏，不是 leader epoch/fencing token。首期事务至少需要：

- **协调者恢复**：重启/换主后读回持久事务状态，补写/确认标记，不把未决事务当提交。**C2 已实现**：重启读 `transactions.json`；已持久化的 committed/aborted 决定在无 marker 时可由后续 `CMD_TXN_MARKER` 收尾；open 事务保留；LSO 由分区日志帧重建；损坏状态按名拒绝不重置。**仍缺**：SC-HA leader-move/旧协调者接管专项门禁（首期沿用 active 租约 `producer_fence`，未由 p229 覆盖）。
- **分区 leader 换主/截断**：新 leader 依据事务日志/marker 与协调者状态恢复可见性；若 leader 的 LEO 小于已提交事务标记，需定义失败/回滚/丢弃报告，而不是默默让数据“消失”。
- **旧 leader 写入**：事务批/标记在旧 leader 上被拒或不可见；若现有租约不能覆盖“控制面失联 + 旧 leader 分区”窗口，必须新增 fencing token/leader epoch 或明确限制首期部署前提。
- **producer/txn epoch**：即使没有 leader epoch，producer epoch + 事务 epoch + 协调者权威也可以围栏旧 producer；但要证明旧 epoch 无法在换主后被接受。**C2 已实现**：`producers.json` 的未知/未签发/旧 epoch 立即拒绝（`ERR_SEQUENCE`），新 epoch 不能接管旧 epoch 的事务（旧 open 事务只由超时退役）；SC 重启后从持久化状态恢复。SC-HA leader-move 专项仍未覆盖。
- **retention/compaction 与未决事务**：定义 floor、标记保留、producer 状态保留与回收；不能删掉恢复所需的证据。**C2 现状**：沿用 C1 保护（v2 段跳过 compaction、含 v2 段的 retention 按名拒绝），marker 与 v2 段同保护。**C3 现状**：retention/compaction 调用方 floor 在 LSO < floor 时降到 LSO（`read_committed_storage_floor`；事务状态不可读 fail-closed 到 0），C1 的 v2 段保护仍在；marker 回收/索引与更精细的保留策略仍留待后续。

**结论**：C4 不是“加几个命令”，而是「事务状态、offset 状态、数据标记、读侧可见性、故障恢复」同时成立。C0 的退出条件就是上述问题都有明确选择与可证伪门禁；若需要 leader epoch，另立项。

## 8. 首期明确拒绝/不覆盖

- Kafka 源/汇的端到端事务（Kafka offset 在 broker、Kafka 事务是另一套系统）。
- 外部 HTTP/MQTT/WS/file/stdout/DB sink 的原子性；它们只能用 outbox + 接收端幂等。
- 多 sink、DAG 多分支原子（C5）。
- 多状态分片/多分区 state（首期按名拒绝；C5 评估）。
- DLQ/callout 等额外副作用（首期拒绝事务模式或另定义）。
- 旧读模式保持原语义（未提交读与 `--committed` HW 上界仍暴露事务数据）；`read_committed` 是 C3 已交付的 opt-in 可见性，但 C4 前 pipeline/FlowSpec/MCP/编辑器不 opt-in。
- 跨分区全局顺序、跨集群镜像、DB 原生事务。

## 9. C1–C4 门禁与交付顺序（草案）

| 阶段 | 交付 | 核心门禁 |
| :--- | :--- | :--- |
| C1（主路径已实现 2027-01-02） | producer_id/epoch/sequence、分区去重、epoch 围栏、恢复 | 丢应答/追加后 kill/换主/截断；旧 epoch 拒绝；混版 |
| C2（已实现 2027-01-02，README 340；marker 复制补口 commit `882c245`；原语非 EOS） | 事务协调者、begin/add/commit/abort/status、分区标记（follower-pull 复制）、LSO 视图、恢复 | `e2e-p229` 5 passes（**RF=1，不证明 marker 复制**）：serve/集群协调者、事务数据与幂等 marker、超时/abort/冲突/伪造 marker/旧 epoch、重启恢复、损坏状态拒绝、旧读路径回归；`e2e-p230` 第 4 段（RF=2）验证 marker 复制 + 两次换主 + 提升期 `CMD_TXN_MARKER` 补完；**仍缺**：SC-HA leader-move 专项、每写入点 kill -9 矩阵、提升期 marker 自动补拉 |
| C3（已实现 2027-01-02，README 341；读侧可见性原语，非 EOS） | `CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）+ caps=7；`consume --read-committed`；`read_committed_bounded`（LSO 下可见集、`scan_end` 跨 hidden）；状态重放已提交视图；retention/compaction floor 降到 LSO | `e2e-p230` **6 passes**：open 隐藏 / commit 可见（marker 后）/ abort 跳过、LSO 与窗口前进、旧读回归、重启、换主（RF=2 marker 复制 + 提升期 marker 补完）、并发读者、状态重放 dry-run、retention floor、契约守门；**仍缺**：marker 索引/性能声明、pipeline/FlowSpec/MCP/editor 读面（C4）、组 offset 事务化（C4） |
| C4（未实现，首个诚实闭环） | group/topic 源 + 状态 + 单内部 topic sink + offset 同事务 | 崩溃矩阵；offset/state/output 全有/全无；再平衡/换主；拒绝不支持组合 |

C1/C2/C3 已落地（内部原语；C3 是读侧可见性原语）；**C4 才是首个可对外说明的 EOS 闭环**。在 C4 门禁通过前，`pipeline plan` 仍保持 `exactly_once=unsupported; transactions=unsupported`。

## 10. C0 已决定与后续仍需落细的项

**已决定（README 322）**：

1. 协议：能力协商 + MFB v2（§3.3）；旧节点按 `UnsupportedVersion`/未知命令拒绝，绝不降级。
2. 协调者：SC/serve + 持久事务状态 + 租约/见证与 producer/事务 epoch；首期不引入 leader epoch，但 C1/C2 门禁必须证明旧协调者/旧 leader 不能提交；否则暂停并另立 leader epoch/fencing 项目。
3. offset：T1（TC 持已提交 offset），T2 留作演进；不用 T3 缩小范围。
4. 首期范围/配置：`delivery.transactional: true`（C4 定稿），仅 group/topic 源 + 状态 + 单个内部 topic sink + 单状态分片/单分区；其余按名拒绝；C4 前 `pipeline plan` 仍 unsupported。
5. Kafka D3 与在线键空间再均衡延后；Kafka 源/汇、外部 sink 另按 C5/各自边界。

**C1/C2/C3 已落细（README 323/324/340/341）与仍待落细项**：

1. ~~producer 状态与去重窗口的持久化/复制/回收；截断后的恢复语义（§3.2/§3.3）~~ **C1 已落**（producer 状态从日志 v2 帧重建；窗口=每分区 5 批；**回收/快照仍待**）。
2. ~~LSO 与 `Committed=HW`、retention/compaction 的精确关系（§4.3/§5）~~ **已落**：C2 的 LSO 视图（min(open 首偏移, LEO)，纯帧推导）+ C3 的 `read_committed` 可见集与 retention/compaction floor 降到 LSO（`read_committed_storage_floor`，状态不可读 fail-closed 到 0）；**仍待**：marker 索引/回收与更精细的保留策略。
3. ~~事务状态文档的具体格式、fsync 时序、协调者故障恢复与 HA 接管步骤（§4.2）~~ **C2 已落格式/fsync 时序/重启恢复**（`transactions.json`，`@fs.write_file` fsync + rename，决定先于 marker）；**SC-HA leader-move / 旧协调者接管专项门禁仍待**。
4. 事务模式配置定稿与 `pipeline plan` 词汇（C4 门禁时一起更新，不提前显示 supported）——**仍未做**；`delivery.transactional` 仍按 `unknown-field` 拒绝。
5. 混版兼容窗口与回滚策略：旧二进制遇到 v2 帧/事务命令/事务状态/配置按 `UnsupportedVersion`/未知命令/按名拒绝——**C1/C2/C3 的 v2 与命令边界已由协议/门禁钉住**；**marker 复制补口需升级后的 leader+follower**（旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker；提升期未到达的 marker 由重发 `CMD_TXN_MARKER` 补完）；**旧二进制读事务数据仍无可见性保护**（C3 是 opt-in 新命令/CLI/状态重放，不改旧读）——完整混版矩阵与回滚策略仍未做。

---

**一句话总结**：C0 的结论是——首期把事务限制在「group/topic 源 + 单状态分片 + 单内部 topic sink + offset」这个闭环；先把 producer 身份、协调者/标记、read_committed、offset 入事务和恢复围栏分别做成可证伪的原语；任何需要 leader epoch 或 offset 存储迁移的决定，先显式立项，不用事务补丁掩盖。
