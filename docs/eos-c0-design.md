# EOS C0 设计稿：首期内部窄闭环事务

> **状态**：设计稿（2027-01-01，C0 进行中，未实现）。配套：[`eos-primer.md`](eos-primer.md)、[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)、[`rules-roadmap-ii-decisions.md`](rules-roadmap-ii-decisions.md)。
>
> **范围（已拍板 A）**：`group/topic 源 → 有/无状态算子 → 单个内部 topic sink`；消费 offset + 状态 + 输出同一事务；先单状态分片/单分区；其余组合按名拒绝。**当前没有实现任何 EOS 原语**：`pipeline plan` 仍写 `exactly_once=unsupported; transactions=unsupported`，`p172` 不变。
>
> 本文是 C0 的工作稿：把必须回答的问题、推荐选择与门禁列清楚，供实现前评审；不把设计稿当能力声明。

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

## 4. 事务协调者与标记（C2）

### 4.1 协调者位置

候选：

| 方案 | 优点 | 风险/代价 |
| :--- | :--- | :--- |
| **SC/serve 内事务协调者（推荐首期评估）** | 复用现有 SC/serve 生命周期、共享目录租约与 HA；组协调也在这里 | SC 不是共识；共享目录租约只能围栏旧 active（本地时钟），要定义事务状态恢复和旧协调者围栏 |
| 分区 leader 兼任 | 与分区日志同址，少一跳 | 多分区事务需要选主/协调；分区换主时事务状态迁移复杂 |
| 独立协调服务/内部日志 | 边界最清晰，可扩展 | 新增服务、选主、协议与部署；首期过重 |

推荐 C0 先按「SC/serve 协调者 + 持久事务状态 + 提交/中止标记写入各分区 + 可恢复扫描」设计，并把「旧协调者/旧 leader 围栏不足时先补 leader epoch/fencing token」作为显式前置，而不是隐藏假设。**如果评审认为共享目录租约不能提供所需围栏，C0 必须阻止 C4，单独立项 leader epoch/fencing——不能边做事务边偷偷加半套 epoch。**

### 4.2 事务状态

协调者至少需要持久记录：

- `txn_id`、producer_id/epoch、事务 epoch、当前状态（Open/Prepare/Committed/Aborted）、参与分区集合、各分区事务首偏移、超时/时间戳、恢复所需信息。
- 原子状态转换：只有协调者持久写入 `Committed` 后，提交才是最终决定；随后向各分区写 commit marker；若中途崩溃，恢复时按已持久化决定补写/确认 marker。
- 超时：Open 超过上限按 abort 处理；abort 也必须持久化，恢复后不能复活。
- 重复 begin/commit/abort 必须幂等或有明确错误；旧 producer/旧事务 epoch 被拒绝。

### 4.3 标记与 LSO

- 每个参与分区需要 commit/abort 标记记录；事务数据批带有 txn id/属性。
- `LSO = min(尚未决事务的首偏移, LEO)`（无未决事务时为 LEO；具体以 C0 定义的读模式为准）。`read_committed` 只读到 LSO 以下已提交记录，并跳过 aborted 事务的数据。
- 标记/事务状态不能被普通消费者当数据读走；不能进入用户输出。
- **retention/compaction 必须尊重未决事务和标记**：不能删掉仍需要的 marker/producer 状态；需要定义 floor/保留策略与 LSO 的关系，以及截断后未决事务的处置。

**C2 门禁**：每个数据/标记写入点崩溃注入；协调者重启/换主；多分区全有/全无可见；abort/超时；重复 commit；截断/旧 leader；旧 producer 拒绝；旧读模式不受影响。

## 5. read_committed 与状态可见性（C3）

- 新读模式 opt-in（命名待定，如 `read_committed`）；现有 Uncommitted/Committed(HW) 保持不变；客户端/CLI 必须显式选择。
- fetch 应答要么由 leader 按可见性过滤，要么返回足够的 LSO/中止信息让客户端过滤；必须定义版本化尾段/字段，不能改变旧帧语义。
- **状态主题读也要遵守事务可见性**：宿主启动重放状态时必须使用 read_committed（或等价的已提交视图），否则中止事务写入的状态可能被读入。C4 的 state context 要在启动/恢复及批内使用已提交视图；不能把“状态在单分片同帧”误当成“已提交”。
- 并发读者（不同消费组/不同 offset）看到一致的 LSO 语义；达到 LSO 后继续等待/重新 fetch 的行为要与现有 fetch 循环兼容。
- 与 retention/compaction：未决事务挡住可见性时不能误删；LSO 的推进不能倒退。

**C3 门禁**：open 不可见、commit 可见、abort 跳过；LSO 不越界；并发读者；重启/换主；旧读模式回归；标记/事务状态不被当数据；状态重放不加载未提交状态。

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

- **协调者恢复**：重启/换主后读回持久事务状态，补写/确认标记，不把未决事务当提交。
- **分区 leader 换主/截断**：新 leader 依据事务日志/marker 与协调者状态恢复可见性；若 leader 的 LEO 小于已提交事务标记，需定义失败/回滚/丢弃报告，而不是默默让数据“消失”。
- **旧 leader 写入**：事务批/标记在旧 leader 上被拒或不可见；若现有租约不能覆盖“控制面失联 + 旧 leader 分区”窗口，必须新增 fencing token/leader epoch 或明确限制首期部署前提。
- **producer/txn epoch**：即使没有 leader epoch，producer epoch + 事务 epoch + 协调者权威也可以围栏旧 producer；但要证明旧 epoch 无法在换主后被接受。
- **retention/compaction 与未决事务**：定义 floor、标记保留、producer 状态保留与回收；不能删掉恢复所需的证据。

**结论**：C4 不是“加几个命令”，而是「事务状态、offset 状态、数据标记、读侧可见性、故障恢复」同时成立。C0 的退出条件就是上述问题都有明确选择与可证伪门禁；若需要 leader epoch，另立项。

## 8. 首期明确拒绝/不覆盖

- Kafka 源/汇的端到端事务（Kafka offset 在 broker、Kafka 事务是另一套系统）。
- 外部 HTTP/MQTT/WS/file/stdout/DB sink 的原子性；它们只能用 outbox + 接收端幂等。
- 多 sink、DAG 多分支原子（C5）。
- 多状态分片/多分区 state（首期按名拒绝；C5 评估）。
- DLQ/callout 等额外副作用（首期拒绝事务模式或另定义）。
- 不读 `read_committed` 的消费者；旧读模式保持原语义。
- 跨分区全局顺序、跨集群镜像、DB 原生事务。

## 9. C1–C4 门禁与交付顺序（草案）

| 阶段 | 交付 | 核心门禁 |
| :--- | :--- | :--- |
| C1 | producer_id/epoch/sequence、分区去重、epoch 围栏、恢复 | 丢应答/追加后 kill/换主/截断；旧 epoch 拒绝；混版 |
| C2 | 事务协调者、begin/commit/abort、标记、恢复/LSO | 每点崩溃注入；协调者重启/换主；abort/超时；标记保留 |
| C3 | opt-in read_committed、状态重放可见性 | open/commit/abort 可见性；LSO；旧读回归；状态不读未提交 |
| C4 | group/topic 源 + 状态 + 单内部 topic sink + offset 同事务 | 崩溃矩阵；offset/state/output 全有/全无；再平衡/换主；拒绝不支持组合 |

C1–C3 是内部原语；**C4 才是首个可对外说明的 EOS 闭环**。在 C4 门禁通过前，`pipeline plan` 仍保持 `exactly_once=unsupported; transactions=unsupported`。

## 10. C0 需要评审拍板/继续设计的问题

1. 协议版本路线：MFB 批版本升级 vs MFS 能力协商；旧节点对事务帧/标记的拒绝方式。
2. 协调者位置与恢复：SC/serve + 共享目录租约是否足够；还是先补 leader epoch/fencing token 再继续。
3. offset 方案：T1（TC 持 offset）还是 T2（内部 offset 日志）；若接受 T3（topic 源首期），必须显式改写「group/topic 源」范围。
4. producer 状态与去重窗口的持久化/复制/回收；截断后的恢复语义。
5. LSO 与现有 `Committed=HW`、retention/compaction 的精确关系。
6. 首期事务模式的最小配置/CLI 形状与 `pipeline plan` 的词汇（只支持组合才显示；绝不默认开启）。
7. 混版兼容窗口与回滚策略：新事务状态/标记的旧二进制行为，必须按名拒绝。

---

**一句话总结**：C0 的结论是——首期把事务限制在「group/topic 源 + 单状态分片 + 单内部 topic sink + offset」这个闭环；先把 producer 身份、协调者/标记、read_committed、offset 入事务和恢复围栏分别做成可证伪的原语；任何需要 leader epoch 或 offset 存储迁移的决定，先显式立项，不用事务补丁掩盖。
