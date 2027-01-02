# EOS 详解：恰好一次到底保证什么

> 配套：[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)、[`rules-roadmap-ii-decisions.md`](rules-roadmap-ii-decisions.md)、[`eos-c0-design.md`](eos-c0-design.md)。
>
> 本文解释 Moonflux 语境下的 **EOS（Exactly-Once Semantics，恰好一次语义）**、当前为什么是至少一次、以及已选定的「窄闭环 A」具体覆盖到哪里。它是解释稿，不是能力声明：C4 落地后，默认（未开 `delivery.transactional`）`pipeline plan` 仍保持 `exactly_once=unsupported; transactions=unsupported`；只有被接受并 opt-in 的窄闭包事务 spec 才打印 `delivery=transactional; exactly_once=supported; transactions=supported`（见 §7 与 README 342/343）；C5a 已把该 opt-in 闭包扩到 1..N 内部 topic sink 与单 lane 事务图（§5.4/§7）；**C5b（README 344）只落 connector 级 Kafka 事务 producer + read_committed Fetch（Kafka 自己的事务、无 2PC、不是通用 EOS、事务流水线闭包仍拒绝 Kafka sink）**；通用 EOS 仍不做。

## 1. 一句话定义

**EOS = 在一个明确定义的处理范围内，每条输入记录对内部状态和最终可见输出的效果，和它只被处理一次相同——即使系统发生了重试、崩溃、换主或事务中止。**

它保证的是**最终可见效果**，不是「网络上只写一次」「算子只执行一次」「外部 HTTP 只调用一次」。

三个容易混淆的点：

- **物理重试可以发生**。事务内的 Produce 可能重发，但靠 producer 身份与序号去重，或者靠未提交记录不可见，最终用户看不到重复效果。
- **算子可能执行两次**。崩溃后重放时，纯计算可能再算一遍；只要状态与输出在同一事务里回滚/提交，最终效果仍是一次。带外部副作用的算子/调用不能靠回滚消除。
- **消费者看到的「一次」是有条件的**。事务写入的记录在提交前对 `read_committed` 消费者不可见；中止事务的记录被跳过。继续使用旧读模式的消费者仍可能看到未提交记录——所以 EOS 不仅是写侧，还包含读侧可见性。

## 2. 三种投递语义的对照

| 语义 | 崩溃/重试时 | 典型实现 | 代价 |
| :--- | :--- | :--- | :--- |
| **至多一次 at-most-once** | 可能丢，不重复 | 发出后不等确认、不重试 | 丢数据 |
| **至少一次 at-least-once** | 不丢，可能重复 | 先写后确认、失败重试、offset 延后提交 | 下游要幂等 |
| **恰好一次 exactly-once** | 不丢，且**最终效果**不重复 | 幂等生产 + 事务/原子提交 + 读已提交 + 进度同事务 | 最贵、范围最窄、最容易说大话 |

Moonflux 当前是**至少一次**：`delivery.outbox`、Kafka sink 的 `?idempotent=true`、接收端幂等键都能减少或吸收重复，但它们都不是 EOS。

> **2027-01-02 进展**：C1 主路径已落到 standalone `serve` 与 SC/数据节点集群（MFB v2 + 能力协商 + `InitProducerId` + 分区去重窗口 + 协调者即时 epoch 校验；见 README 323/324 与 [`eos-c0-design.md`](eos-c0-design.md) §3.4）。**C2 事务协调者 + 分区标记 + LSO 视图**（README 340；`transactions.json`、`CMD_TXN_*` 7 条命令、零记录 commit/abort marker、`LSO=min(open 首偏移, LEO)`；`e2e-p229` 5 passes（RF=1，**不证明 marker 复制**））与 **C3 `read_committed`/LSO 读可见性 + 状态重放已提交视图**（README 341；`CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）、`HELLO_CAP_READ_COMMITTED`（caps=7）、`consume --read-committed`、`read_committed_bounded`、状态重放 committed view、retention/compaction floor 降到 LSO；`e2e-p230` 6 passes）已落地。**同批补口（commit `882c245`）**：C3 的 RF=2 换主门禁暴露 C2 零记录 marker 未复制；现经 `read_replication_window`/`append_replicated_window` 由 follower-pull 复制、anchor 跳过零记录帧、follower 在 LEO 接受 marker-only 窗口；`e2e-p230` 第 4 段（RF=2）覆盖 marker 复制与**提升期 marker 补完**（marker 从未写入的已提交事务在换主后由新 leader 上的 `CMD_TXN_MARKER` 幂等补完）。C1/C2/C3 是内部原语；**C4 事务化流水线窄闭环（`delivery.transactional: true` opt-in；README 342）已落地**——topic/group 源 → 行式 transforms → 单内部 topic sink + 可选单分区 state；一批一事务（output/state/progress/offsets 在 commit marker 处对 `read_committed` 可见）；T1 offset 在协调者（`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、`HELLO_CAP_TXN_PIPELINE=8`、caps=15）；启动恢复/abort+markers；group fence `ERR_GROUP=8`；`e2e-p231` 13 passes（含 ①e `mbel-record` 投影与 `pipeline plan --remote` 事务语义行验证）。**C5a 同一 opt-in 闭包扩展（`delivery.transactional: true`；README 343）已落地**——线性 1..N 内部 topic sink（`sink`/`sinks` fan-out，彼此与 source/state 不同）+ 单 lane `spec.graph` 事务图（`graph.partitions` 必须为 1、`partition_by` 拒绝，merge 仅 union/keyed、持久 barrier 与 DLQ 拒绝，外部 sink/join-as-of/callout/watermark/outbox/额外 sources/cursors 仍拒），只有非空 sink 是参与者、按 sink 独立生产者序号槽、按序 commit markers，新增 `MOONFLUX_TXN_FAULT` 故障点 `after-first-output`/`after-first-marker`，`dag_atomicity=supported` 仅对该闭包声明，`e2e-p232` 14 passes。**C4/C5a 都是 opt-in 窄闭环，不是通用 EOS**：默认路径仍至少一次（默认 `pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`）、仅行式引擎、单分区、C4 单 sink 行为与单独行逐字节不变、无 leader epoch；运行路径只有 CLI `pipeline run`（本地或 `--control`+`--cluster-data`），SC 调度/runner 托管执行 fail-closed 不支持；**C5b（README 344；`e2e-p233` 6 passes）已落 connector 级 Kafka 事务 producer（`?acks=all&transactional=true&transactional_id=ID`：InitProducerId(transactional_id) → AddPartitionsToTxn → Produce v3 事务位 → EndTxn commit/abort；47 fenced 停到重启）与 source `?isolation=read_committed`（Fetch v4 isolation_level）；它是 Kafka 自己的事务边界，无 2PC、与 Moonflux 内部事务不合一，事务流水线仍拒绝 Kafka sink**；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 与通用 EOS 仍未实现；C1 的追加后应答前崩溃、截断/混版/SC-HA 门禁与性能优化仍待补。

- **outbox**（决策 166）：每个 sink 成功后记一笔进度/幂等键；sink 成功但标记尚未提交时崩溃仍会重试，需要接收端按幂等键去重。
- **Kafka idempotent producer**（决策 307）：只在「同一个 Kafka producer 的同一批重试」上由 broker 去重；不覆盖 Moonflux 状态、消费 offset、多 sink，而且当前 producer id 不跨进程持久化。
- **effectively-once（效果上的一次）**：物理上可以重复，但接收端按幂等键/唯一约束去重。它是接收端配合的结果，不是 Moonflux 内部事务。

## 3. 现在的 Moonflux 为什么会重复

当前一批数据的路径大致是：

```text
源读取 → 变换 → DLQ（可选） → sink flush → 状态提交
                                     消费组 offset 另行提交（心跳/下一轮拉取）
```

因此有几类真实窗口：

| 崩溃点 | 后果 |
| :--- | :--- |
| sink 写成功，状态尚未提交 | 重启后重放：sink 重复，状态可能重算 |
| 状态/进度已提交，消费组 offset 尚未提交 | 重启后重放：sink/DLQ 重复，状态可能再次应用 |
| 多 sink 中 A 成功、B 失败 | 重试会再次写 A，除非 A 的 outbox 标记已提交且接收端幂等 |
| 单分片 state + progress 虽可同帧 | 它仍与 sink 输出、消费组 offset 分离；远程多分区 state 更是每 shard 独立追加 |
| Kafka 源/汇 | Kafka 源 offset 在 Kafka broker，Kafka 汇是另一套 Kafka 事务域，和 Moonflux 状态/offset 不天然原子。**C5b（README 344）已落 connector 级 Kafka 事务 producer + read_committed Fetch（Kafka 自己的事务；无 2PC、与 Moonflux 状态/offset 不合一；事务流水线仍拒绝 Kafka sink）** |

所以「状态一帧自洽」「outbox 有标记」「Kafka 幂等生产」都是有用的局部能力，但都不等于「输出 + 状态 + offset 一起提交」。

## 4. 实现 EOS 需要哪些原语

可以把 EOS 拆成五个互相依赖的部分；缺任何一项，都不能对外宣称 EOS：

### 4.1 幂等生产：producer 身份 + epoch + 每分区 sequence

- 生产者有稳定的 `producer_id`；epoch 用来围栏旧生产者；每个分区每批有一个递增 `sequence`。
- 重试同一个 sequence 时，分区 leader 识别「这是已经写过的批」，返回原 base offset，不追加第二条记录。
- 旧的 epoch 继续写会被拒绝；这样旧实例/僵尸 producer 不能覆盖新实例。
- **只做幂等生产，不宣称事务**：它解决「同一 producer 重试导致重复写入」，不解决输出、状态、offset 的原子性。
- **现状**：C1 主路径已实现（`serve` + SC/数据节点；README 323/324；`e2e-p212`/`p213` 各 3/3）。

### 4.2 事务协调者与提交/中止

- 事务有显式生命周期：begin → 写各分区 → commit / abort。
- **事务标记（commit/abort marker）**写入分区日志；提交标记是可见性点：提交之前，事务内的数据记录都不能被 `read_committed` 读到。
- 协调者要持久记录事务状态，支持超时 abort、协调者重启、换主、重复提交/中止，以及失败路径不复活已中止事务。
- 事务可以跨多个分区；跨分区原子性由协调者 + 每个分区的标记共同实现，而不是靠单机锁。
- **现状（C2 已实现，README 340）**：`serve`/SC 持有协调者，事务状态原子写入 `<data-dir>/transactions.json`（fsync + rename；损坏/未知字段按 `ERR_STORAGE` 拒绝、绝不重置）；`begin`/`add-partitions`/`commit`/`abort`/`status` + 分区 `marker`/`log-state` 共 7 条协议命令；**决定先持久化、再写零记录 commit/abort marker**（marker 不消耗偏移、不是用户记录）；无后台超时定时器（下一条协调者命令/STATUS 观察并持久化 timeout abort）；producer epoch 由 `producers.json` 围栏，新 epoch 不能接管旧 epoch 的事务。**C2 只是写入侧原语**：不提供 `read_committed`/LSO 读过滤（C3）、不把 offset/状态/输出放进同一事务（C4）、不做多 sink/DAG 原子（C5）；无 leader epoch、无 SC-HA leader-move 专项门禁。**marker 复制（2027-01-02 补口，commit `882c245`）**：零记录 marker 原先不随按偏移复制到达 follower（C3 的 RF=2 换主门禁暴露）；现经 `read_replication_window`/`append_replicated_window` 由 follower-pull 复制、`tail_anchor` 跳过零记录帧、follower 按 `frames.length() > 0` 在 LEO 接受 marker-only 窗口；旧对端需升级（旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker）；**提升期补完**：换主后未到达新 leader 的 marker 由生产者重发 `CMD_TXN_MARKER` 幂等补完（提升本身不自动补拉）。

### 4.3 read_committed / LSO（读侧可见性）

- 只有 `read_committed` 消费者能保证不读未提交/已中止记录；旧的 `Uncommitted`/`Committed(HW)` 读模式必须保持原语义，不能静默改变旧读者。
- **LSO（Last Stable Offset）**是可见性上界：一般取「最早未决事务的起始偏移」；没有未决事务时为 LEO（具体口径由 C0 定义）。`read_committed` 只返回 LSO 以下已提交的记录，并跳过已中止事务的记录。
- 标记、事务元数据本身不是用户记录；消费者不能把它们当数据读走。**C2 已保证** marker 永不出现在用户记录里，并提供 `CMD_TXN_LOG_STATE` 只读视图（`leo`/`lso`/`markers`/`open`；LSO 纯帧推导、重启可恢复）。**C3 已实现 opt-in 可见性**（README 341）：`CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）、`consume --read-committed` 与状态重放只返回 `< LSO` 的非事务记录与已提交事务记录，跳过 open/aborted 与 `>= LSO` 的记录（marker 不是 entry；`scan_end` 跨 hidden 前进）；旧未提交读与 `--committed`（HW 上界）保持不变，仍暴露 open/committed/aborted 事务数据（旧二进制亦然）；retention/compaction floor 在 LSO 之前被降到 LSO（状态不可读 fail-closed 到 0）。**无 marker 索引**（每次 read_committed fetch 扫描日志求事务状态，无性能声明）；pipeline/FlowSpec/MCP/编辑器不 opt-in，组 offset 仍至少一次（C4）。**可见性依赖 marker 在换主后仍在日志里**：p229 为 RF=1、不证明 marker 复制；p230 第 4 段（RF=2）验证 marker 复制与提升期 `CMD_TXN_MARKER` 补完（见 §4.2 补口）。
- 状态主题也要遵守事务可见性：**宿主重放状态时不能读到未提交/已中止的状态**，否则会把回滚掉的状态算进来。**C3 已让状态重放读取已提交视图**（本地 `StateContext::open` 与远程 `replay_state_partition`；open/aborted 事务状态记录不加载；`state migrate --dry-run` 证明 open 时 1 → commit 后 2 → aborted 后 2 个算子 key）；但**状态写、offset 与输出仍不在同一事务**（C4），读侧可见性不等于状态写事务化。

### 4.4 输出 + 状态 + 进度同一事务边界

一条输入批次的三个副作用必须同生同死：

```text
begin T
  ├─ 输出记录写 sink topic（带 T 的事务身份）
  ├─ 状态记录写 state topic（带 T 的事务身份）
  └─ 消费 offset / 进度标记写入同一事务
commit T   ← 可见性点：以上三者一起可见
```

崩溃在 commit 之前：三者都不可见，按已提交的 offset 重放；崩溃在 commit 之后：三者都可见，offset 已前进，不会重做这一批。这样才同时消除「sink 重复」「状态重复折算」「offset 越过未提交输出」三类问题。

**现状（C4 已实现，README 342；C5a 同一闭包扩展，README 343）**：opt-in `delivery.transactional: true` 的窄闭包按上图执行一批一事务——协调者 `begin(owner=pipeline:<name>)` → `AddPartitions` → 输出与状态（topic 源另含进度键）→ `commit`（group 源携带 group/member/generation + offsets，先做 group fence）→ commit markers；输出/状态/进度/offset 在 commit marker 处一起对 `read_committed` 可见。C5a 起同一事务可包含多个内部 topic sink（线性 fan-out 或单 lane 事务图的分支/合并输出；只有非空 sink 是参与者，每个 sink 独立生产者序号槽），参与者按声明序写 commit markers，新增 `after-first-output`/`after-first-marker` 故障点。p231/p232 覆盖本地崩溃矩阵（after-output/after-first-output/after-state/before-commit/after-first-marker 重放一次、after-commit 只补 markers、after-markers no-op）与集群 RF=2 group 源/有状态 DAG/SC 重启+换主恢复（p232 含四次换主与 offset 2→3）；**C5a 是同一 opt-in 窄闭环内的内部多 sink + 单 lane 事务图原子性，不是通用 EOS**；**C5b（README 344）只落 connector 级 Kafka 事务 producer + read_committed Fetch（`e2e-p233` 6 passes；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）**；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 与通用 EOS 未做。

### 4.5 恢复与围栏

- producer/事务状态必须持久化、可恢复，并能在 leader 切换/截断后保持一致。
- 旧 leader 或旧 producer 不能提交一个已被新 leader 视为中止/过时的事务。
- 当前 Moonflux 没有 leader epoch，只有本地租约自围栏；事务路径可能需要更强的 fencing token。**这是 C0 必须回答的开放问题**：若需要，另立 leader epoch/fencing 项目，不在事务补丁里偷偷加半套。
- **现状（C4 已实现）**：启动时按 owner 列事务——committed/aborted 幂等补 markers、open 用旧 producer 身份 abort + abort markers；group fence 在协调者宿主持久提交前检查，失败 `ERR_GROUP=8`；p231 ⑤ 覆盖 SC 重启 + 换主后的 marker 补完与 open txn abort。无 leader epoch（旧 leader 仍靠既有租约自围栏）；截断后的未决事务处置、SC-HA leader-move/旧协调者接管专项与每写入点崩溃矩阵仍未覆盖。

## 5. 选定的「窄闭环 A」具体是什么

已拍板的首期范围：

> `group/topic 源 → 有/无状态算子 → 单个内部 topic sink`；消费 offset + 状态 + 输出同一事务；先单状态分片/单分区；其余组合按名拒绝。**（C4 已按此窄闭环落地；C5a 把 opt-in 闭包扩到 1..N 内部 topic sink 与单 lane 事务图，见 §5.4。）**

### 5.1 允许什么

| 维度 | 首期允许 | 说明 |
| :--- | :--- | :--- |
| 源 | Moonflux 内部 `group` 或 `topic` 源 | 不使用 Kafka 源（其 offset 在 Kafka broker），不含 MQTT/HTTP 等外部源 |
| 变换 | 无状态/有状态算子 | 状态写 `spec.state.topic`；不包含外部 callout 副作用（见 §6） |
| 状态 | 单状态分片/单分区 | 多分区远程 state 的每 shard 独立追加不是跨分区事务，先按名拒绝 |
| 汇 | **内部 topic sink（C4：恰好 1 个；C5a：1..N 个）** | 不含 file/stdout/HTTP/MQTT/WS/Kafka sink；**C5a 起线性 1..N 内部 topic sink 与单 lane 事务图（merge 仅 union/keyed）在 opt-in 窄闭环内；外部 sink、持久 barrier、DLQ 仍拒** |
| 进度 | 消费 offset / topic 源 `--resume` 进度 | **C4 采用 T1**：事务组 offset 权威在协调者已提交事务记录（`groups.json` 只留成员/世代，`committed: []`）；topic 源进度是同一事务里的 `__moonflux_progress__` 状态键；非事务组仍用 `groups.json` |
| 读侧 | 支持 `read_committed` 的消费者（C3 已实现 `consume --read-committed`）；状态重放走已提交视图 | 默认读模式不变；消费者必须 opt-in；**C4 事务流水线内部以自己的窄闭环使用 `read_committed`**；非事务 pipeline/FlowSpec/MCP/编辑器未 opt-in |
| 开启方式 | opt-in 的 `delivery.transactional: true`（C4 已定稿） | 默认至少一次不变；不支持的拓扑/源/汇/配置在解析期（`[unsupported-transactional]`）或启动时按名拒绝；仅 CLI `pipeline run`（本地或 `--control`+`--cluster-data`），SC 调度/runner 托管执行 fail-closed 不支持 |

### 5.2 首期会解决什么

以一个「按客户计数、写内部结果 topic」的管道为例：

- 输入一批 `o1, o2`，状态是每客户计数；当前路径写结果、写状态、提交 offset 是分开的。
- 在窄闭环 EOS 下：begin T → 写结果记录（T）→ 写状态（T）→ 写 offset/进度（T）→ commit T。
- 崩溃在 commit 前：结果和状态都不可见，offset 未前进；重启重放，最终只出现一份。
- 崩溃在 commit 后：结果、状态、offset 一起可见；重启从新 offset 继续，不重做。
- 重试写结果：producer sequence 去重；读侧 `read_committed` 只在提交后读到一份。
- 中止事务：结果和状态被过滤/不可见；不会出现「结果写了但状态没写」的半批。

**收益**：在这个窄范围内，可对外承诺「每条输入对结果 topic 与状态主题的可见效果一次」；这是后续多 sink、DAG 跨分支原子提交的基础。**C4 已按此实现**（`delivery.transactional: true` opt-in 窄闭包，README 342；见 §7 与 [`eos-c0-design.md`](eos-c0-design.md) §6）：p231 的本地崩溃矩阵与集群 group 源证明上述可见性/重放口径。**C5a 已把多内部 topic sink 与单 lane 事务图的分支/合并原子纳入同一 opt-in 闭包（README 343；`e2e-p232` 14 passes；`dag_atomicity=supported` 仅该闭包）**。**注意：C5b 的 Kafka 事务是 Kafka connector 自己的事务（connector 级、无 2PC），不并入这个 Moonflux 内部事务闭环；`?isolation=read_committed` 只改 broker 返回，`?group=` OffsetCommit 仍独立且至少一次**。

### 5.3 首期不解决什么

| 范围 | 为什么不在首期 | 后续怎么做 |
| :--- | :--- | :--- |
| Kafka 源/汇的端到端 EOS | Kafka 源 offset 在 broker；Kafka 汇是 Kafka 事务域，和 Moonflux 状态/offset 是两套事务；要联合承诺需要 2PC 或分别限定边界 | **C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（README 344；真实 fixture broker + kafka-python 解码外锚 + p233 6 passes），但仍是 Kafka 自己的事务、无 2PC、与 Moonflux 状态/offset 不原子；跨系统端到端 EOS 仍需 2PC 或分别限定（未做）；TxnOffsetCommit 未做；事务流水线仍拒绝 Kafka sink** |
| HTTP/MQTT/WS/file/stdout/DB sink | 外部副作用不能随 Moonflux 事务回滚；DB 目前只有 REST/PostgREST 读取桥接，不是原生事务连接器 | outbox + 接收端幂等键/唯一约束；只能承诺 effectively-once；DB/HTTP 不宣称内部 EOS |
| 多 sink / DAG 多分支原子 | 需要把多个内部 sink/分支写纳入同一事务，且需要 DAG 运行时 | **C5a 已落地（README 343）：内部 1..N topic sink 与单 lane 事务图（union/keyed merge）在 opt-in 窄闭环内同事务；持久 barrier/DLQ/并行 lane/外部 sink 与跨 lane/stage 原子仍不做** |
| 多状态分片 / 多分区 state | 现有远程 state 各 shard 独立追加；跨分区事务需协调者与标记覆盖所有 shard | C5b 之后；C4/C5a 解析期/启动期按名拒绝（多分区 source/sink/state 均拒）；C5b 的 Kafka 事务也仅单分区、每次 flush 一个事务 |
| DLQ、callout 等额外副作用 | 它们是额外写入/外部 I/O，不能默认算进首期事务 | C4 解析期按 `[unsupported-transactional]` 按名拒绝（含 outbox/watermark/join/as-of/额外 sources/cursors）；外部接收端只能幂等 |
| 不读 `read_committed` 的消费者 | 旧读模式按原语义允许读到未提交内容；不改变旧读者 | 消费者自行 opt-in；文档写清 |
| 任意非确定性外部副作用 | 回滚不能撤销已经发出的 HTTP/DB 写；纯计算重放可接受 | 接收端幂等/事务；不靠内部事务 |

## 6. 为什么「窄闭环」仍然不是小工程

窄闭环解决的是范围，不是难度。C0 仍需回答：

1. **偏移存哪、谁协调**：内部组 offset 现在在 `groups.json`；topic 源用 `--resume` 标记；Kafka 源在 broker。事务要求 offset 与输出/状态一起提交，通常要挪进事务协调者/内部日志，或定义协调协议。
2. **producer 与事务状态持久化**：producer_id/epoch/sequence、未决事务、提交/中止状态都要在重启、换主、截断后恢复；去重窗口与 retention/compaction 的关系要定义。
3. **协调者位置**：SC 的组协调是共享目录租约式 HA，不是共识；事务协调者放 SC、分区 leader 还是内部日志？换主后如何围栏旧协调者？
4. **读侧**：LSO 与现有 HW/LEO 的 `Uncommitted`/`Committed` 读模式如何并存；状态重放是否要 read_committed；标记/事务元数据不能泄给用户。
5. **围栏**：旧 leader、旧 producer、截断后的未决事务如何保证不复活；是否需要 leader epoch/fencing token。
6. **DAG 与多 sink 的接口**：首期只一个 sink；后续多 sink/DAG 的原子性必须复用同一协调者，不然会出现两套事务语义。**C5a 已按此复用同一协调者落地（README 343）：1..N 内部 topic sink 与单 lane 事务图共用一批一事务、一个提交决定与同一套 markers。**
7. **性能与资源**：每个批/事务的额外持久化、marker、协调 RPC、去重状态和读侧过滤；不能用墙钟通过/失败做门禁。

这也解释了为什么计划把 EOS 拆成 C0（设计）→ C1（幂等生产）→ C2（协调者/标记）→ C3（read_committed）→ C4（事务化流水线）→ C5（多 sink/Kafka/外部）。**C1/C2/C3 已落地（内部原语；C3 是读侧可见性原语），C4 已落地为 opt-in 窄闭环（首个可对外说明的端到端 EOS，仅声明范围）；C5a 已把同一闭包扩到 1..N 内部 topic sink 与单 lane 事务图（README 343）；C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（README 344；无 2PC、事务流水线仍拒绝 Kafka sink）；通用 EOS 与 C5b 之后的 TxnOffsetCommit/外部 sink 原子性/多分区/并行 lane/leader epoch 未做。**

## 7. 对用户和 `pipeline plan` 的影响

- **默认不变**：不开启事务的管道仍是至少一次；`outbox` 仍按原语义工作；旧读模式仍是旧语义。
- **声明分层**：默认（未开 `delivery.transactional`）`pipeline plan` 继续写 `exactly_once=unsupported; transactions=unsupported`；被接受的 opt-in 事务 spec（仅窄闭包）打印 `delivery=transactional; exactly_once=supported; transactions=supported` + `transactional: opt-in; ...` detail 行；不支持的形态在解析期按 `[unsupported-transactional]` 按名拒绝，不能悄悄退回至少一次。
- **用户要做什么**：选择 opt-in 的事务模式；消费者如需要「不读未提交」要使用 `read_committed`（C3 起 `consume --read-committed` 可用；注意 `--committed` 是 HW 上界、不是事务可见性）；不要把外部 HTTP/DB 的恰好一次写进承诺。
- **C2/C3/C4/C5a 的现状**：事务协议与探针（`scripts/txn_probe.py`）已可用，`serve`/SC 的 `transactions.json` 是协调者真相、分区日志是数据/marker 真相；C3 起 `consume --read-committed` 与两条 opt-in fetch 命令交付读可见性、状态重放走已提交视图、retention/compaction floor 尊重 LSO；**C4 起 `delivery.transactional: true`（opt-in 窄闭包）把输出/状态/进度/offset 放进同一事务，T1 offset 在协调者（`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、caps=15）**；**C5a 起同一 opt-in 闭包接受 1..N 内部 topic sink 与单 lane `spec.graph` 事务图（`dag_atomicity=supported` 仅该闭包；只有非空 sink 是参与者；`e2e-p232` 14 passes）**；**C5b 起（README 344）Kafka connector 支持 `?transactional=true&transactional_id=ID`（每次 flush 一个 Kafka 事务）与 source `?isolation=read_committed`；这是 Kafka 自己的事务边界（connector 级），无 2PC、不是与 Moonflux 状态/offset 的原子合体；`delivery.transactional: true` 闭包仍拒绝 Kafka sink；`?group=` 源 OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）**；但**非事务 pipeline/FlowSpec/MCP/编辑器不 opt-in**，默认 `pipeline plan`/默认图仍 `exactly_once=unsupported; transactions=unsupported`/`dag_atomicity=unsupported`；旧读路径不因事务存在而改变，非事务组 offset 仍至少一次；**运行路径仅 CLI `pipeline run`（本地或 `--control`+`--cluster-data`），SC 调度/runner 托管执行 fail-closed 不支持**。
- **DAG 的关系**：单任务分支图可以先以至少一次交付；**跨分支/多 sink 原子提交由 C5a 在 opt-in 窄闭环内落地（README 343：单 lane 事务图 + 1..N 内部 topic sink，union/keyed merge；持久 barrier/DLQ/并行 lane 仍拒）**；默认（非事务）图仍 `dag_atomicity=unsupported`，不能靠 DAG 层伪造通用原子性。

## 8. 术语表

- **EOS（Exactly-Once Semantics）**：在声明范围内，最终可见效果与每条输入恰好处理一次相同。
- **effectively-once**：允许物理重复，靠接收端幂等/去重达到效果上的一次；不等于内部 EOS。
- **幂等生产**：同一 producer + sequence 的重试不产生第二条记录；由 broker/分区去重。
- **producer_id / epoch / sequence**：生产者身份、围栏代次、每分区单调序号。
- **事务协调者**：记录事务状态、驱动 commit/abort、恢复未决事务的角色。
- **事务标记**：写入分区的 commit/abort 控制记录；提交标记是可见性点。
- **LSO（Last Stable Offset）**：`read_committed` 的可见性上界；未决事务会阻挡它。
- **read_committed**：只读已提交记录、过滤未提交/已中止事务的读模式。
- **2PC**：跨两套事务系统的两阶段提交；Moonflux 与 Kafka 事务联合时需要单独设计。**C5b 已明确不做 2PC：Kafka connector 的 Kafka 事务与 Moonflux 内部事务是两个独立边界，不共享提交点。**
- **原子提交**：多个写入要么全部可见、要么全部不可见；EOS 的写侧核心。

---

**一句话总结**：EOS 不是「多发几次不会重复」的单点技巧，而是「幂等生产 + 事务原子提交 + 读已提交 + 进度/状态/输出同一事务 + 故障恢复围栏」的组合。你选定的窄闭环先把这条组合在一个可控的内部源/状态/单 sink 范围内做成可证伪的事实；Kafka 源/汇和外部副作用另按各自边界处理，不能混为同一个「恰好一次」承诺。
