# 架构级语义：恰好一次/事务、leader epoch 与通用 DAG

> 定位：记录恰好一次/事务、leader epoch 两项**尚未实现**的架构级语义，以及 B1–B4 已落地的通用静态 DAG（非原子范围）、后续收口、集群侧 plan/diff、MCP graph、keyed/barrier merge、列式图执行、分区/并行图执行、分布式 stage、FlowSpec E2/单任务 DAG、编辑器 graph 渲染与内部 EOS C1/C2/C3/C4 原语的当前边界、剩余差距与重审条件（README 决策 260、325–342）。
> 规约依据：[`AGENTS.md`](../AGENTS.md) 的 P3/P9/P13/P19 纪律、README 决策 18/32/78/162/166/167/325–338。
> 边界：当前投递语义是**至少一次**，数据面**没有 leader epoch**；线性 pipeline 是**线性链 + sink fanout**，opt-in `spec.graph` 提供通用静态无环图（条件路由、union 汇合、逐分支状态/outbox，**跨分支/多 sink 不原子**）；FlowSpec 多规则带顶层 `dag` 时编译为**一个** `spec.graph` 任务，走同一图运行时与同一非原子边界（无 `dag` 时仍是任务间 topic 接力）。编辑器按内核 view 模型只读渲染 PipelineSpec 线性与 `spec.graph` 文档（load-spec，render-only；无图编辑/布局引擎，不渲染/编译 FlowSpec DSL）。C1 幂等生产、C2 事务协调者/分区标记/LSO 视图、C3 `read_committed`/LSO 读可见性、**C4 opt-in 事务化流水线窄闭环**（`delivery.transactional: true`；topic/group 源 → 行式 transforms → 单/多内部 topic sink + 可选单分区 state；README 342）与 **C5a 同一 opt-in 闭包扩展**（1..N 内部 topic sink + 单 lane `spec.graph` 事务图，`dag_atomicity=supported` 仅该闭包；README 343）已落地；**默认路径仍至少一次**（默认 `pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`，默认图仍 `dag_atomicity=unsupported`），旧未提交读与 `--committed`（HW 上界）仍暴露 open/committed/aborted 事务数据；C5b Kafka 事务 API/外部 sink/多分区/并行 lane/leader epoch 与通用 EOS 未实现；**C4/C5a 只在 CLI `pipeline run`（本地或 `--control`+`--cluster-data`），SC 调度/runner 托管执行 fail-closed 不支持**。本文记录现状与未实现项的开工条件；未实现能力必须先有独立决策、协议/编译/运行期设计与可证伪门禁。

## 0. 本轮结论

| 能力 | 当前语义 | 本轮交付 | 明确未实现 |
| :--- | :--- | :--- | :--- |
| 恰好一次 / 事务 | 默认仍至少一次、投递无缺口；**C1 幂等生产 + C2 事务协调者/标记/LSO 视图 + C3 `read_committed`/LSO 读可见性 + C4 opt-in 事务化流水线窄闭环 + C5a 内部多 sink + 单 lane 事务图（`delivery.transactional: true`；`dag_atomicity=supported` 仅该闭包）已落地**；C4/C5a 只覆盖 opt-in 窄闭环：topic/group 源 → 行式 transforms → 1 个或 1..N 内部 topic sink + 可选单分区 state（C5a 另接受单 lane `spec.graph`：union/keyed merge、无 DLQ/持久 barrier/多 lane/外部 sink 节点），默认路径与旧读不变 | C1（README 323/324；MFB v2 + 能力协商 + producer 去重/epoch 围栏）、C2（README 340；`CMD_TXN_*` 7 条、`transactions.json`、零记录 commit/abort marker、`LSO=min(open 首偏移, LEO)` 视图；`e2e-p229` 5 passes；marker 复制补口 `882c245`）、C3（README 341；`CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）、`HELLO_CAP_READ_COMMITTED`（caps=7）、`consume --read-committed`、`read_committed_bounded`、状态重放已提交视图、retention/compaction floor 降到 LSO；`e2e-p230` 6 passes）、C4（README 342；`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、`HELLO_CAP_TXN_PIPELINE=8`、caps=15；T1 offset 在协调者；`e2e-p231` 13 passes；`p172` 5 passes；默认 semantics 行不变）、C5a（README 343；1..N 内部 topic sink + 单 lane `spec.graph` 事务图（union/keyed merge）；`e2e-p232` 14 passes；`dag_atomicity=supported` 仅该闭包；`MOONFLUX_TXN_FAULT` 新增 `after-first-output`/`after-first-marker`）；默认 `pipeline plan`/默认图仍声明 `exactly_once=unsupported`/`transactions=unsupported`/`dag_atomicity=unsupported`；p172 钉住默认声明（C4 起 `delivery.transactional` 不再是 unknown-field，不支持形态按 `[unsupported-transactional]` 拒绝） | C5b：Kafka 事务 API/外部 sink EOS、外部副作用事务（outbox+幂等）、跨系统 2PC、多分区/多 state 分片事务、并行/分布式图 lane；无 leader epoch；SC 调度/runner 托管执行 transactional spec（fail-closed 不支持） |
| leader epoch | 数据面无 epoch；新 leader 的 LEO 是截断唯一权威 | 声明 `leader_epoch=absent`；p172 钉住并拒绝 `leader_epoch` 字段；文档列出门禁形态 | epoch 元数据/线协议/选举递增/截断比较/跨版本兼容 |
| 通用 DAG / 分支 | 线性链 + sink fanout；B1–B4 起 opt-in `spec.graph` 支持通用静态无环图（条件路由、union/keyed/barrier merge 汇合、逐分支状态/outbox；非原子）；W2 起可选 key 分区 lane（`partitions`/`partition_by`；独立状态命名空间；行式执行）；W2 起线性 pipeline 可拆成多个 stage 任务经内部 topic 跨 worker 执行（`pipeline stages`；local/cluster 数据面）；W3 起 FlowSpec 多规则/多结果带顶层 `dag` 时编译为一个 `<flow-id>` `spec.graph` 任务（规则链/边条件/union 合流/分支/结果 sink；无 `dag` 多规则仍是任务级 topic 接力）；W3 item 9 起编辑器可 load-spec 只读渲染 PipelineSpec 线性与 `spec.graph` 文档（render-only；view 模型加法 `edge_routing`） | 线性声明旧行；默认 graph 声明 `topology=general-dag; branching=edge-routing; general_dag=supported; dag_atomicity=unsupported`；**C5a 起 opt-in 事务图（`delivery.transactional: true` + `spec.graph`）声明 `dag_atomicity=supported`（仅该闭包；默认图仍 `unsupported`）**；p172 钉住两条，p214–p228 为功能门禁（p227 FlowSpec E2/单任务 DAG，p228 编辑器 graph 渲染 3 passes）；FlowSpec `dag` 不新增语义 token | 默认/非事务路径的跨分支/多 sink 原子提交（C5a 已把内部多 sink + 单 lane 事务图纳入 opt-in 闭包）、通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、图 DAG 的跨 stage 分布、SC task-set 调度 stage 任务、单进程内物理并行（分区 lane 与线性分布式 stage 已落，见 README 336/337） |

**为什么本轮不直接实现**：三者各自都不是 connector 参数，而是需要跨协议、编译器和运行期同时成立的新语义；任何一个的半成品都会比明确的“不支持”更难识别。先把现状变成可执行契约，再分别立项，避免用配置字段冒充能力。

## 1. 当前语义的证据

### 1.1 投递：至少一次

- 批处理顺序是 `transform → DLQ append（若有）→ 正常 sink flush → 状态提交`。处理后的状态与 sink 的提交不是同一个原子提交；崩溃窗口可能重放，因此口径是至少一次（[`streaming-orchestration-plan.md`](streaming-orchestration-plan.md) §事务顺序）。
- 默认（非事务）路径下多 sink 是 fanout，不是多分支事务。每个 sink 有独立重试状态，进程内重试只重打失败 sink（决策 162）；**sink 已成功、状态/outbox 尚未提交**时崩溃仍会重放。（**C5a 起 opt-in `delivery.transactional: true` 的 1..N 内部 topic sink 与单 lane 事务图在窄闭包内进同一事务，见 §2/README 343；默认路径不变。**）
- 可选 `delivery.outbox` 需要 `spec.state.topic`：它把每个 sink 的批交付进度放进状态主题，并给接收端一个稳定幂等键。这改善崩溃后的续传与去重条件，但**要求接收端幂等**；它不是事务，也不把外部副作用、状态主题与消费偏移变成一个提交（决策 166）。
- MQTT/WS 等外部源在交给 pipeline 前可能已经应答；Kafka 生产者当前 `producer_id = -1`，没有幂等序号或事务；消费组在失去分配或重新平衡时允许重放（README 决策 254–258、Kafka 消费组边界）。
- topic 接力（一个 task 写结果主题，另一个 task 读）在边界上仍是至少一次；重复出现在第二个 task 的输入侧，不会因为“结果写成主题”自动消失。
- **C1/C2/C3/C4 原语不改变默认投递口径**：幂等生产只抑制同一 producer 的重试重复追加；C2 的协调者/marker/LSO 视图是写入侧原语；C3 是 opt-in 读侧可见性——只有新命令/`consume --read-committed`/状态重放读已提交视图，**旧未提交读与 `--committed`（HW 上界，含旧二进制）仍能读到 open/committed/aborted 事务的数据（aborted 数据仍可读）**，marker 不作为用户记录出现；非事务 `pipeline run`/spec 仍无事务 opt-in（`delivery.transactional` 是 C4 的 opt-in 窄闭环，不再按 unknown-field 拒绝），非事务 pipeline/FlowSpec/MCP/编辑器不 opt-in `read_committed`；非事务组 offset 仍至少一次。**C2 marker 复制补口（commit `882c245`）**：C3 的 RF=2 换主门禁暴露零记录 marker 未复制（p229 为 RF=1，不证明）；现经 `read_replication_window`/`append_replicated_window` 由 follower-pull 复制、`tail_anchor` 跳过零记录帧、follower 在 LEO 接受 marker-only 窗口；旧对端需升级；提升期未到达新 leader 的 marker 由重发 `CMD_TXN_MARKER` 幂等补完（提升本身不自动补拉）；p230 第 4 段（RF=2）覆盖 marker 复制与提升期补完。**C4 事务化流水线窄闭环（README 342）**：`delivery.transactional: true` opt-in——topic/group 源 → 行式 transforms → 单个内部 topic sink + 可选单分区 state；一批一事务（output/state/progress/offsets 在 commit marker 处对 `read_committed` 可见；提交前失败 abort 并恢复内存 state 快照；提交后失败绝不 abort）；启动恢复列 owner 事务（committed/aborted 补 markers、open abort）；group fence `ERR_GROUP=8`；`MOONFLUX_TXN_FAULT` 测试钩子；不支持形态解析期 `[unsupported-transactional]` 按名拒绝；**不是通用 EOS**（仅 opt-in 窄闭环、行式引擎、单分区、无多 sink/Kafka/外部 sink、无 leader epoch（**C5a 补注：内部 1..N topic sink 与单 lane 事务图已由 README 343 落地，见下文**）；C4 运行路径仅 CLI `pipeline run` 本地或 `--control`+`--cluster-data`，SC 调度/runner 托管执行 fail-closed 不支持；FlowSpec/编辑器不表达/渲染 `delivery.transactional`）。**C5a 多内部 topic sink + 单 lane 事务图（README 343）**：`delivery.transactional: true` 接受 1..N 个内部 topic sink（`sink`/`sinks`，彼此与 source/state 不同；外部/file/stdout/MQTT/WS/Kafka/result sink 与重复 sink 按名拒绝），并接受单 lane `spec.graph`（`graph.partitions` 必须为 1、`partition_by` 拒绝；`edge_routing` first-match/all；merge 仅 union/keyed，持久 barrier 拒绝；`on_no_match=dead_letter` 拒绝；外部 sink 节点/join-as-of/callout/watermark/outbox/额外 sources/cursors 仍拒）；事务图声明 `dag_atomicity=supported`（仅该闭包；默认图仍 `unsupported`）；一批一事务仍是“每个参与者在自己 commit marker 处暴露、恢复幂等补完缺失 markers”，不是瞬时跨分区快照；只有非空 sink 是参与者（按 `spec.sinks` 声明序 + state）；`MOONFLUX_TXN_FAULT` 新增 `after-first-output`/`after-first-marker`；**C5a 不是通用 EOS**（仍是 opt-in 窄闭环、行式引擎、单分区、无 C5b 的 Kafka 事务 API/外部 sink/多分区/并行 lane/leader epoch；运行路径仍只有 CLI `pipeline run`，SC 调度/runner 托管执行 fail-closed 不支持；MCP 图 JSON 事务化但仍无事务 runner/`read_committed` 读面；FlowSpec/编辑器不表达/渲染 `delivery.transactional`）；`e2e-p232` 14 passes。默认 `pipeline plan`/默认图/`p172` 仍声明 `exactly_once=unsupported; transactions=unsupported`（C4/C5a opt-in 事务 spec 打印 supported；默认图仍 `dag_atomicity=unsupported`）；`p172` 5 passes。

### 1.2 leader epoch：刻意缺席

- P3 数据面没有 leader epoch。分歧回归按**新 leader 的 LEO 唯一权威**截断到帧边界，并报告丢弃量（README 决策 18；[`architecture.md`](architecture.md) §6）。
- 决策 167 的 leader 租约自围栏是**角色围栏**：有控制面的节点租约到期后，`require_leader` 拒绝写入并在本地自降。它让过期 leader 不能继续写，但**不携带 epoch、不改变截断语义**，也不能用来比较“这条记录由哪一任 leader 写入”。
- 当前复制、ACK、水位、截断和选举没有 epoch 字段；因此不能假设存在“旧 epoch 记录拒绝”“按 epoch 找共同前缀”或“客户端感知 epoch 变化”。这些都需要新的协议与持久状态，不是加一个校验。

### 1.3 拓扑：线性链加 sink fanout 与 opt-in 图

线性 `PipelineSpec` 的形状是：

```text
主 source + 具名附加 sources（仅供 join）
        ↓
ordered transforms（线性链）
        ↓
      topic
        ↓
sinks（1..N，同一批输出的 fanout）
```

- 具名附加源是 join 的右输入（决策 144 等），不会形成任意二叉树；主 source 仍是左/流式输入。
- 多个 sink 接收同一份变换输出，重试状态按 sink 隔离；线性形状没有“每条记录按条件去不同变换链/汇”的路由节点。
- 条件路由与汇合由 opt-in `spec.graph` 表达（B1–B4 及收口，README 325–334）：`$source` + `transform`/`merge(union|keyed|barrier)`/`sink` 节点与有向边，`edge_routing=first-match|all`；旧线性 spec 由 `graph_from_legacy` 编成同一 IR，线性路径字节不变（[`dag-b1-design.md`](dag-b1-design.md)、[`dag-b2-runtime.md`](dag-b2-runtime.md)）。
- 图内每个 transform 节点有独立 state scope `{state_scope}/dag/{node_id}`，每个 sink 有独立进度/outbox；`merge` 的 `keyed`/`barrier` 模式已实现（README 334：keyed 无状态按 key 分组；barrier 每 key 等齐所有入边后整组释放，需 state 主题并把轮次持久化跨运行，EOF 未完成保留并报 pending），**通用 keyed/barrier join 未实现**；默认（非事务）路径跨分支/多 sink **不原子**（`dag_atomicity=unsupported`）；**C5a 起 opt-in 事务图在同一窄闭包内以单 lane 图运行时 + 内部 topic sink 把非空 sink/state/progress 放进同一事务，`dag_atomicity=supported`（仅该闭包；默认图仍 `unsupported`；持久 barrier/DLQ/外部 sink 节点/多 lane 拒绝）**。
- 分区/并行图执行已实现（README 336）：`spec.graph.partitions`（1..16）与可选 `partition_by` 把记录按 key（或 mbel 表达式的 JSON 文本）FNV-1a 分派到 N 个独立 lane；每 lane 有独立编译实例、`{state_scope}/part/{p}/dag/{node}` 状态/barrier 命名空间与 join/as-of 右源子集；输出按 lane 顺序拼接、计数/`node_ms` 聚合；分区图只在行式引擎（auto 回退、columnar 按名拒绝）。本切片按 lane 顺序单进程调度，**不启用物理并发**；跨 lane 不原子，改变分区配置不迁移旧状态。
- 分布式 stage 已实现（README 337，线性 pipeline）：`pipeline stages -f <spec> --stages N [--targets a,b] [--data-plane local|cluster] [--format plan|set]` 把线性 transforms 连续切片成 N 个普通 stage 任务（`<name>-stage-<i>`），中间以内部 topic 继电；每 stage 派生 state topic；local 模式在共享 data dir 用 `runner --worker` 分进程运行；cluster 模式要求 topic 源 + topic 汇 + 每 stage 一个 target，stage 1+ 用 consumer group source（提交 offset 续读），worker 以 `runner --cluster-data` 读本地 task set 并把数据/topic/state/group 放集群。**cluster stage 不发布到 SC task set**（数据节点会采纳已发布 chain 在 fetch 时施加读路径变换，与 stage 自身 chain 冲突）；因此是静态 target 本地放置，SC 只做 topic/state/group/run 协调。图的跨 stage 分布/SC 调度/跨 stage 原子未做；stage 边界至少一次，stage 0 topic source 无提交 offset，local 中间 topic 无提交 offset。
- 图引擎选择：行式图运行时是语义权威；`--engine auto` 默认先尝试列式图子集（README 335），子集外/运行期拒绝时在暂存状态前整批回退行式，`--engine columnar` 按名拒绝子集外图形；分区图直接走行式。
- FlowSpec 单任务 DAG（W3，README 338）：多规则/多结果 FlowSpec 带顶层 `dag` 时编译为**一个** `<flow-id>` 任务，运行时文档即 `spec.graph`（`edge_routing`、`on_no_match`、规则链 `when`→`std.keyfield`→规则算子→post、结果 sink 自动生成；多入 = union 合流、多出 = 分支、边 `when` 条件路由；`on_no_match=dead_letter` 需顶层 `dead_letter.topic`；单主源；`result_bus`+`dag`/`steps`+`dag` 拒绝）。状态在 `{state_scope}/dag/{node_id}`、state topic 用 `execution.state.topic` 本体（不派生 `-r<i>`）；行式图运行时（auto 回退、columnar 按名拒绝）；仍至少一次、跨分支不原子。**无 `dag` 的多规则 FlowSpec** 仍是每规则一个 compute task、经结果 topic 接力（任务边界就是至少一次边界）。这是 DSL 编译到既有图 IR，不是第二套图语义。
- 多步流程可以用两个 task 通过 topic 串联（无 `dag` 的 FlowSpec 多规则/多结果也编译成任务与结果主题），但那是**任务间接力**，不是单个 task 内的通用 DAG；任务边界就是至少一次边界。
- `pipeline view` 对线性 spec 输出旧拓扑视图；对 graph 输出 `topology:"general-dag"` 的节点/边视图（merge 节点、route 边带 `when`）；两者都由编译结果派生，没有第二套图语义。

## 2. 恰好一次 / 事务

### 2.1 要成为“恰好一次”，必须同时具备什么

| 原语 | 作用 | 当前状态 |
| :--- | :--- | :--- |
| 生产者的稳定身份 + 单调序号（`producer_id` + `producer_epoch`，每分区序号） | broker 识别重试与旧生产者，去重重复批 | **C1 已实现**：MFB v2 显式批（`producer_id`/`producer_epoch`/`base_sequence`）、`producers.json` 原子发身份、每分区 5 批去重窗口、旧 epoch 立即围栏、从 v2 帧恢复（README 323/324；`e2e-p212`/`p213` 各 3/3）；Kafka 客户端仍 `producer_id=-1`（另有 opt-in Kafka 幂等 producer） |
| 事务开始/提交/中止与事务协调状态 | 让跨分区结果要么全可见、要么全不可见；旧 epoch 被围栏 | **C2 已实现（写入侧原语）**：serve/SC 协调者 + `<data-dir>/transactions.json`（fsync+rename）、`CMD_TXN_BEGIN`/`ADD_PARTITIONS`/`COMMIT`/`ABORT`/`STATUS` + 分区 `MARKER`/`LOG_STATE`、零记录 commit/abort marker、决定先于 marker、重复 commit/abort 幂等、超时按需观测、旧 producer epoch 围栏（README 340；`e2e-p229` 5 passes）；零记录 marker 经 marker-aware 复制窗口由 follower-pull 复制（commit `882c245`；p230 第 4 段 RF=2 验证 marker 复制与提升期 `CMD_TXN_MARKER` 补完；p229 为 RF=1 不证明）；**C4 扩展**：`owner`/`group`/`offsets` 字段、`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、`HELLO_CAP_TXN_PIPELINE=8`（caps=15）、group fence `ERR_GROUP=8`（README 342）；**无 leader epoch、无 SC-HA leader-move/旧 leader 接管专项门禁** |
| 读已提交隔离 | 消费者不读到进行中/已中止事务的记录；定义 LSO/可见性 | **C3 已实现（opt-in 读侧可见性）**：`CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）、`consume --read-committed`、`read_committed_bounded` 只返回 `< LSO` 的非事务记录与有 commit marker 的事务记录，跳过 open/aborted/`>= LSO`（marker 非 entry、`scan_end` 跨 hidden 不越 LSO）；状态重放走已提交视图；retention/compaction floor 降到 LSO。**旧读路径仍见 open/committed/aborted 数据**（C3 不改旧读）；无 marker 索引/性能声明；pipeline/FlowSpec/MCP/编辑器未 opt-in |
| 消费偏移与结果同一事务 | 源→变换→汇在内部真正原子，避免“sink 成功但偏移未提交” | **C4 已实现（opt-in 窄闭环）**：`delivery.transactional: true` 仅接受 topic/group 源（topic 需 `--resume`+state；group 需 `--control`+`--cluster-data`）→ 行式 transforms → 单个内部 topic sink + 可选单分区 state；一批一事务：输出/状态/进度/offset 在 commit marker 处对 `read_committed` 可见；group 源 offset 走 T1（协调者已提交事务记录，`CMD_TXN_OFFSET_FETCH`；`groups.json` 只留成员/世代，`committed: []`）；启动恢复 abort open/补 markers；`e2e-p231` 13 passes；`p172` 5 passes。**默认路径仍至少一次**（非事务组 offset 仍至少一次；不支持形态解析期 `[unsupported-transactional]` 按名拒绝）；**C5a 起闭包扩到 1..N 内部 topic sink（线性 fan-out 或单 lane 事务图，union/keyed merge；只有非空 sink 是参与者）——新门禁 `e2e-p232` 14 passes；默认图仍 `dag_atomicity=unsupported`**；Kafka/外部/多分区/持久 barrier/DLQ/并行 lane/leader epoch 不在 C4/C5a（C5b/按名拒绝）；C4/C5a 运行路径仅 CLI `pipeline run`，SC 调度/runner 托管执行 fail-closed 不支持 |
| 状态/outbox 与结果同一提交 | 崩溃后状态、结果和进度不分裂 | **C4 窄闭包内已实现**：同一事务的 state/进度记录与输出一起在 commit marker 可见（p231 ①c/③b）；`delivery.outbox` 与 `delivery.transactional` 同用被解析期拒绝（outbox 本身仍是至少一次下的可选进度记录） |
| 外部副作用的处理 | 外部系统（HTTP/MQTT/Kafka/文件/DB）无法随内部事务回滚 | 无两阶段提交；可用幂等接收端/幂等键，但需接收端配合 |

结论：**没有以上原语，就不能对外承诺 exactly-once**。C1/C2/C3 原语与 **C4 opt-in 窄闭环（偏移/状态/输出同一事务）** 已落地；**C4（及 C5a 扩展）只在声明的窄闭包内可对外承诺 EOS，默认路径仍是至少一次**；**C5a 已把内部 1..N topic sink 与单 lane 事务图原子性纳入同一闭包（README 343）**；C5b 的 Kafka 事务 API/外部 sink/多分区/并行 lane/leader epoch 仍缺，所以不能把 C4/C5a 说成通用 EOS。特别是给 `pipeline plan` 或 spec 增加一个 `exactly_once: true` 开关是最坏的做法：调用方会按一个没有实现的保证去设计下游。

### 2.2 若立项，建议的切片

> **进展（2027-01-02）**：第 1 片 C1 主路径已落地（README 323/324）；第 2 片 C2 写入侧原语已落地（README 340；协调者/marker/LSO 视图）；第 3 片 C3 `read_committed`/LSO 读可见性与状态重放已落地（README 341；opt-in fetch 命令/`consume --read-committed`/state replay/retention floor；旧读不变）；第 4 片 offset/状态/输出同事务（C4）已落地为 opt-in 窄闭环（README 342；`e2e-p231` 13 passes；T1 offset 在协调者；默认路径仍至少一次）；第 5 片内部多 sink + 单 lane 事务图（C5a）已落地（README 343；`e2e-p232` 14 passes；`dag_atomicity=supported` 仅该闭包；默认路径仍至少一次；C5b 与通用 EOS 未做）。

1. **先做协议级生产者身份**：把 `producer_id`/`producer_epoch` 和每分区序号纳入自有协议的显式帧版本；先证明同一生产者重试不会产生第二条，再谈事务。（这与决策 78 的触发条件一致。）**C1 已实现**。
2. **再做事务协调与提交/中止**：跨分区原子可见、epoch 围栏、事务超时与恢复；定义未提交事务在重启、截断、副本追赶中的行为。**C2 已实现写入侧原语**（决定先于 marker、零记录 marker、LSO 视图、按需超时、producer epoch 围栏；零记录 marker 复制补口 commit `882c245`，p230 RF=2 验证；p229 为 RF=1 不证明）；**跨分区可见性读过滤仍归 C3**，SC-HA leader-move 专项未覆盖。
3. **读已提交**：为消费者引入事务可见边界；明确与现有 committed/HW 读取模式的关系，不能静默改变旧读者的语义。**C3 已实现 opt-in 路径**（新 fetch 命令/`consume --read-committed`/状态重放已提交视图；旧读与 `--committed` 不变；retention/compaction floor 降到 LSO）；**仍缺**：非事务 pipeline/FlowSpec/MCP/编辑器读面、marker 索引/性能（C4 事务流水线内部以自己的窄闭环使用 read_committed）。
4. **把消费偏移和/或状态提交拉入同一事务**：先选一个有明确来源/汇的闭环，别一次覆盖所有连接器。**C4 已实现 opt-in 窄闭环**（topic/group 源 → 行式 transforms → 单内部 topic sink + 可选单分区 state；一批一事务；T1 offset 在协调者；`p231` 13 passes）；**C5a 已把同一闭包扩到 1..N 内部 topic sink 与单 lane 事务图（README 343；`p232` 14 passes；union/keyed merge；持久 barrier/DLQ/多 lane/外部 sink 仍拒）**；C5b 的外部边界/Kafka/多分区/并行 lane 仍待。
5. **外部 connector 单独定级**：HTTP/MQTT/Kafka/WS/文件端到端最多只能做到“内部原子 + 接收端幂等”；若要求外部恰好一次，需要接收端事务/幂等协议与失败恢复，不得冒充已交付。**C4/C5a 仍按名拒绝非 topic sink 与 Kafka/外部源**（C5b 才评估）。

**必须新增的功能门禁**（p172 不是这些门禁）：

- 注入崩溃：produce 后提交前、提交后应答前、偏移提交前、状态提交前后；断言内部记录/偏移/状态不出现“半批可见”，重复在允许范围内还是被真正去重。
- 事务中止后不可见；读已提交消费者看不到进行中/中止记录；旧 epoch 生产者被拒绝；事务超时后不复活。
- 多分区 state/sink/source 的内部原子性、分布式/并行图 lane；跨节点重启、换主、截断后的事务恢复（**C5a 已把 opt-in 窄闭包内的内部 1..N topic sink + 单 lane 事务图纳入，见 README 343；多分区/并行 lane/Kafka/外部边界仍归 C5b**）。
- 消费组再平衡与事务并发；至少验证不清楚的事务不会被当作已提交。
- 与现有至少一次路径对照：未开启事务时旧行为、旧帧和旧数据仍兼容；混合版本行为按名说明。
- 外部接收端幂等键的端到端证明（重复请求、崩溃后重试、不同键碰撞）。

**重审触发**：出现一个真实消费者，重复投递不可接受（例如计费/结算），且其下游无法以幂等键消除重复。只有这时才投入；第一步仍是 producer 身份/epoch 的帧版本决策，**不是**先做新的 connector 参数。

## 3. leader epoch

### 3.1 它解决什么、当前缺什么

leader epoch（领导任期号）让系统能区分“同一个分区的第几任 leader”：领导变更时递增并持久化，副本/客户端在复制、ACK、截断和读取时携带或比较它。它能支撑旧 leader 围栏、按共同 epoch/偏移找分歧前缀、以及镜像/跨集群的偏移映射。

当前数据面刻意没有它。现有安全网是：

- 分区只有 leader 接收写入；非 leader/follower 结构化拒绝；
- leader 租约自围栏在过期后拒绝写入并自降（决策 167）；
- 新 leader 的 LEO 作为截断权威，丢弃量必须报告（决策 18）。

这些保证的是**角色和当前日志的收敛**，不是 epoch 语义。引入 epoch 会同时触碰控制面元数据（领导变更如何记录）、复制帧与节点命令、持久化（重启不丢）、选举/提升、截断及恢复、客户端错误/读取语义；还需要明确旧节点不理解新字段时的兼容策略。因此不能“顺手”加到 `SyncAck` 或 `Produce` 里。

### 3.2 若立项，必须先回答

1. **真相在哪**：epoch 是由控制面元数据持久化并把领导变更作为状态下发，还是由节点在自我提升时递增并回报？现有纪律要求控制面是提名/放置的权威，不能同时引入第二套未定义的领导来源。
2. **何时递增、何时持久化**：每次领导变更都递增吗？节点重启、控制面重启、提名取消、回退/重新提升如何处理？旧 epoch 回退必须不可能。
3. **谁携带/比较**：produce、fetch、ACK、复制轮询、客户端读、截断请求是否都带 epoch？缺字段按 0、拒绝还是兼容？帧版本如何升级（显式决策）？
4. **截断规则**：按共同 epoch 找前缀，还是 epoch 内仍按 LEO？如何报告丢弃区间、如何在截断后恢复 follower，以及如何保证与 HW 单调不变量相容。
5. **混合版本**：旧节点/新节点、旧客户端/新 broker 的滚动升级必须被命名；不能在旧节点上“忽略 epoch”造成静默降级。
6. **消费者可见性**：epoch 是否暴露到客户端？是否影响消费组提交/读取？不能让现有 `--committed` 或消费组语义意外变化。

### 3.3 必须新增的功能门禁

- 换主后新 epoch 持久存在，节点/控制面重启不丢、不回退；重复选举不产生相同 epoch 的两次不同领导。
- 旧 leader 即使尚未感知新视图，也不能在复制/ACK/写入路径被当作当前 epoch；反例腿必须证明旧 epoch 请求被拒绝，而不是只证明超时。
- 有冲突尾部时按 epoch/偏移截断，报告丢弃量，恢复后逐字节一致；无冲突尾部不受影响。
- 旧 epoch 客户端/节点的明确行为（拒绝或兼容区）；滚动升级、混合版本、降级路径。
- 已有 RF/故障注入/水位/消费组门禁全部回归；`kill -9` 与网络分区下不出现“旧 leader 写后复活”。
- 如果声称支撑镜像/事务，再分别加上对应的跨集群/事务联合门禁；epoch 本身不等于镜像或 EOS。

**重审触发**：需要跨集群镜像/偏移映射、需要以 epoch 判断旧 leader 的写入合法性、需要事务/读已提交依赖领导任期，或现有租约自围栏被证明不足以覆盖实际故障模型。仅仅因为 Kafka 有 leader epoch，不构成理由。

## 4. 通用 DAG / 分支（B1–B4 已实现非原子范围；跨分支原子与通用 keyed/barrier join 未做）

### 4.1 已实现能力与剩余差距

已实现（README 325–335、[`dag-b1-design.md`](dag-b1-design.md)、[`dag-b2-runtime.md`](dag-b2-runtime.md)）：

- **spec/IR**：opt-in `spec.graph`（`edge_routing=first-match|all`、`$source`、`transform`/`merge(mode:"union")`/`sink` 节点与有向边）；旧线性 spec 由 `graph_from_legacy` 编成同一 IR；`parse_spec` 仍拒绝 graph，线性路径不变。
- **编译期**：环、悬空边、重名、不可达、无 sink/无入边/死端、重复边、节点/边上限、保守 merge schema 按名拒绝；边 `when` 用宿主 mbel 前端校验，错误回指 `$.spec.graph.edges[i].when`；plan 与 apply 都执行边条件校验（README 330）。
- **运行期**：Kahn 拓扑执行；按记录条件路由（first-match 首个真边、all 全部真边）；无命中默认 drop（计数 + stderr 按路由节点报告 + telemetry `dropped_by_node`），可 opt-in `on_no_match=dead_letter` 写入 `spec.dead_letter.topic`（需 `spec.dead_letter.topic`；v1 信封 + `task`/`node`/`reason`/`graph-route#<idx>`，原字节保留；至少一次，重试可能重复）；`/metrics` 提供 `moonflux_pipeline_dropped_total` 与闭集索引标签的 node dropped、edge matched/rejected/dropped，以及 sink 重试/恢复计数；逐节点 state scope `{state_scope}/dag/{node_id}`（join/as-of 已有专项门禁 `e2e-p218`）；每节点 watermark/finish；按 sink 的 outbox/重试与幂等键 `{pipeline}:{seq}:sink-{i}`；union 汇合按边声明顺序拼接、显式重复保留。分区图按 lane 运行（`{state_scope}/part/{p}/dag/{node}`；`partition_by` 表达式或记录 key 选 lane；`partition_by` 求值失败/null 整批 fail-closed；空 key 固定 lane 0；控制批到达所有 lane；输出/计数/`node_ms` 聚合；DLQ `pipeline` 带 lane 作用域；`e2e-p225`）。
- **汇合**：`merge` union（B3；边序、显式重复保留、单输入）、keyed（按 key 分组、不等待）、barrier（每 key 等齐所有入边后按边序整组释放；状态持久化跨运行；EOF pending 报告），见 README 334 与 [`dag-b2-runtime.md`](dag-b2-runtime.md) §9。
- **执行**：行式图运行时仍是语义权威；`--engine auto` 在数据批上先尝试列式图执行器（列式边路由、union/keyed merge、多 sink、状态内置算子、计数器/状态对齐；README 335），每条源→sink 路径须有值重建 transform 以保字节，否则整图留行式；子集外或运行期拒绝在暂存状态前整批回退，`--engine columnar` 按名拒绝；EOF/finish 与空拉取留在行式；分区图只在行式执行（auto 回退、columnar 按名拒绝）。线性 pipeline 的分布式 stage 走普通任务/runner 路径（`pipeline stages`；`--cluster-data` 显式 worker 数据面；README 337）。
- **暴露**：`pipeline plan` 声明 `topology=general-dag; branching=edge-routing; general_dag=supported; dag_atomicity=unsupported` 并列出节点/边（带 `when`），`partitions > 1` 时增 `graph partitioning: partitions=N; by=...`，`on_no_match=dead_letter` 时增 `graph policy:`；`apply`/`list`/`--set`/`run --name`/`view`（分区图增 `partitioning`）与图 diff（含 `~ policy:`、`~ partitioning:`）；graph↔linear 同名任务切换输出 `topology switch: ... (full replace)`；集群 `apply --remote`（单 spec 与 `--set`）/`list --remote`/节点采纳/本地 `run --name` 同样接受 graph，SC 与节点校验边条件与 `partition_by`；MCP `moonflux_pipeline_plan`/`apply` 同样接受 graph（README 333：plan 返回 graph/结构化 diff/`topology_switch` 与共享 `plan` 行，`plan_id` 含整份 graph 与 data dir，apply 与 CLI 等价；分区图增 `graph.partitioning`）；`pipeline stages` 提供线性 stage 计划/set（README 337）；`p172` 钉住线性 + opt-in graph 两条声明；`p214`–`p226` 为功能门禁。
- **FlowSpec E2/单任务 DAG（README 338）**：`kind:"operator"` 规则把 catalog 中键控且有 `state.ttl` 的 8 个算子接进 FlowSpec 并暴露 `key_ttl`；多规则/多结果带顶层 `dag` 时编译为上面的 `spec.graph` 任务（规则可为 `operator` 或四种子规则、单任务、`{state_scope}/dag/{node_id}`、行式图运行时、auto 回退、columnar 按名拒绝、`result_bus`+`dag` 拒绝）。旧 FlowSpec（`steps`、无 `dag` 多规则）逐字节不变；`flow plan` 打印 `dag`/`dag rule`/`node`/`edge` 行，MCP `moonflux_flow_plan` 在 `data.tasks[i].dag` 返回 `{routing,on_no_match,nodes,edges,rules}`，`flow apply` 写入一个 graph 任务，`flow run`/`pipeline run --name` 执行。`p227` 为功能门禁（6 腿，all pass）。

仍不等价/未做：

- **跨分支/多 sink 原子提交**：默认（非事务）路径分支 A 成功、B 失败时 A 可能重放（`dag_atomicity=unsupported`）；**C5a 起 opt-in 事务图（单 lane、内部 topic sink、union/keyed merge、无 DLQ/持久 barrier/多 lane/外部 sink 节点）在同一闭包内把非空 sink/state/progress/offsets 放进同一事务；默认路径仍不原子**。
- **通用 keyed/barrier join**：`merge` 只提供 union/keyed/barrier 汇合（README 334），没有窗口、水位、多侧匹配或内外连接输出；真正的 keyed/barrier join 仍需独立设计，不能把 merge 当 join。
- 集群 plan/diff 已落地（README 332）：`pipeline plan --remote <sc> -f <spec> [--set|--replace]` 只读对比 SC 已存任务集，重用本地任务/图 diff 词汇；`plan_id` 可由 `apply --remote --plan-id` 钉住，stale 拒绝不写。边界：不支持 `--points` 机群计划、本地 plan 仍只 upsert、部署期 traps 仅 apply 写日志、stale 检查非事务/CAS。per-node/edge drop/matched/rejected 与 sink 重试指标已落地（闭集索引标签），但无 histogram/跨进程聚合，transform/边错误是终止性 fail-closed（无 node retry）。
- 编辑器已能 load-spec 只读渲染 PipelineSpec graph（render-only；决策 339，`p228` 3 passes），但**无图编辑/布局引擎**、**浏览器不渲染/编译 FlowSpec DSL**；FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布未做（FlowSpec `dag` 已编译到同一图运行时）；MCP 只暴露 plan/apply（不做图编辑/渲染、不连远程集群、不支持 `--replace/--set/--points`）；图执行仍在单进程内：未分区图按拓扑序逐批执行，分区图按 lane 顺序逐 lane 执行（lane 是独立实例、可并行调度，但未启用 OS 线程/子进程物理并行）。线性 pipeline 的分布式 stage 已可跨 worker 进程执行（`pipeline stages`；cluster 模式走 topic/group/state，静态 target 本地放置，不发布到 SC task set）；图的跨 stage 分布、SC 调度 stage 任务、跨 stage 原子未做。
- **分区 lane 的状态布局**：`partitions`/`partition_by` 变化不会迁移或清空旧状态行；新布局从空状态开始。需要连续状态时应停写并清理/迁移到新 state topic；plan 的 `~ partitioning:` diff 是操作者可见的唯一提示（不自动迁移）。
- 单 task 内任意 join 重排、CBO、环（仍拒绝）、跨分区全局顺序不做。

### 4.2 后续设计必须覆盖（仅未做部分）

- **跨分支原子**：若要声明“分支汇合/多 sink 原子提交”，必须建立在第 2 节的事务原语上，走 C5 门禁；**C5a 已在 opt-in 窄闭环内落地单 lane 事务图 + 1..N 内部 topic sink（README 343；union/keyed merge、无 DLQ/持久 barrier/多 lane/外部 sink 节点），默认路径仍不原子，不能把 C5a 措辞扩成通用 DAG 原子**。
- **通用 keyed/barrier join**：定义 key/窗口/水位、两侧到达顺序、重复与背压、状态恢复、失败语义，并补拒绝/实现门禁；merge 的 keyed/barrier 汇合不是它的替代。
- **可观测性**：更细的 per-edge 指标与跨进程聚合、per-branch（非 sink）重试语义（若改变当前整批 fail-closed）。
- **FlowSpec/编辑器**：FlowSpec `dag` 已接入同一 IR（决策 338：多规则/多结果编为一个 `spec.graph` 任务、旧无 `dag` 形态与 `steps` 形态不变、编译器/plan/view 同源）；编辑器现已能把 PipelineSpec 线性/`spec.graph` 文档按内核 view 模型只读渲染（load-spec，render-only；决策 339）；仍未做的是编辑器图编辑/布局引擎、FlowSpec DSL 的浏览器渲染/编译、FlowSpec DAG 的 `result_bus`、分区 lane 与跨 stage 分布；编辑器不得私自拼图。
- **资源与后端**：全目标编译矩阵、节点/边上限与背压、单线程事件循环下无饿死；分区 lane 已落（每 lane 独立实例/状态命名空间，上限 16）；线性 pipeline 分布式 stage 已落（2..16 stage 任务，local 共享 data dir 或 cluster topic/group/state，静态 target 本地放置）；单进程内物理并行调度与图 DAG 跨 stage 分布另立；列式图仅覆盖声明子集（barrier/dead_letter/join/as-of/watermark/分区 lane 仍行式）。

**重审触发**：出现跨分支原子或 keyed join 的真实需求；先写独立决策与可证伪门禁，不把 union/fanout 当原子或 keyed join。

## 5. 推进顺序与不要做的事

- 通用静态 DAG 的非原子范围（B1–B4）、后续收口（plan 边校验/跨形态、图内 join/as-of/DLQ、no-hit 指标）、集群 plan/diff（决策 332）、MCP graph（决策 333）、keyed/barrier merge（决策 334）、列式图执行（决策 335）、分区/并行图执行（决策 336：分区 lane 语义）、分布式 stage（决策 337：线性 pipeline 的 stage 拆分与跨 worker topic 接力）、FlowSpec E2 通用算子规则 + W3 单任务 DAG（决策 338：DSL 编译到同一图运行时）、编辑器 graph 渲染（决策 339：load-spec、render-only、ABI 6、p228 3 passes）与内部 EOS C1/C2/C3/C4/C5a 原语（决策 323/324/340/341/342/343：幂等生产、事务协调者/分区标记/LSO 视图、`read_committed`/LSO 读可见性与状态重放已提交视图、**C4 `delivery.transactional: true` opt-in 窄闭环（一批一事务、T1 offset 在协调者、`p231` 13 passes；首个可对外说明的 EOS 窄闭环，非通用 EOS）**、**C5a 多内部 topic sink + 单 lane 事务图（1..N 内部 topic sink、单 lane `spec.graph` 事务图、union/keyed merge、`dag_atomicity=supported` 仅该闭包、`p232` 14 passes；非通用 EOS）**；p229 5 passes、p230 6 passes（含 C2 marker 复制补口 `882c245`）；**C2/C3 原语非 EOS**）已落地；剩余 C5b 的 Kafka 事务 API/外部 sink/多分区/并行 lane/leader epoch 与通用 EOS，单进程内物理并行调度、图 DAG 的跨 stage 分布/SC 调度 stage 任务、通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布未做，按需另立。
- 若 EOS 与 leader epoch 都立项，优先把各自的第一步帧/元数据版本决策写清楚；不要把两个协议版本混在一个补丁里，否则无法判断失败来自哪条语义。
- 任何未实现能力开工前先写独立的 README 决策和功能门禁；p172 只是**声明与拒绝的守门**，EOS 的功能证据见 p212/p213（C1）、p229（C2；RF=1，不证明 marker 复制）、p230（C3；含 RF=2 marker 复制与提升期补完）、p231（C4；`p172` 5 passes）与 p232（C5a；14 passes），epoch 仍是 `absent`；DAG、集群 plan、MCP graph、keyed/barrier merge、列式图执行、分区/并行图执行、分布式 stage 与 FlowSpec E2/单任务 DAG 的功能证据见 p214–p228。
- 不要做：给 connector 加 `exactly_once=true`、在应用层打补丁冒充事务、只加 epoch 字段却不改选举/截断、用 sink fanout 或 union 汇合冒充原子提交、用 keyed join 需求模糊地扩大 `merge` 语义。这些都会把未实现的语义伪装成已支持。

## 6. 当前可执行的契约

- 线性 spec（无 `spec.graph`）的 `pipeline plan` 打印：

  ```text
  semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=N; sinks=N; outbox=on|off
  ```

- opt-in `spec.graph` 的 `pipeline plan` 打印：

  ```text
  semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=<first-match|all>; general_dag=supported; dag_atomicity=unsupported; extra_sources=N; sinks=N; outbox=on|off
  ```

  随后打印 `graph: routing=...; nodes=N; edges=M`、逐节点与逐边（带 `when`）列表。`extra_sources` 是 join 附加源数量，`sinks` 是配置的 sink 数量；`outbox=on` 只表示启用了每 sink 的进度/幂等键，**不改变**前面的至少一次/无事务结论；`dag_atomicity=unsupported` 明确跨分支/多 sink 不原子。

- 上述两条声明由 `scripts/e2e-p172-architecture-semantics.sh` 钉住；该门禁同时确认线性单 sink、两 sink + outbox（`sinks=2; outbox=on`）仍打印旧线性行，opt-in graph 打印图行并在 apply 后存储，且两者都继续在 `pipeline apply` 时拒绝 `exactly_once`、`transactions`、`delivery.exactly_once`、`leader_epoch`、`nodes`、`edges`、`branches`（`unknown-field`）。graph 的 plan/apply 都校验边条件；同名 graph↔linear 切换在 plan 中以 `topology switch: ... (full replace)` 表示；`spec.graph.on_no_match` 默认 drop，`dead_letter` 时必须配置 `spec.dead_letter.topic`（plan/apply 按 `$.spec.graph.on_no_match` 拒绝），DLQ 仍是至少一次而非事务。
- 图的结构校验与暴露由 `e2e-p214`（plan 接受合法图、环路按路径拒绝）、`e2e-p217`（暴露面与非法边）、`e2e-p215`/`p216`（运行期与 union 汇合）补充功能证据；`p172` 本身仍只是声明与拒绝的守门。
- 这里的“拒绝”是现状的 fail-closed：相关字段不是被解析后忽略，也不是隐藏的兼容别名；无法表达的能力会明确报错。若未来要实现跨分支原子、通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、EOS 或 leader epoch，必须新增决策、扩协议/编译器并补充功能门禁，同时更新本契约与 p172。
- **FlowSpec `dag` 不改变本契约**：带顶层 `dag` 的 FlowSpec 编译为一个 `<flow-id>` 的 `spec.graph` 任务，它的 `pipeline plan`/`view` 打印的仍是上面第二条 graph 声明（`general_dag=supported`、`dag_atomicity=unsupported`）；`p172` 的两条声明与拒绝字段不变，不新增 `semantics` token。无 `dag` 的 FlowSpec 多规则仍是任务级 topic 接力，不是单 task DAG。功能证据由 `e2e-p227-flow-dag-operator.sh`（6 腿，all pass）提供，`p172` 仍只是声明与拒绝的守门。
- **C1/C2/C3 原语不改变默认契约**：默认（未开 `delivery.transactional`）的 `pipeline plan` 仍打印 `exactly_once=unsupported; transactions=unsupported`；`pipeline apply` 继续拒绝 `exactly_once`/`transactions`/`delivery.exactly_once`（`unknown-field`；`e2e-p229` 第 5 段 / `p230` 第 6 段守门）；**`delivery.transactional` 不再是 unknown-field**，而是 C4 的 opt-in 窄闭环（见下一条）。C1/C2 的幂等生产、协调者、`transactions.json`、`CMD_TXN_*` 7 条命令、零记录 commit/abort marker 与 `LSO=min(open 首偏移, LEO)` 视图是写入侧原语；C3 新增 `CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64，旧帧逐字节不变）、`HELLO_CAP_READ_COMMITTED`（caps=7）、`consume --read-committed`、状态重放已提交视图与 retention/compaction floor 降到 LSO——是**opt-in 读侧可见性原语**：旧未提交读与 `--committed`（HW 上界）仍暴露 open/committed/aborted 事务数据（旧二进制亦然），无 pipeline/FlowSpec/MCP/编辑器 `read_committed` 读面，无 marker 索引/性能声明；不把 offset/状态/输出放进同一事务（C4 已落）、不做多 sink/DAG 原子（C5a 已落内部多 sink + 单 lane 事务图，见下两条；默认路径仍不原子）；无 leader epoch；p229 不含 SC-HA leader-move/旧 leader 接管专项。`p172` 不变（C4 后 5 passes），p229/p230 提供 C2/C3 功能证据。**C2 marker 复制补口（commit `882c245`）**：零记录 marker 经 marker-aware 复制窗口 follower-pull 复制、anchor 跳过零记录帧、follower 在 LEO 接受 marker-only 窗口；旧对端需升级；提升期未到达新 leader 的 marker 由重发 `CMD_TXN_MARKER` 幂等补完（提升不自动补拉）；p229 为 RF=1 不证明 marker 复制，p230 第 4 段（RF=2）提供证据。
- **C4 事务化流水线契约（决策 342）**：默认 semantics 行逐字节不变；被接受的 opt-in 事务 spec 打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off` + `transactional: opt-in; ...` detail 行；`p172` 5 passes（新增 `delivery.transactional` 不支持形态按 `[unsupported-transactional]` 按名拒绝的守门；默认语义行保持 at-least-once）。窄闭包：topic/group 源 → 行式 transforms → 单个内部 topic sink + 可选单分区 state；一批一事务（output/state/progress/offsets 在 commit marker 处对 `read_committed` 可见），T1 offset 在协调者；启动恢复 abort open/补 markers；group fence `ERR_GROUP=8`；`p231` 13 passes（含 ①e `mbel-record` 投影与 `pipeline plan --remote` 事务语义行验证）。**边界**：C4 只在 CLI `pipeline run`（本地或 `--control`+`--cluster-data`）运行；SC task-set plan/apply 会接受并保存被接受的事务 spec（`pipeline plan --remote` 打印 transactional 语义 + detail 行，p231 验证），但 **SC 调度/runner 托管执行 fail-closed 不支持**（runner 不带 `--resume`；topic 源启动即拒；group 源除非 worker 带 `--cluster-data` 亦失败；`apply --remote` 存 spec 不等于可调度运行）；非事务 pipeline/FlowSpec/MCP/编辑器仍无 `read_committed` 读面，FlowSpec/编辑器不表达/渲染 `delivery.transactional`；多 sink/DAG/Kafka/外部 sink、多分区/多 state、DLQ/outbox/watermark/callout/join/as-of/graph 均不在 C4（解析/启动期按名拒绝或归 C5；**C5a 补注：内部 1..N topic sink 与单 lane `spec.graph` 事务图已由 C5a/README 343 纳入，C4 单 sink 行为与行逐字节不变；Kafka 事务 API/外部 sink/多分区/并行 lane/持久 barrier/DLQ/leader epoch 仍拒（C5b）**）；无 leader epoch。
- **C5a 多内部 topic sink + 单 lane 事务图契约（决策 343）**：默认 semantics 行与默认图行逐字节不变（默认图仍 `dag_atomicity=unsupported`）；C4 单 sink 行与 detail 逐字节不变。事务线性 N>1 打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=<N>; outbox=off` + detail `transactional: opt-in; source=<src>; sinks=topic:<a>,topic:<b>; state=<state>; engine=row; outcome visible only at the commit marker (read_committed); progress/state/all sinks committed in one transaction`；事务图打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=<all|first-match>; general_dag=supported; dag_atomicity=supported; extra_sources=0; sinks=<N>; outbox=off` + detail `transactional: opt-in; topology=general-dag; edge_routing=<...>; source=<src>; sinks=topic:<a>,...; state=<state>; engine=row; outcome visible only at the commit marker (read_committed); progress/branches/state/all sinks committed in one transaction`；`dag_atomicity=supported` 仅该 opt-in 闭包，默认图仍 `unsupported`；`pipeline plan --remote` 也打印事务图两行。闭包：线性 1..N 内部 topic sink（`sink`/`sinks`，彼此及与 source/state 不同；外部/混合 sink、重复 sink、source==sink、state==sink 按名拒绝）；单 lane `spec.graph`（`graph.partitions` 必须为 1、`partition_by` 拒绝；`edge_routing` first-match/all；merge 仅 union/keyed，持久 barrier 拒绝；`on_no_match=dead_letter` 拒绝；外部 sink 节点/join-as-of/callout/watermark/outbox/额外 sources/cursors 仍拒）；运行期每个 sink/source/state 单分区、`--engine columnar` 拒绝、topic 源需 `--resume`+state、group 源需 `--control`+`--cluster-data`、有状态事务图无 state fail-closed（`needs a state topic`）、无状态图允许无 state。一批一事务：只有非空 sink 是参与者（按 `spec.sinks` 声明序 + state）；每个 sink 独立生产者序号槽；`begin` → `AddPartitions` → 按序 sink DATA → state DATA → `commit`（group 源携带 group/member/generation+offsets）→ 按序 commit markers；一个持久提交决定、每个参与者在自己 marker 处暴露、恢复幂等补完缺失 markers（不是瞬时跨分区快照）；`MOONFLUX_TXN_FAULT` 新增 `after-first-output`/`after-first-marker`。`p232` 14 passes（含 3d keyed merge）；`p231` 13 passes（契约守门更新）；`p172` 5 passes；native 732/732、wasm-gc 502/502、js 17/17；`gates.sh fast` 19/19；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**边界**：C5a 是 opt-in 窄闭环内的内部多 sink + 单 lane 事务图原子性，**不是通用 EOS**；C5b 仍未做 Kafka 事务 API/Kafka sink EOS、外部 HTTP/MQTT/WS/file/DB sink 原子性、跨系统 2PC、多分区 state/sink/source、分布式/并行图 lane、leader epoch、FlowSpec/编辑器/MCP 事务执行/`read_committed` 读面；SC task-set plan/apply 会接受并保存被接受的事务 spec（`pipeline plan --remote` 打印事务图两行，p232 验证），但 SC 调度/runner 托管执行 fail-closed 不支持；无新协议命令/能力位/CLI 动词；版本仍 0.1.9，未 bump/发版。
- **view 模型与编辑器渲染（决策 339）**：graph view 模型（`core/pipeline/view.mbt`）加法 `edge_routing`（`first-match`|`all`），`VIEW_MODEL_VERSION=1` 不变、线性 view 不变；`pipeline view` 与编辑器 `mf_editor_view` 共用同一模型（`p228` 断言逐字节一致）。编辑器内核 ABI 6 的 `mf_editor_view`/`mf_editor_validate` 用与 CLI 相同的解析器接受线性与 `spec.graph`；页面 load-spec 只读渲染（graph 文档 render-only：deploy/run/consume 禁用，`serve apply` 仍线性）；边 `when` 仍由节点/CLI 在 apply 用 mbel 校验，浏览器内核不校验表达式；无图编辑/布局引擎、不渲染/编译 FlowSpec DSL。`p172` 两条声明不变。
