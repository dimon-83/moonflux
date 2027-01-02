# 规则能力二期：待拍板事项说明书

> 配套计划：[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)。本文只做一件事：把计划里需要用户/维护者拍板的 5 项，按「来龙去脉 → 为什么现在要决定 → 可选方案 → 推荐与收益 → 代价与风险 → 需要确认什么」讲清楚。
>
> 基线：`main@ad987c8`（`v0.1.8` + 发布结果记录，包含 `feature/rules-roadmap@f06a894`）。
>
> **本轮选择（2027-01-01）**：`1=C`、`2=A`、`4=B`、`5=A`；第 3 项（Kafka 标准消费组互操作）尚未选择，暂按「本期不做、按触发」记录，待确认。选择已写入 README 决策 318–344 并同步 roadmap；C0 推荐项见 README 322 与 [`eos-c0-design.md`](eos-c0-design.md)，C1 第一片见 README 323、集群第二片见 README 324，B1 图 IR/编译器见 README 325，B2/B3 图运行时见 README 326/327，B4 通用图暴露见 README 328；DAG 收口与观测收口见 README 330/331，统一 Plan 内核与集群 plan/diff 见 README 332，MCP graph 见 README 333，W2 keyed/barrier merge 见 README 334，W2 列式图执行见 README 335，W2 分区/并行图执行见 README 336，W2 分布式 stage 见 README 337，W3 FlowSpec E2 通用算子规则 + 单任务 DAG 见 README 338，W3 编辑器 graph 渲染见 README 339，内部 EOS C2（事务协调者 + 分区标记 + LSO 视图）见 README 340，内部 EOS C3（`read_committed`/LSO 读可见性与状态重放已提交视图）见 README 341（同批补 C2 marker 复制，commit `882c245`），内部 EOS C4（事务化流水线窄闭环，opt-in；首个可对外说明的 EOS 窄闭环）见 README 342，内部 EOS C5a（多内部 topic sink + 单 lane 事务图，同一 opt-in 窄闭包；非通用 EOS）见 README 343，内部 EOS C5b（connector 级 Kafka 事务 producer + read_committed Fetch；无 2PC、与 Moonflux 事务不合一、非通用 EOS、事务流水线仍拒绝 Kafka sink）见 README 344；EOS 的详细解释见 [`eos-primer.md`](eos-primer.md)。
>
> **一句话总览**：这 5 项不是「加不加功能」的偏好题，而是范围、边界与顺序的选择。本轮结果：**1 按真实需求重开 DAG/EOS；2 窄闭环；3 暂缓、按触发；4 已选 B，FlowSpec 可达性单独立项；5 暂缓、只做护栏。**

## 0. 决策速览

| # | 问题 | 技术建议 | 本轮选择 |
| :--- | :--- | :--- | :--- |
| 1 | 是否重开决策 78/260、立项 DAG/EOS？ | 若确有真实需求，按计划分期重开；否则只做 CEP/TTL/Kafka | **C**（重开、分片立项） |
| 2 | EOS 首个闭环做到哪？ | 窄闭环：group/topic 源 + 状态 + 单个内部 topic sink + 消费 offset | **A**（窄闭环） |
| 3 | 是否本期做 Kafka 标准消费组互操作？ | 本期不做，按真实需求触发 | **未选择**（暂按本期不做） |
| 4 | FlowSpec 是否暴露四个算子的 TTL？ | 本期先只在 PipelineSpec；若要求 FlowSpec 统一入口，单独立项 | **B**（FlowSpec 可达性独立立项） |
| 5 | 是否本期做在线键空间再均衡？ | 本期不做，只做状态增分区护栏与离线迁移说明 | **A**（只做护栏） |

---

## 1. 是否重开决策 78/260：立项 DAG 与 EOS（已选 C）

### 来龙去脉

- **决策 78（2026-10-11）**把「恰好一次/事务」列为**不做**，理由不是「做不到」，而是当时没有真实需求，且 EOS 的三件套（事务性 produce、消费偏移同事务、读已提交）都不是顺手补的量级。它同时写了**触发条件**：出现「重复投递不可接受」的真实消费者（如外部计费），第一步应是给协议加 `producer_id`/epoch，而不是在应用层打补丁。
- **决策 260（2026-12-31）**进一步把 DAG/事务/leader epoch 的边界写成**可执行契约**：`pipeline plan` 声明 `general_dag=unsupported`、`exactly_once=unsupported`、`transactions=unsupported`；`p172` 证明相关字段在 apply 期被 `unknown-field` 拒绝。它明确写了 DAG 的重审触发：出现真实的「单 task 多分支/条件路由」需求，且用 topic 接力在延迟、偏移边界或运维复杂度上不可接受。
- v0.1.8 已交付许多**邻接能力**：FlowSpec 规则级 `when`（任务级分流）、CEP 否定/多模式/有限量词、Kafka 显式多分区源、Kafka sink 幂等 producer、8 个键控算子的 TTL、FlowSpec `delivery.outbox`。但这些没有改变上述三条契约：`p172` 仍然绿，`pipeline plan` 仍声明不支持通用 DAG/EOS。
- 你这次的清单，实际上宣告了「需要补齐 DAG/EOS」。但按本仓库的纪律，**「不做」的决策不能因为设计稿或实现热情自动失效**；需要新的决策、明确范围和门禁。

### 为什么现在要拍板

- 不先改写 78/260，后续任何 `nodes`/`edges`、事务命令、`pipeline plan` 语义变化都会与现有契约和 `p172` 冲突；容易变成「代码先跑、声明后补」，破坏仓库最强调的「声明与能力一致」。
- 反之，若只是补齐清单而没有真实下游/业务需求，按 78 的原意应继续维持至少一次 + outbox + 接收端幂等；重开 EOS 的代价很大，会挤占 CEP/DAG/稳定性资源。
- 还有一个基线事实：`f06a894` 已是 `main` 的祖先并随 v0.1.8 发布；后续工作应从 `main` 新开分支，而不是继续用旧的 rules worktree。请把「以 `main@v0.1.8` 为基线」一并确认。

### 可选方案

| 方案 | 内容 | 好处 | 代价/风险 |
| :--- | :--- | :--- | :--- |
| **A 维持原边界** | 只做 CEP/TTL/Kafka 补口，不碰 DAG/EOS | 最省资源；不触碰协议、协调、状态核心；p172 不变 | 单 task 分支、分支汇合、跨分支原子提交继续没有；重复投递仍靠 outbox/接收端幂等 |
| **B 只重开 DAG，不重开 EOS** | 做单任务分支图与逐分支状态/重试；跨分支原子不承诺 | 能解决「单 task 多分支、按记录路由到不同算子链」；不需要事务协调 | 汇合/多 sink 仍可能部分成功、重放时重复；`pipeline plan` 仍须声明无事务；与用户原清单的「原子提交」仍有差距 |
| **C 重开 DAG 与内部 EOS（推荐，若需求真实）** | DAG 与 EOS 分片、独立门禁；EOS 先做窄闭环；默认至少一次不变 | 覆盖真正缺口；DAG 非原子部分可先交付；EOS 收口后补原子提交 | 最大投入；EOS 牵涉协议、协调、offset、leader 围栏；必须警惕 leader epoch 与外部系统边界 |

**推荐**：若你确认「单任务多分支 / 无重复内部投递」是真实需求，选 **C**，但严格按计划分片；若只是想能力清单好看，选 **A**。如果只对 DAG 有需求、暂不需要原子提交，选 **B** 并把 `exactly_once` 继续标 unsupported。**不建议**在没有 DAG/EOS 变更决策的情况下先写实现。

### 批准后的收益 / 代价

- **收益**：DAG 可把多分支、分支内状态与重试放进一个 task，减少 topic 接力的偏移边界和运维任务数；EOS 可消除内部 topic/状态/offset 的重复与半批；两者都能按 opt-in 交付，旧路径保持至少一次。
- **代价**：DAG 要改执行器、列式路径、view/editor；EOS 要决定 producer 状态、事务协调者、offset 归属、read_committed、旧 leader/截断恢复；可能需要单独的 leader epoch/fencing 立项。未过门禁前不能宣称支持。
- **不做的代价**：多分支只能继续拆多 task + topic；汇合靠接力；内部流水线重复仍靠 outbox 与接收端幂等；跨分支原子提交不可能。

### 需要你确认

> 「同意以 `main@v0.1.8` 为基线，修订决策 78/260；在真实需求成立的前提下，授权 DAG 与内部 EOS 分期立项；默认至少一次不变，未过门禁不声明 supported。」

---

## 2. EOS 首个诚实闭环做到哪（已选 A）

### 来龙去脉

- 当前一批数据的顺序大致是：源读取 → 变换 → DLQ（可选）→ sink flush → 状态提交；消费组的 offset 由另一条路径提交（集群/单机的 `GroupRegistry` → `groups.json`，成员心跳/下一 pull 开头提交）。
- 这意味着三条现实的「重复窗口」：
  1. sink 已写成功、状态尚未提交时崩溃：重启后重放，sink 重复、状态可能重算。
  2. 状态/进度已提交、消费组 offset 尚未提交时崩溃：重启后重放，sink 和 DLQ 重复、状态可能再次应用。
  3. 多 sink：A 成功、B 失败或崩溃，A 可能随重试再次写；`outbox` 只是每 sink 的进度标记，标记本身也可能丢，仍要求接收端幂等。
- 现有状态不是「一个全局面」：单分片 state + progress 可以同帧，但远程多分区状态是每 shard 独立追加，**不是跨分区事务**；消费组 offset 在 `groups.json`，Kafka 源的 offset 在 Kafka broker，topic 源用 `--resume` 标记。把「所有源、所有汇、所有状态」一次纳入事务，等于同时处理多套外部事务系统。
- 因此设计稿建议先选一个**窄闭环**：由一个内部源、内部算子状态、一个内部 topic sink 组成，把这批的 offset、状态、输出提交放进同一事务。这仍需要 C0 先决定 offset 存放/协调者/leader 围栏，但它是一个可以在本地集群内用崩溃注入证伪的范围。

### 为什么现在要拍板

- 如果首期范围定得太大（含 Kafka 源/汇、多 sink、HTTP/DB），EOS 会变成多个异构系统的分布式事务；不仅工作量失控，还容易把「内部原子」说成「端到端恰好一次」。
- 如果首期只做「幂等生产 + 事务协调」，却没有一个端到端消费/状态/sink 闭环，用户无法使用，也无法证明 EOS；容易停在「协议能力」层面。
- 反过来说，如果接受窄闭环，C1–C3 的协议/事务原语就有了明确的验收目标，C4 能先交付一个可用的、诚实的 EOS 子集。

### 可选方案

| 方案 | 内容 | 好处 | 代价/风险 |
| :--- | :--- | :--- | :--- |
| **A 窄闭环（推荐）** | group/topic 源 → 有/无状态算子 → 单个内部 topic sink；消费 offset + 状态 + 输出同一事务；先单状态分片/单分区；不支持的组合按名拒绝 | 第一个可证伪的端到端 EOS；不接线外部系统；后续可扩展 | 覆盖窄；可能要重构 offset 存储/协调路径；Kafka 源/汇、多 sink、外部 sink 暂不支持 |
| **B 先做 Kafka 源/汇 EOS** | 以 Kafka 事务 API（InitProducerId transactional_id、AddPartitionsToTxn、EndTxn、TxnOffsetCommit、read_committed）为核心 | 直接服务 Kafka 生态；可用真实 Kafka 作外部锚 | Kafka offset 在 broker、内部 state/offset 在 Moonflux；两套事务不能天然原子；仍需 2PC 或分别承诺；还受 Kafka 版本/客户端协议约束 |
| **C 全量 EOS** | 所有源、多 sink、Kafka、HTTP/DB/文件都纳入 | 表面一次到位 | 外部系统没有事务/幂等协议时不可能；多套协调者/2PC；复杂度和验证成本爆炸 |

**推荐**：**A**。先交付内部闭环；C5 再扩多 sink、DAG 原子、Kafka 事务 API、外部 sink 契约。Kafka 事务是一项独立能力，不与内部 EOS 混为一个承诺。

### 批准后的收益 / 代价

- **收益**：对受支持的内部流水线，read_committed 下可见输出不重复、状态不被重复折算、offset 不越过未提交输出；为 DAG 多分支原子提交提供基础；用户可在需要时 opt-in，默认至少一次不变。
- **代价/边界**：首期不能覆盖 Kafka 源/汇、HTTP/MQTT/文件/DB sink 与多状态分片；可能需要把组 offset 从 `groups.json` 迁入事务协调路径；旧 leader/截断恢复可能需要更强 fencing；未在门禁内的组合必须按名拒绝，不能静默退回至少一次。
- **不做的代价**：内部 topic 流水线仍会重复写/重复折算；只能继续依赖 outbox + 接收端幂等，无法做到跨分支原子提交。

### 需要你确认

> 「EOS 首期接受 A：group/topic 源 + 状态 + 单个内部 topic sink + 消费 offset，先单状态分片/单分区；Kafka 源/汇、多 sink、外部 sink 分阶段，不在首期承诺。」

---

## 3. Kafka 标准 consumer group 互操作是否本期做（未选择；暂按本期不做）

### 来龙去脉

- 当前 Moonflux 的 Kafka 消费组使用**自用协议** `moonflux/single-partition`：每个源固定一个分区；多分区源会把每个分区展开成独立读取器，各自作为独立成员加入同一个组。组 leader 按 `member_id` 排序把每个固定分区分给第一个请求者，follower 得到空 assignment 但继续心跳；offset 用 OffsetFetch/OffsetCommit 管理；目前没有 LeaveGroup、static membership、group admin/lag 指标等。
- 这套协议是为 Moonflux 自己的源/组协调而写，能支持「源多分区、各自成员、至少一次提交」。它**不是** Kafka 标准 `consumer` 协议，所以 Java range/sticky 消费者不能与 Moonflux 加入同一个组；这是决策 256 明确写下的边界，不是实现遗漏。
- 要和标准消费者互操作，需要实现 `consumer` 协议类型、ConsumerProtocolMetadata/Assignment、range/sticky 分配、一个成员持有多个分区、标准 member metadata、LeaveGroup/重平衡流程，并与当前组协调逻辑/offset 语义协调；测试还必须用真实 Kafka broker + 独立客户端（Java/kafka-python）做锚，不能只靠自写 broker。

### 为什么现在要拍板

- 这项能力**不被内部 EOS、单任务 DAG、CEP 直接依赖**；把它排进关键路径会显著推迟三条主线的交付。
- 但它有真实价值：如果有 Java 消费者与 Moonflux 分享同一个消费组、要复用标准监控/运维、或做渐进迁移，自用协议不够用；没有这个需求，做出来也只是多一套协议维护面。
- 它是「外部互操作」需求，需求是否真实存在只有你能判断；建议显式决定「本期做」或「按触发条件另立项」，避免悬而未决。

### 可选方案

| 方案 | 内容 | 好处 | 代价/风险 |
| :--- | :--- | :--- | :--- |
| **A 本期不做，按触发（推荐）** | 保留自用 `moonflux/single-partition`；文档继续明确不互操作；只有出现真实共享组/迁移需求才立项 | 保护 EOS/DAG/CEP 关键路径；不增加协议维护面 | 仍不能与 Java 消费者同组；混合部署需要分属不同组 |
| **B 本期实现标准互操作** | 新增标准 consumer 组协议、range/sticky、单成员多分区、LeaveGroup 等；可能保留自用协议兼容或迁移 | 与 Kafka 生态共组；迁移/运维更顺 | 大工程；需真实 Kafka 外锚；与现有组协调/offset 逻辑交织；测试和兼容矩阵投入高 |
| **C 直接替换自用协议** | 只用标准 consumer 协议 | 协议面少 | 破坏已有行为/用户；还需处理旧版本兼容；不建议 |

**推荐**：**A**。当前 `partitions=all`、记录分区列、多分区 sink 是更直接、更依赖内部能力的 Kafka 补口；标准组互操作单独按触发立项。

### 批准后的收益 / 代价

- **收益（若做）**：Moonflux 与 Java/kafka-python 消费者可在同一标准组内协作，复用现有 Kafka 消费组运维与工具；渐进迁移更容易。
- **代价（本期不做）**：不能和标准消费者同组；需要把 Moonflux 的消费组单独部署/迁移。
- **若批准本期做**：D3 成为承诺项，从支撑线变成需排期的独立项目；计划中 CEP/DAG/EOS 的关键路径需让出资源，且必须增加真实 Kafka 外部锚。

### 需要你确认

> 「本期不做 Kafka 标准消费组互操作（D3），保持自用协议边界；仅当出现真实共享组/迁移需求时另立项。」或「本期要做 D3，接受其为独立大项并重排关键路径。」

---

## 4. FlowSpec 是否暴露 `dedupe`/`counter`/`timeseries`/`analytic` 的 TTL（已选 B）

### 来龙去脉

- FlowSpec 起初是**规则 DSL**：规则 `kind` 编译为固定的算子链——`consecutive → keyfield + threshold-run`、`aggregate → keyfield + aggregate`、`absent → keyfield + timeout`、`sequence → keyfield + sequence`；`transforms` 只允许 `mbel-record`/`join`。因此 FlowSpec 的 `key_ttl` 已经覆盖它支持的**全部四种规则**。
- 你清单里的 `dedupe`/`counter`/`timeseries`/`analytic` 是 PipelineSpec 里的**有状态算子**（`builtin`/`wasm` 变换），它们**不是 FlowSpec 规则**，FlowSpec 也没有通用 operator step。因此「FlowSpec 暴露它们的 TTL」不是加四个字段，而是先要有一条把任意算子放进 FlowSpec 的路。
- 现有 8 个算子的 TTL 在 PipelineSpec 层面是真实可用的；FlowSpec 不足是**DSL 可达性**，不是 TTL 正确性。并且，这四个算子今天无法经 FlowSpec 使用，所以不存在「以前能配、现在缺 TTL」的回归。

### 为什么现在要拍板

- 这决定了 E2 是「小字段片」还是「新 DSL 能力」：前者不存在，后者会扩展 FlowSpec 的配置面、校验面与安全面。
- 如果 FlowSpec 是团队的主要编写入口，长期应统一；如果 PipelineSpec 才是这些算子的使用面，为 TTL 单独做 FlowSpec 扩展收益有限，不如把资源投向 EOS/DAG。
- 还有设计顺序问题：如果未来 DAG 的 FlowSpec 接入也要设计「算子/节点」模型，现在临时加一个 operator step 可能与未来模型不一致；最好一次设计，而不是先补四个规则再拆。

### 可选方案

| 方案 | 内容 | 好处 | 代价/风险 |
| :--- | :--- | :--- | :--- |
| **A 本期只在 PipelineSpec 使用（推荐默认）** | FlowSpec 的 TTL 继续只覆盖已有四种规则；这四个算子的 TTL 只在 PipelineSpec 配置；文档明确 | 保护关键路径；不扩 FlowSpec 面；没有功能倒退 | FlowSpec 用户无法用这四个算子及 TTL；DSL 一致性不足 |
| **B 加通用 operator step / 规则** | FlowSpec 支持引用 catalog 算子（id@version、config、key/eventTime/schema），再暴露 `key_ttl` | 统一 DSL；所有算子/TTL 可达；为以后 DAG/算子组合打基础 | 中大型设计：配置校验、schema、密钥/表达式、安全/信任边界、报错路径；可能引入运营商配置面；需独立设计/门禁 |
| **C 为四个算子各加专门规则 kind** | 为 dedupe/counter/timeseries/analytic 各设计 FlowSpec 规则 | 对用户直观；校验集中 | 规则数量膨胀；复用/扩展较差；TTL 之外还要暴露各自全部语义；不推荐 |
| **D 只给已有规则加 TTL** | 没有新算子可达性 | 无 | 对这四个算子不可达；不成立 |

**推荐与拍板**：技术默认建议是 **A**（本期不扩 FlowSpec）；如果 FlowSpec 是你们的主入口、必须让这四个算子也进 DSL，则把 **B 升级为独立的 FlowSpec 算子可达性项目**（在 DAG/CEP 设计之后或并行），而不是只为 TTL 加四个字段。C 不推荐。**本轮已拍板选 B**：把 FlowSpec 可达性作为独立里程碑（E2，需处理 config 校验、key/eventTime/schema 与信任边界），再暴露四个算子的 `key_ttl`；A 保留为对比方案。

### 批准后的收益 / 代价

- **收益（选 B）**：FlowSpec 用户可直接使用这些算子并配 TTL；统一声明面；为未来 FlowSpec→DAG 的节点/算子模型提供基础。
- **代价（选 B）**：增加 FlowSpec 配置/校验/安全面；需要决定 `config` 的信任边界（可信 catalog/算子）、`key`/`eventTime` 如何映射、错误如何暴露；需要端到端门禁。
- **选 A 的代价**：FlowSpec 继续与 PipelineSpec 在这四个算子上割裂；使用这些算子的用户需写 PipelineSpec；后续若要做，仍需补上 B。

### 已拍板

> 选 B：FlowSpec 算子可达性作为独立里程碑 E2，先处理 config 校验、key/eventTime/schema 与信任边界，再暴露四个算子的 `key_ttl`。

---

## 5. 在线键空间再均衡是否本期做（已选 A）

### 来龙去脉

- 状态是**键控主题**：`spec.state.topic`；远程 cluster-data 状态主题有多分区时，宿主按完整物理键做 FNV-1a 64 哈希 `% P` 选择 shard；P 在打开时固定；普通状态分片各自追加，宿主元数据分片最后追加；`open_remote` 启动时重放全部分区。
- `state migrate` 是**离线**工具：重放源主题的活键视图，按目标分区数重新哈希，写入一个新建的、全部分区为空的目标主题；调用方必须停止写入，工具不检查/不强制 writer 租约；迁移失败要换新目标，不能重跑已写目标。
- 现在的缺口：没有运行中 owner/租约/围栏，没有键范围交接，没有按 key range 的进度标记，不能防止两个管道同时写同一状态主题；无在线再均衡/自动迁移。还有一个现实风险：直接 `topic alter --partitions` 增长状态主题，旧分片中的行可能在新布局重启重放时覆盖新分片的值（P 变大，哈希分布改变，旧行仍在旧分区）。
- 真正的「在线 key 空间再均衡」不只是搬数据：它要把 key 范围的所有权从一个运行实例交给另一个，同时交接状态、输入 offset、在途批次，期间不能双写、丢状态或重复折算；没有 owner 围栏/交接协议，半成品会直接变成数据正确性问题。

### 为什么现在要拍板

- 在线再均衡与 EOS/offset/leader 围栏强相关；如果先于 EOS 做，会缺少事务/围栏基础，容易用临时约定掩盖双写风险。
- 当前真实的业务触发未必存在：如果管道不频繁扩分区、不做 active/active、单 key 空间没有超过节点/视图容量，离线迁移 + 重启就是可接受的。为它投入 XL 级工程会挤占 DAG/EOS/CEP。
- 不管是否做在线再均衡，**状态主题增分区护栏**都应立即做：它是今天就能避免数据回退的低成本修复。

### 可选方案

| 方案 | 内容 | 好处 | 代价/风险 |
| :--- | :--- | :--- | :--- |
| **A 本期只做护栏与离线迁移（推荐）** | 拒/警告状态主题 `topic alter --partitions`，要求 `state migrate`；保留离线迁移与重启续算；写清触发表 | 低风险；避免当前旧分片覆盖新值的隐患；不阻塞主线 | 不能无停机扩分区；不能 active/active/热备；大 key 空间迁移需停机 |
| **B 做更强的离线交接** | 加 writer 租约/owner 标记，`state migrate` 拒绝活跃写者，交接/切换手册化 | 降低误操作；仍可在受控窗口迁移 | 仍需停机/切换；不能解决动态再均衡；是中间态 |
| **C 做完整在线再均衡** | owner 注册/租约/fencing、键范围分配、状态+offset+在途批次交接、失败恢复、与 EOS 联合门禁 | 无停机扩缩容、active/active、热 key 迁移、无重启换主 | XL 级；依赖 EOS/围栏/offset；失败模型复杂；需要新协议与新门禁；容易与当前单写者假设冲突 |

**推荐**：**A**。立即做状态主题增分区护栏与迁移说明；触发条件（见下）出现后，先做 B 的受控交接，再评 C。**不建议本期直接做 C**。

### 批准后的收益 / 代价

- **收益（A）**：避免当前最危险的状态回退；不需要维护新的 owner 协议；离线迁移/重启续算继续可用。
- **代价（A）**：扩分区需要停写、迁移、重启；不能在不中断的情况下改变状态分片；不支持多实例同时处理同一状态键空间。
- **若批准 C**：需要单独立项，前置至少包括 EOS 的围栏/事务基础、owner 租约、按 key range 的进度、双写防护、失败恢复与真实故障注入；会明显推迟主线。
- **触发条件（建议写进计划）**：① 需要在线扩状态分区/更改分片数且不能停机；② active/active 或热备有状态管道；③ 单 key 空间超过节点/视图容量且无法通过重启/迁移解决；④ 无重启迁移成为硬性要求。

### 需要你确认

> 「本期不做在线键空间再均衡（C）：只做状态主题增分区护栏与离线迁移说明；当出现在线扩分区/active-active/无重启迁移的真实需求时另立项，并先做受控交接。」

---

## 6. 本轮拍板结果与后续

| # | 拍板 | 对计划的影响 |
| :--- | :--- | :--- |
| 1 | **C**：重开 DAG 与内部 EOS，分片立项 | 修订决策 78/260；DAG 与 EOS 进入正式计划；仍按片过门禁，默认至少一次不变 |
| 2 | **A**：EOS 窄闭环 | C4 首期只支持 group/topic 源 + 状态 + 单个内部 topic sink + 消费 offset；其余按名拒绝 |
| 3 | **未选择**（暂按本期不做） | D3 不进关键路径；如确认要做，需独立立项并重排关键路径 |
| 4 | **B**：FlowSpec 通用 operator step/规则 | E2 升级为已立项的 FlowSpec 可达性里程碑；先处理 config 校验、key/eventTime/schema、信任边界，再暴露 `key_ttl` |
| 5 | **A**：只做状态主题增分区护栏与离线迁移说明 | E5 在线再均衡本期不做；状态主题增分区拒绝/警告与 `state migrate` 说明立即进入 E1 |

**已执行（2027-01-01）**：

1. 已回填 README 决策 318（DAG 与内部 EOS 立项、窄闭环）、319（FlowSpec 算子可达性）、320（状态主题增分区护栏 + 状态编码版本契约）、321（A0 事件时间水位），并同步 roadmap / feature-matrix / 相关文档对账。
2. 已写 C0 设计稿 [`eos-c0-design.md`](eos-c0-design.md) 与 A0 设计稿 [`event-time-watermark-design.md`](event-time-watermark-design.md)；C1+/B1/E2 仍待设计/实现；关键文档漂移已对账（flow-spec/feature-matrix/production-readiness/operator guide/state migration/user guide）。
3. 已实现 E1 立即护栏（`e2e-p209`/`p210`）与 A0 事件时间水位（`e2e-p211`，原忙流复现已转绿提升），均进 `gates.sh`。

**已执行（2027-01-02）**：

1. C0 推荐项已成文（README 322）：能力协商 + MFB v2、SC/serve 协调者、offset T1、租约围栏；B1/E2 设计草案已出。
2. C1 第一片已落地（README 323）：MFB v2 编解码、能力尾段、`CMD_INIT_PRODUCER` + `producers.json`、standalone `serve` 每分区 5 批去重窗口与旧 epoch 立即围栏、重启从 v2 帧恢复、v2 段 compaction/retention 保护；新增 `e2e-p212` 3/3。
3. C1 集群第二片已落地（README 324）：SC 发身份（`producers.json` + HA 保存前复检）、数据节点 v2 生产（Node-only `CMD_PRODUCER_EPOCH` 向 SC 查当前 epoch，未知/未签发/旧 epoch 立即拒绝）、leader 迁移后窗口重建、SC 重启后注册表与旧 epoch 围栏；新增 `e2e-p213` 3/3。**当时 C2–C4 未实现**（C2 后续由第 18 项/README 340 落地为原语；C3/C4 仍未实现）；C1 剩余故障/混版/SC-HA 门禁与 producer 状态快照/回收未完成。
4. B1 图 IR/编译器已落地（README 325）：`spec.graph` + `$source` + `transform`/`merge(union)`/`sink` + `edge_routing`（first-match/all）；`graph_from_legacy`、环/可达性/merge schema/上限校验、host mbel 条件钩子；`parse_spec` 仍拒绝 graph；新增 `e2e-p214` 4/4（B4 后更新为 plan 接受合法图、环按路径拒绝）。B2–B4 已后续落地（见 5–7）。
5. B2 图运行期已落地（README 326）：`pipeline run --spec` 识别 graph 并走 `GraphRuntime`；拓扑执行、first-match/all 路由与 no-hit 计数、逐分支 state scope、每节点 watermark/finish、按 sink 的 outbox/重试、列式拒绝；旧线性路径不变；新增 `e2e-p215` 5/5。
6. B3 union merge 已落地（README 327）：merge 输出入边并集（边声明顺序）、显式重复保留、单输入合法；当时 keyed/barrier 按名拒绝，后续由 README 334 扩展（见 12）；新增 `e2e-p216` 3/3。跨分支不原子。
7. B4 通用图暴露已落地（README 328）：`pipeline plan`/`apply`/`view` 与 task set 接受 `spec.graph`；graph plan 声明 `topology=general-dag; branching=edge-routing; general_dag=supported; dag_atomicity=unsupported` 并列出节点/边；apply/list/upsert/replace、`--set` 的 bare+stored graph 任务、`run --name`、图 diff、view 的 merge/route/`when`、非法边按名拒绝；集群 `apply --remote`（单 spec 与 `--set`）/`list --remote`/节点采纳/本地 `run --name` 同样支持 graph，SC 与节点校验边条件；线性路径/字节不变；`p172` 更新为线性 + opt-in graph 两条声明，`p214` 同步；`e2e-p217` 当前 9/9。**后续收口见 8**。
8. DAG 收口已落地（README 330）：plan 边校验（非法 `when` 在 plan 阶段按名拒绝）与 graph↔linear 同名任务切换输出 `topology switch: ... (full replace)`；新增 `e2e-p218` 4/4（图内 join 具名附加源、两个 as-of 节点逐节点状态隔离与跨重启持久化、图内 DLQ 与默认 fail-closed）与 `e2e-p219`（当前 5/5：按节点 no-hit stderr 报告、`moonflux_pipeline_dropped_total`、telemetry 的 `dropped`/`dropped_total` 及后续 per-node/edge 指标、sink 重试）；`e2e-p217` 9/9。
9. DAG 观测收口已落地（README 331）：`spec.graph.on_no_match`（默认 drop / opt-in dead_letter，需要 `spec.dead_letter.topic`）、no-match DLQ 信封（`task`/`node`/`reason`/`graph-route#<idx>`，保留原始字节）、plan/view/diff 策略呈现、无界闭集标签的 per-node dropped / per-edge matched/rejected/dropped 与 sink 重试指标、telemetry 明细；新增 `e2e-p220` 5/5、`e2e-p219` 5/5。**仍未做**：跨分支/多 sink 原子（C5）、通用 keyed/barrier join、FlowSpec DAG、编辑器图渲染、分布化/列式图执行。
10. 统一 Plan 内核与集群 plan/diff 已落地（README 332）：`planning.mbt` 共享 `task_plan_body`/`plan_task_set`/`render_task_set_plan`（本地 plan 输出逐字不变）；`CMD_CLUSTER_PIPELINE_PLAN`（Root-only）与 `pipeline plan --remote <sc> [--set|--replace]` 只读计算（不写不 bump、坏图按边路径拒绝且 revision 不变）；`plan_id` 可由 `apply --remote --plan-id` 钉住，stale 按 `stale_plan:` 拒绝不写；新增 `e2e-p221` 7/7。**边界**：不支持 `--points` 集群计划、本地 plan 仍只 upsert、部署期 traps 仅 apply 写日志、不声明原子/CAS。
11. MCP graph 已落地（README 333）：`moonflux_pipeline_plan`/`apply` 接受 opt-in `spec.graph`（`parse_graph_document`；线性仍 `parse_spec`）；plan 返回 `topology`/`semantics`/`graph`/结构化 `diff`（nodes/edges + policy）/`topology_switch`/共享 `task_plan_body` 的 `plan` 行并与 CLI plan 对齐；`plan_id` 含完整 graph 文档与 data dir，confirm/stale 拒绝不写；apply 复用发布期校验（transform/函数集/边条件）并保存 graph IR，与 CLI apply 任务等价且可 `pipeline run --name`；坏边/悬空边/缺 DLQ 主题保留 CLI 路径与措辞；新增 `e2e-p222` 6 腿。**边界**：仅本地 data dir；不含远程集群、`--replace/--set/--points`、删除/启停/长时运行；无编辑器 graph 渲染、FlowSpec DAG、任意 DAG 或 Skill 模板 graph；不改变至少一次与非原子边界。
12. W2 keyed/barrier merge 已落地（README 334）：`merge` 新增 `mode:"keyed"`（按 key 分组、不等待）与 `mode:"barrier"`（每 key 等齐所有入边后整组按边序释放，轮次为宿主持久状态并跨运行恢复；EOF 未完成保留并报 pending）；keyed/barrier 需非空 UTF-8 key；barrier 需 state 主题与 ≥2 入边；每 key 1024 条与 state view 上限 fail-closed；plan/view/diff 显示模式；新增 `e2e-p223` 5/5（`e2e-p216` 更新为 3/3）。**边界**：这是 merge 的 keyed/barrier 语义，不是通用 keyed/barrier join（无窗口/多侧匹配）；跨分支仍不原子，barrier 整组释放不是事务。
13. W2 列式图执行已落地（README 335）：`apps/columnar-batch/graph_stream.mbt` 为 `spec.graph` 提供按批列式快速路径（类型化列、列式边条件与 first-match/all、union/keyed merge、多 sink、计数器/状态/`node_ms` 对齐）；支持 mbel-record 列式子集与状态内置算子；每条源→sink 路径须有值重建 transform（保原始字节），否则整图留行式；auto 在暂存状态前整批回退，`--engine columnar` 按名拒绝子集外图形（barrier/dead_letter/join/as-of/watermark/无 transform/列形状不一致等）；新增 `e2e-p224` 5/5（`e2e-p215` 更新为 5/5、`e2e-p188` 7 腿）。**边界**：仍至少一次、跨分支不原子；无图级并行/分区与分布式 stage；离线 `pipeline batch` 仍线性 file→file；不声明性能数字。
14. W2 分区/并行图执行已落地（README 336）：`spec.graph.partitions`（1..16）与可选 `partition_by` 把源记录及 join/as-of 右源按 key 原始字节（空 key 固定 lane 0）或 mbel 表达式 JSON 文本的 FNV-1a 64 分派到 N 个独立 lane；每 lane 独立编译链、`{state_scope}/part/{p}/dag/{node}` 状态/barrier 命名空间与 rights 子集；同批按 lane 顺序调度，sink 输出按 lane 顺序拼接，计数/边计数/`dropped_by_node`/`barrier_pending` 聚合、`node_ms` 每 transform 一项（各 lane 之和）、DLQ `pipeline` 带 lane 作用域；plan `graph partitioning:`、view `partitioning`、diff `~ partitioning:`、MCP `graph.partitioning`；plan/apply/run/SC/节点采纳/MCP 校验 `partition_by`；分区图仅行式（auto 回退、columnar 拒绝）；新增 `e2e-p225` 8 腿、`core/pipeline` 33/33、`apps/moonflux` 138/138。**边界**：本切片交付分区/并行语义（lane 独立可并行调度），单进程内按 lane 顺序执行，未启用 OS 线程/子进程物理并行或分布式 stage；改变 partitions/partition_by 不迁移旧状态；仍至少一次、跨 lane 不原子；不声明性能数字。
15. W2 分布式 stage 已落地（README 337）：`pipeline stages -f spec.json --stages N [--targets a,b] [--data-plane local|cluster] [--format plan|set]` 把线性 pipeline 的 transforms 连续均衡切成 N（2..16）个普通 stage 任务 `<name>-stage-<i>`，中间以 `<name>-stage-<i>-out` topic 继电；stage 0 保留原 source、最后 stage 保留原 sinks，原 state 存在时每 stage 派生 `<name>-stage-<i>-state`；`--format set` 输出标准 task set（既有 `plan --remote --set` 只读 / `apply --set`）；local 模式共享 data dir 用 `runner --worker` 分进程运行；cluster 模式要求 topic 源 + topic 汇 + 每 stage 一个 target，stage 1+ 用 group source（提交 offset 续读），worker 以 `runner --cluster-data` 读本地 task set、数据/topic/state/group 走集群；`pipeline run --cluster-data`/`runner --cluster-data` 需 `--control`；新增 `e2e-p226` 5 腿、`apps/moonflux` 白盒 141/141；回归 p225/p50/p136/p48/p59/p58/p60/p157/p131。**边界**：不把 stage set 发布到 SC task set（数据节点会采纳已发布 chain 做读路径变换，与 stage chain 冲突），cluster 为静态 target 本地放置；图 DAG 跨 stage 分布、SC 调度 stage 任务、跨 stage 原子、自动声明 topic、单进程物理并行未做；至少一次；stage 0 topic source 与 local 中间 topic 无提交 offset；改 stage 数不迁移状态。

16. W3 FlowSpec E2 通用算子规则 + 单任务 DAG 已落地（README 338）：[E2] `rules.<r>.kind:"operator"` 只接受 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的 8 个键控有状态算子（`std.aggregate`/`std.analytic`/`std.counter`/`std.dedupe`/`std.sequence`/`std.threshold-run`/`std.timeout`/`std.timeseries`），`operator` 必须 `id@version`（不接受 wasm 路径/模块文件）；FlowSpec 注入 `time_field`/`time_format`/`key_ttl_ms`、`config` 不得重复声明三键；`key_ttl` 映射 `key_ttl_ms`（`std.dedupe`/`std.counter` 的 0 = 关闭并沿用历史状态编码）；`emits.schema` 与结果 schema/key 引用校验；manifest `state.ttl` + 生成器 `TTL_CAPABLE` + `operator describe` 的 `state keyed=...; encodingVersion=...; ttl=...` 行 + MCP `state.ttl`；四种子规则不改道。[W3] 多规则/多结果 FlowSpec 可选顶层 `dag`（`routing` all/first-match、`on_no_match` drop/dead_letter、`edges` from `$source`/规则→规则、可选 `when`；多入 union 合流、多出分支、规则链、结果 sink 自动；单主源；`steps`/`result_bus` 互斥）编译为**一个** `<flow-id>` `spec.graph` 任务（节点 `p<i>`/`r<i>-when`/`r<i>-<j>`/`r<i>-p<j>`/`o<j>` 确定；128/512 上限）；状态 `{state_scope}/dag/{node_id}`、state/DLQ topic 用顶层本体（不派生 `-r<i>`）；行式图运行时（auto 回退、columnar 按名拒绝）；仍至少一次、跨分支/多 sink 不原子；无 `dag` 多规则仍是任务级 topic 接力；`flow plan` 打印 dag/规则→节点/逐节点/逐边，`flow apply` 写 graph 任务，`flow run`/`pipeline run --name` 执行，MCP `moonflux_flow_plan`/`apply` 返回 dag 节点/边并同样校验/保存/可运行；`p172` 两条声明不变。新增 `e2e-p227-flow-dag-operator.sh`（**6 腿**，all pass，E2 与 DAG 共用）；`core/flow_test` 41/41（新增 7 条）、`apps/moonflux` 白盒 141/141、`apps/operator-logic` 白盒 12/12；回归 p73/p74/p88/p189/p207、p194–p198、p202、p214–p226 通过；`gates.sh fast` 19/19（native 705/705、wasm-gc 487/487、js 14/14）；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。**边界**：`dag`+`result_bus`、FlowSpec DAG 分区 lane/跨 stage 分布、编辑器图渲染、任意 wasm/非 catalog/非键控/无 TTL 算子、四种子规则改道、新 EOS/原子能力均不含；本项取代此前第 9–15 项中「FlowSpec DAG 未做 / E2 未实现」的边界陈述（历史条目保留原貌）。

17. W3 编辑器 graph 渲染已落地（README 339）：`core/pipeline/view.mbt` 的 graph view 模型加法 `edge_routing`（`first-match`/`all`，`VIEW_MODEL_VERSION=1`，线性 view 不变）；`apps/editor-kernel` ABI 5→6，`mf_editor_view`/`mf_editor_validate` 经单一 reader 用与 CLI 相同的 `@pipeline.parse_graph_document`/`@spec.parse_spec` 接受 `spec.graph` 与线性文档（view 与 `pipeline view` 逐字节一致；validate graph 返回 `topology:"general-dag"`/`edge_routing`/`on_no_match`/`partitioning?`/`runnable`/`nodes`/`edges`，线性保留 process 列表；坏图/坏 JSON 结构化拒绝）；页面 load-spec（`#spec-load`、load/back-to-builder、模式指示）与 general-DAG 渲染器（元信息、按模型顺序的节点与 merge union/keyed/barrier 细节、挂在 source 下含 `when` 的路由边；线性链渲染不变；页面不推导拓扑）；加载的线性 spec 可部署，加载的 graph 文档 **render-only**（deploy/run/consume 禁用 + guard；`serve apply` 仍线性；图任务经 `pipeline run`/`flow run`）；`window.moonfluxEditor` 增 `view`/`loadSpec`/`clearLoadedSpec` 与 `loaded`/`loadedGraph`/`activeName`/`activeTopic`。新增 `e2e-p228-editor-graph-render.sh` **3 passes**（注册在 p39 后）；编辑器 JS 测试 17/17（+3）；`gates.sh fast` 19/19（native 708/708、wasm-gc 490/490、js 17/17）；回归 p39 5/5、p40 5/5、p53 4/4、p217 9/9、p172 4/4；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。**边界**：渲染切片——无图编辑/改边/加节点、无布局引擎/像素门禁（DOM stub + 人工浏览器阶段）、浏览器不渲染/编译 FlowSpec DSL、无编辑器侧 mbel 边 `when` 校验（节点/CLI apply 校验）、不支持从编辑器部署/消费 graph；MCP 不变；本项取代此前第 9–16 项中「编辑器图渲染未做」的边界陈述（历史条目保留原貌）。

18. 内部 EOS C2（事务协调者 + 分区标记 + LSO 视图，原语非 EOS）已落地（README 340）：MFB v2 `txn_flags` DATA=1/COMMIT=2/ABORT=4 与 `txn_id`（flag/txn_id 在 CRC 内）；新增 `CMD_TXN_BEGIN=56`/`ADD_PARTITIONS=57`/`COMMIT=58`/`ABORT=59`/`STATUS=60`/`MARKER=61`/`LOG_STATE=62`（JSON 载荷）与 `HELLO_CAP_TRANSACTIONS=2`（serve/SC/数据节点 caps=3；p212/p213 能力断言按位）；serve/SC 协调者写 `<data-dir>/transactions.json`（fsync+rename；损坏/未知字段按 `ERR_STORAGE` 拒绝不重置），决定先于 marker，重复 commit/abort 幂等，超时默认 60000ms（1..3600000；无后台定时器，按需观察），producer epoch 围栏复用 `producers.json`（新 epoch 不能接管旧 epoch 事务，旧 open 事务只由超时退役）；marker 为零记录 v2 帧（不消耗偏移、不是用户记录；经分区 leader 校验参与者 + 持久决定，幂等）；`CMD_TXN_LOG_STATE` 返回 `leo`/`lso`/`markers`/`open`，`LSO=min(open 首偏移, LEO)` 纯帧推导；`flags=DATA` 走 `append_transactional` 复用 C1 去重/epoch/sequence 机；C2 **不做读过滤**（旧读路径仍见 open/committed/aborted 数据）；角色：serve 本地 7 条、SC 协调者命令（`producer_fence`）并拒 MARKER/LOG_STATE、数据节点拒协调者命令并处理 MARKER/LOG_STATE、`TXN_STATUS` Node-only（tenant-bound 拒）、协调者不可达 fail-closed；权限 `BEGIN/ADD/COMMIT/ABORT/MARKER`=ReadWrite、`TXN_LOG_STATE`=数据读、`TXN_STATUS`=Node；metrics 预注册；无新 CLI 动词（`scripts/txn_probe.py`）。新增 `e2e-p229-eos-transactions.sh` **5 passes**（注册在 p213 后）；`apps/moonflux/txn_wbtest.mbt` 6 条；`core/protocol` 19/19、`core/log_test` 36/36；回归 p212 3/3、p213 3/3、p172 4/4；`gates.sh fast` **19/19**（native 716/716、wasm-gc 492/492、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**边界**：C2 是原语不是 EOS——C3 read_committed/LSO 读过滤与状态重放可见性、C4 offset/状态/输出同事务与 `delivery.transactional`（仍 `unknown-field`）、C5 多 sink/DAG 原子与 Kafka/外部 sink EOS 均未做；无 leader epoch、无后台超时定时器、无 SC-HA leader-move/旧 leader 接管专项门禁；协调者不持久首偏移/marker（分区日志是真相）；事务 id 十进制、参与者上限 64；旧二进制按 `UnsupportedVersion`/未知命令拒绝 v2/事务命令，旧读路径无可见性保护。**（2027-01-02 补注：p229 为 RF=1，不证明 marker 复制；零记录 marker 原先未随按偏移复制到达 follower，该缺口由 C3 的 RF=2 换主门禁暴露，修复与证据见第 19 项补口、`882c245`、README 341。）**
19. 内部 EOS C3（`read_committed`/LSO 读可见性与状态重放已提交视图，原语非 EOS）已落地（README 341）：新增 opt-in 读命令 `CMD_FETCH_READ_COMMITTED=63`/`CMD_FETCH_PARTITION_READ_COMMITTED=64`（同旧 fetch 载荷/应答；旧帧逐字节不变；旧节点按未知命令拒绝）与 `HELLO_CAP_READ_COMMITTED=4`（serve/SC/数据节点 caps=7（C2 时 3），客户端 HELLO 请求宣告 7 位）；客户端 `Consumer` 记 caps + `supports_read_committed()` + 四个 read_committed fetch 方法，无 bit2 按结构化 Protocol 错误 fail-closed；两条命令为数据读（Node 不允许、handler 内 topic 读授权），SC 返回 `ERR_WRONG_ROLE`，metrics 预注册、无额外 CLI 动词（唯一新开关 `consume --read-committed`）；`core/log` 新增 `CommittedWindow{entries,scan_end}` 与 `read_committed_bounded`（可见 = `< LSO` 的非事务记录 + 有 commit marker 的事务记录；open/aborted/`>= LSO` 跳过；marker 非 entry；同事务同时有 commit+abort 按 hidden；`max_records` 计已检查原始记录（含 hidden），`max_bytes` 限应答；`scan_end` 跨 hidden 前进不越 LSO——自然扫完报 LSO、预算停下报精确下一偏移；越界/负 max 按 `OffsetOutOfRange`）；serve/数据节点按 leader 过滤读（规则链只作用于可见 entry，`scan_end` 全成帧取原始 committed 结束、否则取规则链停点）；CLI `consume --read-committed`（远程非组与 `--group` 每游标走新命令、本地 `--data-dir` 走 `read_committed_bounded`；与 `--committed` 互斥；组 offset 仍至少一次）；本地 `StateContext::open` 与远程 `replay_state_partition` 走已提交视图；`read_committed_storage_floor` 在 LSO < floor 时把 retention/compaction floor 降到 LSO（事务状态不可读 fail-closed 到 0）。**边界**：C3 是可见性原语不是 EOS——旧未提交读与 `--committed`（HW 上界）仍暴露 open/committed/aborted 事务数据（旧二进制亦然）；无 FlowSpec/编辑器/MCP/pipeline 读面；无 leader epoch、无新超时行为；无 marker 索引（每次 fetch 扫描日志求事务状态，无性能声明）；状态重放可见性不使状态写成为事务；混版：客户端对无 bit2 服务器结构化拒绝、旧节点对 63/64 按未知命令拒绝，故集群尚有旧数据节点时状态重放 fail-closed 直到节点升级；C4 offset/状态/输出同事务与 `delivery.transactional`、C5 多 sink/DAG 原子与 Kafka/外部 sink EOS 未做。同批补口（C3 的 RF=2 换主门禁暴露的 C2 缺口，commit `882c245`）：零记录 marker 原先未复制（不推进 LEO，follower 追平后按偏移读不到它）；新增 `read_replication_window`/`append_replicated_window`（marker 纳入复制窗口、幂等应用、空洞前缀语义不变）、`tail_anchor`/`remember_frames_tail` 跳过零记录帧、follower 按 `frames.length() > 0` 应用窗口（LEO marker-only 窗口被接受）；线形不变、无新命令/能力位，旧对端需升级；marker 传播是 follower-pull，提升期未到达新 leader 的 marker 由重发 `CMD_TXN_MARKER` 幂等补完（提升本身不自动补拉）。新增 `e2e-p230-eos-read-committed.sh` **6 passes**（注册在 p229 后；第 4 段 RF=2 覆盖 marker 复制与提升期补完，两跑）；`core/log_test` **41/41**（C3 +3、marker 复制补口 +2）、`apps/moonflux` 149/149（+2 `c3_wbtest`）、`core/client` 35/35（+2）、`core/protocol` 19/19；p212/p213/p229 不变、p172 4/4；回归 p31/p36/p28/p14/p159 全过；复制/换主回归 p3-replication/p3-failover/p4-readmodes/p7-partitions/p8-storage/p12-security/p34-sc-ha/p105-prefix-chain/p114-prefix-binary-localize/p132-survivor-proof/p144-move-leader/p213/p229 全过；`gates.sh fast` **19/19**（native **725/725**、wasm-gc **499/499**、js 17/17），audit-gate-hygiene 230 gates clean；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。
20. 内部 EOS C4（事务化流水线窄闭环，opt-in；首个可对外说明的 EOS 窄闭环）已落地（README 342）：`delivery.transactional: true` 仅接受 topic/group 源 → 行式 transforms（无状态内置/mbel/有状态内置；`mbel-record` 投影 p231 ①e）→ 单内部 topic sink + 可选单分区 state（source/sink/state 两两不同且各单分区；topic 源需 `--resume`+state；group 源需 `--control`+`--cluster-data`）；其余形态解析期 `$.spec.delivery.transactional: [unsupported-transactional]` 按名拒绝（非 topic/group 源、非 topic sink、≠1 sink、`sources`、`cursors`、`dead_letter`、与 `outbox` 同用、`watermark`、callout/join/as-of、state==sink、source==sink；state==source 走通用 `bad-value`；非布尔 `bad-type`；`spec.graph` 携带亦拒）；运行期拒绝 columnar、topic 源无 `--resume`/state、`--control`+本地 data-dir 无 `--cluster-data`、多分区、group 无控制面；被拒 spec 永不 apply。事务 spec plan 打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; ...` + `transactional: opt-in; ...` detail 行；默认 semantics 行逐字节不变（`p172` 5 passes）；`pipeline apply` 存 `"transactional": true`；`pipeline plan --remote` 打印事务语义 + detail 行（p231 验证）。一批一事务：`begin(owner=pipeline:<name>)` → `AddPartitions` → 输出+状态/进度 → `commit`（group 源带 group/member/generation + offsets，协调者持久提交前做 group fence）→ commit markers；在 commit marker 处对 `read_committed` 一起可见；旧读不变；空批不建事务；提交前 abort+恢复内存 state 快照、提交后绝不 abort。协调者扩展：`TxnRecord` 增 `owner`/`group`/`offsets`；`txn_begin_owned`/`txn_commit_with_offsets`/`txn_list_owned`/`txn_offsets_for_group`；`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、`HELLO_CAP_TXN_PIPELINE=8`（serve/SC/数据节点/客户端 caps=15）；两命令 ReadWrite（不按租户隔离），数据节点 `ERR_WRONG_ROLE`；**T1**：已提交 offset 权威在协调者已提交事务记录（每 `(group,topic,partition)` 单调，回退 `ERR_SEQUENCE`；≤256 offsets；重复分区拒绝），`groups.json` 对事务组只留成员/世代（`committed: []`）。group 源：单分配分区、初始游标来自协调者已提交 offset、每批前心跳、`--drain` 离组、被杀席位保留至 3000ms 清扫、单写者/owner 独占。启动恢复：列 owner 事务——committed/aborted 补 markers、open abort+abort markers；`MOONFLUX_TXN_FAULT`（after-output/after-state/before-commit/after-commit/after-markers）测试钩子。**边界**：仅 opt-in 窄闭包（非通用 EOS）；默认路径仍至少一次；无 C5 多 sink/DAG/Kafka/外部 sink、无多分区/多 state 分片、无 leader epoch、无跨 topic/分支事务；无 DLQ/outbox/watermark/callout/join/as-of/graph/多分区；非事务 pipeline/FlowSpec/MCP/编辑器无 `read_committed` 读面，FlowSpec/编辑器不表达/渲染 `delivery.transactional`；**C4 运行路径仅 CLI `pipeline run`（本地或 `--control`+`--cluster-data`）；SC task-set plan/apply 会接受并保存被接受的事务 spec（`pipeline plan --remote` 打印事务语义行），但 SC 调度/runner 托管执行 fail-closed 不支持**（runner 不带 `--resume`；topic 源启动即拒；group 源除非 worker 带 `--cluster-data` 亦失败；`apply --remote` 存 spec 不等于可调度运行）；`CMD_TXN_LIST`/`CMD_TXN_OFFSET_FETCH` 不按租户隔离；单写者/owner 独占；被杀 group 成员席位保留至存活清扫；`groups.json` 不保存事务组 offset；SC-HA leader-move/旧协调者接管专项与每写入点崩溃矩阵非 C4 门禁覆盖对象；`MOONFLUX_TXN_FAULT` 为测试钩子。新增 `e2e-p231-eos-transactional-pipeline.sh` **13 passes**（注册在 p230 后）；`p172` **5 passes**（`delivery.transactional` 不再 unknown-field，不支持形态按名拒绝）；`p229`/`p230` 守门更新为按名拒绝（pass 数不变）；native **731/731**（`apps/moonflux` 152、`core/client` 36、`core/spec` 57、`core/pipeline` 34）；`gates.sh fast` **19/19**（native **731/731**、wasm-gc **502/502**、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。（**C5a 补注：C5a/README 343 已把同一闭包扩到 1..N 内部 topic sink 与单 lane 事务图，见第 21 项；C4 单 sink 行为与行逐字节不变。**）
21. 内部 EOS C5a（多内部 topic sink + 单 lane 事务图，同一 opt-in 窄闭环；非通用 EOS）已落地（README 343）：`delivery.transactional: true` 接受 1..N 内部 topic sink（`sink`/`sinks`，彼此及与 source/state 不同；外部/file/stdout/MQTT/WS/Kafka/result sink 与重复 sink 按名拒绝；同一批 fan-out 到每个 sink），并打开单 lane `spec.graph` 事务图（`graph.partitions` 必须为 1、`partition_by` 拒绝；`edge_routing` first-match/all；merge 仅 union/keyed，持久 barrier 拒绝；`on_no_match=dead_letter` 拒绝；外部 sink 节点/join-as-of/callout/watermark/outbox/额外 sources/cursors 仍拒）；**C4 的“graph 携带一律拒绝”被取代**。事务线性 N>1 打印 `sinks=<N>` + `sinks=topic:<a>,topic:<b>` + `progress/state/all sinks committed in one transaction`；事务图打印 `topology=general-dag; ...; dag_atomicity=supported; ...`（仅该闭包；默认图仍 `unsupported`）+ `progress/branches/state/all sinks committed in one transaction`；C4 单 sink 行逐字节不变；`pipeline plan --remote` 打印事务图两行；MCP 图 JSON 事务化但仍无事务 runner/读面。一批一事务：只有非空 sink 是参与者（按 `spec.sinks` 声明序 + state）、每 sink 独立生产者序号槽、`begin(owner=pipeline:<name>)` → `AddPartitions` → 按序 sink DATA → state DATA → `commit`（group 源带 group/member/generation+offsets）→ 按序 commit markers；一个持久提交决定、每个参与者在自己的 marker 处暴露、恢复幂等补完缺失 markers（不是瞬时跨分区快照）；`MOONFLUX_TXN_FAULT` 新增 `after-first-output`/`after-first-marker`；运行期每个 sink/source/state 单分区、`--engine columnar` 拒绝、有状态图无 state fail-closed（`needs a state topic`）、无状态图允许无 state。新增 `e2e-p232-eos-transactional-multi-sink-dag.sh` **14 passes**（注册在 p231 后；线性多 sink/空跑/有状态/运行期拒绝；多 sink 崩溃矩阵；DAG 分支过滤+union merge、keyed merge 3d、有状态 DAG、DAG 崩溃矩阵；集群 RF=2 有状态 DAG（SC 重启+四次换主恢复、offset 2→3）、无 state 无状态 DAG、有状态无 state fail-closed；契约守门）；`e2e-p231` 更新为 13 passes（契约守门允许内部多 topic sink + 事务图）；`p172` 5 passes、`p229`/`p230` 实质不变；native **732/732**（`apps/moonflux` 153、`core/client` 36、`core/spec` 57、`core/pipeline` 34）、wasm-gc **502/502**、js **17/17**；`gates.sh fast` **19/19**（native 732/732、wasm-gc 502/502、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**边界**：C5a 是 opt-in 窄闭环内的内部多 sink + 单 lane 事务图原子性，不是通用 EOS；**C5b（README 344）已由第 22 项落地 connector 级 Kafka 事务 producer + read_committed Fetch（无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）**；C5b 之后仍未做 TxnOffsetCommit/外部 HTTP/MQTT/WS/file/DB sink 原子性、跨系统 2PC、多分区 Kafka 事务、多分区 state/sink/source、分布式/并行图 lane、leader epoch、FlowSpec/编辑器/MCP 事务执行/`read_committed` 读面；运行路径仅 CLI `pipeline run`，SC 调度/runner 托管执行 fail-closed 不支持（runner 不带 `--resume`；topic 源启动即拒；group 源除非 worker 带 `--cluster-data` 亦失败）；无新协议命令/能力位/CLI 动词；版本仍 0.1.9，未 bump/发版。（**C5b 补注：C5b/README 344 已落 connector 级 Kafka 事务 producer + read_committed Fetch（无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch 仍未做；C5a 行为与 plan 行不变。**）
22. 内部 EOS C5b（connector 级 Kafka 事务 producer + read_committed Fetch；无 2PC、与 Moonflux 事务不合一、非通用 EOS、事务流水线仍拒绝 Kafka sink）已落地（README 344）：Kafka sink `?acks=all&transactional=true&transactional_id=ID`（ID 1..255；`transactional` 蕴含 idempotent producer 协议；每次 flush 一个 Kafka 事务：InitProducerId(transactional_id) → AddPartitionsToTxn v0 → Produce v3（transactional_id + attributes bit 4/0x10）→ EndTxn v0 commit/abort；broker error 除 47 外 abort/reset/epoch+1 重发；Produce/AddPartitions 传输失败 reset 重发；EndTxn(commit) 丢失应答不 init 同 epoch 重复 EndTxn（幂等、不重复）；47 fenced 停到重启；48 invalid transaction state）；source `?isolation=read_committed|read_uncommitted`（Fetch v4 isolation_level 1/0，默认 read_uncommitted）；apply 期角色/形状拒绝（`$.spec.source.url`: `kafka ?transactional= and ?transactional_id= are only valid for a sink, not a source`；`$.spec.sink.url`: `kafka ?isolation= is only valid for a source, not a sink`）；事务 sink connect 探针要求 AddPartitionsToTxn v0 + EndTxn v0（缺失 `broker does not advertise AddPartitionsToTxn v0`），普通 kafka sink 不要求；无新 CLI 动词/能力位/命令。新增 `scripts/e2e-p233-kafka-transactions.sh` **6 passes**（注册在 p232 后；txn commit；rejected-after-append 45；dropped Produce response；dropped EndTxn commit response（一次 Produce、一次 commit、无重复）；fencing 47 停到重启；URL/角色/旧 broker 拒绝 + plain kafka sink 仍工作；独立 Python fixture broker 扩展 + kafka-python 解码外锚）；`apps/connectors` **34/34**（+1 C5b）、`core/spec` **58/58**（+1）；native **734/734**（`apps/moonflux` 153、`apps/connectors` 34、`core/client` 36、`core/spec` 58、`core/pipeline` 34）、wasm-gc **503/503**、js **17/17**；`gates.sh fast` **19/19**；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**边界**：**C5b 是 connector 级边界（Kafka 自己的事务），不是与 Moonflux 内部事务合一的 atomic commit；无 2PC、两系统不共享提交点；`delivery.transactional: true` 的 opt-in 事务流水线闭包不变，仍只接受内部 topic sink、仍拒绝 Kafka sink；Moonflux offset/state 与 Kafka 输出不原子；外部 HTTP/MQTT/WS/file/DB sink 仍只经 outbox+接收端幂等；Kafka 源 `isolation=read_committed` 只改 broker 返回，`?group=` OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）；每次 flush 一个 Kafka 事务/单分区；无多分区/跨 flush Kafka 事务；无 Kafka transaction coordinator（仅 producer 侧；broker 侧是测试 fixture）**；C5b 之后仍未做 TxnOffsetCommit/组 offset 入事务、外部 sink 原子性、跨系统 2PC、多分区 Kafka 事务、多分区 state/sink/source、分布式/并行图 lane、leader epoch、FlowSpec/编辑器/MCP 事务执行或 `read_committed` 读面、SC 调度/runner 托管事务执行；Kafka 标准 consumer 组互操作（D3）不变；版本仍 0.1.9，未 bump/发版。

**下一步待做**：

1. 对第 3 项（Kafka 标准 consumer group 互操作）给出明确选择：本期做 D3，还是按触发条件另立项。
2. C1 剩余门禁：追加后应答前 kill、截断/对抗性换主、混版节点二进制矩阵、SC-HA 专项 producer 门禁、producer 状态快照与回收；每批查询 SC/读注册表的性能优化；C2 事务命令已由第 18 项/README 340 落地为原语，C3 `read_committed`/LSO 读可见性与状态重放已由第 19 项/README 341 落地（同批补 C2 零记录 marker 复制，commit `882c245`；p230 第 4 段 RF=2 验证 marker 复制与提升期 `CMD_TXN_MARKER` 补完）；C2 的 SC-HA leader-move/旧 leader 接管专项与每写入点崩溃矩阵仍待补（p229 为 RF=1，不证明 marker 复制）。C4 已由第 20 项/README 342 落地为 opt-in 窄闭环（`e2e-p231` 13 passes；`p172` 5 passes）；C5a 已由第 21 项/README 343 落地为同一 opt-in 闭包的内部多 sink + 单 lane 事务图（`e2e-p232` 14 passes；`p231` 13 passes）；C5b 已由第 22 项/README 344 落地为 connector 级 Kafka 事务 producer + read_committed Fetch（`e2e-p233` 6 passes；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；C4/C5a/C5b 仅在声明范围/connector 边界内可承诺，C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch 与通用 EOS 未完成前不要对外宣称通用 EOS。
3. 按计划推进：DAG 观测收口的后续（per-branch 重试语义另立）；W2 分布式 stage 已由 README 337 落地（线性 pipeline），E2 FlowSpec 通用算子规则与 W3 FlowSpec 单任务 DAG 已由 README 338 落地，W3 编辑器 graph 渲染已由 README 339 落地，内部 EOS C2 事务协调者/标记/LSO、C3 `read_committed`/LSO 读可见性/状态重放、C4 事务化流水线窄闭环、C5a 多内部 topic sink + 单 lane 事务图与 C5b connector 级 Kafka 事务 producer + read_committed Fetch 已由 README 340/341/342/343/344 落地（C2/C3 原语非 EOS；C4 首个 opt-in 窄闭环 EOS；C5a 同一闭包扩展、非通用 EOS；C5b Kafka 自己的事务、无 2PC、与 Moonflux 事务不合一、非通用 EOS）；剩余单进程物理并行调度、图 DAG 跨 stage 分布与 SC 调度 stage 任务、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区 Kafka 事务/多分区 state·sink·source/并行 lane/leader epoch 与外部边界（未完成前不得声明通用 EOS）、C2 的 SC-HA leader-move/旧 leader 接管专项与每写入点崩溃矩阵、通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译按需另立；A0 的批大小/跨重启/FlowSpec 自动映射等剩余项按设计稿后续处理。
