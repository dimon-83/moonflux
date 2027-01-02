# 规则能力二期开发计划（DAG / 完整 CEP / 内部 EOS）

> **状态**：执行中（2027-01-02；方向已拍板 `1=C`、`2=A`、`4=B`、`5=A`，第 3 项待确认；README 决策 318–344 与 roadmap 已回填；E1 护栏、A0 事件时间水位、C1 主路径、B1 图 IR/编译器、B2/B3 图运行时、B4 通用静态图暴露与后续收口（plan 边校验/跨形态、图内 join/as-of 与 DLQ 门禁、no-hit 指标）及 DAG 观测收口（no-hit DLQ、per-node/edge 指标、sink 重试指标）、统一 Plan 内核/集群侧 plan/diff 、MCP graph 、W2 keyed/barrier merge 、W2 列式图执行、W2 分区/并行图执行、W2 分布式 stage、E2 FlowSpec 通用算子规则、W3 FlowSpec 单任务 DAG 与 W3 编辑器 graph 渲染均已落地，C0 决策已成文，**C2 事务协调者 + 分区标记 + LSO 视图已落地（README 340；原语，不是 EOS）**，**C3 `read_committed`/LSO 读可见性 + 状态重放已提交视图已落地（README 341；原语，不是 EOS）**，**C4 事务化流水线窄闭环已落地（README 342；opt-in；首个可对外说明的 EOS 窄闭环）**，**C5a 多内部 topic sink + 单 lane 事务图已落地（README 343；同一 opt-in 窄闭包；非通用 EOS）**，**C5b connector 级 Kafka 事务 producer + read_committed Fetch 已落地（README 344；Kafka 自己的事务、无 2PC、非通用 EOS、事务流水线仍拒绝 Kafka sink）**，C1 剩余故障/混版/SC-HA 门禁、C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch 与通用 EOS 未实现）。契约现状：线性 spec 仍声明 `general_dag=unsupported`，默认/非事务 opt-in `spec.graph` 声明 `general_dag=supported` 且 `dag_atomicity=unsupported`（**C5a 起 opt-in 事务图声明 `dag_atomicity=supported`，仅该闭包**）；默认 `exactly_once=unsupported`、`transactions=unsupported`、`leader_epoch=absent` 不变（C4/C5a opt-in 事务 spec 打印 supported + detail 行；C5b 的 Kafka connector URL 选项 `transactional`/`transactional_id`/`isolation` 不改变 `pipeline plan` 声明）；`p172` 钉住默认两条声明（5 passes）。**未做**：默认路径跨分支/多 sink 原子提交（C5a 已在 opt-in 闭包内落地）、C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch、通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、单进程内物理并行调度、图 DAG 跨 stage 分布与 SC 调度 stage 任务（分区 lane 与线性分布式 stage 已落）。
>
> **基线**：`main@abd95f5`（`v0.1.8` + E1/A0 提交），已包含 `feature/rules-roadmap@f06a894` 的全部交付。本文使用 `main` 上顺延后的决策编号（规则能力为 297–322；老的 rules worktree 编号整体前移）。实现从 `main` 新开分支，不继续在 `.worktrees/rules-roadmap` 上堆叠。
>
> **EOS 概念说明**：[`eos-primer.md`](eos-primer.md) 解释 EOS 的定义、原语、当前重复窗口与窄闭环 A 的具体边界。
>
> **一句话**：先补「可重放的事件时间水位」并完成契约立项，然后 CEP、DAG、内部 EOS 三条线并行；Kafka、TTL/状态与兼容性作为支撑线。EOS 是长杆，DAG 的跨分支原子提交只能建立在 EOS 上。

## 0. 结论与建议节奏

核对后，原清单的大方向成立，但有三个会影响排期的隐含前提：

1. **事件时间水位只有 `idle_ms`（墙钟）和 EOF 两个来源**。持续有数据时没有水位，现有 8 个算子的 key TTL 与 `absent` 超时都不会推进；`eof_flush` 也不回收 TTL。窗口虽然可由后续记录数据驱动关闭，但尾部窗口与超时类语义仍依赖水位。这是 CEP 允许迟到与 TTL 真正可用的共同前置。
2. **DAG 不是加一个 `route` transform**。当前执行器、`apply_nodes_watermark`、`flush_sinks`、列式路径、`view`/编辑器都按「单个输出数组 / 线性链」写；单任务分支图需要先把执行器改成按分支携带输出，再谈条件路由到不同算子链。`sinks[].when` 只能算终态条件 fanout，不能当作 DAG 交付。
3. **EOS 不只是协议字段**。核心难点是 producer/事务状态的持久化与恢复、事务协调者位置、消费组 offset 如何进入事务、旧 leader/截断下的围栏，以及 read_committed 与现有 HW/LEO 读模式的关系。事务路径可能需要重新评估 leader epoch/fencing token；若需要，单独立项，不在事务补丁里顺手加入。

建议按 **5 个批次**推进（周数只是资源量级，不是日历承诺；1 迭代 ≈ 1 名熟悉仓库的工程师 1 周）：

| 批次 | 目标 | 主要工作 | 相对量级 |
| :--- | :--- | :--- | :--- |
| 0 | 立项与止血 | 改写决策边界；状态主题「增分区」护栏；清单/文档对账；四个设计 spike | S–M |
| 1 | 事件时间与第一片 | 事件时间水位；相邻 step 约束与 veto/timeout 输出；DAG IR/编译器；内部幂等生产；Kafka `partitions=all` | M–L |
| 2 | 迟到、分支与协调 | CEP 允许迟到/重排；DAG 分支运行时与逐分支状态；事务协调 + read_committed；Kafka 多分区汇/分区列 | L–XL |
| 3 | 事务化流水线与汇合 | offset + state + 内部 topic sink 同事务；DAG union 汇合；regex 谓词；第三方 TTL 契约；FlowSpec 算子可达性/TTL 暴露（已选 B） | XL |
| 4 | 原子收口与外部边界 | 多 sink/分支原子提交；DAG 通用图与暴露；Kafka 事务 API（C5b 已落 connector 级 Kafka 事务 + read_committed；TxnOffsetCommit/多分区/外部 sink 边界仍待）；mbel 谓词、模式互斥；混版/迁移/稳定性收口 | XL |

**关键路径是 EOS（C0–C4）**。若资源受限，保 `M0 + A0/A2 + C0/C1 + B1/B2`：CEP 与 DAG 的非原子部分可以先交付；C2/C3 原语、C4 opt-in 窄闭环、C5a 内部多 sink/单 lane 事务图与 C5b connector 级 Kafka 事务/read_committed 已落地（README 340/341/342/343/344），C5b 无 2PC、与 Moonflux 事务不合一，仍非通用 EOS；C5b 之后的 TxnOffsetCommit/外部 sink 原子性等与通用 EOS 未过门禁前不对外宣称通用 EOS。D3（Kafka 标准 consume 组互操作）、在线 key 空间再均衡与 DB/HTTP 原子 EOS 不进本期关键路径。

## 1. 基线核对（`f06a894`）

核对位置：`feature/rules-roadmap@f06a894`（worktree 干净）；它在 `main` 的合并点是 `d7e5d1c`，并已随 `f03d887` 发布为 `v0.1.8`（当前 `main@ad987c8` 另含发布结果记录）。主干在 merge 之后还增加了 MCP/Skill、Result Bus、列式数组等独立能力；worktree 不含这些，但规则能力的代码/门禁一致。

抽跑的门禁（worktree 上的旧编号已换算成 `main` 编号）均绿：`p172`（3 腿）、`p197`（3 腿）、`p200`（2 腿）、`p202`（3 腿）、`p203`（2 腿）、`p204`（2 腿）、`p206`（4 腿）、`p207`（3 腿）、`p208`（3 腿）。

| 能力 | 核对结果 | 证据/备注 |
| :--- | :--- | :--- |
| FlowSpec 条件路由 | **只有任务级 `when`**：编译为规则任务前置 `mbel-record` filter；多规则仍是独立 task/结果 topic | `p207`；`docs/flow-spec.md` §2.6 |
| 单任务 DAG/路由/汇合 | **没有**。`nodes`/`edges`/`branches` 在 apply 期按 `unknown-field` 拒绝；`transform` 白名单没有 `route`；没有分支状态、逐分支 retry、汇合、原子提交 | `p172`；`core/spec`；`docs/architecture-semantics.md` §4 |
| CEP 现有能力 | 终止位 `absent`、多模式 OR（≤8）、有限 `repeat` 展开（1..8，受 8 模式/16 步限制）、状态 v3、key TTL；`p177` 20 腿 | `apps/operator-sequence`；`p177`/`p200`/`p201`/`p203` |
| CEP 空白 | 无乱序缓冲/allowed lateness，无相邻 step 时间约束，无被否决/超时事件输出，无正则/mbel 谓词，无模式互斥/共享前缀；跨分区全局顺序不存在；key 总数无界但状态本身有 `max_active`/`max_state_bytes` 上限 | `apps/operator-sequence/operator.mbt`；上表门禁 |
| Moonflux 内部 EOS | **原语全缺**：协议无 producer_id/epoch/sequence、无 begin/commit/abort、无事务标记、无 LSO/read_committed；组 offset 在 `groups.json`，状态追加与 sink flush 分离 | `p172`；`docs/architecture-semantics.md` §2；`apps/moonflux/groups.mbt`/`state.mbt`/`pipeline.mbt` |
| Kafka 邻接 | 只有 Kafka **sink** 的 opt-in idempotent producer（InitProducerId、in-memory pid/epoch/sequence、丢应答重试去重）；不是重启安全，不跨进程持久化，不是事务 | 决策 307；`p197` |
| Kafka 多分区源 | 显式 `?partitions=0,1,2` 已支持；`partitions=all`、sink `?partitions=` 被拒；无记录分区列；消费组是自用 `moonflux/single-partition` 协议 | 决策 298；`p206` 4 腿 |
| TTL | 8 个算子有事件时间 `key_ttl_ms`：`timeout`、`sequence`、`dedupe`、`counter`、`timeseries`、`threshold-run`、`aggregate`、`analytic`；共同语义是 watermark 驱动空值 tombstone、`finish` 不回收 | 决策 299–313；`p194`–`p198`/`p202` 等 |
| TTL 的实际可达性 | **忙流不触发**：宿主只在 `idle_ms`（墙钟）或 EOF 发送 watermark；没有独立于空闲的事件时间水位。TTL 的 E2E 都依赖 idle；有限输入的 `eof_flush` 不回收 TTL | `apps/moonflux/pipeline.mbt` 的 `maybe_idle_watermark`；`rules.mbt` 的 watermark 调用 |
| FlowSpec TTL 暴露 | 已暴露的 `key_ttl` 只覆盖四个 FlowSpec 规则 kind：`absent`/`sequence`/`consecutive`/`aggregate`。`dedupe`/`counter`/`timeseries`/`analytic` **根本不是 FlowSpec 规则**（FlowSpec 也没有通用 operator step） | `core/flow/flow.mbt` 规则 kind 只允许四个；`docs/flow-spec.md` |
| 状态与再均衡 | 远程 state 有按键 FNV-1a 分片与离线 `state migrate`；无在线 owner 转移；`topic alter --partitions` 对状态主题**没有拦截**，改分区后旧分片残留可能在重启重放时覆盖新值 | 决策 245/247；`docs/state-migration.md`；`state.mbt` |
| 清单版本 | `encodingVersion` 与实际状态版本不一致且只被清单输出消费：`aggregate` 状态 v6/manifest 1，`threshold-run` 状态 v2/manifest 1；没有门禁把二者绑起来 | `apps/operator-*/operator.json`；`operator_catalog.mbt` |
| 混版/兼容 | 协议/复制/控制面/运行时/安全/滚动有探针；**算子状态格式、FlowSpec 字段、TTL/序列状态版本没有混版/回滚覆盖**；新版本写出新状态版本后旧二进制不可读 | `scripts/check-mixed-version*.sh`；审计 |
| 文档 | 存在漂移：`docs/flow-spec.md` §2.7 仍写 patterns 未暴露；`docs/production-readiness.md` 仍写 watermark/outbox 未暴露；`docs/cep-dag-transactions-plan.md` 标题仍写 TTL 第一片；`feature-matrix` 的 sequence 行与 300–316 行互相矛盾 | 本次核对 |

### 1.1 对原清单的校正

- **「FlowSpec 暴露 dedupe/counter/timeseries/analytic 的 TTL」不是补四个字段**：这四个算子不是 FlowSpec 规则。要么先有 FlowSpec 的通用 operator step/自定义规则，要么接受先用 PipelineSpec 配置；前者是一个独立的 FlowSpec 可用性里程碑。
- **「第三方 WASM 的统一 TTL 协议」不是从零造 ABI**：watermark 能力、状态作为数据进出、tombstone 通道都在。缺的是可声明、可探测、可强制的能力契约（例如配对的可选 TTL 导出或 manifest 能力 + 加载期探针），以及无能力时拒绝 TTL 配置。
- **「CEP 无界状态」部分高估**：`max_active`/`max_state_bytes`/key TTL 已限制状态；真正未解的是 busy-stream 不推进水位导致回收不触发、以及 key 总数没有清单驱动的上限。不要用 LRU 或墙钟驱逐来“自动回收”，那会破坏确定性。
- **「跨分区全局顺序」不是 CEP 算子缺口**：它与分区并行/逐 key 状态冲突。本期不做全局顺序；把它写成显式边界，并用分区元数据 + 单分区选项满足需要全局顺序的场景。
- **「Kafka 多分区源剩余」准确**：显式列表已有；`all`、分区列、多分区汇、标准 consumer group 互操作仍缺。
- **「aggregate count 窗口 TTL」是有意拒绝**（无事件时间）；保留按名拒绝。若未来要让 count 窗口有 TTL，必须先决定时间来源（例如可选 `time_field`），不默认读墙钟。
- **EOS 的隐含前置**：无 leader epoch 的数据面用租约自围栏；事务协调者/旧 leader/截断恢复可能要求更强的围栏。这是 C0 的决策点，不应在实现中静默补半套 epoch。
- **DAG 的隐含前置**：执行器必须从「一个输出数组」升级到可携带分支身份的输出；列式路径需要显式回退或按名拒绝；否则分支元数据会从列式、watermark、sink、view、editor 多处泄漏。

## 2. 目标、非目标与纪律

### 2.1 目标（按用户清单）

1. 单任务静态 DAG：节点/边、按记录条件路由到不同算子链、汇合、逐分支进度/状态/重试；在 EOS 落地后支持跨分支原子提交。
2. 完整 CEP 的剩余关键项：可重放事件时间水位、乱序/allowed lateness、相邻 step 时间约束、被否决/超时事件输出、正则/mbel 谓词、模式共享/互斥。
3. Moonflux 内部 EOS：协议幂等生产、事务协调/标记、read_committed、消费组 offset + 算子状态 + sink 写同一事务、多 sink 原子提交、Kafka 事务 API、外部 sink 的诚实边界。
4. Kafka：`partitions=all`、记录分区/偏移元数据、多分区 sink、可持久化的幂等 producer 状态；标准 Java range/sticky 组互操作按真实需求决定。
5. TTL/状态：FlowSpec 算子可达性与 TTL 暴露（已选 B，独立里程碑）、第三方 WASM TTL 能力契约、忙流水位、状态增分区护栏、清单版本、在线再均衡边界。
6. 工程收口：混版/回滚矩阵、迁移指南、长稳/属性门禁、文档与契约同步。

### 2.2 明确不做（本期）

- 跨分区全局顺序；分区数减少；重排/重算历史；DAG 环、CBO、任意 join 重排。
- DB/HTTP 等外部 sink 的原子 EOS 承诺；外部系统只能通过幂等键/outbox/接收端事务做到 effectively-once，且必须由接收端证明。
- Moonflux 内部事务与 Kafka broker 事务的「天然原子」；跨两套事务系统要么显式 2PC，要么明确只承诺各自边界。
- 在线 key 空间再均衡/自动 owner 转移；本期只做护栏与离线迁移说明，EOS 之后再评。
- 无界状态自动回收（LRU/墙钟 TTL）；保持有界参数 + 事件时间 TTL + 水位回收。
- aggregate count 窗口 TTL；标准 Kafka consumer group 互操作若不进本期，则保持明确边界。
- 把 `outbox`、Kafka idempotent producer、FlowSpec 任务级 `when` 或 sink 条件 fanout 当作 EOS/DAG 的证据。

### 2.3 纪律

- 默认语义不变：至少一次；新能力 opt-in；不支持时 fail-closed；不新增看似开关的字段来冒充语义。
- `pipeline plan` 的语义行只在功能门禁通过后改变；`p172` 从「拒绝全部」改写为分能力契约时，必须同时保留默认路径的声明。
- 每片独立决策、独立门禁、独立文档/feature-matrix 回填；不以设计稿当交付。
- 先写可证伪的崩溃/边界/回归腿，再写实现；测试不以墙钟通过/失败（报告值除外）。
- 每片都考虑旧数据、旧状态、旧客户端、旧节点；不能回滚的状态版本必须写进迁移说明。

## 3. 工作流与里程碑

> 下面的门禁名是占位名；立项时按 `gates.sh` 当前最大编号（现在 p208）顺延分配 `scripts/e2e-pNNN-*.sh`。量级：S 1–2 迭代、M 2–4、L 4–6、XL 6–10（单人；并行可压缩日历，不压缩依赖）。

### 3.0 M0 立项、基线与契约（S）

**前置，不做代码功能**：

- 基于 `main@v0.1.8` 建新分支；旧 worktree 只作为只读参照。
- 写新的 README 决策，显式修订决策 78（EOS「不做」）与决策 260（EOS/DAG 边界）：列出触发条件、阶段范围、每片的默认语义与退出条件。
- 定义能力词汇表与 `p172` 的演进方式：默认至少一次/线性链的声明保持；只有 opt-in 功能门禁通过才加入新 token，绝不把内部原语（C1/C2）写成 EOS。
- 建票：本计划拆成独立 ticket；每片含决策、实现、门禁、文档回填。
- 处理立即的文档漂移（flow-spec、production-readiness、cep-dag plan 标题、feature-matrix 的 sequence/TTL 行）；已存在的历史事实不要“改写成已实现”，只做对账。

**退出条件**：决策获批；现有 `p172`/`p177`/`p200`–`p208` 等回归绿；没有新能力声明。

### 3.1 A：CEP 剩余项

> 目标是把「有界模式匹配器」补成事件时间语义完整、可观察的 CEP 子集。跨分区全局顺序不在内。

| 里程碑 | 交付与边界 | 门禁与退出条件 | 依赖 | 量级 |
| :--- | :--- | :--- | :--- | :--- |
| **A0 事件时间水位（已落地 2027-01-01）** | 宿主侧 opt-in `watermark.event_time: {field, format, max_out_of_orderness_ms}`：主源 JSON 字段 → 每批 `W = max_event_ts - out_of_orderness`，经既有 watermark 控制通道下发；与 idle 共享单调高水位；只在 sink/状态提交成功后推进。设计/实现记录见 [`event-time-watermark-design.md`](event-time-watermark-design.md)。 | `e2e-p211-event-time-watermark.sh` 3/3（忙流 TTL/absent、坏配置拒绝）；旧 idle/EOF/TTL/absent/列式回归通过。**剩余边界**：运行期水位不持久化、批大小独立性与 A2 公式待后续。 | M0 | M |
| **A1 相邻 step 约束 + 终止输出** | 每步可选 `gap_ms`（相对上一步命中时间，总 `within_ms` 保持）；到期按 step 失效。可选输出 `timeout`（正模式到期未完成）、`rejected`（absent 被禁止事件否决/步间超时）、`late`（与 A2 联动）；每次尝试只发一次，带 pattern/step/deadline/已捕获字段/原因；默认不产生新记录。FlowSpec 同步校验/编译。 | `G-CEP-TERMINAL`：边界 `==` 接受、`+1ms` 超时；否决/超时各一次；`finish` 行为；重放不重复；关闭时兼容 p177/p200；开启时 schema/结果正确；非法配置在 plan/apply 拒绝。 | A0（水位）；可与 A0 并行设计 | M |
| **A2 乱序与允许迟到** | `allowed_lateness_ms` 的有界重排缓冲：按 key 暂存，按 `(event_ts, 到达序)` 处理；仅当水位越过 `ts + lateness` 才释放/判定；迟到超过界限走 `late:"reject"|"drop"`；缓冲计入 `max_state_bytes`，超限按名拒绝；`finish` 排空；状态版本升级并兼容旧版本/旧配置；与 A0 水位、A1 gap/输出、key TTL 的交互写清。 | `G-CEP-LATENESS`：同一批事件的多种到达排列得到逐字节相同输出；迟到边界；超过界限拒绝/丢弃；缓冲上限拒绝而非静默丢；重启恢复；批大小独立；`allowed_lateness=0` 与旧行为回归；不读墙钟。 | A0；A1 可并行 | L |
| **A3 正则谓词** | 在现有闭集谓词上增加有界 `matches`（复用 `core/regex`，按名字编译/缓存，模式与输入长度设上限）；非法正则/越界配置在 plan 或 init 拒绝；不增加 guest 导入。 | `G-CEP-PREDICATE`：匹配/不匹配/捕获位置；模式/输入超限拒绝；非法正则；确定性；预算/性能不退化（性能只报告）；state/旧配置回归。 | A1/A2 可并行 | M |
| **A4 mbel 谓词** | 先做设计 spike：guest 无导入、mbel 在宿主侧；评估 (a) FlowSpec/宿主为谓词预计算布尔列、(b) native sequence、(c) ABI 扩展。选定后实现；若不可接受，明确保留边界并只交付 A3。不要把 mbel 源码复制进 guest。 | `G-CEP-MBEL`（若实施）：编译一次、逐记录求值、预算与超时、失败 fail-closed、无 guest 导入；与 FlowSpec 表达式校验同源；旧字段谓词不变。设计门禁不绿则不承诺。 | A3；无 import 约束 | L（条件） |
| **A5 模式共享/互斥** | 命名模式与互斥组/优先级：同一事件多个模式命中时按声明只保留一个胜者或显式 fanout；`seq`/`max_active`/状态计数定义；共享前缀只作为编译期优化且不改变输出。默认 OR 行为不变。 | `G-CEP-EXCLUSION`：重叠模式只输出胜者；非互斥回归；恢复/重放；`max_active` 与上限；旧 OR 配置字节不变。 | A1/A2 | M |

**明确边界**：不承诺跨分区全局顺序；不引入墙钟定时器；不实现无界状态；key TTL 仍需显式配置。模式共享若只是性能优化，不作为独立功能阻塞发布。

### 3.2 B：单任务 DAG / 条件路由

> **第一个真正的交付是单任务静态有向无环图**。`FlowSpec` 规则级 `when` 保持现状；`p172` 在 B2 之前继续拒绝 `nodes`/`edges`/`branches`。`sinks[].when` 条件 fanout 可作为独立的短期小片，但不计入 DAG 完成度。

| 里程碑 | 交付与边界 | 门禁与退出条件 | 依赖 | 量级 |
| :--- | :--- | :--- | :--- | :--- |
| **B1 图 IR 与编译器（已实现 2027-01-02）** | 见 [`dag-b1-design.md`](dag-b1-design.md) 与 README 325：`core/pipeline/graph.mbt` 落 `spec.graph` 解析（独立 `parse_graph_document`，`parse_spec` 仍拒绝 graph）、图 IR、`graph_from_legacy`、环/悬空/重名/不可达/无 sink/无入边/死端/重复边/条件超长/上限/merge schema 校验；节点 transform/sink 复用 `@spec.parse_spec` 并回指节点路径；host 以 `@transform.compile_record` 校验边 `when`。B1 当时未接运行期；运行期与暴露已由 B2–B4 接上。 | `e2e-p214-dag-compile.sh` 4/4（native+wasm-gc 图测试、host mbel；B4 后更新为 plan 接受合法 graph、环路按路径拒绝、线性 semantics 不变；p172）；`core/pipeline` 图测试 28 条、`apps/moonflux` 137 条。 | M0 | M |
| **B2 分支运行时与逐分支状态（已实现 2027-01-02）** | 见 [`dag-b2-runtime.md`](dag-b2-runtime.md) 与 README 326：`apps/moonflux/graph_runtime.mbt` 落 Kahn 拓扑执行、`first-match`/`all` 边路由（无命中丢弃并计数）、按 `{state_scope}/dag/{node_id}` 的逐分支状态、每节点 watermark/finish、按 sink 记录数组与 per-sink outbox 幂等键 `{pipeline}:{seq}:sink-{i}`；`pipeline run --spec` 识别 graph 并走图运行时；`--engine columnar` 对图按名拒绝、auto 回退行式；旧线性路径不变。plan/apply/task-set/view 暴露由 B4 接上。**未完成**：图内 join/as-of 专项 E2E；no-hit drop 只有 stderr 计数；跨分支不原子。 | `e2e-p215-dag-branch.sh` 5/5（首匹配/双 sink/no-hit；同 key 双 counter 分支隔离；all fanout；graph outbox A 成功/B 失败→kill→重启只补 B 且幂等键 sink-0/sink-1；columnar 拒绝 + 旧线性回归）。 | B1 | L |
| **B3 汇合（union 已实现 2027-01-02）** | 见 [`dag-b2-runtime.md`](dag-b2-runtime.md) 与 README 327：`merge` 节点 `mode:"union"` 输出入边记录的并集，按边声明顺序拼接；不去重（`all` fanout 的显式重复保留）；单输入合法；`mode` 非 `union` 由 B1 解析按名拒绝；复用 B2 的路由、状态 scope、sink outbox 与统一状态提交。**keyed/barrier merge 已由 README 334 落地（p223）**；通用 keyed/barrier join 另立；跨分支不原子。 | `e2e-p216-dag-merge.sh` 3/3（union 边序；显式重复；单输入 union + keyed/barrier 拒绝）。 | B2 | L |
| **B4 通用静态图与暴露（已实现 2027-01-02）** | 见 README 328、[`dag-b2-runtime.md`](dag-b2-runtime.md) §5：`pipeline plan`/`apply`/`view` 与 task set 接受 `spec.graph`（独立 `parse_graph_document`，`parse_spec` 仍拒绝 graph）；plan 打印 `topology=general-dag; branching=edge-routing; edge_routing=...; general_dag=supported; dag_atomicity=unsupported` 与节点/边（带 `when`）；apply 落 graph 任务、`list` 可见、upsert 保留兄弟、`--replace` 整集替换；`--set` 接受 bare graph 与 stored graph 任务并可与线性任务共存；`run --name` 执行存储的 graph；集群 `apply --remote`（单 spec 与 `--set`）/`list --remote`/节点采纳同样接受 graph，SC 发布与节点采纳校验边条件，坏边拒绝且节点保留旧集；plan 输出粗粒度图 diff（节点/边/kind），并识别 graph↔linear 同名任务切换（`topology switch: ... (full replace)`）；`view` 输出 `topology:"general-dag"`（含 merge 节点与 route/`when` 边）；apply/plan 用 host mbel 校验边条件并按 `$.spec.graph.edges[i].when` 拒绝。**后续收口（README 330）**：`e2e-p218` 覆盖图内 join/as-of（具名附加源、逐节点 state scope、跨重启持久化）与图内 DLQ/失败；`e2e-p219` 覆盖按节点 no-hit stderr 报告、`moonflux_pipeline_dropped_total` 与 telemetry 的 `dropped`/`dropped_total`。**不包含**：跨分支/多 sink 原子（C5）、通用 keyed/barrier join、FlowSpec DAG（后续 README 338）、编辑器图渲染（后续 README 339）、单进程物理并行调度与图 DAG 跨 stage 分布/SC 调度 stage 任务（线性分布式 stage 已由 README 337 落地；分区/并行图执行语义已由 README 336 落地；集群侧 plan/diff、MCP graph、keyed/barrier merge 与列式图已由 README 332/333/334/335 落地）。 | `e2e-p217-dag-expose.sh` 9/9（plan 契约、apply/list/upsert/replace/run --name、混合 task set、diff、view、非法边、线性回归、集群远程/采纳/运行与坏边拒绝、plan 边校验与跨形态切换）；`e2e-p218-dag-join-dlq.sh` 4/4、`e2e-p219-dag-metrics.sh` 5/5；`e2e-p172` 4/4（线性 + opt-in graph 两条声明）；`e2e-p214` 4/4（plan 接受合法图 + 环拒绝）；`e2e-p215` 5/5、`e2e-p216` 3/3。 | B2/B3；原子部分依赖 C5 | L |
| **DAG 观测收口（已实现 2027-01-02）** | 见 README 331、[`dag-b2-runtime.md`](dag-b2-runtime.md) §5–§6：`spec.graph.on_no_match: "drop"|"dead_letter"`（默认 drop；dead_letter 需要 `spec.dead_letter.topic`，缺失/未知值按名拒绝）；无命中记录与 transform DLQ 同写 `spec.dead_letter.topic`（v1 信封 + `task`/`node`/`reason:"no_matching_edge"`/`transform:"graph-route#<idx>"`，原始字节保留，至少一次）；plan `graph policy:`/view `on_no_match`/graph diff `~ policy:`；新增闭集标签 `moonflux_pipeline_graph_node_dropped_total{node}`、`_graph_edge_matched_total{edge}`、`_graph_edge_rejected_total{edge}`、`_graph_edge_dropped_total{edge}`、`_sink_retries_total{sink}`、`_sink_retry_success_total{sink}`，telemetry 增 `dropped_by_node`/`edge_matches`/`edge_rejections`/`edge_drops`；transform/边错误终止性 fail-closed，分支级重试即 sink 级。 | `e2e-p219-dag-metrics.sh` 5/5、`e2e-p220-dag-no-match-dlq.sh` 5/5；`e2e-p215` 5/5、`e2e-p216` 3/3、`e2e-p217` 9/9、`e2e-p218` 4/4、`e2e-p172` 4/4、`e2e-p91` 3/3；指标回归 p117/p94/p116/p119/p160/p131。 | B2/B3/B4 | M |
| **统一 Plan 内核与集群 plan/diff（已实现 2027-01-02）** | 见 README 332、[`dag-b2-runtime.md`](dag-b2-runtime.md) §7：`apps/moonflux/planning.mbt` 抽出 `task_plan_body`/`plan_task_set`/`render_task_set_plan`，本地 plan 与集群 plan 共用任务块（semantics、graph 节点/边或 linear processes、applied state、diff、`topology switch`）与 add/update/replace/unchanged/remove 词汇；新增 `CMD_CLUSTER_PIPELINE_PLAN = 55`（Root-only；tenant-bound 按 `plan` 拒绝）与 `ClusterPlan`；`pipeline plan --remote <sc> -f <spec> [--set|--replace]` 只读计算（不写 `pipeline.json`、不 bump、不触发拉取），SC 严格解析当前 set（损坏 fail-closed），沿用 apply 校验（`validate_tasks`、`compile_node`、`validate_graph_edges_host`；坏边按 `graph edge rejected` 与边路径拒绝且 revision 不变）；输出 `cluster task set plan (base revision N; mode ...)`、任务行 `pipeline <name> (cluster; add|update|replace|unchanged|remove)`、`summary: ...`、`cluster_revision=`、`plan_id=`；`plan_id` 为 `sha256:` + 规范化 JSON（kind/mode/base_revision/当前文档/传入文档），`apply --remote --plan-id` 重算比对，不一致按 `stale_plan:` 拒绝且不写不 bump，本地 `--plan-id` 被拒绝。**不包含**：集群 plan 的 `--points` 机群展开；本地 plan 的 `--set`/`--replace`；部署期 traps 校验只在 apply 写日志；不声明原子提交或条件写（非事务/CAS）；跨分支/多 sink 原子（C5）、通用 keyed/barrier join、FlowSpec DAG（后续 README 338）、编辑器图渲染（后续 README 339）、分布化/列式图执行（MCP graph 与 keyed/barrier merge 已由 README 333/334 落地）。 | `e2e-p221-cluster-dag-plan.sh` 7/7（只读/语义/稳定 plan_id、unchanged 与 graph diff、linear add 与 process diff、set/replace 计划、stale/fresh/无 plan_id、坏边拒绝、本地 `--plan-id` 拒绝）；`e2e-p172` 4/4、`e2e-p214` 4/4、`p215` 5/5、`p216` 3/3、`p217` 9/9、`p218` 4/4、`p219` 5/5、`p220` 5/5、`e2e-p91` 3/3；业务回归 p37/p37b/p39/p41/p54/p125。 | B4、DAG 观测收口 | M |
| **MCP graph（已实现 2027-01-02）** | 见 README 333、[`dag-b2-runtime.md`](dag-b2-runtime.md) §8：`moonflux_pipeline_plan`/`apply` 接受 opt-in `spec.graph`（`parse_graph_document`；线性仍 `parse_spec`）；plan 返回 `topology`、`semantics`（CLI 同文）、`graph`、结构化 `diff`（nodes/edges add/update/remove + policy）、`topology_switch`、共享 `task_plan_body` 渲染的 `plan` 行；graph plan 无 `processes`；plan/apply 用宿主 mbel 校验边 `when`，坏边/悬空边/缺 DLQ 主题按 CLI 路径与措辞拒绝；`plan_id` 含完整 graph 文档与 data dir，confirm=false/stale 拒绝且不写；apply 复用发布期校验后保存 graph IR 与原文档，summary 报 nodes/edges；read-only 服务器隐藏写工具。**不包含**：远程集群、`--replace/--set/--points`、删除/启停/长时运行；编辑器 graph 渲染（后续 README 339）、FlowSpec DAG（后续 README 338）、任意 DAG 或 Skill 模板 graph；不改变 at-least-once/`dag_atomicity=unsupported`。 | `e2e-p222-mcp-graph.sh` 6 腿（只读 plan/CLI 行一致、plan_id 绑定与 confirm/stale、apply/CLI 任务等价与 run --name、graph diff+policy、坏边/悬空边/缺 DLQ、graph↔linear 双向切换）；`e2e-p191` 8 腿、`p192` 7 腿、`p193` 8 腿；`e2e-p221` 7/7、`p217` 9/9、`p172` 4/4、`p214` 4/4、`p91` 3/3。 | 统一 Plan、B4 | M |
| **W2 keyed/barrier merge（已实现 2027-01-02）** | 见 README 334、[`dag-b2-runtime.md`](dag-b2-runtime.md) §9：`merge` 新增 `mode:"keyed"`（无状态按 key 分组：key 首见顺序、同 key 边序/记录序；要求非空 UTF-8 key）与 `mode:"barrier"`（每 key 等待所有入边各至少一条后整组按边序释放；需 `spec.state.topic`；轮次持久化于宿主前缀状态、跨运行恢复；EOF 未完成保留并报 pending）；未知模式/单入边 barrier/缺 state/缺 key 按名拒绝；每 key 1024 条与 state view 上限 fail-closed；plan/view/diff 显示 merge 模式。**不包含**：通用 keyed/barrier join（窗口/多侧匹配）、跨分支原子（C5）、FlowSpec DAG（后续 README 338）、编辑器图渲染（后续 README 339）、分布化/列式。 | `e2e-p223-dag-keyed-barrier-merge.sh` 5/5；`e2e-p216` 3/3；`core/pipeline` 30/30；回归 p214/p215/p217/p218/p219/p220/p221/p222/p172/p91/p191/p192/p193/p204。 | B3、图运行时 | L |
| **W2 列式图执行（已实现 2027-01-02）** | 见 README 335、[`dag-b2-runtime.md`](dag-b2-runtime.md) §10、[`columnar-streaming-plan.md`](columnar-streaming-plan.md) §9.4：`apps/columnar-batch/graph_stream.mbt` 的 `plan_graph_stream`/`run_graph_stream` 按拓扑序列式执行整图数据批：类型化列源表、列式边条件 + first-match/all 子表、union/keyed merge、多 sink、`dropped`/边/节点计数器与 `node_ms` 对齐；支持 mbel-record（列式子集；无 unnest/函数集/`on_error!=fail`）与列式状态内置算子、同节点状态命名空间；**每条源→sink 路径须有值重建 transform**（project mbel-record 或状态内置），否则整图留行式以保原始字节；auto 在暂存状态前整批回退行式，`--engine columnar` 按名拒绝；join/as-of/wasm/callout/regex/scalar、`merge(barrier)`、`on_no_match=dead_letter`、无 transform 图、watermark 控制均不在列式子集。**不包含**：图级并行/分区、分布式 stage、barrier/dead_letter/join/as-of/watermark 的列式版本、离线 `pipeline batch` 图执行；仍至少一次、跨分支不原子；不声明性能数字。 | `e2e-p224-columnar-graph.sh` 5/5；`e2e-p215` 5/5；`e2e-p188` 7 腿；DAG 回归 p214/p216/p217/p218/p219/p220/p221/p222/p223、p172、p91。 | B2–B4、W2 | L |
| **W2 分区/并行图执行（已实现 2027-01-02）** | 见 README 336、[`dag-b2-runtime.md`](dag-b2-runtime.md) §11：`spec.graph.partitions`（1..16，缺省 1）与可选 `partition_by`（mbel 记录表达式；仅 partitions>=2）把源记录/join-as-of 右源按 key 原始字节（空 key 固定 lane 0）或表达式 JSON 文本的 FNV-1a 64 分派到 N 个独立 lane；每 lane 独立编译链/状态命名空间 `{state_scope}/part/{p}/dag/{node}`、barrier 前缀 `__moonflux_host__/graph_merge/{state_scope}/part/{p}/{node_index}/...` 与 rights 子集；同批按 lane 顺序调度，sink 输出按 lane 顺序拼接（lane 内保持原顺序、跨 lane 无全序），watermark/finish 到达所有 lane；计数/边计数/`dropped_by_node`/`barrier_pending` 聚合、`node_ms` 每 transform 一项（各 lane 之和）、DLQ `pipeline` 带 lane 作用域；plan `graph partitioning:`、view `partitioning`、diff `~ partitioning:`、MCP `graph.partitioning`，plan/apply/run/SC/节点采纳/MCP 校验 `partition_by`；分区图仅行式（auto 回退、columnar 按名拒绝）。**不包含**：物理并发调度/分布式 stage、分区图的列式版本、通用 keyed/barrier join、跨 lane/分支原子；改变 partitions/partition_by 不迁移旧状态；仍至少一次；不声明性能数字。 | `e2e-p225-graph-partitioned-parallel.sh` 8 腿；`core/pipeline` 33/33、`apps/moonflux` 138/138；回归 p214–p224、p172、p91、p188。 | W2 列式图执行、图运行时 | L |
| **W2 分布式 stage（已实现 2027-01-02）** | 见 README 337、[`dag-b2-runtime.md`](dag-b2-runtime.md) §12：`pipeline stages -f spec --stages N [--targets a,b] [--data-plane local|cluster] [--format plan|set]` 把线性 pipeline 的 transforms 连续均衡切成 N（2..16）个普通 stage 任务 `<name>-stage-<i>`，中间以 `<name>-stage-<i>-out` topic 继电；stage 0 保留原 source，最后 stage 保留原 sinks，原 state 存在时每 stage 派生 `<name>-stage-<i>-state`（保留 scope）；`--format set` 输出标准 task set（既有 `plan --remote --set` 只读 / `apply --set`）；local 模式共享 data dir 用 `runner --worker` 分进程运行；cluster 模式要求 topic 源 + topic 汇 + 每 stage 一个 target，stage 1+ 用 group source `<name>-stage-<i>-group`（提交 offset 续读），worker 以 `runner --cluster-data` 读本地 task set、数据/topic/state/group 走集群；拒绝图 spec/join-as-of/group 主源/dead_letter/cursors/watermark/outbox/非法 stage 数或 target/长名/生成 topic 冲突；`pipeline run --cluster-data`/`runner --cluster-data` 需 `--control`。**不包含/边界**：不把 stage set 发布到 SC task set（数据节点采纳已发布 chain 做读路径变换，会与 stage chain 冲突），cluster 为静态 target 本地放置；图 DAG 跨 stage 分布、SC 调度 stage 任务、跨 stage 原子、自动声明 topic、单进程物理并行未做；至少一次；stage 0 topic source 与 local 中间 topic 无提交 offset；改 stage 数不迁移状态。 | `e2e-p226-cluster-stages.sh` 5 腿；`apps/moonflux` 白盒 141/141；回归 p225、p50、p136、p48、p59、p58、p60、p157、p131。 | W2 分区/并行图执行、task set/runner/集群数据面 | L |

| **W3 FlowSpec E2 通用算子规则 + 单任务 DAG（已实现 2027-01-02）** | 见 README 338、[`flow-dag-design.md`](flow-dag-design.md)、[`flow-spec.md`](flow-spec.md) §2.8–§2.9：[E2] `rules.<r>.kind:"operator"` 只接受 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的 8 个键控有状态算子（`std.aggregate`/`std.analytic`/`std.counter`/`std.dedupe`/`std.sequence`/`std.threshold-run`/`std.timeout`/`std.timeseries`），`operator` 必须 `id@version`（不接受 wasm 路径/模块文件）；FlowSpec 注入 `time_field`/`time_format`/`key_ttl_ms`、`config` 不得重复声明三键；`key_ttl` 映射 `key_ttl_ms`（`std.dedupe`/`std.counter` 的 0 = 关闭并沿用历史状态编码）；`emits.schema` 与结果 schema/key 引用校验；manifest `state.ttl` + 生成器 `TTL_CAPABLE` + `operator describe` 的 `state       keyed=<true\|false>; encodingVersion=<n>; ttl=<supported\|unsupported>` 行 + MCP `state.ttl`。`[W3]` 多规则/多结果 FlowSpec 可选顶层 `dag`（`routing` all/first-match、`on_no_match` drop/dead_letter、`edges` from `$source`/规则→规则、可选 `when`；多入 union 合流、多出分支、规则链、结果 sink 自动；单主源；`steps`/`result_bus` 互斥）编译为**一个** `<flow-id>` `spec.graph` 任务（节点 `p<i>`/`r<i>-when`/`r<i>-<j>`/`r<i>-p<j>`/`o<j>` 确定；128/512 上限）；状态 `{state_scope}/dag/{node_id}`、state/DLQ topic 用顶层本体（不派生 `-r<i>`）；行式图运行时（auto 回退、columnar 按名拒绝）；仍至少一次、跨分支/多 sink 不原子；无 `dag` 多规则仍是任务级 topic 接力。**不包含**：`dag`+`result_bus`/`steps`、FlowSpec DAG 分区/跨 stage 分布、编辑器图渲染、任意 wasm/非 catalog/非键控/无 TTL 算子、四种子规则改道、新 EOS/原子能力、性能声明。 | `e2e-p227-flow-dag-operator.sh`（**6 腿**，all pass）；`core/flow_test` 41/41、`apps/moonflux` 白盒 141/141、`apps/operator-logic` 白盒 12/12；回归 p73/p74/p88/p189/p207、p194–p198、p202、p214–p226 通过；`gates.sh fast` 19/19（native 705/705、wasm-gc 487/487、js 14/14）；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。 | W3；图 IR/运行时、operator catalog | L |

| **W3 编辑器 graph 渲染（已实现 2027-01-02）** | 见 README 339、[`dag-b2-runtime.md`](dag-b2-runtime.md) §14：`core/pipeline/view.mbt` 的 graph view 模型加法 `edge_routing`（`first-match`/`all`，`VIEW_MODEL_VERSION=1`，线性 view 不变）；`apps/editor-kernel` ABI 5→6，`mf_editor_view`/`mf_editor_validate` 经单一 reader 用与 CLI 相同的 `@pipeline.parse_graph_document`/`@spec.parse_spec` 接受 `spec.graph` 与线性文档（view 与 `pipeline view` 逐字节一致；validate graph 返回 `topology:"general-dag"`/`edge_routing`/`on_no_match`/`partitioning?`/`runnable`/`nodes`/`edges`，线性保留 process 列表并增 `topic`/`topology`；坏图/坏 JSON 结构化拒绝）；页面新增 load-spec（`#spec-load`、load/back-to-builder、模式指示）与 general-DAG 渲染器（元信息、按模型顺序的节点与 merge union/keyed/barrier 细节、挂在 source 下的路由边含 `when`；线性链渲染不变；页面不推导拓扑）；加载的线性 spec 可部署，**加载的 graph 文档 render-only**（deploy/run/consume 禁用 + guard；`serve apply` 仍线性；图任务经 `pipeline run`/`flow run`）；`window.moonfluxEditor` 增 `view`/`loadSpec`/`clearLoadedSpec` 与 `loaded`/`loadedGraph`/`activeName`/`activeTopic`。**不包含**：编辑器图编辑/改边/加节点、布局引擎/像素门禁、FlowSpec DSL 浏览器渲染/编译、编辑器侧 mbel 边 `when` 校验（节点/CLI apply 校验）、从编辑器部署/消费 graph；MCP 不变。 | `e2e-p228-editor-graph-render.sh` **3 passes**（kernel view==CLI view、validate、页面渲染器 DOM stub、页面集成/ABI 6；注册在 p39 后）；编辑器 JS 测试 **17/17**（+3）；`gates.sh fast` **19/19**（native 708/708、wasm-gc 490/490、js 17/17）；回归 p39 5/5、p40 5/5、p53 4/4、p217 9/9、p172 4/4；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。 | W3；view 模型、editor-kernel、页面 | M |

**建议**：先做 B1/B2（无汇合、无原子）以验证单任务分支、逐分支状态与重试；B3 的 union merge 解决“汇合”最常见形态；keyed/barrier merge 已按独立项落地（README 334；是 merge 的 keyed/barrier 语义，不是通用 keyed/barrier join，后者仍另立，避免与 EOS 和 join 语义混在一起）。

### 3.3 C：Moonflux 内部 EOS / 事务

> 这一段是长杆，必须拆开。**C1–C3 是内部原语，不是 EOS 交付**；C4 的端到端事务化流水线通过门禁后才可在外层声明声明范围的事务性投递（首个窄闭环）；**C5a 把同一闭包扩到内部多 sink/单 lane 事务图（README 343）**；**C5b 已用独立 Python fixture broker + kafka-python 解码外锚落地（p233 6 passes；connector 级、无 2PC、非通用 EOS）；真实 Kafka broker 端到端/TxnOffsetCommit/跨系统 2PC 仍未做**。C0 设计稿见 [`eos-c0-design.md`](eos-c0-design.md)；EOS 概念见 [`eos-primer.md`](eos-primer.md)。

| 里程碑 | 交付与边界 | 门禁与退出条件 | 依赖 | 量级 |
| :--- | :--- | :--- | :--- | :--- |
| **C0 立项与协议/恢复设计（决策已成文 2027-01-02）** | 推荐项已采用并为 README 决策 322：能力协商 + MFB v2；SC/serve 协调者 + 持久事务状态 + 租约/见证与 producer/事务 epoch（首期不引入 leader epoch，门禁失败则另立项）；offset T1（TC 持已提交 offset）；首期配置/范围与 `delivery.transactional` 推荐形状。C1 协议草案见 [`eos-c0-design.md`](eos-c0-design.md) §3.3。 | 设计评审 + invariants/门禁清单；C1/C2 需证明旧协调者/旧 leader 不能提交；`p172` 不变；无功能声明。 | M0 | M |
| **C1 内部幂等生产（主路径已落地 2027-01-02）** | 已落 MFB v2、`HELLO`/`WELCOME` 能力尾段、`CMD_INIT_PRODUCER` + `producers.json`、每分区 5 批去重窗口、旧 epoch 立即围栏、重启/换主从日志 v2 帧恢复、v2 段 compaction/retention 保护；SC 发身份、数据节点 v2 生产（`CMD_PRODUCER_EPOCH` 向 SC 查当前 epoch）、SC 重启恢复；v1 路径不变。**未完成**：追加后应答前 kill、截断/对抗性换主、混版节点二进制矩阵、SC-HA 专项 producer 门禁、producer 状态快照/回收、每批查询 SC/读注册表的性能优化。详见 [`eos-c0-design.md`](eos-c0-design.md) §3.4。 | 已过：`e2e-p212`（serve：重试/窗口/空洞/旧 epoch/v1/重启/注册表 fail-closed）、`e2e-p213`（集群：SC 身份/未知 id/未签发 epoch/立即旧 epoch/leader 迁移/SC 重启）。待过：`G-EOS-IDEMPOTENT` 的追加后应答前 kill、截断/对抗性换主、混版节点、SC-HA。 | C0 | L |
| **C2 事务协调与标记（已实现 2027-01-02，README 340；原语非 EOS）** | 见 [`eos-c0-design.md`](eos-c0-design.md) §4.2/§4.4：serve/SC 协调者 + `<data-dir>/transactions.json`（原子写 = `@fs.write_file` fsync → rename；损坏/未知字段按 `ERR_STORAGE` 拒绝不重置）；`CMD_TXN_BEGIN`/`ADD_PARTITIONS`/`COMMIT`/`ABORT`/`STATUS` 与分区侧 `CMD_TXN_MARKER`/`LOG_STATE`（共 7 条，JSON 载荷；`HELLO_CAP_TRANSACTIONS=2`；C2 时 caps=3，C3 起 caps=7）；MFB v2 `txn_flags` DATA=1/COMMIT=2/ABORT=4 与 `txn_id`；marker 是零记录 v2 帧（不消耗偏移、不是用户记录）；决定先持久化再写 marker、重复 commit/abort 幂等、超时按需观测（默认 60000ms，1..3600000，0=默认，无后台定时器）；producer epoch 围栏（新 epoch 不能接管旧 epoch 事务，旧 open 事务只由超时退役）；LSO = min(open 事务首偏移, LEO)，纯帧推导；C2 **不做读过滤**（旧读路径仍见 open/committed/aborted 数据）；角色边界：serve 7 条本地、SC 协调者命令（`producer_fence`）并拒 MARKER/LOG_STATE、数据节点拒协调者命令并处理 MARKER/LOG_STATE、`TXN_STATUS` Node-only（tenant-bound 拒）、协调者不可达 fail-closed；权限与 metrics 预注册；无新 CLI 动词（`scripts/txn_probe.py` 独立探针）。**未做/剩余**：C4 已由下行落地（README 342；`delivery.transactional` 不再 unknown-field，不支持形态按 `[unsupported-transactional]` 拒绝）；C5 多 sink/DAG 原子与外部边界；无 leader epoch；**SC-HA leader-move/旧 leader 接管专项门禁未覆盖**（p229 只覆盖 SC 重启与旧 epoch 围栏）；无每写入点 kill -9 崩溃矩阵。**C3 已由下行落地（README 341）**。**2027-01-02 补口（commit `882c245`，C3 的 RF=2 换主门禁暴露）**：零记录 marker 原先未随按偏移复制到达 follower；新增 `read_replication_window`/`append_replicated_window`（marker 纳入复制窗口、幂等应用、空洞前缀语义不变）、`tail_anchor`/`remember_frames_tail` 跳过零记录帧、follower 按 `frames.length() > 0` 应用窗口（LEO 上 marker-only 窗口被接受）；线形不变、无新命令/能力位，旧对端需升级；marker 复制/换主证据由 `e2e-p230` 第 4 段（RF=2）提供（**p229 为 RF=1，不证明 marker 复制**），并覆盖提升期 `CMD_TXN_MARKER` 补完；`core/log_test` 41/41。 | `e2e-p229-eos-transactions.sh` **5 passes**（注册在 p213 后；serve/集群协调者 + 事务数据 + 幂等 marker + marker 不可见 + LSO；超时/abort/冲突/伪造 marker/旧 epoch/未注册分区/produce 上 marker flags/坏 JSON；重启恢复与损坏状态拒绝；SC 协调者 vs 数据节点角色边界、SC 宕机 fail-closed、SC 重启；契约守门 `pipeline plan` 仍 unsupported、`delivery.transactional` unknown-field）；`apps/moonflux/txn_wbtest.mbt` 6 条；`core/protocol` 19/19、`core/log_test` 36/36；C1 回归 p212 3/3、p213 3/3（能力断言改为按位）、p172 4/4。 | C1 | XL |
| **C3 read_committed / LSO 读可见性（已实现 2027-01-02，README 341；读侧可见性原语，非 EOS）** | 见 [`eos-c0-design.md`](eos-c0-design.md) §5：新增 opt-in 读命令 `CMD_FETCH_READ_COMMITTED=63`/`CMD_FETCH_PARTITION_READ_COMMITTED=64`（旧 fetch 帧逐字节不变；旧节点按未知命令拒绝）与 `HELLO_CAP_READ_COMMITTED=4`（serve/SC/数据节点 caps=7；客户端 HELLO 请求宣告 7 位）；客户端 `Consumer` 存 caps + `supports_read_committed()` + 四个 read_committed fetch 方法（无 bit2 结构化 Protocol 错误 fail-closed）；`core/log` 的 `CommittedWindow{entries,scan_end}`/`read_committed_bounded`（可见 = `< LSO` 的非事务记录 + 有 commit marker 的事务记录；open/aborted/`>= LSO` 跳过；marker 非 entry；同事务同时有 commit+abort 按 hidden；`max_records` 计已检查原始记录、`max_bytes` 限应答；`scan_end` 跨 hidden 不越 LSO）；serve/数据节点 leader 过滤读（规则链只作用于可见 entry；`scan_end` 全成帧取原始 committed 结束、否则取规则链停点）；`consume --read-committed`（远程非组/`--group` 每游标/本地 `--data-dir`；与 `--committed` 互斥）；本地 `StateContext::open` 与远程 `replay_state_partition` 走已提交视图；`read_committed_storage_floor` 在 LSO < floor 时把 retention/compaction floor 降到 LSO（事务状态不可读 fail-closed 到 0）；旧 `CMD_FETCH`/`CMD_FETCH_PARTITION`/`CMD_FETCH_COMMITTED` 与 `--committed` 完全不变；非事务 pipeline/FlowSpec/MCP/编辑器不 opt-in（C4 事务流水线内部使用）；无 marker 索引。 | `e2e-p230-eos-read-committed.sh` **6 passes**（注册在 p229 后；serve 基础/无 marker 仍隐藏/LSO 与 scan_end/旧读不变/`--committed --read-committed` 拒绝；LSO 扣住后续非事务记录、窗口跨 hidden 前缀、并发读者；重启 + 本地读一致 + retention floor 降到 LSO；集群 RF=2 换主（marker 复制 + 两次换主 + 提升期 marker 补完）+ abort；状态重放 dry-run 1→2→2 keys；契约守门）；`core/log_test` 41/41（C3 +3、marker 复制补口 +2）、`apps/moonflux` 149/149（+2 `c3_wbtest`）、`core/client` 35/35、`core/protocol` 19/19；p212/p213/p229 不变、p172 4/4（C4 后 5 passes）；回归 p31/p36/p28/p14/p159 全过；p230 两跑 6 passes；复制/换主回归 p3-replication/p3-failover/p4-readmodes/p7-partitions/p8-storage/p12-security/p34-sc-ha/p105-prefix-chain/p114-prefix-binary-localize/p132-survivor-proof/p144-move-leader/p213/p229 全过；`gates.sh fast` 19/19（native 725/725、wasm-gc 499/499、js 17/17）、audit-gate-hygiene 230 gates clean；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。 | C2 | M |
| **C4 事务化流水线窄闭环（已实现 2027-01-02，README 342；opt-in；首个可对外说明的 EOS 窄闭环）** | 见 [`eos-c0-design.md`](eos-c0-design.md) §6：`delivery.transactional: true` 仅接受 topic/group 源 → 行式 transforms（无状态内置/mbel/有状态内置；p231 ①e `mbel-record` 投影）→ 单内部 topic sink + 可选单分区 state；其余形态解析期 `$.spec.delivery.transactional: [unsupported-transactional]` 按名拒绝（graph 携带亦拒），非布尔 `[bad-type]`；运行期拒绝 `--engine columnar`、topic 源无 `--resume`/state、`--control`+本地 data-dir 无 `--cluster-data`、多分区 source/sink/state、group 无控制面；事务 spec plan 打印 `delivery=transactional; exactly_once=supported; transactions=supported; ...` + `transactional: opt-in; ...` detail 行，默认 semantics 行逐字节不变（`p172` 5 passes）；`pipeline apply` 存 `"transactional": true`；一批一事务（`begin(owner=pipeline:<name>)` → `AddPartitions` → 输出+状态/进度 → `commit`（group 源带 offsets + group fence）→ commit markers；提交前 abort+恢复 state 快照、提交后绝不 abort；空批不建事务）；T1 offset 权威在协调者（`TxnRecord.owner/group/offsets`、`txn_begin_owned`/`txn_commit_with_offsets`/`txn_list_owned`/`txn_offsets_for_group`、`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、`HELLO_CAP_TXN_PIPELINE=8`、caps=15），`groups.json` 对事务组 `committed: []`；启动恢复列 owner 事务（committed/aborted 补 markers、open abort+abort markers）、`MOONFLUX_TXN_FAULT` 测试钩子；group 源单分区、单写者/owner 独占、被杀席位保留至 3000ms 清扫。**边界（C4 口径；C5a 补注：内部 1..N topic sink 与单 lane 事务图已由下行 C5a 落地，C4 单 sink 行为与行逐字节不变）**：仅 opt-in 窄闭包、行式引擎、单分区；无多 sink/Kafka/外部 sink（C5a 起内部多 sink 与单 lane 事务图在内）、无 leader epoch、无 DLQ/outbox/watermark/callout/join/as-of（`spec.graph` 在 C4 按名拒绝，C5a 起单 lane 事务图被接受）；非事务 pipeline/FlowSpec/MCP/编辑器无 `read_committed` 读面；**运行路径仅 CLI `pipeline run`（本地或 `--control`+`--cluster-data`）；SC task-set plan/apply 会接受并保存被接受的事务 spec 并打印事务语义行（p231 验证），但 SC 调度/runner 托管执行 fail-closed 不支持**；`CMD_TXN_LIST`/`OFFSET_FETCH` 不按租户隔离；SC-HA leader-move/旧协调者接管专项与每写入点崩溃矩阵非 C4 门禁覆盖对象。 | `e2e-p231-eos-transactional-pipeline.sh` **13 passes**（注册在 p230 后；topic 源闭环/空跑/有状态/运行期拒绝/`mbel-record` 投影；本地崩溃矩阵；RF=2 group 源与有状态 group；再平衡 fence 与存活清扫 fence；SC 重启+换主恢复与 open txn 恢复；契约守门；`pipeline plan --remote` 事务语义行验证）；`p172` **5 passes**；`p229`/`p230` 守门更新为按名拒绝；native **731/731**（`apps/moonflux` 152、`core/client` 36、`core/spec` 57、`core/pipeline` 34）；`gates.sh fast` **19/19**（native **731/731**、wasm-gc **502/502**、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**（C5a 后：native 732/732（`apps/moonflux` 153、`core/client` 36、`core/spec` 57、`core/pipeline` 34）、wasm-gc 502/502、js 17/17；`p231` 仍 13 passes、新增 `p232` 14 passes；`gates.sh fast` 19/19；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）；见下行 C5a。）** | C1–C3 | XL |
| **C5a 多内部 topic sink + 单 lane 事务图（已实现 2027-01-02，README 343；同一 opt-in 窄闭包；非通用 EOS）** | 见 [`eos-c0-design.md`](eos-c0-design.md) §6.4：线性 1..N 内部 topic sink（`sink`/`sinks`，彼此及与 source/state 不同；同一批 fan-out）；单 lane `spec.graph` 事务图（`graph.partitions` 必须为 1、`partition_by` 拒绝；`edge_routing` first-match/all；merge 仅 union/keyed，持久 barrier 拒绝；`on_no_match=dead_letter` 拒绝；外部 sink 节点/join-as-of/callout/watermark/outbox 拒绝）；**C4 的 graph 携带一律拒绝被取代**；只有非空 sink 是参与者（按 `spec.sinks` 声明序 + state）、每 sink 独立生产者序号槽、按序 commit markers；一个持久提交决定、每个参与者在自己的 marker 处暴露、恢复幂等补完缺失 markers（不是瞬时跨分区快照）；`MOONFLUX_TXN_FAULT` 新增 `after-first-output`/`after-first-marker`；事务线性 N>1 打印 `sinks=<N>` + `sinks=topic:<a>,topic:<b>` + `progress/state/all sinks committed in one transaction`，事务图打印 `topology=general-dag; ...; dag_atomicity=supported; ...`（仅该闭包；默认图仍 `unsupported`）+ `progress/branches/state/all sinks committed in one transaction`，C4 单 sink 行逐字节不变；MCP 图 JSON 事务化（仍无事务 runner/读面）；运行路径仍仅 CLI `pipeline run`，SC 调度/runner 托管执行 fail-closed 不支持。 | `e2e-p232-eos-transactional-multi-sink-dag.sh` **14 passes**（注册在 p231 后；线性多 sink/空跑/有状态/运行期拒绝；多 sink 崩溃矩阵；DAG 分支过滤+union merge、keyed merge 3d、有状态 DAG、DAG 崩溃矩阵；集群 RF=2 有状态 DAG（SC 重启+四次换主恢复、offset 2→3）、无 state 无状态 DAG、有状态无 state fail-closed；契约守门）；`e2e-p231` **13 passes**（契约守门更新；C4 单 sink 行精确）；`p172` **5 passes**；`p229`/`p230` 实质不变；native **732/732**（`apps/moonflux` 153、`core/client` 36、`core/spec` 57、`core/pipeline` 34）、wasm-gc **502/502**、js 17/17；`gates.sh fast` **19/19**；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。 | C4 | XL |
| **C5b Kafka 事务 producer + read_committed Fetch（已实现 2027-01-02，README 344；connector 级边界；非通用 EOS、无 2PC）** | Kafka sink `?acks=all&transactional=true&transactional_id=ID`（ID 1..255；`transactional` 蕴含 idempotent producer 协议；每次 flush 一个 Kafka 事务：InitProducerId(transactional_id) → AddPartitionsToTxn v0 → Produce v3（transactional_id + attributes bit 4/0x10）→ EndTxn v0 commit/abort；broker error 除 47 外 abort/reset/epoch+1 重发；Produce/AddPartitions 传输失败 reset 重发；EndTxn(commit) 丢失应答不 init 同 epoch 重复 EndTxn（幂等）；47 fenced 停到重启；48 invalid transaction state）；source `?isolation=read_committed\|read_uncommitted`（Fetch v4 isolation_level 1/0，默认 read_uncommitted）；apply 期角色/形状拒绝（`$.spec.source.url`/`$.spec.sink.url`）；事务 sink connect 探针要求 AddPartitionsToTxn v0 + EndTxn v0；无新 CLI 动词/能力位/命令；`delivery.transactional: true` 闭包不变、仍拒绝 Kafka sink。**边界**：Kafka 自己的事务（connector 级），不是与 Moonflux 内部事务合一的 atomic commit；无 2PC、两系统不共享提交点；Moonflux offset/state 与 Kafka 输出不原子；外部 HTTP/MQTT/WS/file/DB sink 仍只经 outbox+幂等；`?group=` Kafka 源 OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）；每次 flush 一个事务/单分区；无多分区/跨 flush 事务；无 Kafka transaction coordinator（仅 producer 侧；broker 侧是 fixture）。 | `e2e-p233` **6 passes**（txn commit；rejected-after-append 45；dropped Produce response；dropped EndTxn commit response（一次 Produce、一次 commit、无重复）；fencing 47 停到重启；URL/角色/旧 broker 拒绝 + plain kafka sink 仍工作）；apps/connectors 34/34、core/spec 58/58、native **734/734**（apps/moonflux 153、apps/connectors 34、core/client 36、core/spec 58、core/pipeline 34）、wasm-gc **503/503**、js 17/17；`gates.sh fast` **19/19**；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）；外部锚点 kafka-python 解码请求帧。 | C4/C5a；Kafka 侧需 D1/D2 或并行设计 | XL |
| **C5b 之后的 Kafka/external 边界（未实现）** | TxnOffsetCommit/Kafka consumer offset 入事务；外部 HTTP/MQTT/WS/file/DB 只承诺 outbox + 接收端幂等/EOS 协议；跨系统 2PC；多分区 Kafka 事务；多分区 state/sink/source；分布式/并行图 lane（`graph.partitions>1`）；leader epoch；FlowSpec/编辑器/MCP 事务执行/`read_committed` 读面；SC 调度/runner 托管事务执行；Kafka 标准 consumer 组互操作（D3）。 | `G-EOS-MULTI`：多分区 Kafka 事务/并行 lane 原子边界；真实 Kafka broker + 独立客户端锚（C5b 仅独立 Python fixture broker + kafka-python 解码外锚）；跨系统失败矩阵写清；外部接收端幂等测试；FlowSpec/编辑器/MCP 事务读面守门。 | C4/C5a/C5b；Kafka 侧需 D1/D2 或并行设计 | XL |

**不承诺**：C1/C2/C3 原语不是 EOS；**C4 与 C5a 仅在 opt-in 窄闭包内可声明 EOS（C5a 把闭包扩到内部多 sink/单 lane 事务图；默认路径仍至少一次）；C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch 与通用 EOS 未做**；Moonflux 内部事务与 Kafka 事务在没有 2PC 时不是同一原子边界；DB/HTTP 无接收端协议时没有 EOS。`delivery.outbox` 保持至少一次下的恢复/去重语义，不被事务取代或冒充。

### 3.4 D：Kafka 多分区与互操作

| 里程碑 | 交付与边界 | 门禁与退出条件 | 依赖 | 量级 |
| :--- | :--- | :--- | :--- | :--- |
| **D1 `partitions=all` 与分区元数据** | 元数据自动发现（快照/重连策略明确；新分区何时被看到）；组模式仍按分区成员；记录上显式提供 partition/offset 元数据（header 或结构化字段，二选一并版本化）；明确只保证分区内顺序。 | `G-KAFKA-SOURCE`：三/多分区全读；组模式；新分区行为；非法/冲突参数；分区列正确；旧显式列表与单分区回归。 | M0 | S–M |
| **D2 多分区 sink 与幂等 producer 持久化** | sink 选择器（key hash/显式字段/轮询，需定义）；每分区 sequence；多分区 Produce；把 idempotent producer 的 pid/epoch/sequence 持久化到可恢复状态（或由事务 id 取代）；broker 状态丢失 fail-closed；不宣称跨分区原子（C5b 的 Kafka 事务也仅单分区、每次 flush 一个事务；多分区 Kafka 事务未做）。 | `G-KAFKA-SINK`：按分区/键落点；分区内顺序；丢应答/重启后不重复；broker 状态丢失按名失败；sink `?partitions=` 的接受/拒绝语义；单分区回归。 | D1；C1 的 producer 语义可复用 | M |
| **D3 标准 Kafka consumer group 互操作** | 仅在有真实互操作需求时做：实现 `consumer` 协议类型、range/sticky assignment、一个成员多分区、标准 member metadata、LeaveGroup 等；保留自用协议作为兼容/选区（或明确迁移）；用真实 Kafka + Java/kafka-python 做外部锚。 | `G-KAFKA-GROUP`：与标准消费者同组无重叠覆盖；rebalance/failover；offset 提交语义；组偏移读取；独立客户端锚；旧 `moonflux/single-partition` 回归或明确退役。 | D1；范围大，独立立项 | L（条件） |

**明确不做**：跨分区全局顺序；将 `partitions=all` 与标准组互操作混成一片交付。Kafka 事务 API 已由 C5b/README 344 落地（connector 级；单分区/每次 flush 一个事务；TxnOffsetCommit/多分区事务仍未做），不在这里重复。

### 3.5 E：TTL / 状态生命周期

| 里程碑 | 交付与边界 | 门禁与退出条件 | 依赖 | 量级 |
| :--- | :--- | :--- | :--- | :--- |
| **E1 立即护栏与对账（已落地 2027-01-01）** | ① 状态主题 `topic alter --partitions` 在 SC 与单机 serve 均拒绝并指向离线 `state migrate`；② `encodingVersion` 契约：`aggregate` v6、`threshold-run` v2，生成器强制注册表校验；③ 忙流复现已转绿并提升为 A0 门禁；④ 关键文档漂移已对账。 | `e2e-p209-state-partition-guard.sh` 2/2；`e2e-p210-state-encoding-contract.sh` 2/2；`e2e-p211-event-time-watermark.sh` 3/3；回滚行为表/文档对账。 | M0；A0 联测 | S |
| **E2 FlowSpec 算子可达性与 TTL 暴露（已实现 2027-01-02，README 338）** | 见 [`flow-operator-step-design.md`](flow-operator-step-design.md)（定稿结论）与 [`flow-dag-design.md`](flow-dag-design.md) §1：`kind:"operator"` 规则只接受 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的 8 个键控有状态算子（`aggregate`/`analytic`/`counter`/`dedupe`/`sequence`/`threshold-run`/`timeout`/`timeseries`），`operator` 必须 `id@version`；FlowSpec 注入 `time_field`/`time_format`/`key_ttl_ms`、`config` 不得重复声明；`key_ttl` 映射 `key_ttl_ms`（`dedupe`/`counter` 的 0 = 关闭并沿用历史状态编码）；未知/非 catalog/非键控/无 TTL 能力按名拒绝；manifest `state.ttl` + 生成器 `TTL_CAPABLE` 表 + `operator describe` 的 `state ... ttl=<supported|unsupported>` + MCP `state.ttl`；四种子规则不改道。与 W3 FlowSpec 单任务 DAG 同期落地（见 §3.2 表）。**不包含**：任意 wasm 路径/模块文件、非 catalog 算子、非键控/无 TTL 算子、E3 第三方 TTL 契约。 | `e2e-p227-flow-dag-operator.sh`（**6 腿**，all pass）；`G-FLOW-TTL`：8 个算子经 FlowSpec operator 规则 + `key_ttl` 的 plan/apply/run 与过期/状态；非法值/能力缺失按名拒绝；旧 FlowSpec 与旧四规则逐字节不变；`operator_catalog` 生成器 `--check`；文档/feature-matrix 同步。 | W3；图 IR/运行时、operator catalog | M–L |
| **E3 第三方 WASM TTL 契约** | 不破坏 guest 无导入/状态即数据；增加可声明的能力（配对的可选导出或 manifest `state.ttl` + 加载期探针）；配置 `key_ttl_ms` 但模块无能力时 fail-closed；SDK/作者指南/探针/混版；不需要一律 ABI v4，若将来做宿主通用过期再单独立项。 | `G-TTL-CAPABILITY`：旧模块无能力且未配 TTL 照常；配 TTL 被拒并指出能力缺失；新模块过期/tombstone；旧状态/旧节点；无导入。 | C0 不阻塞；可与 E1 并行 | M |
| **E4 水位写放大** | 解决空闲水位把全部 live key 交给算子、算子重写全部状态的问题（如 expire-only pass / 未变化状态抑制/更精确的增量）；确认 tombstone 语义不变；高基数压力只用报告。 | `G-TTL-WRITE`：未过期/未变化 key 不被追加（结构断言）；过期 key 仍写 tombstone；恢复/重放；旧状态兼容；不改变 TTL 语义。 | A0；现有 TTL 算子 | M |
| **E5 在线键空间再均衡** | **本期不做**。EOS 之后若出现真实触发（运行时扩分区、active/active、单 key 空间超出节点/视图容量、无重启迁移），先设计带围栏的 owner 交接/离线迁移拒绝活跃写者；当前先由 E1 拦住危险的分区增长。 | 无本期门禁；仅记录触发条件与设计入口。 | C4 之后另立项 | XL（延后） |

**边界**：TTL 是事件时间水位驱动的 key 级回收，不是墙钟 TTL；`finish` 不回收；`aggregate count` 无事件时间，保持拒绝；host-owned 状态（join/as-of/outbox/游标）不在 TTL 范围内，需单独审计并写清。

### 3.6 F：兼容、迁移与稳定性

| 里程碑 | 交付与边界 | 门禁与退出条件 | 依赖 | 量级 |
| :--- | :--- | :--- | :--- | :--- |
| **F1 混版/回滚/迁移** | 以 `v0.1.8` 为 old 基线扩展混版探针：新 spec 字段旧 CLI 按名拒绝；旧状态/新状态版本；TTL 开启后的状态；DAG 关闭/开启；EOS 关闭/开启不降级；operator 状态格式回滚矩阵。新增迁移指南（部分 TTL 需新状态主题或版本处理、序列 v3、aggregate v6、EOS opt-in 回退等）。 | `G-MIXED`：旧/新 CLI、节点、状态格式组合的明确结果；不可回滚处按名拒绝/文档明示；迁移指南中的命令可复现；不静默丢 TTL/状态。 | 各切片进行中 | M |
| **F2 稳定性/属性门禁** | 序列 NFA 的到达排列/乱序/late 属性测试；DAG 编译器的图校验 golden/fuzz；状态版本 round-trip；native/wasm 对拍（适用处）；FlowSpec 规则 × TTL/watermark/outbox 组合矩阵；有界状态/长时间运行报告（报告值不上门禁）。 | `G-STABILITY`：属性/模糊回归稳定；组合矩阵无漏测；上限/预算拒绝；无泄漏/无状态增长结构断言；性能只报告。 | A/B/C/E 切片 | M |
| **F3 文档与契约收口** | `p172` 按能力分阶段演进（默认路径 + opt-in 路径都断言）；同步 `architecture-semantics.md`、`feature-matrix`、`flow-spec`、`user-guide`、`production-readiness`；每片完成即回填，不攒到最后。 | `G-CONTRACT`：`pipeline plan` 词汇与实际一致；p172 不再使用“未实现”拒绝新能力时必须有新功能门禁；文档无相互矛盾；README 决策/roadmap 回填。 | 全周期 | S–M（贯穿） |

## 4. 排期与并行方式

### 4.1 波次安排

| 波次 | 主线 | 支撑/并行 | 出口 |
| :--- | :--- | :--- | :--- |
| **0** | M0（决策/基线/票）；C0、A0、B1 设计 spike | E1 护栏/文档对账；D1 设计 | 决策获批；现有回归绿；设计结论可落地 |
| **1** | A0→A1；B1；C1 | D1；E1；A2 设计 | 忙流水位/终止输出门禁绿；DAG 编译器/plan-view 绿；幂等生产门禁绿 |
| **2** | A2；B2；C2→C3 | D2；E2 设计；E3 设计 | 允许迟到属性门禁绿；分支运行时/状态隔离绿；事务协调与 read_committed 门禁绿 |
| **3** | A3；B3（union）；C4 | E3；F1；E2（已选 B） | 正则谓词绿；union 汇合绿；事务化流水线崩溃矩阵绿 |
| **4** | C5；B4；A4/A5 | D3（若确认）；F2/F3；E4 | 多 sink/分支原子、Kafka 事务/外部边界、通用图与稳定性收口 |

> 三条主线（CEP、DAG、EOS）可并行；Kafka/TTL 可由同一人穿插，但不要让它们阻塞 EOS 关键路径。**批次是依赖顺序，不是所有工作必须串行。**

### 4.2 粗略量级（单人投入）

- CEP 主线（A0–A5）：约 8–14 迭代（mbel 谓词若需架构扩展，按 A4 设计门禁另加）。
- DAG 非原子（B1–B3）：约 8–13 迭代；B4 通用图另加；原子部分与 C5a/C5b 绑定（C5a 已落内部多 sink/单 lane 事务图）。
- 内部 EOS（C1–C4/C5a）：约 18–28 迭代；C5b（已落 connector 级 Kafka 事务 + read_committed，p233 6 passes）及其后的 TxnOffsetCommit/多分区/外部 sink 边界另加。**这是决定总日历的一路。**
- Kafka（D1–D2）：约 4–8 迭代；D3 条件项另加 4–6 迭代。
- TTL/状态（E1–E4）：约 5–8 迭代；E5 不在本期。
- 兼容/稳定性（F1–F3）：约 3–5 迭代，且贯穿各片。

按 2–3 条并行线，**CEP 主要项 + DAG 非原子**可在约 2–3 个月内收口；**内部 EOS 端到端**是 4–7 个月量级。这个估算按「门禁不降标」计；如果 EOS 设计发现必须新增 leader epoch/fencing 或迁移 offset 存储，需要重估并单独立项。

### 4.3 如果只能保一部分

优先级：`M0 → C0/A0 → C1 → A1/A2 → B1/B2 → C2/C3 → C4 → C5a → B3/B4 → C5b`，Kafka/TTL 支撑项穿插。

- **不能先做 DAG 原子提交**：它依赖 C4/C5（C4 已落地于线性 opt-in 窄闭环；C5a 已落 opt-in 闭包内的内部多 sink/单 lane 事务图；C5b 已落 connector 级 Kafka 事务/read_committed；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/并行 lane 仍未做）。
- **不能先宣布 EOS**：C1/C2 只是原语；C4 才有第一个端到端闭环；C5a 把同一闭包扩到内部多 sink/单 lane 事务图、C5b 落 connector 级 Kafka 事务（无 2PC、与 Moonflux 事务不合一），仍不是通用 EOS。
- **不能先做 `route`/sink 条件 fanout 然后说 DAG 完成**：那是终态路由小片，不是单任务图。
- **不能先做在线再均衡**：会同时撞上 owner 围栏、offset、EOS；先做护栏。

## 5. 门禁与契约设计

每个新门禁至少包含：正向、边界、拒绝/非法、崩溃/恢复（适用时）、回归（旧行为）、混版/文档（适用时）。建议的统一形态：

| 门禁组 | 必须证明的事实（摘要） |
| :--- | :--- |
| `G-WATERMARK` | 忙流水位推进；同输入可重放；单调/有界；旧 idle/EOF 不回归；TTL/absent/窗口共用语义。 |
| `G-CEP-TERMINAL` / `G-CEP-LATENESS` | 终止事件恰好一次；边界 `==`/`+1ms`；到达排列无关；缓冲上限拒绝；重启/`finish`；旧配置字节不变。 |
| `G-CEP-PREDICATE` / `G-CEP-EXCLUSION` | 正则/表达式求值预算与失败关闭；无 guest 导入；互斥输出唯一；OR 默认不变。 |
| `G-DAG-COMPILE` / `G-DAG-BRANCH` / `G-DAG-MERGE` / `G-DAG-GRAPH` | 非法图拒绝；plan/view 同源；路由真值表；失败分支隔离；分支状态隔离；union 语义；无原子/有原子边界分别有证据。 |
| `G-EOS-IDEMPOTENT` | 丢应答/重启/换主后同 sequence 不重复；旧 epoch 被拒；去重状态恢复；旧路径不变。 |
| `G-EOS-TX` / `G-EOS-VISIBILITY` / `G-EOS-PIPELINE` / `G-EOS-MULTI` | 每个崩溃点全有/全无；abort 不可见；LSO；offset+state+sink 一致；多 sink/多分区；Kafka 真实 broker 外锚；外部边界明确。 |
| `G-KAFKA-SOURCE` / `G-KAFKA-SINK` / `G-KAFKA-GROUP` | `all`/分区列/多分区汇/顺序边界；幂等重启；标准组互操作（若实施）外部锚。 |
| `G-TTL-CAPABILITY` / `G-STATE-GUARD` / `G-FLOW-TTL` | 无能力 fail-closed；状态增分区护栏；清单/状态版本；FlowSpec 可达与 TTL；忙流。 |
| `G-MIXED` / `G-STABILITY` / `G-CONTRACT` | 旧/新组合可预测；属性/组合矩阵；`pipeline plan` 与文档一致；`p172` 默认与 opt-in 两条路径。 |

**契约守门**：`p172` 在功能未落地时继续证明「拒绝 + 声明」；能力落地时改为按能力声明，并新增功能门禁。不得只改 `pipeline plan` 的一行字符串就把 `unsupported` 改成 `supported`。

## 6. 主要风险与需要拍板的决策

### 6.1 风险

1. **EOS 依赖 leader epoch / fencing**：当前无 leader epoch；租约自围栏是本地时钟、不是持久 fence。若事务协调/截断恢复需要它，会引入元数据、复制、客户端混版的大工程；C0 先给结论。
2. **offset 存储迁移**：内部组 offset 在 `groups.json`；Kafka 源 offset 在 broker；topic 源用 `--resume` 标记。把它们放进同一事务可能需要移动 offset 存储或改协调协议；不能只说“offset 入事务”。
3. **事务协调者位置**：SC/serve 的组协调是共享目录租约式 HA，不是共识；事务状态要求更强的持久/恢复。C0 需要选 SC、分区 leader 或内部日志，并验证故障切换。
4. **LSO 与 HW/retention/compaction**：未决事务会阻止可见性，retention floor 与压实可能删掉标记/producer 状态；必须定义边界，否则恢复时“事务消失”。
5. **水位语义**：A0 若从记录事件时间推导水位，需保证不读墙钟、可重放；现有 `idle_ms` 是墙钟，不能直接用于确定性重放的迟到判断。需要决定新模式的语义与旧模式关系。
6. **DAG 执行器改造范围**：分支化会触碰 `apply_nodes_watermark`、`flush_sinks`、列式流、view/editor；如果只改一角，会出现同一图在行式/列式/view 三套语义。
7. **FlowSpec 算子可达性**：为了 TTL 暴露给四个算子而引入通用 operator step，可能扩展 FlowSpec 的 schema/安全/校验面；如果用户接受 PipelineSpec 配置，可省下这块。
8. **状态版本/回滚**：新二进制即使不启用 TTL 也会写新状态版本（sequence v3、aggregate v6），旧二进制不可读；manifest `encodingVersion` 又不一致。必须给回滚/迁移策略，而不是假设可以降级。
9. **Kafka 标准组互操作**：成本高、与自用 single-partition 协议、offset 语义、rebalance 交织；没有真实互操作需求就不应排进关键路径。
10. **外部 sink**：DB/HTTP 没有接收端事务或幂等协议时无法承诺 EOS；Kafka 事务也不能与 Moonflux 事务天然原子。需要产品级边界声明与接收端契约，而非协议补丁。

### 6.2 拍板结果与待确认项

每项的来龙去脉、可选方案、收益/代价见 [`rules-roadmap-ii-decisions.md`](rules-roadmap-ii-decisions.md)；EOS 详细解释见 [`eos-primer.md`](eos-primer.md)。

**本轮拍板（2027-01-01 / C0 2027-01-02）**：

1. **已选 C**：以 `main@ad987c8` 为初始基线，修订决策 78/260，重开 DAG 与内部 EOS，分片立项；E1/A0 已提交 `abd95f5`；README 决策 318 与 roadmap 已回填。
2. **已选 A**：EOS 首期走窄闭环（group/topic 源 + 状态 + 单个内部 topic sink + 消费 offset；先单状态分片/单分区；其余按名拒绝）。
3. **待确认**：Kafka 标准 consumer group 互操作（D3）尚未选择；暂按本期不做、按真实需求触发处理。
4. **已选 B**：FlowSpec 通用 operator step/规则作为独立里程碑 E2，先处理 config 校验、key/eventTime/schema、信任边界，再暴露四个算子的 `key_ttl`；README 决策 319 已记录。
5. **已选 A**：在线 key 空间再均衡本期不做；只做状态主题增分区护栏与离线迁移说明（E1/E5）；README 决策 320 记录 E1 护栏。
6. **C0 已按推荐拍板（2027-01-02，README 322）**：能力协商 + MFB v2；SC/serve 协调者 + 持久事务状态 + 租约围栏（首期不引入 leader epoch，门禁失败则另立项）；offset T1；配置/范围按首期窄闭环。

## 7. 第一批立即开工（建议两周内）

1. **M0**：建新分支/票；写决策 78/260 的修订稿（已回填 318–325）与 C0/A0/B1 设计 spike；关键文档漂移已对账（flow-spec/feature-matrix/production-readiness/operator guide 等）。
2. **E1 立即护栏**：已落状态主题增分区拒绝（`p209`）与 `encodingVersion` 契约（`p210`）；`flow-spec` 等过期文案已对账；忙流复现已转绿并提升为 `e2e-p211`（3/3）。
3. **A0**：已落地并提升为 `scripts/e2e-p211-event-time-watermark.sh`（3/3）；实现/边界见 [`event-time-watermark-design.md`](event-time-watermark-design.md)。
4. **C1/C2/C3**：C1 主路径已落地（README 323/324 / [`eos-c0-design.md`](eos-c0-design.md) §3.4、`e2e-p212`/`p213` 3/3），剩余故障门禁（追加后应答前 kill、截断/对抗性换主、混版节点、SC-HA）、producer 状态快照与回收、性能优化；**C2 事务协调者 + 分区标记 + LSO 视图已落地**（README 340 / [`eos-c0-design.md`](eos-c0-design.md) §4.2/§4.4、`e2e-p229` 5 passes、`txn_wbtest` 6 条、protocol 19/19、log_test 36/36），剩余 SC-HA leader-move/旧 leader 接管专项、每写入点崩溃矩阵；**C3 `read_committed`/LSO 读可见性与状态重放已提交视图已落地**（README 341 / [`eos-c0-design.md`](eos-c0-design.md) §5、`e2e-p230` 6 passes、`core/log_test` 41/41、`apps/moonflux` 149/149、`core/client` 35/35），并补齐 C2 零记录 marker 复制（commit `882c245`；p230 第 4 段 RF=2 验证 marker 复制与提升期 `CMD_TXN_MARKER` 补完；p229 为 RF=1，不证明 marker 复制），剩余 marker 索引/性能声明与非事务 pipeline/FlowSpec/MCP/编辑器读面（C4 事务流水线内部使用）、组 offset 事务化（C4 事务组 T1 已落地；非事务组仍 groups.json）。**C2/C3 都是原语，不是 EOS**；**C4 事务化流水线窄闭环已落地（README 342；`e2e-p231` 13 passes；opt-in；首个可对外说明的 EOS 窄闭环；`delivery.transactional` 不再 unknown-field，不支持形态按 `[unsupported-transactional]` 拒绝；`p172` 5 passes；运行路径仅 CLI `pipeline run`，SC 调度/runner 托管执行 fail-closed 不支持）**；**C5a 多内部 topic sink + 单 lane 事务图已落地（README 343；`e2e-p232` 14 passes；`dag_atomicity=supported` 仅该闭包；`MOONFLUX_TXN_FAULT` 新增 `after-first-output`/`after-first-marker`；native 732/732（apps 153、client 36、spec 57、pipeline 34）；`gates.sh fast` 19/19；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）；运行路径仅 CLI `pipeline run`，SC 调度/runner 托管执行 fail-closed 不支持）**；**C5b connector 级 Kafka 事务 producer + read_committed Fetch 已落地（README 344；`e2e-p233` 6 passes；Kafka sink `?acks=all&transactional=true&transactional_id=ID`：每次 flush 一个 Kafka 事务 InitProducerId(transactional_id) → AddPartitionsToTxn v0 → Produce v3 事务位 → EndTxn v0 commit/abort；47 fenced 停到重启；48 invalid transaction state；source `?isolation=read_committed`（Fetch v4 isolation_level=1）；apply 期角色/形状拒绝；事务 sink connect 探针要求 AddPartitionsToTxn v0 + EndTxn v0；Kafka 自己的事务、无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink；`apps/connectors` 34/34、`core/spec` 58/58、native 734/734（apps/moonflux 153、apps/connectors 34、client 36、spec 58、pipeline 34）、wasm-gc 503/503、js 17/17；`gates.sh fast` 19/19；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）；运行路径仅 CLI `pipeline run`，SC 调度/runner 托管执行 fail-closed 不支持）**；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区 Kafka 事务/多分区 state·sink·source/并行 lane/leader epoch 仍未实现，默认 `pipeline plan`/默认图/`p172` 的 unsupported 声明不变；C4/C5a/C5b 仅在声明范围/connector 边界内可承诺，不得对外宣称通用 EOS/跨系统原子/多分区/Kafka 外部 EOS。
5. **B1–B4 / E2**：B1 已落地（README 325 / [`dag-b1-design.md`](dag-b1-design.md)、`e2e-p214`）；B2/B3 已落地（README 326/327 / [`dag-b2-runtime.md`](dag-b2-runtime.md)、`e2e-p215`/`p216`）；**B4 已落地**（README 328、`e2e-p217` 9/9；p172/p214 已按线性 + opt-in graph 演进）；**后续收口已落地**（README 330/331、`e2e-p218` 4/4、`e2e-p219` 5/5、`e2e-p220` 5/5：plan 边校验/跨形态切换、图内 join/as-of 与 DLQ 门禁、no-hit DLQ/标签/重试指标）；**统一 Plan 内核与集群 plan/diff 已落地**（README 332、`e2e-p221` 7/7）。**MCP graph 已落地**（README 333、`e2e-p222` 6 腿）；**W2 keyed/barrier merge 已落地**（README 334、`e2e-p223` 5/5）；**W2 列式图执行已落地**（README 335、`e2e-p224` 5/5）；**W2 分区/并行图执行已落地**（README 336、`e2e-p225` 8 腿）；**W2 分布式 stage 已落地**（README 337、`e2e-p226` 5 腿）；**E2 通用算子规则与 W3 FlowSpec 单任务 DAG 已落地**（README 338、`e2e-p227-flow-dag-operator.sh` 6 腿；[`flow-dag-design.md`](flow-dag-design.md)、[`flow-operator-step-design.md`](flow-operator-step-design.md) 已更新为定稿/已实现）；**W3 编辑器 graph 渲染已落地**（README 339、`e2e-p228-editor-graph-render.sh` 3 passes；`apps/editor-kernel` ABI 6、页面 load-spec、graph 文档 render-only）；剩余：通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、单进程内物理并行调度、图 DAG 跨 stage 分布与 SC 调度 stage 任务按需另立（分区 lane 与线性分布式 stage 已落）；跨分支/多 sink 原子仍留 C5（不得提前声明）；四种子规则不改道，不得先加 `route` transform 或 sink 条件路由并称 DAG。

---

**附：相关文件**

- 设计与边界：[`docs/cep-dag-transactions-plan.md`](cep-dag-transactions-plan.md)、[`docs/architecture-semantics.md`](architecture-semantics.md)、[`docs/eos-primer.md`](eos-primer.md)、[`docs/eos-c0-design.md`](eos-c0-design.md)、[`docs/event-time-watermark-design.md`](event-time-watermark-design.md)、[`docs/dag-b1-design.md`](dag-b1-design.md)、[`docs/flow-dag-design.md`](flow-dag-design.md)、[`docs/flow-operator-step-design.md`](flow-operator-step-design.md)、[`docs/flow-spec.md`](flow-spec.md)、[`docs/state-migration.md`](state-migration.md)
- 能力台账：[`docs/feature-matrix.md`](feature-matrix.md)、[`docs/compatibility-matrix.md`](compatibility-matrix.md)、[`docs/project-roadmap.md`](project-roadmap.md)
- 当前契约守门：`scripts/e2e-p172-architecture-semantics.sh`；CEP：`e2e-p177`/`p200`/`p201`/`p203`/`p208`；Kafka：`p197`/`p206`；TTL：`p194`–`p198`/`p202`；FlowSpec：`p204`/`p207`/`p227`；编辑器 graph 渲染：`p228`/`p39`/`p40`；EOS：`p212`/`p213`/`p229`/`p230`/`p231`/`p232`/`p233`（p230 含 RF=2 marker 复制与提升期补完；p231 C4 窄闭环 13 passes；p232 C5a 多 sink/事务图 14 passes；p233 C5b Kafka 事务/read_committed 6 passes；p172 契约 5 passes）；E1/A0/B1–B4 及 DAG 收口：`p209`/`p210`/`p211`/`p214`/`p215`/`p216`/`p217`/`p218`/`p219`/`p220`/`p221`/`p222`/`p223`/`p224`/`p225`/`p226`
