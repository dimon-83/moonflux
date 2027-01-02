# 规则能力路线：DAG / 完整 CEP / Exactly-once 设计稿

> **定位**：本文件是独立 worktree `feature/rules-roadmap` 在已交付的「缺失/超时 + FlowSpec watermark」「Kafka 多分区源」「timeout 键 TTL」之后，对用户追加的高价值能力的**设计与门禁计划**。它是设计稿，不是能力声明：下列尚未实现的项在代码与 `pipeline plan` 中仍保持原有拒绝/声明（`general_dag=unsupported`、`exactly_once=unsupported`、`transactions=unsupported`），不得用新字段冒充已实现。实现每个切片前必须先有独立门禁与 README 决策。
>
> **2027-01-01 更新，2027-01-02 追加 C0/C1/C2/C3/C4/B1–B4 及收口 + W3 FlowSpec/编辑器 graph 渲染**：用户已拍板 `1=C`（重开 DAG 与内部 EOS、分片立项）、`2=A`（EOS 首期窄闭环）、`4=B`（FlowSpec 算子可达性独立立项）、`5=A`（只做状态增分区护栏），C0 推荐项已成文（README 322），C1 主路径（serve 与 SC/数据节点集群幂等生产）已落地（README 323/324），B1 图 IR/编译器、B2/B3 图运行时（分支/状态/outbox/union merge）与 B4 通用静态图暴露（plan/apply/task set/view）与后续收口（plan 边校验/跨形态、图内 join/as-of/DLQ、no-hit 指标与 no-hit DLQ/标签/重试指标）、统一 Plan 内核/集群 plan/diff、MCP graph、keyed/barrier merge、列式图执行、分区/并行图执行、线性分布式 stage、W3 FlowSpec E2 通用算子规则 + 单任务 DAG、W3 编辑器 graph 渲染、内部 EOS C2（事务协调者 + 分区标记 + LSO 视图）、C3（`read_committed`/LSO 读可见性与状态重放已提交视图，原语非 EOS）与 **C4 事务化流水线窄闭环（`delivery.transactional: true` opt-in；首个可对外说明的 EOS 窄闭环）**已落地（README 325–342）；见 README 决策 318–342（C3 批同时补 C2 零记录 marker 复制，commit `882c245`）。**执行顺序与最新范围以 [`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)、拍板说明 [`rules-roadmap-ii-decisions.md`](rules-roadmap-ii-decisions.md)、EOS 说明 [`eos-primer.md`](eos-primer.md)、C0/C1 设计 [`eos-c0-design.md`](eos-c0-design.md)、B1 设计 [`dag-b1-design.md`](dag-b1-design.md)、B2–B4 运行时 [`dag-b2-runtime.md`](dag-b2-runtime.md)、FlowSpec E2 与 DAG 契约 [`flow-operator-step-design.md`](flow-operator-step-design.md)/[`flow-dag-design.md`](flow-dag-design.md) 为准**；本文件保留为设计稿，其中未实现项仍不是能力声明。

## 1. 通用 DAG / 条件路由

**现状**：线性 `PipelineSpec` 仍是「主源 + join 附加源 → 线性变换链 → sink fanout」；opt-in 的 `spec.graph` 已实现通用静态无环节点/边图（条件路由、union 汇合、逐分支状态/outbox、plan/apply/view 暴露、no-hit DLQ/标签/重试指标、集群 plan/diff、MCP graph、keyed/barrier merge、列式图执行、分区/并行图执行与线性分布式 stage，README 325–337、[`dag-b2-runtime.md`](dag-b2-runtime.md)）。**FlowSpec 单任务 DAG（W3）已由 README 338 落地**：多规则/多结果 FlowSpec 带顶层 `dag` 时编译为**一个** `<flow-id>` `spec.graph` 任务（规则链、边条件、union 合流、分支、结果 sink 自动；状态 `{state_scope}/dag/{node_id}`；行式图运行时），无 `dag` 的多规则 FlowSpec 仍是每规则一个任务、经 topic 接力（任务级，不是单任务 DAG）。**W3 编辑器 graph 渲染已由 README 339 落地**：编辑器 load-spec 加载 PipelineSpec 线性/`spec.graph` 并按内核 view 模型只读渲染（graph 文档 render-only；无图编辑/布局引擎；浏览器不渲染/编译 FlowSpec DSL）。**仍未做/不含**：跨分支/多 sink 原子、通用 keyed/barrier join、单进程物理并行调度、图 DAG 跨 stage 分布与 SC 调度 stage 任务、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、编辑器图编辑/布局引擎与 FlowSpec DSL 浏览器渲染/编译（merge 的 keyed/barrier 模式不是通用 join）。决策 260 的「不做」不会因设计稿自动改变——新能力必须先有独立 README 决策和可证伪门禁；FlowSpec `dag` 的决策是 README 338，功能门禁 `e2e-p227-flow-dag-operator.sh`（6 腿，all pass）。

**建议的最小切片（先做，不碰通用 DAG）**：

0. **已交付第一片：FlowSpec 规则级 `when`**——按记录条件过滤进入各规则任务，多规则任务经结果 topic 分流（任务级，不是单任务 DAG）。
1. **按记录条件分流到多个 sink（`route` transform）**：一个节点表达式返回分支名，宿主按分支把输入记录拷贝到对应 sink；未命中分支按配置丢弃/DLQ。每条记录在每个分支的进度独立，失败只重试失败分支；输出语义仍至少一次。
2. **显式分支 progress/状态命名空间**：分支状态按 `<pipeline>/<node>/<branch>/<key>` 隔离，冲突/恢复/迁移有门禁。
3. **汇合节点**：同一 key 的分支结果在后续节点按 key 汇合必须定义窗口/水位与重复顺序；在事务/EOS 之前不承诺原子提交。
4. **只有以上被验证后才考虑通用节点/边图**：拒绝环、悬空边、重名、不可达、未知字段、schema 不匹配；`pipeline plan/view` 同源。

**明确暂不做**：节点/边通用图、跨分支原子提交、DAG 内 join 重排、CBO。若要做通用 DAG，按决策 260 的候选设计另立决策。

**门禁形态**：`route` 条件真值表（单命中/无命中/多命中）；分支失败重试只重打失败 sink；分支状态隔离与恢复；无环/非法图拒绝；事件顺序与至少一次边界说明；p172 的 `general_dag=unsupported` 声明在未实现前保持。

## 2. 完整 CEP（否定、多模式、乱序、量词）

**现状**：`std.sequence@1.0.0` 每实例单模式、纯正向有序步骤；`steps` 1..16、每步 1..8 个 AND 谓词、`capture` 0..8、`max_active` 1..64、`within_ms`；不检测缺失/否定事件、不输出超时记录、无多模式 OR、不缓冲乱序/无 allowed lateness、无量词、无 TTL/key 回收、不是完整 CEP（决策 268）。本 worktree 已交付的 `std.timeout`/FlowSpec `absent` 覆盖了「已见 key 的静默期超时」，与完整 CEP 的否定事件/缺失检测相邻但不是同一能力。

**建议增量顺序**：

1. **已交付（决策 311）：否定事件（ABSENT step）**——在模式尾部允许一个 `absent` 步骤，按 `within_ms`/watermark 判定「在窗口内没有出现指定事件」；输出 `moonflux.sequence.match.v1` 并带 `absent:{step,deadline,at}`（不单独建新 schema，也不输出被否决记录）；`finish` 输出尚未被否决的尝试；FlowSpec `sequence` 已暴露该字段。每次尝试只发一次，水位驱动，不引入时钟。
2. **已交付（决策 312）：多模式 OR**——`patterns` 1..8 个模式，同一组内并行尝试，`max_active` 全局共享，输出带 `pattern` 与组内全局 `seq`；FlowSpec 已暴露 `patterns`（决策 315）。仍不做跨模式互斥。
3. **乱序与允许迟到**：事件时间水位 + `allowed_lateness_ms` 的有界重排缓冲；明确水位推进前不输出、迟到超过界限按 `late:"reject"|"drop"`；状态/输出/配置签名版本化；缓冲上限拒绝而非静默丢弃。
4. **已交付（决策 314）：有限量词**——每步 `repeat:{min,max}`（1..8）在配置期展开为固定长度模式 OR（k=min..max），复用多模式 NFA/输出，受 8 模式/16 步/`max_active`/状态字节上限约束；是「存在 k 次重复」的有限展开，不是贪婪/最少匹配，FlowSpec 已暴露 `repeat`。
5. **完整 CEP 剩余不承诺**：乱序/allowed lateness、时钟定时器、跨分区全局顺序、模式共享/互斥、无界状态、复杂表达式谓词不在本切片。

每一步都必须 bump `std.sequence` 状态版本并提供旧版本兼容/拒绝路径，新增白盒与 E2E 门禁；`FlowSpec` 暴露前先做 PipelineSpec 与 catalog。现有 `e2e-p177-sequence.sh` 的 20 条腿必须保持绿。

## 3. Exactly-once / 事务

**现状**：投递仍至少一次（重试/崩溃可重复）；**C1 幂等生产、C2 事务协调者 + 分区标记 + LSO 视图、C3 `read_committed`/LSO 读可见性与状态重放已提交视图已是内部原语**（README 323/324/340/341；`producer_id`/epoch/sequence、`transactions.json`、`CMD_TXN_*`、零记录 commit/abort marker、`LSO=min(open 首偏移, LEO)` 视图、`CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）、`consume --read-committed`、`read_committed_bounded`、retention/compaction floor 降到 LSO；C3 批同时补 C2 零记录 marker 复制（commit `882c245`：marker-aware 复制窗口、anchor 跳过零记录帧、follower 在 LEO 接受 marker-only 窗口；p230 RF=2 验证，p229 为 RF=1））；**C3 只是 opt-in 读侧可见性**——旧未提交读与 `--committed`（HW 上界）仍暴露 open/committed/aborted 数据（旧二进制亦然）；**C4 已实现 opt-in 事务化流水线窄闭环（README 342）**：`delivery.transactional: true` 仅接受 topic/group 源 → 行式 transforms → 单内部 topic sink + 可选单分区 state，一批一事务（output/state/progress/offsets 在 commit marker 处对 `read_committed` 可见），group 源 offset 走 T1（协调者已提交事务记录；`groups.json` 只留成员/世代，`committed: []`），启动恢复 abort open/补 markers，group fence `ERR_GROUP=8`；**默认路径仍至少一次**，非事务 pipeline/FlowSpec/MCP/编辑器不 opt-in，`delivery.outbox` 只是每 sink 进度 + 幂等键并要求接收端去重（决策 166）；默认 `pipeline plan` 明确 `exactly_once=unsupported; transactions=unsupported`（决策 260/340/341；C4 opt-in 事务 spec 打印 supported + detail 行）。**不得**在 connector/spec 加 `exactly_once=true` 字段来冒充事务；`core/spec` 的未知字段拒绝必须先保留。

**建议分片（每片独立立项/决策/门禁，不能一次堆成「EOS」）**：

1. **幂等生产（idempotent produce）——C1 已实现（README 323/324；p212/p213 各 3/3）**：协议新增 producer 身份（`producer_id`、epoch、每分区 sequence）与每分区 5 批去重窗口；重试同一 sequence 返回既有结果，旧 epoch 立即围栏；MFB v2 显式版本升级；只保证单分区单 producer 的重复抑制，不宣称多分区事务。
2. **事务协调与提交——C2 已实现写入侧原语（README 340；`e2e-p229` 5 passes），读侧 C3 已落地**：`CMD_TXN_BEGIN`/`ADD_PARTITIONS`/`COMMIT`/`ABORT`/`STATUS` + 分区 `MARKER`/`LOG_STATE`（7 条命令）；协调者 `<data-dir>/transactions.json`（fsync+rename，决定先于 marker）；零记录 commit/abort marker（不消耗偏移、不是用户记录）；`LSO=min(open 首偏移, LEO)` 纯帧推导视图；超时按需观测、旧 epoch 围栏、恢复门禁。**仍缺**：SC-HA leader-move 专项。**同批补口（commit `882c245`）**：零记录 marker 经 `read_replication_window`/`append_replicated_window` 由 follower-pull 复制、anchor 跳过零记录帧、follower 按 `frames.length() > 0` 应用窗口；旧对端需升级；提升期未到达的 marker 由重发 `CMD_TXN_MARKER` 幂等补完；p230 第 4 段（RF=2）验证（p229 为 RF=1，不证明 marker 复制）。
3. **读侧可见性——C3 已实现（README 341；`e2e-p230` 6 passes；原语非 EOS）**：两条 opt-in fetch 命令（63/64）与 `HELLO_CAP_READ_COMMITTED`（caps=7）；`read_committed_bounded` 由帧推导可见集（`< LSO` 的非事务记录 + 有 commit marker 的事务记录；open/aborted/`>= LSO` 跳过；marker 非 entry）；`consume --read-committed`（与 `--committed` 互斥；组 offset 仍至少一次）；状态重放走已提交视图；retention/compaction floor 降到 LSO；pipeline/FlowSpec/MCP/编辑器不 opt-in；无 marker 索引/性能声明；`e2e-p230` 第 4 段（RF=2）同时验证 C2 marker 复制与提升期 marker 补完（commit `882c245`）。
4. **流水线接入——C4 已实现（README 342；`e2e-p231` 13 passes；opt-in 窄闭包，首个可对外说明的 EOS 窄闭环）**：`delivery.transactional: true` 仅接受 topic/group 源 → 行式 transforms（含 `mbel-record`）→ 单内部 topic sink + 可选单分区 state；一批一事务（output/state/progress/offsets 在 commit marker 处对 `read_committed` 可见；崩溃点注入覆盖 after-output/after-state/before-commit/after-commit/after-markers）；group 源 offset 走 T1（协调者已提交事务记录）；启动恢复 abort open/补 markers；group fence `ERR_GROUP=8`；多 sink fanout/DAG 原子不做（C5）；不支持形态解析期 `[unsupported-transactional]` 按名拒绝；**默认路径仍至少一次**；SC 调度/runner 托管执行 fail-closed 不支持。
5. **外部 Kafka sink（C5，未实现）**：Moonflux 内部事务不等于 Kafka broker 事务；若要 Kafka sink EOS，需要 Kafka 事务 API/idempotent producer 与 Moonflux 事务的明确协调边界（或独立声明 Kafka sink 至少一次）。DB/HTTP sink 不在首批 EOS 范围。

**门禁形态**：同一事务提交后崩溃重放不产生重复可见记录；abort 后输出对 `read_committed` 不可见；epoch 提升后旧 producer 写入被拒；事务状态日志崩溃恢复；状态+offset 原子边界；多分区/多 shard 明确非原子或被拒绝；混版拒绝；性能/预算不得回退。**不得以 outbox/幂等键/声明字段作为 EOS 证据。**

## 4. 状态 TTL / key 回收（现状与剩余项）

本 worktree 已为 `std.timeout` 交付可选 `key_ttl_ms`/FlowSpec `key_ttl`：由 watermark 驱动的事件时间 TTL，写空值 tombstone，宿主视图与状态主题重放都删除该 key；`finish` 不回收；配置进入状态签名。**本 worktree 另已交付 `std.sequence` 的事件时间 `key_ttl_ms` 与状态 v2（兼容 v1）**：组状态在 `last_ts + key_ttl_ms <= wm` 时以 tombstone 删除；FlowSpec 现已通过 `key_ttl` 暴露该 TTL（决策 303）。**本 worktree 另已交付 `std.dedupe`、`std.counter`、`std.timeseries`、`std.threshold-run`、`std.aggregate` 的事件时间 `key_ttl_ms`（watermark 驱动 tombstone；FlowSpec 对 aggregate/consecutive 已暴露 key_ttl）**。**本 worktree 已交付 `std.analytic` 的事件时间 `key_ttl_ms`（columnar 回退行引擎）**；**E2 已把 8 个键控有状态算子（含 `dedupe`/`counter`/`timeseries`/`analytic`）经 `kind:"operator"` 规则 + `key_ttl` 接入 FlowSpec（README 338，`e2e-p227` 6 腿）**；**其余键控算子** 仍需逐算子定义「last activity」与「可删除状态」语义，并与状态版本迁移、compaction/retention 的关系写清；**在线键空间再均衡/迁移**仍未做（`state migrate` 是离线）。

## 5. 验证与提交纪律

本 worktree 已完成：
- `d012d66` 缺失/超时触发 + FlowSpec watermark；
- `f4ec244` Kafka 显式多分区源（含组模式逐分区成员）；
- `3234070` `std.timeout` 事件时间 `key_ttl_ms` 回收；
- 条件路由第一片：FlowSpec 规则级 `when`（任务级分流，见 `docs/flow-spec.md` §2.6）；
- `std.sequence` 事件时间 key TTL（`key_ttl_ms`）与状态 v2（兼容 v1）；
- FlowSpec `kind:"sequence"` 规则接入（`std.keyfield → std.sequence`，CEP 第一版的 DSL 入口；完整 CEP 特性仍未实现）；
- **W3 FlowSpec E2 通用算子规则 + 单任务 DAG（README 338，`e2e-p227-flow-dag-operator.sh` 6 腿）**：`kind:"operator"` 接入 8 个键控有状态算子并暴露 `key_ttl`；多规则/多结果 FlowSpec 顶层 `dag` 编译为一个 `<flow-id>` `spec.graph` 任务；无 `dag` 多规则仍是任务级 topic 接力。
- **W3 编辑器 graph 渲染（README 339，`e2e-p228-editor-graph-render.sh` 3 passes）**：`mf_editor_view`/`mf_editor_validate` 接受 `spec.graph`（与 CLI 同解析器）、graph view 模型加法 `edge_routing`；页面 load-spec 只读渲染（render-only）；ABI 6；无图编辑/布局引擎、浏览器不渲染/编译 FlowSpec DSL。
- **内部 EOS C2（README 340，`e2e-p229-eos-transactions.sh` 5 passes；原语非 EOS）**：MFB v2 `txn_flags` DATA/COMMIT/ABORT + `txn_id`；7 条 `CMD_TXN_*`（serve/SC 协调者 + 数据节点 leader）；`transactions.json` 原子写、决定先于 marker、幂等 commit/abort、按需 timeout、旧 epoch 围栏；marker 为零记录 v2 帧、LSO 视图纯帧推导；`pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`；C4 已由 C3 后批落地（README 342）；C5 多 sink/DAG 原子与外部边界仍未实现。**C3 批补口（commit `882c245`）**：零记录 marker 复制——`read_replication_window`/`append_replicated_window`、anchor 跳过零记录帧、follower 在 LEO 接受 marker-only 窗口；旧对端需升级；提升期未到达的 marker 由重发 `CMD_TXN_MARKER` 幂等补完；p230 第 4 段（RF=2）验证，p229 为 RF=1 不证明 marker 复制。
- **内部 EOS C3（README 341，`e2e-p230-eos-read-committed.sh` 6 passes；读侧可见性原语，非 EOS）**：`CMD_FETCH_READ_COMMITTED`/`CMD_FETCH_PARTITION_READ_COMMITTED`（63/64）+ `HELLO_CAP_READ_COMMITTED`（serve/SC/数据节点 caps=7）；`read_committed_bounded`（可见集纯帧推导、open/aborted/`>= LSO` 跳过、marker 非 entry、`scan_end` 跨 hidden 不越 LSO）；`consume --read-committed`（远程非组/组每游标/本地；与 `--committed` 互斥）；状态重放已提交视图（`state migrate --dry-run` 1→2→2 keys）；retention/compaction floor 降到 LSO（事务状态不可读 fail-closed 到 0）；旧未提交读与 `--committed` 不变；无（非事务）pipeline/FlowSpec/MCP/编辑器读面（C4 事务流水线内部使用）；C4 已落地（README 342），C5 仍未实现；第 4 段（RF=2）验证 C2 marker 复制与提升期 marker 补完（`882c245`）。

- **内部 EOS C4（README 342，`e2e-p231-eos-transactional-pipeline.sh` 13 passes；opt-in 事务化流水线窄闭环，首个可对外说明的 EOS 窄闭环）**：`delivery.transactional: true` 仅接受 topic/group 源 → 行式 transforms（含 `mbel-record` 投影）→ 单内部 topic sink + 可选单分区 state；其余形态解析期 `[unsupported-transactional]` 按名拒绝（graph 携带亦拒），非布尔 `[bad-type]`；运行期拒绝 columnar/缺 `--resume`/state/缺 `--cluster-data`/多分区/group 无控制面；事务 spec plan 打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; ...` + `transactional: opt-in; ...` detail 行，默认 semantics 行逐字节不变；`pipeline apply` 存 `"transactional": true`；一批一事务（begin owner → AddPartitions → 输出+状态/进度 → commit（group 源带 offsets + group fence）→ commit markers），commit marker 处对 `read_committed` 一起可见；T1 offset 权威在协调者（`owner`/`group`/`offsets`、`CMD_TXN_LIST=65`/`CMD_TXN_OFFSET_FETCH=66`、`HELLO_CAP_TXN_PIPELINE=8`、caps=15），`groups.json` 对事务组 `committed: []`；启动恢复列 owner 事务（committed/aborted 补 markers、open abort+abort markers）、`MOONFLUX_TXN_FAULT` 测试钩子；group 源单分区、单写者/owner 独占、被杀席位保留至 3000ms 清扫；`p172` 5 passes；`p229`/`p230` 守门更新为按名拒绝；`pipeline plan --remote` 打印事务语义行；native **731/731**（apps/moonflux 152、core/client 36、core/spec 57、core/pipeline 34）；`gates.sh fast` **19/19**（native **731/731**、wasm-gc **502/502**、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**边界**：仅 opt-in 窄闭包（行式引擎、单分区、无多 sink/DAG/C5、无 Kafka/外部 sink、无 leader epoch、无 DLQ/outbox/watermark/callout/join/as-of/graph）；**运行路径仅 CLI `pipeline run`（本地或 `--control`+`--cluster-data`）；SC task-set plan/apply 会接受并保存被接受的事务 spec（`pipeline plan --remote` 打印事务语义行），但 SC 调度/runner 托管执行 fail-closed 不支持**；非事务 pipeline/FlowSpec/MCP/编辑器无 `read_committed` 读面；`CMD_TXN_LIST`/`OFFSET_FETCH` 不按租户隔离。

**EOS 内部原语已落 C1/C2/C3/C4**：Kafka sink 的 opt-in idempotent producer（决策 307，门禁 p197）只消除同一 sink 重试的重复写入；Moonflux 内部 C1 幂等生产（README 323/324；p212/p213 各 3/3）、C2 事务协调者 + 分区标记 + LSO 视图（README 340；p229 5 passes；零记录 marker 复制补口 commit `882c245`，p229 为 RF=1 不证明、p230 第 4 段 RF=2 验证）、C3 `read_committed`/LSO 读可见性 + 状态重放已提交视图（README 341；p230 6 passes，第 4 段含 marker 复制与提升期 marker 补完）与 **C4 事务化流水线窄闭环**（README 342；`e2e-p231` 13 passes；T1 offset 在协调者；一批一事务）已落地；**C4 是 opt-in 窄闭包、不是通用 EOS**：C5 多 sink/DAG 原子与外部边界仍未实现；默认路径仍至少一次（非事务 pipeline/FlowSpec/MCP/编辑器不 opt-in；默认 `pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`，事务 spec 打印 supported + detail 行）；SC 调度/runner 托管执行 fail-closed 不支持；`p172` 5 passes。

剩余项每完成一个切片：更新 `docs/feature-matrix.md` 状态与证据、README 决策记录、`docs/user-guide.md`/`docs/flow-spec.md`；运行 `moon fmt --check`、`moon check`、受影响包单测（native/wasm-gc 至少 core）、`scripts/gates.sh fast` 与相关 E2E；不得以设计稿代替实现，也不得修改 p172 声明使其看起来支持未实现能力。
