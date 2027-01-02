# moonflux 路线图与进度

> **定位**：项目的**进度管理**单一真相——分阶段路线图、每阶段的交付物与门禁证据、已达成的里程碑清单与后续排期。**规约依据**：AGENTS.md §2（阶段与门禁，工程纪律口径）；**边界声明**：README 只保留路线图**摘要**并链接到这里（2026-09-17 文档重构，决策 37）；阶段推进的门禁必须可证伪、可复现，"看起来能跑"不计数（AGENTS.md §2）。
>
> **日期**：2027-01-02 · 状态：P0–P29、FlowSpec 后续、v0.1.9（通用 DAG B1–B4 非原子范围、内部 EOS C1 幂等生产、E1/A0 护栏）、Result Bus 与 MCP/Skill 已落地；**规则能力二期（DAG / 完整 CEP / 内部 EOS）已立项**（决策 318–340）；其中 E1 状态护栏、A0 事件时间水位、C1 主路径（serve + SC/数据节点集群幂等生产）、C2 事务协调者 + 分区标记 + LSO 视图（原语，非 EOS）、B1 图 IR/编译器、B2/B3 图运行时（分支/状态/outbox/union merge）、B4 通用静态图暴露（plan/apply/task set/view + 契约演进）、DAG 收口（plan 边校验/跨形态、图内 join/as-of 与 DLQ 门禁、no-hit 指标）、DAG 观测收口（no-hit DLQ、per-node/edge 指标、sink 重试指标）、统一 Plan 内核/集群 plan/diff 与 MCP graph 与 W2 keyed/barrier merge 与 W2 列式图执行与 W2 分区/并行图执行与 W2 分布式 stage、E2 FlowSpec 通用算子规则与 W3 FlowSpec 单任务 DAG、W3 编辑器 graph 渲染已落地，C0 决策已成文，C1 剩余故障/混版/SC-HA 门禁、C3 read_committed、C4 事务化流水线、C5 与 EOS 本体未实现；跨分支/多 sink 原子（C5）、通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、单进程内物理并行调度、图 DAG 跨 stage 分布与 SC 调度 stage 任务未做（分区 lane 与线性分布式 stage 已落） · 门禁步数以 `scripts/gates.sh` 为准 · CI 已接线（`fast` Linux 随推送；`full` macOS 与 `full-linux` ubuntu 手动触发，`full-linux` 跑完整 `gates.sh`）

## AI 交互面：MCP 服务器与 Skill 目录（2027-01-01，决策 296）

在决策 277 规划稿基础上按官方 **MCP 2026-07-28** 规范与当前代码重新核定并实现：现代无状态 per-request `_meta` + `server/discover` + `resultType` + 缓存提示，旧版 `initialize` 握手兼容；`moonflux mcp serve --stdio|--listen`（Streamable HTTP）与 14 个固定工具（11 只读元数据 + 2 写 + 1 数据预览）；两段式 `plan_id`+`confirm` 写入、`stale_plan` 零写入；`--allow-write`/`--allow-read-data` 与 HTTP 静态 Bearer 角色/租户边界取交集；审计只记哈希与结果；`skills/` 5 个版本化 Skill 由生成器嵌入（MCP 工具与 `moonflux skill` / `SKILL.md` 同源），文档资源 base64 嵌入；`mcp config` 生成 Claude/Cursor/Codex 配置且不写 token。

门禁：`scripts/e2e-p191-mcp-stdio.sh`（8 腿，协议/S1/旧版/资源/Prompts/生命周期）、`scripts/e2e-p192-mcp-skills.sh`（7 腿，Skill/写路径/预览/审计）、`scripts/e2e-p193-mcp-http.sh`（8 腿，HTTP 头-体/认证/角色/租户/限流）；`scripts/mcp_probe.py --selftest` 15 项；`core/mcp` 与 `core/codec` 单测 native+wasm-gc。**边界**：仅本地 data-dir，不含远程集群/销毁性/长时工具；无 OAuth/TLS 终止/SSE/订阅/MRTR；详见 [`ai-mcp-skill-plan.md`](ai-mcp-skill-plan.md) §11。

## FlowSpec v1（M1，2026-12-27）

声明式流水线首个切片：`core/flow`（FlowSpec 解析/校验/规则→算子编译）+ `flow plan|apply|list|run` + 算子 manifest/catalog + `std.threshold-run`（ABI v3）+ append-only 结果日志与 webhook dispatch（复用 `pipeline run` 子进程）。示例 `examples/flows/cod-alert/`；单测 `core/flow_test`；门禁 `scripts/e2e-p61-flow-cod.sh`（8 腿）。

**边界**：M1 单源、`consecutive` 规则、单步、topic 结果、webhook 订阅；`view`/Mesa bridge、聚合/join、batch、`flow`/`mesa-command` 订阅属于后续里程碑（见 [docs/flow-spec.md](flow-spec.md)）。FlowSpec 单任务 DAG（顶层 `dag`）与通用算子规则（`kind:"operator"`）已于 2027-01-02 由 README 338 落地（见下节）。

## FlowSpec 后续（2026-12-28 已落地）

在 M1/M3 之上已实现（README 决策 149–166）：多规则/多结果并合并为每 rule 一个 compute task（共享多 sink，`sinks` fanout）、规则经结果 topic 串联、dead_letter、join 的 topic/group 附加源；`aggregate` 规则（tumbling/hopping/session/count/sliding；count/sum/avg/min/max/collect/stddev；可选 HAVING；schema `array`）；FlowSpec `group` connector + `flow run --control`。门禁 `e2e-p73`–`p77`、`p83`–`p91`；`core/flow_test` 15 条。

**边界**：完全无本地 `data-dir` 的 cluster-data FlowSpec 未实现；FlowSpec 已暴露顶层 `watermark`（决策 293）与 `delivery.outbox`（决策 316）；FlowSpec 单任务 DAG（顶层 `dag`）与 E2 通用算子规则（`kind:"operator"`）已由 README 338 落地（`result_bus`+`dag`、DAG 分区/跨 stage、编辑器渲染未做）；`view`/Mesa bridge、batch 未实现；cron/增量游标仅有设计稿（未实现）。

## 规则能力二期：DAG / 完整 CEP / 内部 EOS（2027-01-01 立项，进行中）

用户 2027-01-01 拍板：`1=C`（重开 DAG 与内部 EOS，分片立项）、`2=A`（EOS 首期窄闭环）、`4=B`（FlowSpec 算子可达性独立立项）、`5=A`（只做状态增分区护栏与离线迁移）；Kafka 标准消费组互操作未选择，暂不排期。**正式范围、非目标与门禁见 [`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md)；拍板记录见 README 决策 318–325 与 [`rules-roadmap-ii-decisions.md`](rules-roadmap-ii-decisions.md)。**

- **已落地（E1 + A0）**：状态主题禁止原地扩分区（SC + 单机 serve；`e2e-p209`）；状态编码版本契约 `aggregate v6` / `threshold-run v2` 与生成器校验（`e2e-p210`）；A0 opt-in `watermark.event_time`（忙流 TTL/absent；`e2e-p211`）与 FlowSpec 透传校验。
- **C1 主路径已落地（2027-01-02，README 323/324）**：MFB v2 显式批（producer/epoch/sequence/预留 txn 字段）+ `HELLO`/`WELCOME` 能力尾段 + `CMD_INIT_PRODUCER`/`producers.json`；serve 与集群（SC 发身份、数据节点 v2 生产、`CMD_PRODUCER_EPOCH` 即时校验）都按分区日志维护 5 批去重窗口、旧 epoch 立即围栏、重启/换主恢复、v1 旧路径不变；`e2e-p212` 3/3、`e2e-p213` 3/3。**未完成**：追加后应答前 kill、截断/对抗性换主、混版节点矩阵、SC-HA 专项 producer 门禁、producer 状态快照/回收、每批查询 SC/读注册表的性能优化；详见 [`eos-c0-design.md`](eos-c0-design.md) §3.4。
- **C2 事务协调者 + 分区标记 + LSO 视图已落地（2027-01-02，README 340；原语，不是 EOS）**：MFB v2 `txn_flags` DATA=1/COMMIT=2/ABORT=4 与 `txn_id`（flag/txn_id 在 CRC 内）；7 条 JSON 命令 `CMD_TXN_BEGIN=56`/`ADD_PARTITIONS=57`/`COMMIT=58`/`ABORT=59`/`STATUS=60`/`MARKER=61`/`LOG_STATE=62` + `HELLO_CAP_TRANSACTIONS=2`（serve/SC/数据节点 caps=3）。serve/SC 协调者写 `<data-dir>/transactions.json`（`@fs.write_file` fsync → rename；损坏/未知字段按 `ERR_STORAGE` 拒绝不重置），决定先于 marker、重复 commit/abort 幂等、超时按需观测（默认 60000ms，1..3600000，无后台定时器）；producer epoch 围栏复用 `producers.json`（旧 open 事务只由超时退役）；marker 为零记录 v2 帧（不消耗偏移、非用户记录），LSO = min(open 首偏移, LEO) 由 `CMD_TXN_LOG_STATE` 纯帧推导；`flags=DATA` 复用 C1 去重/epoch/sequence 机。角色：serve 本地 7 条、SC 协调者命令（`producer_fence`）并拒 MARKER/LOG_STATE、数据节点拒协调者命令并处理 MARKER/LOG_STATE、`TXN_STATUS` Node-only、协调者不可达 fail-closed。**C2 不做读过滤**（旧读路径仍见 open/committed/aborted 数据）；**C3 read_committed/LSO 读过滤与状态重放可见性、C4 offset/状态/输出同事务与 `delivery.transactional`、C5 多 sink/DAG 原子与外部边界均未实现**；无 leader epoch、无新 CLI 动词（`scripts/txn_probe.py` 独立探针）、无 SC-HA leader-move/旧 leader 接管专项门禁。门禁 `scripts/e2e-p229-eos-transactions.sh` **5 passes**（注册在 p213 后）；`apps/moonflux/txn_wbtest.mbt` 6 条；`core/protocol` 19/19、`core/log_test` 36/36；回归 p212 3/3、p213 3/3、p172 4/4；`gates.sh fast` **19/19**（native 716/716、wasm-gc 492/492、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。
- **B1 图 IR/编译器已落地（2027-01-02，README 325）**：`spec.graph` + `$source` + `transform`/`merge(union)`/`sink` + `edge_routing`（first-match/all）；`graph_from_legacy`、结构/环/可达性/merge schema/上限校验、host mbel 条件钩子；`parse_spec` 仍拒绝 graph；B1 当时未接 plan/apply，B4 已接入并更新 `e2e-p214`（4/4，含 plan 接受合法图与环拒绝）。
- **B2/B3 图运行时已落地（2027-01-02，README 326/327）**：`pipeline run --spec` 识别 graph 并走 `GraphRuntime`；拓扑执行、first-match/all 路由与 no-hit 计数、逐分支 state scope、每节点 watermark/finish、按 sink 的 outbox/重试、union merge（边序、显式重复、单输入）；`--engine columnar` 对图按名拒绝；`e2e-p215` 5/5、`e2e-p216` 3/3。**W2 keyed/barrier merge（README 334，2027-01-02）**：`merge` 新增 `mode:"keyed"`（无状态按 key 分组）与 `mode:"barrier"`（每 key 等齐所有入边后整组按边序释放；需 state 主题；轮次持久化跨运行；EOF 未完成保留并报 pending）；需非空 UTF-8 key；未知模式/单入边 barrier/缺 state/缺 key 按名拒绝；每 key 1024 条与 state view 上限 fail-closed；plan/view/diff 显示模式；`e2e-p223` 5/5。**W2 列式图执行（README 335，2027-01-02）**：`pipeline run --engine auto|row|columnar` 的图路径按批尝试列式图计划/执行器（拓扑序列式路由、union/keyed merge、多 sink、计数器/状态/指标对齐）；每条源→sink 路径须有值重建 transform 以保字节，否则留行式；auto 在暂存状态前回退，columnar 按名拒绝子集外图形（barrier/dead_letter/join/watermark/无 transform 等）；`e2e-p224` 5/5、`e2e-p215` 5/5。详见 [`dag-b2-runtime.md`](dag-b2-runtime.md) §10。
- **B4 通用静态图暴露已落地（2027-01-02，README 328）**：`pipeline plan`/`apply`/`view` 与 task set 接受 `spec.graph`；graph plan 声明 `topology=general-dag; branching=edge-routing; general_dag=supported; dag_atomicity=unsupported` 并打印节点/边；apply/list/upsert/replace、`--set` 的 bare+stored graph 任务、`run --name`、图 diff、`view` 的 merge/route/`when`、非法边按名拒绝；集群 `apply --remote`（单 spec 与 `--set`）/`list --remote`/节点采纳/本地 `run --name` 同样支持 graph，SC 与节点校验边条件并拒绝坏图；线性路径不变；`p172` 更新为线性 + opt-in graph 两条声明；`e2e-p217` 9/9。**后续收口（README 330）**：plan 也校验边条件，graph↔linear 同名切换输出 `topology switch: ... (full replace)`；`e2e-p218` 4/4 覆盖图内 join/as-of（具名附加源、逐节点 state scope、跨重启持久化）与图内 DLQ/失败；`e2e-p219` 5/5 覆盖按节点/边 no-hit 指标、`moonflux_pipeline_dropped_total`、telemetry 明细与 sink 重试指标；`e2e-p220` 5/5 覆盖 `on_no_match=dead_letter` 的 DLQ 信封、策略校验与默认 drop；`e2e-p219` 的 no-hit 总计数/按节点报告亦在 README 331。**不包含**：跨分支/多 sink 原子（C5）、通用 keyed/barrier join、FlowSpec DAG、编辑器图渲染、分布化/列式图执行（MCP graph 与 keyed/barrier merge 已由后续 README 333/334 落地）。**统一 Plan 内核与集群 plan/diff（README 332）**：`pipeline plan --remote <sc> -f <spec> [--set|--replace]` 只读计算任务集计划（graph/linear 任务块与本地共享，add/update/replace/unchanged/remove 与 summary），不写不 bump；SC 严格校验当前集与 graph 边；`plan_id` 可被 `apply --remote --plan-id` 钉住，stale 拒绝不写；`e2e-p221` 7/7。**MCP graph（README 333）**：`moonflux_pipeline_plan`/`apply` 接受 `spec.graph`（plan 返回 graph/semantics/结构化 diff/`topology_switch` 与 CLI 同词 `plan` 行；`plan_id` 绑定整份 graph 与 data dir；confirm/stale 拒绝不写；apply 与 CLI apply 任务等价并可 `pipeline run --name`；坏边/悬空边/缺 DLQ 保留 CLI 路径）；`e2e-p222` 6 腿。
- **E2 通用算子规则 + W3 FlowSpec 单任务 DAG 已落地（2027-01-02，README 338）**：`rules.<r>.kind:"operator"` 只接受 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的 8 个键控有状态算子（`std.aggregate`/`std.analytic`/`std.counter`/`std.dedupe`/`std.sequence`/`std.threshold-run`/`std.timeout`/`std.timeseries`），`operator` 必须 `id@version`（不接受 wasm 路径/模块文件），FlowSpec 注入 `time_field`/`time_format`/`key_ttl_ms` 且 `config` 不得重复声明，`key_ttl` 映射 `key_ttl_ms`（`std.dedupe`/`std.counter` 的 0 = 关闭并沿用历史状态编码）；manifest `state.ttl` + 生成器 `TTL_CAPABLE` + `operator describe` 的 `state       keyed=<true|false>; encodingVersion=<n>; ttl=<supported|unsupported>` + MCP `state.ttl`。多规则/多结果 FlowSpec 可选顶层 `dag`（`routing` all/first-match、`on_no_match` drop/dead_letter、`edges` from `$source`/规则→规则、可选 `when`；多入 union 合流、多出分支、规则链、结果 sink 自动；单主源；`steps`/`result_bus` 互斥）编译为一个 `<flow-id>` `spec.graph` 任务（节点 `p<i>`/`r<i>-when`/`r<i>-<j>`/`r<i>-p<j>`/`o<j>` 确定；128/512 上限）；状态 `{state_scope}/dag/{node_id}`、state/DLQ 用顶层本体（不派生 `-r<i>`）；行式图运行时（auto 回退、columnar 按名拒绝）；仍至少一次、跨分支/多 sink 不原子；无 `dag` 多规则仍是任务级 topic 接力；`flow plan` 打印 dag/规则→节点/逐节点/逐边，`flow apply` 写 graph 任务，`flow run`/`pipeline run --name` 执行，MCP flow plan/apply 返回 dag 节点/边并同样校验/保存/可运行；`p172` 两条声明不变。**不包含**：`dag`+`result_bus`/`steps`、FlowSpec DAG 分区/跨 stage/编辑器渲染、任意 wasm/非 catalog/非 keyed/无 TTL 算子、四种子规则改道、新 EOS/原子能力。门禁 `scripts/e2e-p227-flow-dag-operator.sh`（**6 腿**，all pass）；`core/flow_test` 41/41、`apps/moonflux` 白盒 141/141、`apps/operator-logic` 白盒 12/12；`gates.sh fast` 19/19（native 705/705、wasm-gc 487/487、js 14/14）；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`；回归 p73/p74/p88/p189/p207、p194–p198、p202、p214–p226 通过。
- **W3 编辑器 graph 渲染已落地（2027-01-02，README 339）**：`core/pipeline/view.mbt` 的 graph view 模型加法 `edge_routing`（`first-match`/`all`，`VIEW_MODEL_VERSION=1`，线性 view 不变）；`apps/editor-kernel` ABI 5→6，`mf_editor_view`/`mf_editor_validate` 经单一 reader 用与 CLI 相同的解析器接受 `spec.graph` 与线性文档（view 与 `pipeline view` 逐字节一致；validate graph 返回 `topology:"general-dag"`/`edge_routing`/`on_no_match`/`partitioning?`/`runnable`/`nodes`/`edges`，线性保留 process 列表；坏图/坏 JSON 结构化拒绝）；页面新增 load-spec（`#spec-load`、load/back-to-builder、模式指示）与 general-DAG 渲染器（元信息、按模型顺序的节点与 merge union/keyed/barrier 细节、挂在 source 下含 `when` 的路由边；线性链渲染不变；页面不推导拓扑）；加载的线性 spec 可部署、加载的 graph 文档 **render-only**（deploy/run/consume 禁用 + guard；`serve apply` 仍线性；图任务经 `pipeline run`/`flow run`）；`window.moonfluxEditor` 增 `view`/`loadSpec`/`clearLoadedSpec` 与 `loaded`/`loadedGraph`/`activeName`/`activeTopic`。**边界**：无图编辑/布局引擎/像素门禁（DOM stub + 人工浏览器阶段）、浏览器不渲染/编译 FlowSpec DSL、无编辑器侧 mbel 边 `when` 校验、不支持从编辑器部署/消费 graph；MCP 不变。门禁 `scripts/e2e-p228-editor-graph-render.sh` **3 passes**；编辑器 JS 测试 17/17、`gates.sh fast` 19/19（native 708/708、wasm-gc 490/490、js 17/17）；回归 p39 5/5、p40 5/5、p53 4/4、p217 9/9、p172 4/4；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。
- **C0 决策已成文；B1–B4 / E2 / 编辑器 graph 渲染已落地**：C0 推荐项（能力协商 + MFB v2、SC/serve 协调者、offset T1、租约围栏）见 README 322 与 [`eos-c0-design.md`](eos-c0-design.md)（§0/§3.3/§3.4/§10）；DAG B1 见 [`dag-b1-design.md`](dag-b1-design.md)、B2/B3 运行时见 [`dag-b2-runtime.md`](dag-b2-runtime.md)；FlowSpec E2 见 [`flow-operator-step-design.md`](flow-operator-step-design.md) 与 [`flow-dag-design.md`](flow-dag-design.md)；编辑器 graph 渲染见 README 339 与 [`dag-b2-runtime.md`](dag-b2-runtime.md) §14；事件时间水位见 [`event-time-watermark-design.md`](event-time-watermark-design.md)。B1–B4 图代码、E2/FlowSpec DAG 与编辑器 graph 渲染已落地；EOS 本体尚未开工。
- **当前契约**：线性 spec 的 `pipeline plan` 仍声明 `general_dag=unsupported`，opt-in `spec.graph` 声明 `general_dag=supported` 与 `dag_atomicity=unsupported`；两者都保持 `exactly_once=unsupported`、`transactions=unsupported`、`leader_epoch=absent`。`p172` 钉住两条声明，并继续拒绝 `exactly_once`/`transactions`/`delivery.exactly_once`/`leader_epoch`/`nodes`/`edges`/`branches` 等字段；EOS C1/C2 只是原语（C2 已落地，C3 未实现），C4 门禁通过后才在支持组合上声明事务能力；C5 多 sink/DAG 原子与外部边界未做。默认仍是至少一次，跨分支/多 sink 不原子。

## P37 任务控制台（2026-10-11 立项，分两批落地）

设计稿 [`task-console.md`](task-console.md)（决策 79）：多任务地基 → 运行登记 → 只读拓扑/任务清单 → 每任务资产 → 生命周期与 Docker → 浏览器 playground。每期独立收口、各自门禁。

| 期 | 内容 | 门禁 | 状态 |
| :--- | :--- | :--- | :--- |
| P37-1 / 1b | 多任务地基（本地 + 集群，一份集合文档 + 一个文档级修订，取数按 topic 选链） | `e2e-p37-multi-task.sh` 11 腿 + `e2e-p37b-cluster-tasks.sh` 6 腿 | ✅ 决策 81/82 |
| P37-2 | 运行登记（`run list`；**优雅停止与被杀可区分**；run-log 主题 + run id 由偏移推导；无标签 metrics） | `e2e-p38-run-registration.sh` 8 腿 | ✅ 决策 83 |
| P37-3a | 只读拓扑（内核视图模型；**CLI 与页面产物逐字节一致**） | `e2e-p39-console.sh` 5 腿 | ✅ 决策 84 |
| P37-3b | 任务清单 + 运行面板（按 request id 读应答；与 CLI 逐字段对拍） | `e2e-p40-panels.sh` 5 腿 | ✅ 决策 85 |
| P37-4…6 | 每任务资产 / 生命周期与 Docker / 浏览器 playground | — | ⏳ 未开工 |
| 部署 | **SDF 例子的 native 部署**（每用例一次部署 + 运行登记处） | `e2e-p41-deploy.sh` 7 腿 | ✅ 决策 86 |
| 能力 | **http 源请求头**（决策 90） | `e2e-p44-http-headers.sh` 5 腿 | ✅ |
| 计划 | **下一批优先级（收益排序）** | 见 [docs/dev-plan.md](dev-plan.md)：P0-1 管理界面（进行中）→ P0-2 部署并轨管理平面 → P1 多点位/任务进集群数据面 → P2 文档与诊断 | 🚧 |
| 部署 | **docker 集群测试（目标 ④）**（决策 104） | `e2e-p49-docker-cluster.sh` 动态 9 腿（CI docker 作业） | ✅ |
| 能力 | **控制面对账 + 远程启停**（决策 100） | `e2e-p52-control-reconcile.sh` 4 腿（真集群） | ✅ |
| 能力 | **task start/stop + runner 对账**（决策 98） | `e2e-p51-lifecycle.sh` 3 腿 | ✅ 本地 |
| 能力 | **调度：target + worker 过滤**（决策 97） | `e2e-p50-scheduling.sh` 3 腿 | ✅ 本地 |
| 能力 | **runner 常驻监督器**（决策 95） | `e2e-p48-runner.sh` 4 腿 | ✅ 本地 / ⏳ docker 集群 |
| 能力 | **长跑管道的重试语义**（决策 94） | `e2e-p47-poll-retry.sh` 4 腿 | ✅ |
| 部署 | **恒值监控的部署产品化**（决策 93） | `e2e-p46-deploy-routing.sh` 4 腿（只发 STUCK／鉴权头到对端／键＝点位／重启重放） | ✅ |
| 能力 | **http 源 https/TLS + SNI**（决策 91/92） | `e2e-p45-http-tls.sh` 6 腿（含拒绝路径与 SNI 双向） | ✅ 含真实端点 |
| 部署 | **SDF 例子的 Docker 部署** | `e2e-p42-docker.sh`（套件内静态）+ CI `docker` 作业（动态：构建 + 冒烟 + 容器内真实用例对拍） | ✅ 决策 87 |

## 1. 阶段路线图（含门禁证据）

| 阶段 | 里程碑 | 交付物 | 门禁（可证伪） |
| :--- | :--- | :--- | :--- |
| **P0**（2–4 周） | **Native 最小闭环** | 内核 codec 子集 + `fs-native` / `net-native` 适配 + 单机最小分区日志 + CLI（produce/consume）+ 文件 Source → topic → stdout Sink 贯通 demo | ✅ 达成（2026-09-15）：`scripts/e2e-p0.sh` 全绿；协议对拍 `scripts/crosscheck-protocol.sh` 全绿 |
| **P0′**（并行） | 产品化地基 | `PipelineSpec` v1alpha1 + CLI `pipeline apply/plan`（声明式管道编译） | ✅ 达成（2026-09-15）：`scripts/e2e-p0p.sh` 全绿；spec 编译为可运行拓扑 + plan 差异预览 |
| **P1** | **连接器与外设** | 连接器框架 + HTTP/文件/MQTT/Kafka Source & Sink + mbel 表达式 transforms（Native 内嵌）；协议服务化与客户端 SDK 雏形 | ✅ 达成（2026-09-15）：`scripts/e2e-p1-connectors.sh`（file/stdin/http 三源 + stdout/http 双汇）与 `scripts/e2e-p1-rules.sh`（不重启 serve 秒级换规则）全绿；MQTT/Kafka 连接器与多路复用按路线图留待后续 |
| **P2** | WASM 算子沙箱 | 算子 guest SDK + 沙箱 ABI + 全算子 + WASM×Native 双后端测试矩阵 | ✅ 达成（2026-09-16）：`scripts/crosscheck-operators.sh` 全绿——同一批 golden records 经 mbel 原生实现与 wasm 算子输出**字节级一致**；trap / 拒绝 / 死循环三类失败 fail-closed；算子已进 `pipeline run` 与 `serve` 两条消费路径 |
| **P3** | 分布式能力 | 复制（ISR 等价语义）+ 选主 + 元数据调和（本地多进程优先） | ✅ 达成（2026-09-16）：`scripts/e2e-p3-{replication,failover,nodes,metadata}.sh` 全绿——HW 只在副本确认后推进、宕机/恢复后水位一致、静默 leader 被替换（提名→自我提升→确认）、旧 leader 回归自降并字节级追平、`kill -9` 后记录数守恒 |
| **P4** | 全平台体验 | 客户端 SDK 完备（native + js 浏览器）、Web 拖拽编辑器、部署形态（**本地单/多进程优先，K8s 可选**） | ✅ 达成（2026-09-17）：真实浏览器里 compose → deploy → run → consume 跑通（`scripts/e2e-p4-editor.sh`，4 条断言；浏览器阶段由 agent/人驱动）；客户端内核化后同一份逻辑在 native 与 wasm-gc 双后端有测试 |
| **P5** | 并发与运维面 | 连接多路复用 + 多分区存储 + 算子管理命令面 | ✅ 达成（2026-09-17）：并发（六腿）、多分区（五腿）、算子管理（四腿）门禁全绿 |
| **P6** | 规则资产 | mbel 函数集：版本化规则资产（`function-set` 命令面）+ spec 按名引用 + 发布期静态检查与纯度策略 | ✅ 达成（2026-09-17）：`scripts/e2e-p6-functions.sh` 10 条断言全绿——部署/列表带单调 revision、引用缺失或越界函数在 apply 被拒、不纯函数体在部署被拒、更新后**必须 re-apply** 才换绑（revision 记入 `topology.json`） |
| **P7** | 多分区复制 | 数据节点多分区宿主 + 逐分区水位/选主 + 分区分辨的运维面 | ✅ 达成（2026-09-17）：`scripts/e2e-p7-partitions.sh` 7 条腿全绿——逐分区复制与确认、**分区隔离**、逐分区换主且不打扰邻居、按分区截断并报告、`cluster status` 逐分区展示；矩阵 #10 转 ✅ |
| **P8** | 存储完备 | 段滚动 + 稀疏索引 + retention（策略注入时钟，安全下界由应用给出） | ✅ 达成（2026-09-17）：`scripts/e2e-p8-storage.sh` 7 条腿全绿——滚动段精确铺满偏移空间、跨段读取一致、删掉全部 `.idx` 读取逐字节不变、retention 只删 floor 以下整段、撕裂尾恰好损失自身段、复制逐段字节一致 |
| **P9** | 消费组与托管偏移 | 控制面即协调者：加入/心跳/提交/离开 + 世代围栏 + range 分配 + 偏移持久化；retention 下界接最慢消费者 | ✅ 达成（2026-09-17）：`scripts/e2e-p9-groups.sh` 7 条腿全绿——份额覆盖且两两不交、成员死亡后接管并**从提交偏移续读**、投递**无缺口**（至少一次）、过期世代提交被拒、偏移跨重启存活、消费者地板挡住 retention |
| **P10** | 持久复制链接 + 预算语义 | 每分区一条长连接（握手一次、每轮一请求一应答）；fuel 强制 / 墙钟观测 | ✅ 达成（2026-09-17）：`e2e-p7-partitions.sh` 的 link 腿（一轮又一轮复制无再次拨号）；`e2e-p5-operator.sh` 语义腿；矩阵 #14 收口（决策 33） |
| **P11** | 控制面资产下发 | pipeline spec 与函数集由控制面持有、数据节点拉取（心跳带修订、文档按需取；节点是缓存不是权威） | ✅ 达成（2026-09-17）：`scripts/e2e-p11-assets.sh` 7 条腿全绿——一次发布两节点采纳、修订不变不重拉、后加入节点自取、控制面消失仍服务、修订**不回退** |
| **P12** | **安全面** | 内核鉴权语义（身份/角色/闭合权限表）+ 握手期认证 + TLS 传输（含节点间）+ 授权门禁 | ✅ 达成（2026-09-17）：`scripts/e2e-p12-security.sh` 7 条腿全绿——无凭据/坏 token 被拒且不入日志、只读能读不能写、客户端身份发节点命令被拒、错 CA/无证书/明文被拒且服务端存活、TLS+认证下复制逐字节一致；矩阵 #17–19（决策 35） |
| **P13** | 控制面改为 poll 驱动 | `sc` 接入 `ConnectionHub`（逐帧分发器 + 步进式 TLS 握手），三种服务端同一循环形状 | ✅ 达成（2026-09-17）：`scripts/e2e-p13-control-plane.sh` 5 条腿全绿——沉默对端不夺走健康节点存活窗且不触发选举、慢客户端不阻塞他人、安全面不回退、真死仍判离线、并发客户端各自正确；执行中修掉环状死锁与 SIGPIPE 两个既有缺陷（决策 36） |

| **P14** | **键语义与键控压实** | `produce --key/--key-separator` + 压实内核（空洞容忍读取、连续偏移段重帧）+ `cluster compact` 命令面 | ✅ 达成（2026-09-18）：`scripts/e2e-p14-compaction.sh` 8 条腿全绿——键全链路可见、压实只删被取代的记录且**偏移逐一保留**、floor 之上不动、第二遍零字节移动、两副本各自压实后**逐段字节一致**、新副本跨空洞追赶；矩阵 #20 |
| **P15** | **载荷预算** | 批次上限单一真相贯穿生产/消费/复制：分批生产（4 MiB）、有界读取窗口（至少一条/一帧）、fetch 应答 `scan_end` 加法段、复制窗口（1 MiB）、传输缓冲从协议派生且超限有日志 | ✅ 达成（2026-09-19）：`scripts/e2e-p15-bulk.sh` 5 条腿全绿——20 MiB 端到端逐字节一致（远超旧 8 MiB 双向上限）、跨分块偏移精确、超限记录按名拒绝且服务端存活、超限帧被**报告**（而非静默重置）且服务端存活、12 MiB 批次复制逐字节一致；执行中修掉客户端分片拼接覆盖与 `await_frame` 泵空转两个既有缺陷（决策 39）；矩阵 #21 |
| **P16** | **日志句柄复用** | 进程级有界日志缓存：`open_partition_log` 命中即复用，变更（append/roll/truncate/skip_to/压实/保留）经同一句柄，故无需失效；`MOONFLUX_LOG_CACHE` 控制上限与淘汰；每次真实打开在 stderr 记一行 | ✅ 达成（2026-09-19）：`scripts/e2e-p16-logcache.sh` 6 条腿全绿——13 请求跨 6 段只开一次；关掉缓存即按请求打开（证明计数有效）；单条缓存淘汰后重开不丢记录；retention 经缓存句柄后地板语义不变；12 MiB 复制期间控制面**零**"判离线/发起选举"投诉且每节点只开一次；压实经缓存句柄掉 14999 条被取代记录、两副本逐字节一致（决策 40） |
| **P17** | **基准工具** | `benchmark produce/consume/latency`（本地+远端；值头序号完整性校验；单调 µs 时钟 + nearest-rank 直方图）；对标 `fluvio benchmark` 并补 consume 与 e2e 可见性两模式（参考系统 consumer 基准未发布） | ✅ 达成（2026-09-22）：`scripts/e2e-p17-bench.sh` 6 条腿全绿（结构断言：计数/区间/单调/`opened` 计数/按名拒绝）；**数字只报告不设门禁**（决策 41）。执行中抓掉一个**既有真缺陷**：`poll_once` 先在 `accept()` 里睡一整个 tick 再 poll 连接——锁步的请求-应答对端**每请求恒定 ~200 ms**（与载荷无关；本地铁环回实测修后 ~202 ms → ~0.1 ms，produce 吞吐 2.4k → 116k recs/s）；顺带修正旧叙事：P15/P16 报告的延迟数字里有相当一部分是这笔 tick 税（ticket 75）。提速浮出并修掉两条门禁自身的时序竞态（p8 启动期 retention 扫描、p14 follower floor 滞后一轮）；矩阵 #22 |
| **P18** | **已定位小票收口** | ① 真偏移：fetch 应答按连续偏移段分帧（`ReplyPacker`；空洞/扇出各起新帧）+ 游标按偏移推进；② serve 命令面：topic 家族（delete = evict 后删数据）+ group 解释性拒绝 + 布尔 flag 解析修复 | ✅ 达成（2026-09-23）：`e2e-p14-compaction.sh` 腿 9–11 + `e2e-p0.sh` topic/group 腿全绿——**实测发现 compaction 空洞今天就触发偏移错位**（幸存者 0,2,3 → 打成 0,1,2）与本地跨洞重复读（2,3,2,3），三路（远端/committed/本地）全真；布尔 flag 曾吞掉下一个参数使 `--committed --remote X` 静默变本地消费（决策 42） |
| **P19** | **连接器流式语义 + MQTT** | 三态 pull（`Records`/`Quiet`/`Exhausted`）+ `pipeline run` 流式循环（一次性源语义逐字节不变）；手写 MQTT 3.1.1 客户端（零依赖、QoS 0 边界、会话复用）+ spec 的 mqtt 源/汇 | ✅ 达成（2026-09-23）：`scripts/e2e-p19-mqtt.sh` 5 腿全绿——订阅源流式交付三条消息**且不退出**、CONNECT/SUBSCRIBE 形状由独立 Python broker 在线上断言、汇发布被解码、坏 url apply 期拒绝且死 broker 是结构化错误、一次性源仍一遍退出；Kafka 协议面大，单独立票（决策 43） |
| **P20** | **Kafka 连接器（对接生态对象）** | 手写五个锁定非 flexible 版本 API（ApiVersions v0/Metadata v1/ListOffsets v1/Produce v3/Fetch v4）+ RecordBatch v2 构建/解析 + CRC-32C 进 `core/codec`；spec 增 `kafka://` 源/汇；连接期版本探针 | ✅ 达成（2026-09-23）：`scripts/e2e-p20-kafka.sh` 5 腿全绿——往返（file→kafka→moonflux）且源保持流式、线上形状被**独立 Python broker** 断言且**校验批 CRC-32C**、from=latest 静默、坏 url/死 broker/旧版本 broker 三类结构化拒绝；**开发期 kafka-python 3.0.11 解码我们发出的请求与自建批**（ticket 83）；定位说明：Kafka 是互操作端点不是对标参考（决策 44；矩阵 #24） |
| **P21** | **细粒度授权与审计** | 凭据可携带按主题 grants（read/write），`authorize_topic` 为角色表之后的第二道门（只收窄不放大）；`audit.log` 记拒绝/认证/主题生命周期，凭据永不入 | ✅ 达成（2026-09-25）：`e2e-p12` 腿 8–10 全绿——授权主题双向可用、未授权按名拒绝（码 10）、无 grants 凭据行为不变、read-only+write grant 不可放大、审计断言 + 无凭据泄漏 grep；顺带删除预 hub 死代码（内含完整不认证命令路径）（决策 45） |
| **P22** | **单机消费组** | serve 自任协调者（与控制面同一 `GroupRegistry`/命令/围栏/清扫）；分区枚举 = 声明∪磁盘（磁盘取 max(index)+1）；compact/retention 地板 = min(自身末端, 组地板)；serve 的 retention 扫描扩为磁盘上的一切；组客户端凭据走 `client_token` 口径；`CMD_LEADER` 重归类为数据面读 | ✅ 达成（2026-09-25）：`scripts/e2e-p22-serve-groups.sh` 7 条腿全绿——自动建题的分区全部被份额覆盖且不重叠、投递无缺口、幸存者接管、过期世代提交被拒、偏移跨 serve 重启存活、组地板挡 retention、认证之下 read-only 拒绝；执行中发现并修复组客户端路径只读环境变量的凭据缺口（集群侧同样存在，认证门禁此前未覆盖成员路径）（决策 46）；矩阵 #11 补 serve 证据 |
| **P23** | **命令面尾巴** | `partition list`（客户端组合，集群/单机同一实现）+ `cluster spu list`（承载计数；磁盘字节需节点上报留痕）+ `profile` 配置档案（resolve_remote 单点解析、档案不是凭据库）+ serve 补 `CMD_OFFSET_INFO` 臂 + usage() 补齐 | ✅ 达成（2026-09-25）：`scripts/e2e-p23-cli.sh` 5 条腿全绿——partition list 与 cluster offsets 逐分区一致（两种宿主）、自动建题列表 = max(index)+1、档案往返/优先级/移除拒绝、spu list 承载计数正确；`topic add-partition` 明确不做（放置调和事件，非命令面尾巴）（决策 47） |
| **P24** | **无重启轮转** | TLS 上下文与 auth.json 按 mtime 监视热重载（新连接用新材料、在途不受影响、坏文件保旧警告）+ 明文+认证启动警告 + SASL 边界声明 | ✅ 达成（2026-09-25）：`scripts/e2e-p24-rotation.sh` 4 腿全绿——轮转后新 CA 可用/旧 CA 被拒/旧凭据被拒/进程存活、SC 同机制、明文警告；`rotation_wbtest` 3 条（决策 48） |
| **P25** | **批压缩** | DEFLATE 进 `core/codec`（inflate 三块型 + deflate 固定 Huffman/LZ77 + zlib/gzip 容器 + 炸弹上界，外部锚 = Python zlib 金标语料）；Kafka 连接器 gzip 双向 + 按名拒绝；自有协议压缩保持显式边界 | ✅ 达成（2026-09-25）：`scripts/e2e-p25-compression.sh` 4 腿全绿（双向外部锚定 + 默认不变 + apply 期拒绝）+ codec wbtest 9 条；执行中自抓三个自身 bug（漏 BTYPE、块头次序、容器校验和覆盖错对象）（决策 49） |
| **P26** | **ABI v2 标量调用** | 设计稿落地（可选成对导出、返回指针 + v1 的 output_len/last_status 拆分、guest SDK 显式参数类型、节点注册表 apply 绑定、`{"type":"scalar"}` 变换）；链改整批应用（逐记录调用曾让批算子只拿单条批、上限永不触发）；探针补无导入段检查 | ✅ 达成（2026-09-25）：`scripts/e2e-p26-scalar.sh` 6 腿全绿（与 mbel 逐字节对拍、四类结构化拒绝）+ 真 wasmtime wbtest 9 条；设计稿 §7 落地实录（决策 50） |
| **P27** | **编辑器函数集 UI** | 六部分议定范围（P26 收口时）：面板（列表/刷新/删除/载入）+ 编辑表单（部署即 CREATE）+ 表达式节点集合下拉（图 → `build_spec` 派生 `functions`）+ 修订漂移标记（部署快照 revision、LIST 前进即提示 re-apply，编辑器侧 advisory）+ 不含标量函数编写面 + 门禁形态；资产文档与协议帧全在 `apps/editor-kernel`（ABI 2） | ✅ 达成（2026-10-05）：`scripts/e2e-p27-editor-functions.sh` 三腿全绿（面板 CREATE 经 WS 落地、引用入 spec 且 re-apply 换绑 revision 2、历史按当前规则重现）+ wbtest 11 条；执行中修掉 apply 应答试探误读长 JSON 应答的真缺陷（决策 52） |
| **P28** | **存储维护调度** | 后台压实加入既有维护节拍：`MOONFLUX_COMPACT_MS` 节拍即开关（默认关）、`MOONFLUX_COMPACT_MIN_DIRTY_BYTES` 透传内核 `min_dirty_bytes`、枚举与 floor 与 retention 同源（serve 抽 `serve_maintenance_targets`，spu 按 topic/partition 记节拍与 50ms tick 解耦）；顺带把 `decode_log_frames.py` 升到 P18 真偏移语义 | ✅ 达成（2026-10-06）：`scripts/e2e-p28-maintenance.sh` 5 腿全绿（默认关 / 收敛到每键最新且偏移不变 / 组地板挡压实 / 手动命令不变 / spu 同语义非 tick 同频）；进 gates.sh 步表 43→44（决策 53） |
| **P29** | **SDF 示例集的应用案例 + Studio 对标探索** | 逐条清点 [`stateful-dataflow-examples`](https://github.com/infinyon/stateful-dataflow-examples)（32 dataflow + 5 package）后落地 8 个可运行案例（`examples/sdf/*`：map/filter/filter-map/flat-map/split/merge/key/state）+ 两个新 guest 算子（`operator-filter` 1→0、`operator-flatmap` 1→N）+ 对照与缺口文档；Studio 侧给出概念对照与三阶段提案 | ✅ 2026-10-10（`scripts/e2e-p29-examples.sh` 8 腿字节级对拍；缺口 9 条如实留档；见决策 54） |
> **为什么 Native 先行**（2026-09-15 修订，README 决策 3）：数据源（Source）与数据汇（Sink）需要**独立的外部读写能力**——网络 / 文件 / 协议 / MQ / 硬件直采，**WASM 沙箱不能自主 IO**；连接器与数据面是第一梯队能力，因此承载它们的 Native 先行。WASM 保留为"数据路径内算子沙箱"（P2 落地）；**内核全后端可编译的纪律由 CI 矩阵从第一天保持**。
>
> **K8s 与阶段的关系**：P0–P3 **不依赖 K8s**，全部在本地单机/多进程推进与验收；K8s 仅是部署目标之一，只贡献元数据后端（CRD）与生命周期自动化。数据面、复制、选主、元数据调和是**任何部署模型都需要**的架构能力（AGENTS.md §1.2）。

## 2. 里程碑台账

- [x] `git init` 与远端仓库（如需）（远端待配）
- [x] P0 达成：内核 codec/protocol/log + fs/net-native 适配 + CLI + 端到端 demo（2026-09-15）
- [x] P0′ 达成：PipelineSpec v1alpha1 + pipeline plan/apply/run（2026-09-15）
- [x] P1 达成：mbel 表达式 transforms 接入消费路径 + 版本化协议服务化 + 连接器框架（2026-09-15）
- [x] P2 达成：算子 guest SDK + ABI v1 + wasmtime 进程内宿主 + native-vs-wasm 对拍门禁（2026-09-16）
- [x] P3 达成：复制（LRS 等价语义）+ 选主 + 元数据调和，本地多进程最小集群（`sc` + `spu`×2），故障注入门禁全绿（2026-09-16）
- [x] P4 达成：客户端内核化 + 同端口 WS 网关 + Web 拖拽编辑器（真实浏览器闭环）（2026-09-17）
- [x] P5 达成：连接多路复用 + 多分区存储与数据路径 + 算子管理命令面（2026-09-17）
- [x] P6 达成：mbel 函数集作为版本化规则资产，`scripts/e2e-p6-functions.sh` 10 条断言全绿（2026-09-17）；**2026-10-10 增第 11 条**：函数集本地存储路径（`--data-dir`，与远端共用同一 handler、双目的地互斥、本地 apply/run 全通）
- [x] P7 达成：多分区复制，`scripts/e2e-p7-partitions.sh` 7 条腿全绿，矩阵 #10 转 ✅（2026-09-17）
- [x] P8 达成：存储完备（多段日志 + 稀疏索引 + 滚动与 retention + `cluster segments`），`scripts/e2e-p8-storage.sh` 7 条腿全绿，矩阵 #10 完全收口（2026-09-17）
- [x] P9 达成：消费组与托管偏移，`scripts/e2e-p9-groups.sh` 7 条腿全绿，矩阵 #11 收口（2026-09-17）
- [x] P3 类小项收口：预算语义（fuel 强制 / 墙钟观测），矩阵 #14 ⚠️ → ✅（2026-09-17，决策 33）
- [x] P10 达成：持久复制链接与预算语义（2026-09-17，决策 33 同期）
- [x] P11 达成：控制面资产下发，`scripts/e2e-p11-assets.sh` 7 条腿全绿（2026-09-17）
- [x] P12 达成：安全面，`scripts/e2e-p12-security.sh` 7 条腿全绿，矩阵 #17–19（2026-09-17，决策 35）
- [x] P13 达成：控制面改为 poll 驱动，`scripts/e2e-p13-control-plane.sh` 5 条腿全绿；修掉环状死锁与 SIGPIPE 两个既有缺陷（2026-09-17，决策 36）
- [x] P14 达成：键语义与键控压实（`produce --key/--key-separator`、`cluster compact`、空洞容忍读取），`scripts/e2e-p14-compaction.sh` 8 条腿全绿，矩阵 #20（2026-09-18）
- [x] P15 达成：载荷预算贯穿数据路径，`scripts/e2e-p15-bulk.sh` 5 条腿全绿；修掉客户端分片拼接覆盖（`fill_exact`）与复制等待期泵空转（`await_frame`）两个既有缺陷，矩阵 #21（2026-09-19，决策 39）
- [x] P16 达成：进程级有界日志句柄缓存，`scripts/e2e-p16-logcache.sh` 6 条腿全绿；12 MiB 复制由"永远 deadline、hw 停在 0"变为 1 秒收敛（2026-09-19，决策 40）
- [x] P17 达成：基准工具（produce/consume/latency，本地+远端），`scripts/e2e-p17-bench.sh` 6 条腿全绿；执行中抓掉 accept 先于 poll 的「每请求一 tick」税（本地铁环回 ~202 ms → ~0.1 ms，ticket 75）与两条门禁时序竞态（2026-09-22，决策 41）
- [x] P18 达成：已定位小票收口——fetch 应答按连续段分帧（**实测发现 compaction 的空洞今天就触发**：幸存者 0,2,3 被打成 0,1,2；本地消费按条数推进跨洞重复读）+ serve 的 topic 家族（delete 即删数据、缓存先失效——P16 预言的第二写入路径第一条实例）与 group 解释性拒绝 + 布尔 flag 解析修复；p14 腿 9–11 + p0 新腿（2026-09-23，决策 42）
- [x] P19 达成：连接器流式语义（三态 pull + `pipeline run` 循环）+ MQTT 3.1.1 连接器（零依赖手写，QoS 0 边界），`scripts/e2e-p19-mqtt.sh` 5 腿全绿（对端 = 独立 Python broker）（2026-09-23，决策 43）
- [x] P20 达成：Kafka 连接器（手写五 API + RecordBatch v2 + CRC-32C；开发期第三方解码对拍），`scripts/e2e-p20-kafka.sh` 5 腿全绿（2026-09-23，决策 44）
- [x] P21 达成：细粒度授权（按主题 grants，收窄不放大）+ 审计日志（拒绝/认证/生命周期，凭据永不入），`e2e-p12` 腿 8–10 全绿；顺带删除预 hub 死代码的不认证命令路径（2026-09-25，决策 45）
- [x] P22 达成：单机消费组——serve 自任协调者（同一注册表/命令/围栏），分区枚举 = 声明∪磁盘，地板接最慢消费者，`scripts/e2e-p22-serve-groups.sh` 7 腿全绿；顺带修复组客户端凭据只读环境变量的缺口（`--token` 成员在认证下第一句话被拒）与 `CMD_LEADER` 的归类（能读数据的人必须能找到数据）（2026-09-25，决策 46）
- [x] P23 达成：命令面尾巴——`partition list` / `cluster spu list` / `profile` 三条挂账命令清账，serve 补 `CMD_OFFSET_INFO` 臂（`cluster offsets` 对 serve 此前从未通过）；`scripts/e2e-p23-cli.sh` 5 腿全绿（2026-09-25，决策 47）
- [x] P24 达成：无重启轮转——TLS 上下文与凭据表 mtime 监视热重载（换文件即生效、坏文件保旧、明文+认证启动警告），SASL 给出边界声明；`scripts/e2e-p24-rotation.sh` 4 腿全绿（2026-09-25，决策 48）
- [x] P25 达成：批压缩——DEFLATE 编解码进 core/codec（Python zlib 三容器金标语料锚定 + 炸弹上界）+ Kafka 连接器 gzip 双向；`scripts/e2e-p25-compression.sh` 4 腿全绿（2026-09-25，决策 49）
- [x] P26 达成：ABI v2 标量调用（触发条件成立）——沙箱标量函数端到端、与 mbel 逐字节对拍、四类结构化拒绝；顺带修链的整批应用与探针的无导入段检查（2026-09-25，决策 50）
- [x] 远端仓库达成（2026-09-25，用户提供 `github.com/dimon-83/moonflux`）：94 笔提交全历史推送
- [x] **CI 接线达成（2026-09-27）**：工作流落在 [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)（`.scratch/moonflux-ci/` 那份暂存副本已退休——线上有了权威副本，留着就是第二真相）。`fast`（12 步）随推送在 **ubuntu-latest** 首绿（run `36324100660`，1 分 41 秒，**本仓首次 Linux 验证**：四后端编译 + 双测试套件）；`full`（43 步 E2E）手动触发于 macos-14，2026-09-27 **首次跑满 43/43**（run `36325414560`，5 分 13 秒）。接线过程抓出五件事（registry 索引前置、wasmtime 与 `st_mtimespec` 两处 macOS-only、两个门禁假绿）与工具链版本政策，见决策 51 与看板返工台账第 11 条；full 首跑另暴露两处**门禁自身的启动时序假设**（p12/p13），修法与证据见同表第 13 条
- [x] **P27 达成：编辑器函数集 UI（2026-10-05，决策 52）**——面板/表单/选择器/漂移标记四件套，资产文档与协议帧全在 `apps/editor-kernel`（ABI 2，页面断言版本）；表单预检只做形状（mbel 规则与纯度以节点发布期门禁为唯一权威）；UI 不暴露标量函数编写面。门禁 `scripts/e2e-p27-editor-functions.sh` 三腿全绿（面板 CREATE 经 WS 落地、引用入 spec 且 re-apply 换绑 revision 2、历史按当前规则重现 `ALPHA?` + 新记录 `BETA?`）+ wbtest 11 条；执行中修掉 `mf_editor_feed` 的 apply 应答试探误读长 JSON 应答的真缺陷（真页面驱动抓到；教训：**夹具必须覆盖真实载荷的长度级别**）。tickets 97–99
- [x] **P28 达成：存储维护调度（2026-10-06，决策 53）**——后台压实加入既有维护节拍（立项盘点修正：retention 自 P9 起已周期化，缺口只有压实）；节拍即开关、重写门槛透传内核、floor 单一真相；`scripts/e2e-p28-maintenance.sh` 5 腿全绿并进步表（44 步）；`decode_log_frames.py` 升级为真偏移输出。tickets 100–102
- [x] **P29 达成：SDF 示例集的应用案例与 Studio 对标探索（2026-10-10，决策 54）**——8 例端到端门禁（`scripts/e2e-p29-examples.sh`；含「日志即状态」的诚实写法：原始日志视图 vs 已应用拓扑的服务视图、键控压实保持偏移、地板之下结构化拒绝）；新增两个沙箱算子（filter 1→0 / flatmap 1→N，mbel 表达不了）；Studio 提案只渲染已有真相，不画 state 对象（缺口见 `docs/sdf-examples-port.md` §4）
- [x] 生成项目规约 [`AGENTS.md`](../AGENTS.md)（2026-09-15）；随代码结构落地更新（2026-09-16 补 §10 文档规范）

## 3. 待办与排期

- [ ] **规则能力二期（2027-01-01 立项）**：见上节；已拍板 `1=C / 2=A / 4=B / 5=A`，Kafka 标准消费组互操作待定。E1/A0、C1 主路径、C2 事务协调者/标记/LSO 视图（原语非 EOS）、B1–B4 DAG（IR/编译器、分支运行时、union 汇合、通用图暴露）、DAG 收口（plan 边校验/跨形态、图内 join/as-of 与 DLQ 门禁）与 DAG 观测收口（no-hit DLQ、per-node/edge 指标、sink 重试指标）、统一 Plan 内核/集群 plan/diff、MCP graph、W2 keyed/barrier merge、W2 列式图执行、W2 分区/并行图执行、W2 分布式 stage、W3 FlowSpec E2 通用算子规则 + 单任务 DAG 与 W3 编辑器 graph 渲染已落地（`e2e-p209`–`p229`；p227 6 腿、p228 3 passes、p229 5 passes）；C0 决策已成文（README 322）；下一步是 C1 剩余故障/混版/SC-HA 门禁与 C2 剩余专项、C3 read_committed、C4 事务化流水线；跨分支/多 sink 原子（C5）、通用 keyed/barrier join、编辑器图编辑/布局引擎、FlowSpec DSL 浏览器渲染/编译、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、单进程内物理并行调度、图 DAG 跨 stage 分布与 SC 调度 stage 任务按独立里程碑处理（分区 lane 与线性分布式 stage 已由决策 336/337 落地，E2/FlowSpec DAG 由决策 338 落地，编辑器 graph 渲染由决策 339 落地，EOS C2 由决策 340 落地）。

**P34（用户裁定，2026-10-11）**：① 控制面 HA 与备份/恢复 ✅（决策 74，门禁 `e2e-p34-sc-ha.sh` 12 腿）；② Linux 全量门禁 + macOS 真落盘 ✅（决策 75，CI `full-linux` + `F_FULLFSYNC` + `moonflux doctor`）；③ metrics + 健康端点 ✅（决策 76，门禁 `e2e-p35-metrics.sh` 10 腿）；④ 跨节点状态迁移与续算 ✅（决策 77，`docs/state-migration.md` + 门禁 8 腿；**跨节点键空间再均衡仍未立项**）；⑤ 镜像/多区域与恰好一次/事务的显式决策 ✅（决策 78：明确不做，导出替代；见 README）。ticket：`.scratch/moonflux-p34/issues/00-overview.md`。


- [x] ~~compaction~~ **已达成**（2026-09-18，P14：键语义启用 + 键控压实落地）
- [x] ~~**CI 接线**~~ **已达成**（2026-09-27，决策 51）：`fast` 随推送（Linux，首绿 run `36324100660`）+ `full` 手动（macOS）；**工具链政策**：CI 装 `latest`（CDN 拒版本化 URL，钉不住），仓库采纳该版本格式，本地须 `moon upgrade` 同步
- [ ] **下一梯队**（按优先级）：多语言客户端 SDK（待需求触发）；~~编辑器函数集 UI~~ **已达成**（2026-10-05，P27，见决策 52）；~~ABI v2 实现~~ **已达成**（2026-09-25，P26，见决策 50）
- [ ] **编辑器拓扑视图（Studio 提案 P1，条件触发）**：**P1 的 PipelineSpec 只读拓扑渲染已由决策 339 落地**（编辑器 load-spec 加载线性/`spec.graph`，按内核 view 模型渲染节点/路由边/`when`/元信息/merge 细节；graph 文档 render-only；`e2e-p228` 3 passes）；**仍未做**：图编辑/布局引擎、P2 活指标叠加、P3 诚实版状态视图（见 [`docs/sdf-studio-exploration.md`](sdf-studio-exploration.md) §4，P2/P3 未立项）、FlowSpec DSL 浏览器渲染/编译
- [ ] **SDF 缺口追平（分批，见 [`docs/sdf-gap-closure-plan.md`](sdf-gap-closure-plan.md)）**：**P30 进行中**——连接器案例（09–11，7 腿）、T108 探针、T107 函数集本地路径、T109 轮询 HTTP 源、T112 算子作者指南 + C ABI 头、T111 正则能力（`core/regex`，15 腿）均已落地；**T114 第 1–3 步已完成**：信封/SDK/探针/C 头；适配器 v3 链路 + `operator-counter`/`operator-wordkeys`；`spec.state` + 宿主视图与写回 + **门禁 `e2e-p31-state.sh` 11 腿**（含窗口即键的形状、复制状态主题复现视图）；**宿主侧 callout（决策 66）已落地**：`{"type":"callout",…}` + `mode` 必填（live/record/replay）+ 磁带（凭据不入）+ 出站期限，门禁 `e2e-p32-callout.sh` 9 腿（总步数 47 → 48）；**P31 进行中**：窗口关闭的 flush（决策 69，`operator-topwords` + `operator-keyconst`，案例 15 与参考逐字节同形）已落地；状态**字段级合并**（决策 70，`loadtable.merge` = 参考 `row.update()` 语义）亦已落地；**dedupe primitive**（决策 71，扩展案例 26）亦已落地；**pipeline 以主题为源 + 主题汇**（决策 72，缺口 7 追平，`e2e-p33-topic-relay.sh` 11 腿）亦已落地；**案例 16/17/23/25 已升级为真正的主题接力**（决策 73：四个接力 spec + 四个跟随者服务，结果逐字节不变）。P31 收口。**全部 26 个参考条目已判定**（`docs/sdf-catalog-coverage.md`，`audit-sdf-coverage.sh` 核对 + 反向验证）：25 条 ported（指向 21 个案例目录）+ 1 条 non-goal（SQL）+ 4 个扩展案例；示例 `22-http-callout`、`23-update-state`、`24-openai-callout`、`25-hackernews-notify` 全部入册（p29 39 → 42 腿、p30 3 腿，合计 25 个应用；门禁 49 步）。**七个状态示例已入册**：`15-word-counter`、`16-word-probe`、`17-bank-processing`、`18-unreal-engine-analytics`、`19-car-processing`、`20-helsinki-transit`（清理 + 每车 5 秒平均速度）、`21-ny-transit`（每区 30 秒平均小费）（p29 15 → 33 腿、14 → 21 个应用）；宿主批上限/定向字段读取器（决策 63）、ISO-8601 与参考表（决策 64）、窗口均值与时区纪律（决策 65）
- [x] ~~P15 后续：每请求重开日志~~ **已达成**（2026-09-19，P16：进程级有界缓存，见决策 40 与 `scripts/e2e-p16-logcache.sh`）
- [x] ~~P16 后续 ①：benchmark 工具~~ **已达成**（2026-09-22，P17：`benchmark produce/consume/latency` + `scripts/e2e-p17-bench.sh`，见决策 41；执行中抓掉 accept 先于 poll 的每请求一 tick 税，ticket 75）
- [x] ~~P16 后续 ②：带过滤表达式的逐记录偏移~~ **已达成并扩大**（2026-09-23，P18：不止规则——**compaction 的空洞今天就触发**同样错位；修法为 fetch 应答按连续偏移段分帧，远端/committed/本地三路全真，见决策 42）
- [x] ~~门禁卫生（原 P16 后续 ③）~~ **已达成**（2026-09-19）：p7/p14 清理改为**按各自固定端口兜底杀**——命令替换重启的节点被 init 收养，pid 再寻址不到而端口仍可；固定端口检查保持清理的特异性（P14 曾连续两次漏掉一个 spu），收尾后 `pgrep moonflux.exe` 为空
- [ ] **K8s 部署形态（CRD 元数据后端 + operator）明确排到最后**（2026-09-17，用户裁定并留痕）：AGENTS §1.2 本就把 K8s 定为可选、与本地单二进制并列，且元数据接口可插拔（CRD 是第二个实现而非重写，推迟无锁定成本）；更关键的是它的门禁需要真实集群才可证伪，而本项目要求门禁可复现——把弱门禁排在强门禁之后。真需要时第一步也不是 CRD：清单 + PVC 跑文件后端即可上 K8s
- [x] ~~MQTT 连接器~~ **已达成**（2026-09-23，P19：三态 pull + 手写 MQTT 3.1.1 客户端 + `e2e-p19-mqtt.sh`，决策 43）
- [x] ~~Kafka 连接器~~ **已达成**（2026-09-23，P20：五个锁定版本 API + RecordBatch v2 + CRC-32C；外部锚点验证，决策 44）
- [ ] 多语言客户端 SDK（线协议已有第二实现证明可复制；SDK 未立项）

**不做清单**（永久或条件触发，防无意带入）：见 AGENTS.md §9；安全面的边界（无 ACL/SASL/审计）见 README 决策 35。

## 维护规则

- 阶段状态变化：先过**门禁**，再同步本文 §1/§2，并同步 AGENTS.md §2 的阶段表（两处口径一致）。
- 新里程碑立项时在 `.scratch/moonflux-pN/issues/` 建 ticket 集（编号跨阶段全局连续），关账后回填本文。
- 排期变更（尤其是"推迟/不做"）必须**留痕**：写明日期、依据与裁定者。

## 里程碑门禁台账（自 AGENTS.md §2 移入）

> 这份表原先长在项目章程里，占了章程 14 KB —— 而章程是**每轮 agent 都要读**的文件，
> 它超出 agent 指令预算就会被截断（每轮少读一段）。台账属于**进度管理**，
> 于是按决策 37「roadmap 是进度单一真相」搬到这里；章程只留一行指针与纪律本身。
> 内容**逐字未改**，只是换了住处。

| 阶段 | 里程碑 | 门禁（可证伪） | 状态 |
| :--- | :--- | :--- | :--- |
| P0 | **Native 最小闭环**：内核 codec + fs/net-native 适配 + 单机最小日志 + CLI + 文件源 → topic → stdout 汇贯通 | 端到端 demo 可复现；协议样本对拍通过 | ✅ 2026-09-15（`scripts/e2e-p0.sh`、`scripts/crosscheck-protocol.sh`） |
| P0′（并行） | PipelineSpec v1alpha1 + CLI 编译/计划 | 一份 spec 可编译为可运行的进程拓扑 | ✅ 2026-09-15（`scripts/e2e-p0p.sh`） |
| P1 | **连接器与外设**：Source/Sink 框架 + HTTP/文件/MQ + mbel 表达式 transforms + 客户端 SDK 雏形 | ≥3 个真实数据源接入跑通；改规则秒级生效 | ✅ 2026-09-15（`scripts/e2e-p1-connectors.sh`、`scripts/e2e-p1-rules.sh`；MQTT/Kafka 留后续） |
| P2 | WASM 算子沙箱：guest SDK + ABI + 全算子 + 双后端测试矩阵 | 算子语义与参考实现对拍一致 | ✅ 2026-09-16（`scripts/crosscheck-operators.sh`：native vs wasm 字节级一致 + trap/拒绝/超预算 fail-closed；`scripts/build-operators.sh` 构建门禁） |
| P3 | 复制 + 选主 + 元数据调和（本地多进程优先） | 故障注入通过（宕机/恢复/水位一致性） | ✅ 2026-09-16（`scripts/e2e-p3-{replication,failover,nodes,metadata}.sh`；`scripts/gates.sh` 含全部 19 步） |
| P4 | 客户端 SDK 完备 + Web 编辑器 + 部署形态（本地优先，K8s 可选） | 端到端：拖拽一条管道 → 运行 → 消费到数据 | ✅ 2026-09-17（`scripts/e2e-p4-{readmodes,ws}.sh`；编辑器闭环 `scripts/e2e-p4-editor.sh`，浏览器阶段由 agent/人驱动） |
| P5 | 并发与运维面：连接多路复用 + 多分区存储与数据路径 + 算子管理命令面 | 并发/多分区/算子管理三组门禁全绿 | ✅ 2026-09-17（`scripts/e2e-p5-{concurrency,partitions,operator}.sh`；**如实标注**：非 0 分区的复制仍在，矩阵 #10） |
| P6 | 规则资产：mbel 函数集（版本化规则资产 + 命令面 + spec 引用） | 函数集全生命周期门禁：部署→引用→发布期拦截→变换→更新 re-apply 生效 | ✅ 2026-09-17（`scripts/e2e-p6-functions.sh`，10 条断言；2026-10-10 增第 11 条：本地 `--data-dir` 路径与远端共用同一 handler） |
| P7 | 多分区复制：数据节点多分区宿主 + 逐分区水位/选主 + 协作式节点间调用 | 3 分区 RF=2 跨 3 节点：逐分区复制、分区隔离、逐分区换主、按分区截断报告 | ✅ 2026-09-17（`scripts/e2e-p7-partitions.sh`，7 条腿） |
| P8 | 存储完备：多段日志 + 稀疏索引 + 滚动/retention（安全下界由应用给出） | 分段对读者不可见、索引回退逐字节一致、retention 只删 floor 以下整段、撕裂尾只损失自身段、复制逐段字节一致 | ✅ 2026-09-17（`scripts/e2e-p8-storage.sh`，7 条腿；矩阵 #10 收口） |
| P9 | 消费组与托管偏移：协调者（控制面）+ 世代围栏 + range 分配 + 偏移持久化；retention 下界接最慢消费者 | 份额既覆盖又不重叠、成员死亡后接管续读、投递无缺口、过期世代提交被拒、偏移跨重启存活、消费者地板挡住 retention | ✅ 2026-09-17（`scripts/e2e-p9-groups.sh`，7 条腿；矩阵 #11 收口） |
| P10 | 复制走持久链接 + 预算语义（fuel 强制 / 墙钟观测） | 一次拨号、后续轮次复用（结构事实而非速度宣称）；墙钟只报告不设门禁 | ✅ 2026-09-17（`e2e-p7-partitions.sh` 的 link 腿；`e2e-p5-operator.sh` 的语义腿；矩阵 #14 收口） |
| P11 | 控制面资产下发：spec 与函数集由控制面持有、节点拉取 | 一次发布两个节点采纳并生效、修订不变不重拉、后加入节点自动取得、控制面消失仍服务、修订不回退 | ✅ 2026-09-17（`scripts/e2e-p11-assets.sh`，7 条腿） |
| P12 | **安全面**：内核鉴权语义（身份/角色/闭合权限表）+ 握手期认证 + TLS 传输（含节点间）+ 授权门禁 | 关闭认证时行为与 P11 完全一致且启动明示；无凭据/坏 token 被拒且不入日志；只读能读不能写；**客户端身份发节点命令被拒**；错 CA/无证书/明文被拒且服务端存活；TLS+认证下复制逐字节一致 | ✅ 2026-09-17（`scripts/e2e-p12-security.sh`，7 条腿；矩阵 #17–19） |
| P14 | **键语义与键控压实**：`produce --key/--key-separator` + `cluster compact`（偏移不变的删旧留新） | 键全链路可见；压实只删被取代的记录并保留偏移（空洞可读）；floor 之上不动；两副本各自压实后逐段字节一致；新副本跨空洞追赶 | ✅ 2026-09-18（`scripts/e2e-p14-compaction.sh`，8 条腿；矩阵 #20） |
| P13 | **控制面改为 poll 驱动**：`sc` 接入 `ConnectionHub` + 逐帧分发器 + 步进式 TLS 握手 | 沉默对端不夺走健康节点的存活窗且不触发选举；慢客户端不阻塞他人命令；安全面不回退；真死仍判离线；并发客户端各自正确应答 | ✅ 2026-09-17（`scripts/e2e-p13-control-plane.sh`，5 条腿；执行中修掉环状死锁与 SIGPIPE，见决策 36） |
| P15 | **载荷预算贯穿数据路径**：分批生产 + 有界窗口消费 + 复制窗口字节预算 + 传输缓冲与协议限制一致 | 20 MiB 文件端到端逐字节一致；跨分块偏移连续；超限记录/超限帧**结构化拒绝且有日志**；12 MiB 批次复制逐字节一致 | ✅ 2026-09-19（`scripts/e2e-p15-bulk.sh`，5 条腿；执行中修掉客户端分片拼接覆盖与复制等待期泵空转两处既有缺陷，见决策 39） |
| P16 | **日志句柄复用**：进程级有界缓存（`open_partition_log` 命中即复用），变更（append/roll/truncate/skip_to/压实/保留）走同一句柄 | 13 次请求跨 6 段只开一次日志；关掉缓存则按请求次数打开；淘汰后可重开且不丢记录；retention/压实经缓存句柄后读取精确、副本逐字节一致；12 MiB 复制期间控制面零投诉 | ✅ 2026-09-19（`scripts/e2e-p16-logcache.sh`，6 条腿；见决策 40） |
| P17 | **基准工具**：`benchmark produce/consume/latency`（本地+远端；值头 4 字节序号做负载下完整性校验；单调 µs 时钟与 nearest-rank 直方图）；执行中修掉 accept 阻塞在 poll 之前的「每请求一 tick」税 | 六条结构腿：计数与偏移区间精确、序号头校验通过、百分位单调、e2e ⊇ produce-ack、**每主题恰好一次 `opened`**（P16 回归护栏）、超限按名拒绝且服务端存活；**吞吐/延迟数字只报告不设门禁**（决策 41） | ✅ 2026-09-22（`scripts/e2e-p17-bench.sh`，6 条腿；矩阵 #22；见决策 41） |
| P18 | **已定位小票收口**：① 真偏移——fetch 应答按**连续偏移段**分帧（空洞/扇出重复各起新帧），本地消费游标按偏移推进（不再按条数）；② serve 命令面——topic 家族（声明入 serve 元数据库、list 为**声明∪磁盘**、delete = 失效缓存后删数据）+ group 家族结构化拒绝；执行中修掉布尔 flag 吞参数的解析 bug | p14 腿 9–11（远端/committed 跨中洞显示真偏移、本地零重复）+ p0 新腿（rf>1 拒绝且说明、声明∪自动创建、删后重产从 0 且 `evicted` 有据、group 解释性拒绝）+ wbtest（分帧 6 条、flag 解析 4 条） | ✅ 2026-09-23（见决策 42） |
| P22 | **单机消费组**：serve 自任协调者（与控制面同一注册表/命令/围栏/清扫）+ 分区枚举 = **声明∪磁盘**（取 max(index)+1，不是数目录）+ compact/retention 地板接最慢消费者 + 成员凭据走 `client_token` 口径 | 自动建题的分区全部被份额覆盖且不重叠、接管续读无缺口、过期世代提交被拒、偏移跨 serve 重启存活、组地板挡 retention、read-only join 被拒且 root 可管理 | ✅ 2026-09-25（`scripts/e2e-p22-serve-groups.sh`，7 条腿；矩阵 #11 补 serve 证据；见决策 46） |
| P23 | **命令面尾巴**：`partition list`（客户端组合，集群/单机同一实现）+ `cluster spu list`（承载计数）+ `profile` 配置档案（resolve_remote 单点解析，档案不是凭据库）+ serve 补 `CMD_OFFSET_INFO` 臂 | partition list 与 cluster offsets 逐分区一致（两种宿主）、自动建题的列表= max(index)+1、档案往返/优先级/移除后拒绝、spu list 承载计数正确 | ✅ 2026-09-25（`scripts/e2e-p23-cli.sh`，5 条腿；见决策 47） |
| P24 | **无重启轮转**：TLS 上下文与 auth.json 按 **mtime 监视**热重载（cert-manager 式换文件即生效；新连接用新材料、在途连接不受影响；坏文件保旧并大声警告）+ 明文+认证启动警告 | 轮转后新 CA 可用、旧 CA 被拒、旧凭据被拒、进程存活且有重载 note；SC 同机制；认证无 TLS 启动即警告 | ✅ 2026-09-25（`scripts/e2e-p24-rotation.sh`，4 条腿；矩阵安全面行；见决策 48） |
| P25 | **批压缩**：DEFLATE 进 `core/codec`（inflate 三块型 + deflate 固定 Huffman/LZ77 + zlib/gzip 容器 + 炸弹上界；外部锚 = Python zlib）；Kafka 连接器按压缩列行动（gzip 解压解析、其余按名拒绝、`?compression=gzip` 产生端可选项） | Python 三容器输出逐字节读回、自往返、校验和对照、炸弹拒绝；我们的压缩器过 Python 解压审判、Python 压缩器过我们解压审判；默认仍为未压缩；未知 codec apply 期拒绝 | ✅ 2026-09-25（`scripts/e2e-p25-compression.sh`，4 条腿 + codec wbtest 9 条；矩阵 #24 补证据；见决策 49） |
| P26 | **ABI v2 标量调用**（设计稿落地）：`mf_op_scalar_abi_version` + `mf_op_eval`（可选成对导出；返回指针、长度走 v1 的 `mf_op_output_len`、失败走 `last_status`/`last_error`）；guest SDK 的 `GuestScalarFn`（显式参数类型）；节点注册表 `scalar-functions.json`（apply 时绑定）；`{"type":"scalar"}` 变换按整批应用 | 沙箱标量跑通且**与 mbel `upper()` 逐字节一致**；未注册名/v1-only 模块在 apply 被拒；类型错与每批上限 fail-closed 无输出；探针补**无导入段检查**与 v2 成对导出 | ✅ 2026-09-25（`scripts/e2e-p26-scalar.sh`，6 条腿 + 真 wasmtime wbtest 9 条；见决策 50） |
| P27 | **编辑器函数集 UI**（P26 收口时议定的六部分范围）：面板（列表/刷新/删除/载入）+ 编辑表单（部署即 CREATE）+ 表达式节点集合下拉（图 → `build_spec` 派生 `functions`）+ 修订漂移标记（部署快照 revision，LIST 前进即提示 re-apply）；资产文档与协议帧全在 `apps/editor-kernel`（ABI 2，页面断言版本） | 门禁 `e2e-p27-editor-functions.sh`（setup/bump/verify，浏览器阶段 agent/人驱动，与 p4-editor 同形不进步表）三腿：面板 CREATE 经 WS 落地、选择器引用入 spec 且 re-apply 换绑 revision 2、历史按当前规则重现（`ALPHA?`）+ 新记录（`BETA?`）；wbtest 11 条（含**长夹具**回归：JSON 应答先于 uleb 试探，短夹具当年全绿是教训） | ✅ 2026-10-05（见决策 52） |
| P28 | **存储维护调度**：后台压实加入既有维护节拍——serve 的 housekeeping 旁按 `MOONFLUX_COMPACT_MS` 跑 `serve_compact_all`（枚举/floor 与 retention 同源），spu 在 leader tick 上按每分区节拍（HostTable 按 topic/partition 记时间戳）跑 `compact_partition`；`MOONFLUX_COMPACT_MIN_DIRTY_BYTES` 透传内核 `min_dirty_bytes` | 默认关（节拍即开关，重写不是默认）；floor 之上被超越的记录幸存、之下收敛到每键最新且偏移不变；手动 `cluster compact` 阈值 0 不变；spu 压实与 50ms tick 解耦 | ✅ 2026-10-06（`scripts/e2e-p28-maintenance.sh`，5 腿；见决策 53） |
| P29 | **SDF 示例集的应用案例 + Studio 对标探索**：8 个可运行案例（`examples/sdf/*`）+ 两个新 guest 算子（`operator-filter` 1→0、`operator-flatmap` 1→N）+ 对照与缺口文档；Studio 三阶段提案（只读拓扑 / 活指标 / 诚实版状态） | `scripts/e2e-p29-examples.sh` 8 腿字节级对拍（含「日志即状态」：原始日志视图 vs 服务视图、键控压实保持偏移、地板之下结构化拒绝）；缺口 9 条如实留档（无服务内键控状态/窗口/SQL/arrow-row/Rust 工具链） | ✅ 2026-10-10（见决策 54） |
| P19 | **连接器流式语义 + MQTT**：三态 pull（`Records`/`Quiet`/`Exhausted`）+ `pipeline run` 循环（一次性源语义不变）；手写 MQTT 3.1.1 客户端（零依赖、QoS 0 边界、会话复用）；spec 增 mqtt 源/汇 | `e2e-p19-mqtt.sh` 5 腿：订阅源流式交付且**不退出**、线上形状（CONNECT clean / SUBSCRIBE topic）被独立 Python broker 断言、汇发布被 broker 解码、坏 url **apply 期**拒绝 + 死 broker 结构化错误、一次性源一遍退出；wbtest 4 条（URL 解析 / varint 边界 / CONNECT 字节 / PUBLISH 解码含 QoS 1 形状） | ✅ 2026-09-23（见决策 43） |
| P20 | **Kafka 连接器（对接生态对象）**：手写五个锁定版本的非 flexible API（ApiVersions v0 / Metadata v1 / ListOffsets v1 / Produce v3 / Fetch v4）+ RecordBatch v2 构建与解析 + CRC-32C 进 `core/codec`；spec 增 `kafka://` 源/汇 | `e2e-p20-kafka.sh` 5 腿：往返（file→kafka→moonflux）且源保持流式、线上形状（探针/元数据/**CRC 有效的批**/acks=1）被独立 Python broker 断言、`from=latest` 静默与缺失分区拒绝、坏 url/死 broker/旧版本 broker 三种结构化拒绝、一次性源语义不变；wbtest（URL/zigzag 边界/批往返/CRC 篡改/压缩拒绝）；**开发期用 kafka-python 3.0.11 解码我们发出的请求与自建批**（留痕于 ticket 83） | ✅ 2026-09-23（见决策 44；矩阵 #24） |
| P21 | **细粒度授权与审计**：凭据可携带按主题 grants（read/write），`authorize_topic` 作为角色表之后的第二道门（**只收窄、不放大**）；`audit.log` 记拒绝、认证结果与主题生命周期，凭据永不入 | `e2e-p12` 腿 8–10：授权主题双向可用、未授权主题按名拒绝（码 10）、无 grants 凭据行为不变、read-only+write grant 不可放大、审计三断言 + **无凭据泄漏** grep | ✅ 2026-09-25（见决策 45） |
