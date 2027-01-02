# B2/B3 图运行时与 B4 通用静态图暴露

> **状态**：B2/B3 已实现（2027-01-02，README 决策 326/327），B4 的 plan/apply/task-set/view 暴露已实现（README 328），后核对收口见 README 330（plan 边校验/跨形态、图内 join/as-of 与 DLQ 门禁、no-hit 指标），DAG 观测收口见 README 331（`on_no_match` DLQ、per-node/edge 指标、sink 重试指标），统一 Plan 内核与集群侧 plan/diff 见 README 332（§7），MCP graph 见 README 333（§8），W2 keyed/barrier merge 见 README 334（§9），列式图执行见 README 335（§10），分区/并行图执行见 README 336（§11），分布式 stage 见 README 337（§12），FlowSpec E2/单任务 DAG 见 README 338（§13），W3 编辑器 graph 渲染见 README 339（§14）。入口：`pipeline run --spec <graph-doc>` 与 `pipeline run --name`（存储的 graph 任务）；`pipeline plan`/`apply`/`view` 与 task set 通过独立 `parse_graph_document` 接受 `spec.graph`（`parse_spec` 仍拒绝 graph，线性路径不变）。配套：[`dag-b1-design.md`](dag-b1-design.md)、[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md) §3.2、[`architecture-semantics.md`](architecture-semantics.md) §6。

## 1. 入口与范围

- **B2**：单任务静态图运行期。`pipeline run --spec` 识别 `spec.graph`，走 `load_run_spec_doc` + `GraphRuntime`；旧线性 spec 继续走原 `BatchDelivery`。
- **B3**：`merge` 节点 `mode:"union"` 的运行时语义；`keyed`/`barrier` 模式见 §9（README 334）。
- **B4**：`pipeline plan`/`apply`/`view`、task set、`run --name` 与集群 `apply --remote`/`list --remote`/节点采纳对 graph 的接受；图语义声明、图 diff 与 view model（§5）。
- **不包含**：默认（非事务）路径的跨分支/多 sink 原子提交（**C5a 起 opt-in `delivery.transactional: true` 的单 lane 事务图在独立窄闭包内把非空 sink/state/progress 放进同一事务，见 README 343；默认路径仍不原子**）、通用 keyed/barrier join（另立；merge 的 keyed/barrier 模式见 §9）、环/CBO/任意 join 重排、FlowSpec 规则改成 DAG（W3 以 FlowSpec 顶层 `dag` 编译到本图运行时，见 §13；无 `dag` 的多规则 FlowSpec 仍是任务级 topic 接力）、编辑器图编辑/布局引擎（graph 渲染已由 README 339（§14）落地：load-spec、render-only）、图 DAG 的跨 stage 分布与单进程物理并发调度（分区 lane 语义见 §11，列式图见 §10；线性 pipeline 的分布式 stage 见 §12）；集群侧 plan/diff 已由 `README 332`（§7）落地，MCP plan/apply 已由 `README 333`（§8）落地。
- **执行器**：行式图运行时是语义权威；`--engine auto`（默认）在数据批上先尝试列式图执行器，计划/运行期拒绝时在暂存状态之前整批回退行式；`--engine columnar` 要求列式图子集（§10），`row` 强制行式；分区图（`partitions > 1`）只在行式图运行时执行（auto 回退行式，`--engine columnar` 按名拒绝，§11）；旧线性路径的列式优化保持不变。
- **默认语义**：至少一次。分支 A 的 sink 成功、分支 B 失败时可能重放 A（`delivery.outbox` 可让 A 跳过）；默认路径不宣称跨分支原子（**C5a 起 opt-in `delivery.transactional: true` 的单 lane 图在窄闭包内提交非空 sink/state/progress/offsets，`dag_atomicity=supported` 仅该闭包，见 README 343**）。

## 2. 运行语义

- **拓扑序**：`GraphRuntime` 对节点做 Kahn 拓扑排序（节点按声明顺序打破平局，边按声明顺序），每个节点每次批处理只执行一次。
- **输入**：非源节点的输入是各入边记录的并集，按**边声明顺序**拼接；`merge(union)` 与普通 transform 的多入边行为一致（B1 校验要求非源节点有入边，merge union 允许 1..N）；`merge(keyed)` 在入边并集上按 key 分组，`merge(barrier)` 按入边分桶等待（§9）。
- **路由**：节点输出沿其出边按 `edge_routing` 分发：
  - `first-match`：按边声明顺序，第一条条件为真的边接收记录，后续边不再看；
  - `all`：所有条件为真的边都接收（同一记录可被复制）；
  - 没有任何边匹配时记录按 `spec.graph.on_no_match` 处理（默认 `drop`）：stderr 报告总数与按路由节点的计数（如 `graph: dropped 3 record(s) with no matching edge (nodes: a=1, b=2)`），`/metrics` 暴露 `moonflux_pipeline_dropped_total` 与按索引的 per-node/edge 计数器，`MOONFLUX_TELEMETRY` 的批次 JSON 带 `dropped`/`dropped_total`/`dropped_by_node`/`edge_matches`/`edge_rejections`/`edge_drops`；`on_no_match=dead_letter` 时记录进 `spec.dead_letter.topic`（§6）。
- **边条件**：`when` 在启动时用宿主 mbel 前端 `@transform.compile_record` 编译；运行时逐记录求值，求值错误整批失败（fail-closed）。无条件边永远为真。
- **状态与命名空间**：每个 transform 节点使用 `"{state_scope}/dag/{node_id}"` 作为 pipeline/state scope，并以单节点链（index 0）调用既有 `apply_nodes_watermark`。因此：
  - wasm/builtin 状态键为 `__moonflux_op__/{scope}/dag/{node}/0/...`；
  - join 状态为既有 `join_state_prefix` 下的 `{scope}/dag/{node}/0/...`；
  - as-of 状态按 `{scope}/dag/{node}/<id>/v/...`；
  - 共享同一 key 的不同分支不会互相覆盖（`e2e-p215` 第 2 腿）。
- **水位与完成**：每个 transform 节点都收到同批的 `watermark`/`finish` 控制（即使该节点本批无记录），因此忙分支上的 TTL、`absent`、窗口关闭仍会推进；`finish_windows` 仍由 `watermark.eof_flush` 控制，join 的 finish 沿用旧语义。
- **union merge**：节点输出即入边记录的按序拼接；不做去重。`all` 路由产生的显式重复会保留（`e2e-p216` 第 2 腿）；单输入 union 合法。`merge` 的 `mode` 支持 `union|keyed|barrier`（§9）；未知模式在解析期按名拒绝。
- **sink 与 outbox**：每个 sink 节点有自己的记录数组；`flush_graph_sinks` 只向有记录/未完成的 sink 调用一次。`delivery.outbox:true` 时：
  - 每个 sink 节点按 `outbox_sink_key(pipeline, seq, sink_index)` 记录完成；
  - 幂等键为 `"{pipeline}:{seq}:sink-{sink_index}"`（与旧线性路径的 `{pipeline}:{seq}` 不同，避免两个不同分支写同一接收端时被误去重）；
  - 崩溃后重启跳过已成功的 sink，只重试未完成的 sink；所有 sink 完成后才清理 outbox、推进 batch seq、提交分支状态（`e2e-p215` 第 4 腿）。
- **状态提交顺序**：分支状态与 outbox 清理在 sink flush 之后统一 `commit_state`；不是跨分支原子。死信仍走 `spec.dead_letter`；额外源/合并 feed 的 cursor 仍随批提交。
- **分区 lane**：`spec.graph.partitions`（1..16，缺省 1）与可选 `partition_by` 把源记录（及 join/as-of 右源）分派到 N 个独立图实例；每 lane 有自己的编译链、状态命名空间 `{base_scope}/part/{p}/dag/{node}`、barrier 前缀与 rights 子集；输出按 lane 顺序拼接，计数/边计数/`node_ms`/`barrier_pending` 聚合（§11）。
- **列式**：图路径在 `auto` 下按批尝试列式图执行器（§10）；子集外或运行期拒绝整批回退行式且不暂存状态，`--engine columnar` 报 `engine columnar: ...`；EOF/finish 控制批与空拉取仍由行式处理。

## 3. 边界与未完成

- **B4 已实现**：通用静态图进入 `pipeline plan`/`apply`/`view`、task set、`run --name` 与集群发布/采纳（§5）；p172 已更新为线性 + opt-in graph 两条声明，p214 更新为 plan 接受合法 graph、环路按路径拒绝。后续收口（README 330）：plan 现在也执行边条件校验；同名 graph/linear 任务切换输出 `topology switch: ... (full replace)`，不再误报 `none` 或线性 diff。
- **图内 join/as-of 与失败路径**：`e2e-p218` 覆盖图内 join（具名附加源）、两个 as-of 节点共享 state topic 时的逐节点 state scope 与跨重启持久化、图内 `on_error=dead_letter`（信封 `pipeline` 为节点 scope，如 `dag-dlq/dag/f`）以及默认 fail 模式整批失败/无输出。
- **FlowSpec/编辑器**：FlowSpec 单任务 DAG 见 §13；编辑器 graph 渲染见 §14（README 339：内核 view/validate 接受 `spec.graph`、页面 load-spec 只读渲染）；graph 的 CLI `pipeline view` 已输出 merge/route/`when`（§5）；MCP 的 plan/apply 已接受 graph（§8）。
- **集群 plan/diff**：已由 README 332（§7）落地：`pipeline plan --remote <sc> -f <spec> [--set|--replace]` 只读对比 SC 已存任务集，`apply --remote --plan-id` 可钉住计划；边界是不支持 `--points` 机群计划、本地 plan 仍只 upsert、不声明原子/CAS。
- **观测收口（README 331）**：`on_no_match` 默认 drop，可 opt-in `dead_letter`（需 `spec.dead_letter.topic`）；`/metrics` 有 `moonflux_pipeline_dropped_total`、`moonflux_pipeline_graph_node_dropped_total{node}`、`moonflux_pipeline_graph_edge_matched_total{edge}`、`_edge_rejected_total{edge}`、`_edge_dropped_total{edge}`、`moonflux_pipeline_sink_retries_total{sink}`、`_sink_retry_success_total{sink}`（均为闭集索引标签）；telemetry 带节点/边明细。sink 重试是当前真实的重试粒度（outbox 跳过已完成 sink）；transform/边求值错误终止性 fail-closed，没有 node retry 计数。无 histogram、无跨进程聚合。
- **执行形态**：未分区图在单个 `pipeline run` 进程内按拓扑序逐批执行；分区图按 lane 顺序在单进程内逐 lane 执行（lane 彼此独立、可并行调度，但本切片不启用 OS 线程/子进程物理并行）；线性 pipeline 可经 `pipeline stages` 拆成多个 stage 任务在 worker 进程上经 topic 继电执行（§12）；图 DAG 的跨 stage 分布未做。
- **跨分支原子**：默认（非事务）路径属于 C5，依赖 C4；**C5a 起 opt-in `delivery.transactional: true` 的单 lane 事务图（内部 topic sink、union/keyed merge、无 DLQ/持久 barrier/多 lane/外部 sink 节点）在同一闭包内落地（README 343；`dag_atomicity=supported` 仅该闭包）**。不要把本文件的 union/fanout 当成事务原子性；默认 graph 的 plan 仍明确声明 `dag_atomicity=unsupported`。
- **通用 keyed/barrier join**：未实现（无窗口/多侧匹配/内外连接输出）；`merge` 的 `keyed`/`barrier` 模式已实现（§9），但不要把 merge 当 join。

## 4. 验证

- `scripts/e2e-p214-dag-compile.sh` 4/4：B1 编译/IR/条件 hook；B4 后负责 plan 接受合法 graph、环路按路径拒绝、线性 semantics 不变、p172 回归。
- `scripts/e2e-p215-dag-branch.sh` 5/5：条件路由与 no-hit 计数、逐分支状态隔离、`all` fanout、graph outbox 崩溃/重启、列式拒绝与旧线性回归。
- `scripts/e2e-p216-dag-merge.sh` 3/3：union 边序、显式重复、单输入 merge、未知 merge 模式拒绝（keyed/barrier 见 `e2e-p223`）。
- `scripts/e2e-p223-dag-keyed-barrier-merge.sh` 5/5：keyed 首见顺序/边内顺序与 plan/view 模式；keyed/barrier 缺 key fail-closed 且无输出；barrier 整组释放、跨两次运行从状态完成、EOF pending 的 stderr 与 telemetry；无 state/单入边/未知模式拒绝与 keyed→barrier diff、apply/list；1025 条单 key 超限与 `MOONFLUX_STATE_KEYS=1` 超限均无输出。
- `scripts/e2e-p225-graph-partitioned-parallel.sh` 8 腿：分区图 CLI 暴露/校验/plan diff/apply/run --name；`partition_by` lane 顺序与 row/auto 一致、columnar 拒绝、`partitions=1` 不变；record-key 默认 lane 与空 key lane0；有状态 lane 隔离/跨运行持久化/telemetry 聚合；barrier lane 状态跨运行恢复与 pending 聚合；join rights lane-local 与 DLQ lane scope/计数器；MCP plan/apply/refuse；集群 plan/apply/refuse 且 revision 不变。
- `scripts/e2e-p226-cluster-stages.sh` 5 腿：线性 pipeline stage 拆分的 local plan/set 形状；双本地 worker 分进程运行 stage 0/1 并验证派生 state topic；全部拒绝路径；cluster 模式的 group 源/generated topics/groups；双 cluster worker 执行 + stage1 停启后按 group offset 续读（无旧记录重放）。
- `scripts/e2e-p217-dag-expose.sh` 9/9：graph plan 契约与节点/边；apply/list/upsert/replace 与 `run --name`；bare+stored graph 与 legacy 混合 task set；图 diff；view 的 merge/route/`when`；非法边按名拒绝且不落盘；线性 plan/view/apply/run 回归；集群 `--remote` 单 spec/`--set` 发布、`list --remote`、节点采纳与本地 `run --name`，SC 拒绝坏边且不推进修订，节点拒绝坏边注入并保留旧集；plan 拒绝非法边、graph↔linear 同名切换输出 full replace。
- `scripts/e2e-p218-dag-join-dlq.sh` 4/4：图内 join 使用具名附加源并匹配；两个 as-of 分支的逐节点状态隔离与空表重启后的持久化状态恢复；图内 `on_error=dead_letter`（坏记录进 DLQ，好记录继续）；默认 fail 整批失败无输出。
- `scripts/e2e-p219-dag-metrics.sh` 5/5：按节点 drop 报告（a=1,b=2）、`/metrics` 的 `moonflux_pipeline_dropped_total=3` 与批次/记录计数器、per-node dropped / per-edge matched/rejected/dropped（闭集索引标签）、telemetry 的 `dropped`/`dropped_total`/边与节点明细、零 drop 基线为 0、HTTP sink 两次失败+恢复的 sink 重试/成功计数。
- `scripts/e2e-p220-dag-no-match-dlq.sh` 5/5：`on_no_match` 策略校验（缺 DLQ topic/未知值）、plan/view/diff 策略呈现、默认 drop 无 DLQ、no-match DLQ 信封（`task`/`node`/`reason`/`graph-route#<idx>`/原始字节）、transform+no-match 同批 DLQ 与 telemetry 计数。
- `scripts/e2e-p172-architecture-semantics.sh` 4/4：线性旧语义行逐字不变；opt-in graph 声明 `general_dag=supported`/`dag_atomicity=unsupported`；继续拒绝 `exactly_once`/`transactions`/`delivery.exactly_once`/`leader_epoch`/`nodes`/`edges`/`branches`。
- 旧线性路径回归由 `p214`、`p215` 第 5 腿、`p217` 第 7 腿与既有 `gates.sh fast`/`p172` 保持。

## 5. B4：通用静态图暴露（plan / apply / task set / view）

- **plan**：`pipeline plan --file <graph-doc>` 接受 `spec.graph` 并打印：
  - `semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=<first-match|all>; general_dag=supported; dag_atomicity=unsupported; extra_sources=N; sinks=N; outbox=on|off`；
  - `graph: routing=<...>; nodes=N; edges=M`，`partitions > 1` 时另起一行 `graph partitioning: partitions=N; by=record-key|<expr>`（未分区图不打印），随后是 `nodes:`（`<id> [<kind>]`）与 `edges:`（`<from> -> <to>`，可选 `[when: <expr>]`）；
  - `on_no_match=dead_letter` 时额外打印 `graph policy: on_no_match=dead_letter`（默认 drop 不打印）；对比已应用的同名 graph 任务输出 `graph diff:`：节点 `+/- node`、kind 变化 `~ node <id>: [transform] -> [merge(union)]`、同 kind 内容变化 `~ node <id> [transform]`、边 `when` 变化 `~ edge <from> -> <to>: when <old> -> <new>`、策略变化 `~ policy: on_no_match <old> -> <new>`、分区变化 `~ partitioning: partitions=...; by=... -> ...`；无变化不打印。已应用同名任务是 linear 时输出 `topology switch: linear-chain-with-fanout -> general-dag (full replace)`；反向（graph→linear）输出 `topology switch: general-dag -> linear-chain-with-fanout (full replace)`，不做无意义的 process/graph diff。
  - 非法边 `when` 在 plan 阶段按 `task <name>: graph edge rejected: $.spec.graph.edges[i].when ...` 拒绝（与 apply 同一条消息，`e2e-p217` 第 9 腿）。
  - 线性 spec 的 plan 仍走原路径，semantics 行逐字节不变（`p172` 第 1/2 腿）。
- **apply**：单 spec 按 `metadata.name` upsert（保留兄弟任务）、`--replace` 整集替换；`--set` 接受 set 文档，其中每个任务可以是 bare graph 文档、stored graph 任务（`{pipeline, spec: <graph-doc>, ...}`）或旧线性任务；图任务按 `topology.json` 的原始 spec 文档持久化，`pipeline list` 可见（`transforms=` 为图内 transform 节点数）。
- **run**：`pipeline run --name <task>` 从 task set 取 graph 并走 `GraphRuntime`；`pipeline run --spec <graph-doc>` 仍直接接受图文档（B2）。
- **集群**：`pipeline apply --remote` 的单 spec（upsert/`--replace`）与 `--set` 都接受 graph 文档（`ClusterAsset::publish` 用 `parse_task_spec` 识别图；SC 发布与节点采纳都执行 `validate_graph_edges_host`，坏边按 `task <name>: graph edge rejected: $.spec.graph.edges[i].when ...` 拒绝且不推进修订/节点保留旧集）；`pipeline list --remote` 可见图任务；节点采纳后本地 `pipeline run --name` 运行存储的 graph。旧节点读到含 graph 的集合文档会按「不可读」拒绝并保留在跑集合（p37b 的混版安全路径）。
- **view**：`pipeline view --file <graph-doc>` 输出 `topology:"general-dag"` 的 JSON：`edge_routing`（`first-match`/`all`，README 339 加法，与 `topology`/`on_no_match`/`partitioning` 并列）、节点带 `id`/`role`/`kind`/`capability`/`detail`/`runnable`（merge 节点为 `merge-runner`、`merge: union|keyed|barrier`）、边带 `kind:"route"` 与可选 `when`，并带 `on_no_match`（drop/dead_letter）与（`partitions>1` 时）`partitioning`；`VIEW_MODEL_VERSION` 仍为 1；线性 view 模型不变（无 `topology` 键）。编辑器 `mf_editor_view`/`mf_editor_validate` 用同一 `graph_view_model_text` 模型（§14）。
- **校验**：plan/apply 用宿主 mbel 前端（`@transform.compile_record`）校验边 `when`；非法表达式按 `graph edge rejected: $.spec.graph.edges[i].when: invalid edge condition: ...` 拒绝且不落盘；B1 结构校验（环/悬空/可达/merge schema/上限等）继续生效。
- **契约**：`p172` 钉住线性与 opt-in graph 两条声明，并继续拒绝 `exactly_once`/`transactions`/`delivery.exactly_once`/`leader_epoch`/`nodes`/`edges`/`branches`；`p214` 更新为 plan 接受合法 graph、环路按路径拒绝；`e2e-p217` 覆盖暴露面。`parse_spec` 仍拒绝 graph；列式图仅支持子集（§10），子集外图形按名拒绝或回退行式。
- **边界**：不含默认（非事务）路径的跨分支/多 sink 原子（**C5a opt-in 事务图在独立窄闭包内落地，见 README 343；默认路径仍不原子**）、通用 keyed/barrier join、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、编辑器图编辑/布局引擎（PipelineSpec graph 的 load-spec 只读渲染已由 §14 落地）、图级分布化/并行（FlowSpec `dag` 已编译到本运行时，见 §13）；merge 的 keyed/barrier 模式见 §9，列式图子集与回退见 §10（仍至少一次、跨分支不原子）；MCP 只暴露 plan/apply（不做图编辑/渲染、不含远程/`--replace/--set/--points`）；集群 plan 的 `--points` 与本地 plan 的 `--set`/`--replace` 不做，部署期 traps 只在 apply 写日志；no-hit 默认 drop、可 opt-in DLQ（至少一次，重试可能重复）；默认至少一次。

## 7. 统一 Plan 内核与集群侧 plan/diff（README 332）

- **共享内核**：`apps/moonflux/planning.mbt` 抽出 `task_plan_body`（header、semantics、graph 节点/边或 linear `processes`、applied state、graph/process diff 或 `topology switch`）、`plan_task_set` 与 `render_task_set_plan`；本地 `pipeline plan` 与 SC 集群 plan 共用同一套任务/图 diff 词汇，本地输出逐字不变。`plan_id` 由 `cluster_plan_id` 计算：`sha256:` + 规范化 JSON（`kind:"cluster-plan"`、`mode`、`base_revision`、当前 cluster 文档全文、传入文档全文）。
- **命令与权限**：`CMD_CLUSTER_PIPELINE_PLAN = 55`（`ClusterPlan{revision, plan_id, text}` 编解码）；未列入非 Root 表 → Root-only，tenant-bound 凭据经 `authorize_global_task_set`（action=`plan`）拒绝。
- **CLI**：`pipeline plan --remote <sc> -f <spec> [--set|--replace]`（缺省 upsert）；输出 `cluster task set plan (base revision N; mode ...)`、每个任务 `pipeline <name> (cluster; add|update|replace|unchanged)`（unchanged 仅名字行，变更任务打印共享任务块）、`pipeline <name> (cluster; remove)`、`summary: add=.. update=.. replace=.. unchanged=.. remove=..`，再输出 `cluster_revision=<N>` 与 `plan_id=<sha256:...>`。
- **只读与校验**：SC 侧 `ClusterAsset::plan` 严格解析已存任务集（空文档=空集，损坏/不可读 fail-closed），沿用 apply 的解析/merge/校验（`validate_tasks`、`compile_node`、`validate_graph_edges_host`），不写 `pipeline.json`、不 bump revision、不触发节点拉取；非法 graph 边在 plan 阶段返回 `ERR_TRANSFORM` 并按 `graph edge rejected` + `$.spec.graph.edges[0].when` 拒绝，revision 不变。
- **stale apply**：`pipeline apply --remote <sc> --plan-id <id>` 在 SC 侧按当前 mode/revision/current document/incoming document 重算 `plan_id` 并比对；不一致返回 `ERR_BAD_PAYLOAD` 且消息含 `stale_plan:`，不写、不 bump；无 `--plan-id` 的 apply 行为不变；`--plan-id` 不带 `--remote` 由 CLI 拒绝。stale 检查与写入在 SC 单线程事件循环内顺序执行，不是事务/条件写/CAS。
- **边界**：集群 plan 只接受单 spec 文件（不支持 `--points` 机群展开）；本地 `pipeline plan` 仍只做 upsert 对比；部署期 traps 校验只在 apply 写日志；不声明多任务原子提交。
- **门禁**：`scripts/e2e-p221-cluster-dag-plan.sh` 7/7（只读/稳定 plan_id、applied unchanged 与 graph diff、linear add 与 process diff、set/replace 计划、stale/fresh/无 plan_id、坏边拒绝且 revision 不变、本地 `--plan-id` 拒绝）。

## 6. no-hit DLQ 与观测（README 331）

- **策略**：`spec.graph.on_no_match: "drop"|"dead_letter"`，默认 `drop`；`dead_letter` 必须同时配置 `spec.dead_letter.topic`，缺失在 plan/apply 按 `$.spec.graph.on_no_match` 拒绝；未知值按名拒绝；`drop` 保持旧行为（计数 + stderr 报告，不写 DLQ）。
- **DLQ 信封**：`on_no_match=dead_letter` 时，无命中记录与 transform dead letters 一起在 sink flush 前写入 `spec.dead_letter.topic`（写失败整批 fail-closed）；保留 v1 字段 `version`/`pipeline`（节点 scope，如 `task/dag/f`，与 graph transform DLQ 一致）/`error`/`record`（`key_b64`/`timestamp`/`headers`/`value_b64` 原始字节），新增 `task`、`node`、`reason`（`no_matching_edge`；transform 行按现有 `mbel-record#i`）与 `transform:"graph-route#<node index>"`。重试可能重复，至少一次，不是事务。
- **指标**：`moonflux_pipeline_dropped_total`（总量，保留）；`moonflux_pipeline_graph_node_dropped_total{node="i"}`；`moonflux_pipeline_graph_edge_matched_total{edge="j"}`；`moonflux_pipeline_graph_edge_rejected_total{edge="j"}`（被求值且不匹配；all 路由下被拒不等于丢弃）；`moonflux_pipeline_graph_edge_dropped_total{edge="j"}`（只对无命中记录计）；`moonflux_pipeline_sink_retries_total{sink="i"}` 与 `moonflux_pipeline_sink_retry_success_total{sink="i"}`（`flush_sinks`/`flush_graph_sinks` 的实际重试与恢复）。标签只取闭集索引；节点/边 id 只在 stderr/telemetry/plan/view。
- **telemetry**：`pipeline_batch` JSON 增 `dropped_by_node`（`{node,index,count}`）、`edge_matches`、`edge_rejections`、`edge_drops`（按边索引的数组），与 `dropped`/`dropped_total`/`dead_letters`/`dead_letters_total` 并列。
- **重试语义**：sink 重试是当前唯一的分支级重试；`delivery.outbox` 跳过已完成 sink。transform 或边条件求值错误返回错误并使进程 fail-closed，不重试、不新增 node retry 计数。
- **门禁**：`e2e-p219` 5/5、`e2e-p220` 5/5。

## 8. MCP 暴露（README 333）

- **入口**：`moonflux_pipeline_plan` 与 `moonflux_pipeline_apply` 接受 opt-in `spec.graph`（与任务集读同一检测：`spec.graph` → `@pipeline.parse_graph_document`；线性仍 `@spec.parse_spec`）。MCP 只操作服务器本地 data dir：不支持远程集群、`--replace`/`--set`/`--points`、删除/启停/长时运行；写工具仍由 `--allow-write` 与 HTTP 角色共同门控，read-only 服务器在 `tools/list` 隐藏 `moonflux_pipeline_apply`。
- **plan 输出**：线性文档保持 `processes` 与 process diff；graph 文档返回 `topology:"general-dag"`、`semantics`（含 `edge_routing`/`general_dag=supported`/`dag_atomicity=unsupported` 与 CLI 逐字相同的 `text`）、`graph`（`routing`/`on_no_match`/`nodes[{id,kind}]`/`edges[{from,to,when?}]`）、结构化 `diff`（`nodes`/`edges` 各 `add`/`update`/`remove`，策略变化带 `policy:{before,after}`；新建与跨形态切换不伪造 diff）。两种形态都带 `topology` 与共享 `task_plan_body` 渲染的 `plan` 行（首行 `pipeline <name> (mcp)`，其余与 CLI plan 一致；graph plan 无 `processes`）。graph↔linear 同名任务计划返回 `topology_switch:{from,to,full_replace:true}` 与 CLI 同词的 `topology switch: ... (full replace)` 行。
- **校验**：plan 与 apply 都用宿主 mbel 前端校验边 `when`；非法边返回 `code:"bad-value"`、`path:"$.spec.graph.edges[i].when"`、消息 `task <name>: graph edge rejected: <path>: invalid edge condition: ...`；悬空边回指 `$.spec.graph.edges[i].to`；`on_no_match=dead_letter` 缺 `spec.dead_letter.topic` 回指 `$.spec.graph.on_no_match`；结构/环/merge 错误保留 `parse_graph_document` 的 path/code。
- **两段式写入**：`plan_id = sha256:` + 规范化 `{kind:"pipeline", spec, state, data_dir}`，`spec` 是整份文档（graph 节点/边/策略或 data dir 变化即失效）；`confirm=false` → `rejected`（`path:"$.confirm"`）、空 `plan_id` 由 schema 拒绝、stale → `stale_plan`，均不写。匹配的 `plan_id` + `confirm:true` 经与 CLI `prepare_task` 同序的发布期检查（transform 编译、graph 边条件、函数集解析）后 upsert 一个任务，保存 graph IR 与原文档；summary 增 `topology`，graph 报 `nodes`/`edges`（线性仍报 `processes`）。
- **边界**：不含编辑器 graph 渲染（由 editor-kernel/page 提供，§14）、FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、任意 DAG 编辑或 Skill 模板生成 graph（现有模板仍线性）；MCP `moonflux_flow_plan`/`apply` 已接受带顶层 `dag` 的 FlowSpec 并返回 `dag` 节点/边（见 §13）；不改变 at-least-once 与 `dag_atomicity=unsupported`，不声明跨分支/多 sink 原子或 EOS。
- **门禁**：`scripts/e2e-p222-mcp-graph.sh` 6 腿（只读 plan/CLI 行一致、plan_id 绑定与 confirm/stale、apply/CLI 任务等价与 `run --name`、graph diff+policy、坏边/悬空边/缺 DLQ、graph↔linear 双向切换）；回归 `e2e-p191` 8 腿、`e2e-p192` 7 腿、`e2e-p193` 8 腿。

## 9. keyed/barrier merge（README 334）

- **入口与模式**：`merge` 节点的 `mode` 为 `union`（原语义）、`keyed` 或 `barrier`；未知模式在 plan/apply 按 `$.spec.graph.nodes[i].mode` 拒绝（`supported: union, keyed, barrier`）；`keyed` 允许 1..N 入边，`barrier` 要求至少 2 条入边（否则按节点 `.mode` 拒绝）。线性路径、union 输出与既有图门禁不变。
- **key 契约**：keyed/barrier 都要求每条记录带非空 UTF-8 key；缺失/非法在运行期 fail-closed：`merge node '<id>': <mode> merge requires a non-empty UTF-8 record key`。不是静默按空 key 分组。
- **keyed**：无状态分组。按入边声明顺序遍历入边记录，key 按首次出现顺序输出；同一 key 内保持边顺序与记录顺序；不去重（`all` 扇出重复保留）。
- **barrier**：每个 key 维护按入边分桶的轮次。一批先按入边顺序把记录并入轮次（含状态中恢复的上一轮）；当且仅当每条入边在该轮都至少有一条记录时，整组按入边声明顺序、桶内到达顺序释放，并删除该 key 的状态；否则整轮（受 1024 条/ key 上限约束）作为宿主持久状态保留。释放后同一 key 的后续记录开始新一轮。批内 key 顺序由入边顺序决定（先扫到的入边中的 key 先出现）。`barrier` 必须声明 `spec.state.topic`（缺失按 `$.spec.state` 拒绝）。
- **状态格式与提交**：状态键为 `__moonflux_host__/graph_merge/<base_scope>/<node index>/<base64(record key)>`，值为该轮按入边索引的 JSON 桶；每条记录保存 key/value/timestamp/headers 的原字节（base64/字符串）。经 `StateContext::stage_host` 在 sink flush 后与同批状态一起提交，启动时由 `GraphRuntime::build` 恢复；损坏状态、入边数量变化或超过每 key 上限按名 fail-closed。`MOONFLUX_STATE_KEYS` 上限由 `stage_host` 在写入前检查。
- **EOF**：`finish` 时未完成的轮次不伪造输出、也不丢弃：保留在状态主题中供后续运行完成；stderr 报 `graph: barrier merge pending <records> record(s) in <keys> key(s) at finish (nodes: <id>=<records>/<keys>)`；`MOONFLUX_TELEMETRY` 的 `pipeline_batch` JSON 增 `barrier_pending:[{node,index,keys,records}]`（图批次始终带空数组或明细）。不完整 key 无 TTL/自动过期。
- **呈现**：plan 打印 `m [merge(keyed)]`/`[merge(barrier)]`；view 节点 detail 为 `merge: <mode>`；graph diff 显示模式变化（`~ node m: [merge(keyed)] -> [merge(barrier)]`）。
- **边界**：这是 merge 的 keyed/barrier 语义，不是通用 keyed/barrier join（无时间窗口、多侧匹配、内外连接输出）；barrier 整组释放不是跨 sink/状态的原子事务（仍至少一次，崩溃重放可能重复）；无 idle/超时关闭未完成 barrier；列式图执行拒绝 barrier merge（§10）。
- **门禁**：`scripts/e2e-p223-dag-keyed-barrier-merge.sh` 5/5；`scripts/e2e-p216-dag-merge.sh` 3/3；`core/pipeline` 白盒 30/30。

## 10. 列式图执行（README 335）

- **入口**：`pipeline run --engine auto|row|columnar`（默认 auto）。行式图运行时仍是语义权威；auto 在数据批上先尝试列式图计划/执行器，计划拒绝或运行期拒绝时在暂存任何状态之前整批回退行式；`--engine columnar` 遇到拒绝即 `engine columnar: ...`，不静默回退；EOF/finish 控制批与空拉取留在行式。实现见 `apps/columnar-batch/graph_stream.mbt`（`plan_graph_stream`/`run_graph_stream`）与 `apps/moonflux/pipeline.mbt` 的 `columnar_graph_plan`/`try_columnar_graph_batch`。
- **支持子集**：至少一个 transform；列式子集的 `mbel-record`（filter/project/key/数组表达式同线性列式；不允许 unnest、函数集、`on_error!=fail`）或受支持的状态内置算子（`std.analytic` lag/acc_sum、`std.timeseries` alpha EWMA `epoch_ms`、`std.aggregate` count 窗口滚动/stats-free，同一内核与状态快照）；`merge` 的 `union`/`keyed`；`edge_routing` first-match/all 且边 `when` 可由列式布尔表达式求值；`on_no_match=drop`（计数器完整）；多个 sink。
- **字节保真规则**：行式对 filter/key-only `mbel-record` 保留原始 value 字节，列式输出从类型化列重建 JSON；计划要求每条源→sink 路径至少经过一个重建值的 transform（带 `project` 的 `mbel-record` 或受支持的状态内置算子），否则整图留在行式（auto 回退；columnar 按名拒绝）。因此 auto 不改变既有输出字节（filter-only 图仍走行式）。
- **执行对齐**：按图拓扑序；源记录转类型化列；边条件列式求值后按 first-match/all 生成各边子表；union merge 拼接入边表（要求非空入边表列名/列类型一致，否则运行时拒绝回退）；keyed merge 按首见 key 重排；`dropped`/`dropped_by_node`/`edge_matches`/`edge_rejections`/`edge_drops`、`node_ms`（每 transform 一项）、状态命名空间（`{base_scope}/dag/{node_id}`，`op_state_prefix(scope, 0)`）、状态主题 key/value 均与行式对齐；状态更新在整图成功后暂存，随后由既有 sink-first 路径提交；telemetry 字段结构不变。
- **回退/拒绝边界**：join/as-of/wasm/callout/regex/scalar、`merge(barrier)`（宿主持久状态）、`on_no_match=dead_letter`（DLQ 保留原始字节）、无 transform 的 source→sink 图、配置 watermark.idle_ms/eof_flush/event_time 的图、pass-through 到 sink 的图均不在列式子集；实际列形状不同的分支在运行时拒绝并回退；不支持的数据列（非 JSON/不兼容列类型）回退；`--engine columnar` 按名拒绝且不写输出/状态。
- **边界**：默认仍至少一次、跨分支/多 sink 不原子（C5a opt-in 事务图闭包除外，见 README 343；该闭包只用行式图运行时）；列式图不实现分区 lane（`partitions > 1` 的图只在行式执行，auto 回退、columnar 按名拒绝，§11）；无物理并发/分布式执行；离线 `pipeline batch` 仍是 file→file 线性；不声明性能数字。
- **门禁**：`scripts/e2e-p224-columnar-graph.sh` 5/5；`scripts/e2e-p215-dag-branch.sh` 5/5（合格图 columnar 对拍 + barrier 拒绝）；`scripts/e2e-p188-columnar-streaming.sh` 7 腿。

## 11. 分区/并行图执行（README 336）

- **入口**：`spec.graph.partitions`（整数 1..16，缺省 1）与 `spec.graph.partition_by`（可选 mbel 记录表达式；仅 `partitions>=2` 允许）。未分区图的 plan/view/状态/输出不变；分区图只在行式图运行时执行，`--engine auto` 回退行式，`--engine columnar` 按名拒绝（`plan_graph_stream` 直接拒绝 `partitions > 1`）。
- **lane 分派**：`partition_by` 在每条源记录上用 mbel-record 同一表达式前端（`payload` 绑定）求值，要求结果非 null，以其 JSON 文本的 FNV-1a 64 `% partitions` 选 lane（`core/pipeline.graph_partition_of`）；未配置 `partition_by` 时以记录 key 原始字节哈希，空 key 固定 lane 0。求值错误/null 整批 fail-closed，无输出、无状态提交。join/as-of 的具名右源记录也按同一规则分派；匹配只在同 lane 内发生。
- **独立实例**：`GraphRuntime` 为每个 lane 持有独立 `GraphLaneRuntime`（编译链、节点状态 scope、barrier 缓冲）。分区图在启动时为 lane 1..N-1 各自 `compile_node` 一份有状态节点实例（join/as-of、guest/builtin），lane 0 复用运行链；没有跨 lane 共享的实例。
- **状态命名空间**：lane `p` 的节点 scope 为 `{state_scope}/part/{p}/dag/{node_id}`；barrier 轮次在 `__moonflux_host__/graph_merge/{state_scope}/part/{p}/{node_index}/<b64 key>`；join/as-of 状态随 `{state_scope}/part/{p}/...` 隔离。状态更新仍按 sink-first 顺序在 sink flush 后统一提交（至少一次，非跨 lane 原子）。
- **调度与输出**：同批按 lane 0..N-1 顺序调用各 lane 的完整图；每个 sink 的输出按 lane 顺序拼接（lane 内顺序与未分区图一致；跨 lane 无全序）。`watermark` 为 Some 或 `finish` 时所有 lane 都收到控制批（即使无记录），使各 lane 的 TTL/窗口/barrier pending 推进；无控制时没有主源或右源记录的空 lane 被跳过。
- **聚合**：`dropped`、`dropped_by_node`、`edge_matches`/`edge_rejections`/`edge_drops`、`barrier_pending` 在 lane 间按节点/边求和；`node_ms` 仍每个 transform 一项（各 lane 耗时之和）；`records_in`/`records_out`/`state_keys` 等保持批次语义；DLQ 记录的 `pipeline` 为 lane 作用域 `{task}/part/{p}/dag/{node}`，写出顺序按 lane。
- **校验与呈现**：`parse_graph_document` 校验范围/类型/`partition_by` 约束；plan/apply/run、SC plan/apply、节点采纳与 MCP 用同一宿主 mbel 前端校验 `partition_by`（`graph partition rejected: $.spec.graph.partition_by: ...`；run 启动报 `graph runtime: partition_by: ...`）。plan 打印 `graph partitioning:`，view 增 `partitioning`（仅分区图），graph diff 增 `~ partitioning:`，MCP `graph.partitioning` 与 plan 行一致；未知字段/越界/无 lane 的 `partition_by` 按路径拒绝。
- **边界**：本切片交付的是**分区/并行执行语义**（lane 是无共享状态的独立实例，可按 lane 并行调度）；仍是一个 `pipeline run` 进程内按 lane 顺序调度，**不启用 OS 线程/子进程级物理并行**；分布式 stage 见 §12（线性 pipeline）。改变 `partitions`/`partition_by` 是状态布局变更：旧 `part/` 或未分区状态行不会迁移/清空，新布局从空状态开始；需要连续状态时停写并清理/迁移到新 state topic。跨 lane/分支/多 sink 仍不原子；不声明性能数字。
- **门禁**：`scripts/e2e-p225-graph-partitioned-parallel.sh` 8 腿；`core/pipeline` 白盒 33/33、`apps/moonflux` 141/141 含分区与 stage 测试；回归 p214–p224、p172、p91、p188。

## 12. 分布式 stage（README 337）

- **入口**：`pipeline stages -f <spec> --stages N [--targets a,b] [--data-plane local|cluster] [--format plan|set]`。只接受**线性** PipelineSpec（`spec.graph` 按名拒绝）；`N` 为 2..16 且不超过 transform 数，按连续切片均衡分配（前 `N % M` 个 stage 各多 1 个 transform）。`--format plan` 打印 stage 计划，`--format set` 输出标准 task set 文档（`{"pipelines":[...]}`），用既有 `pipeline plan --remote --set`（只读）/`pipeline apply --set` 处理；命令本身不写任何文件。stage 任务名 `<name>-stage-<i>`，`--targets` 给每个 stage 一个静态 worker id，放到 task 的 `target` 字段。
- **拓扑**：stage 0 保留原 `source`，最后 stage 保留原 `sinks`；中间 stage 的 sink 是 topic `<name>-stage-<i>-out`，下一 stage 的 source/data topic 指向它；local 模式下非 topic 源的 stage 0 额外生成 `<name>-stage-0-in`（其原始数据 topic，broker 日志）。原 spec 有 `state` 时每 stage 派生 `<name>-stage-<i>-state`（保留 `state.scope`；原 state topic 不被任何 stage 使用/共享）；无 state 时不生成。所有 stage spec 在编译时重新走 `@spec.parse_spec` 校验；任务名超过 63 字符、生成 topic 与 source/sink/state topic 冲突按名拒绝。
- **local 数据面**：stage 0 保留任意线性 source（file/http/stdin/mqtt/kafka/topic 等），stage 1+ 用 topic source（`from: beginning`）；最后 stage 保留原 sinks（支持 fanout）；把 set 应用到**同一个 data dir**，用本地 `runner --worker <target>` 按静态 target 分进程运行（也可单 runner 运行全部 stage）。中间 topic 与派生 state topic 都是该 data dir 的本地日志；stage 0 一次性文件源结束会正常退出（on-failure 不重启），下游 topic stage 常驻。无跨 stage 事务；中间 topic source 不提交 offset（重启重放，至少一次）。
- **cluster 数据面**：要求原 source 是 topic、原 sinks 全为 topic、且 `--targets` 每 stage 一个 worker（无 target 会被每个 worker 重复执行）。stage 0 保留原 topic source；stage 1+ 用 **group source**：`name=<prev out>`、`group=<name>-stage-<i>-group`（`from` 不参与；SC 中已提交 offset 优先，重启从已提交位置续读）。生成 topic（中间 out 与派生 state topic）必须在集群声明；state 走集群 state topic（`StateContext::open_remote`），topic 读写走集群数据面。worker 以 `runner --worker <target> --control <sc> --cluster-data` 运行，读取各自本地 data dir 中的 task set（**静态 target 本地放置**）；`pipeline run --cluster-data`（必须 `--control`）与 `runner --cluster-data` 为本项新增的显式 worker 数据面开关。
- **不发布到 SC task set**：cluster stage 的 task set 只放 worker 本地，不发布到控制面任务集。原因：数据节点会采纳已发布任务集的 chain 用于读路径变换（`dispatch_fetch` 上的 `apply_nodes`），会把 stage 自己的 chain 在 `pipeline run` 的 fetch 上再施加一次（有状态 stage 还会因 fetch 路径无 state 而失败）。SC 仍承担 topic/plan 校验、state 远程访问与 group offset 协调、run 登记；`task schedule` 在此模式下为空。`--cluster-data` 与 `--data-dir` 同时给出时，`--data-dir` 只承载 adopt 的本地 task set/日志，数据/topic/state 走集群。
- **校验/拒绝**：`--stages<2`/`>16`/超过 transform 数、`--targets` 与 `--stages` 数量不符、非法 `--data-plane`/`--format`、长任务名、生成 topic 冲突；拒绝图 spec、具名附加源（join/as-of）、group 主源、`dead_letter`、cursors、watermark（idle/eof/event_time）、`delivery.outbox`；cluster 模式拒绝非 topic 源/非 topic 汇/缺 targets；`--cluster-data` 无 `--control` 按名拒绝。
- **边界**：只拆线性 pipeline；图的跨 stage 分布（分支/merge 跨进程）、join/as-of、DLQ、watermark/outbox/cursor、自动声明 topic、SC task-set 调度 stage 任务、跨 stage 原子/全序、单进程内物理并行调度都不在本切片。stage 边界是 topic 继电，至少一次（重试可能重复）；cluster 模式 stage 0 的 topic source 没有提交 offset（stage 0 重启可能重放），stage 1+ 由 group offset 续读；local 模式中间 topic source 无提交 offset；改 stage 数/切分是部署拓扑变化，旧 state topic 不迁移；不声明性能数字。
- **门禁**：`scripts/e2e-p226-cluster-stages.sh` 5 腿（local plan/set；双本地 worker 分进程运行 + 派生 state topic；拒绝路径；cluster group 源/generated topics/groups；双 cluster worker 执行 + stage1 停启后按 group offset 续读且无旧记录重放）；`apps/moonflux` 白盒 141/141（新增 3 条 stage 编译器测试）；回归 p225、p50、p136、p48、p59、p58、p60、p157、p131。

## 13. FlowSpec E2/单任务 DAG（README 338）

- **不是新执行器**：FlowSpec 多规则/多结果带顶层 `dag` 时由 `core/flow` 编译为一个 `<flow-id>` 任务，运行时文档是 `spec.graph`——本文件描述的图 IR/行式图运行时/状态命名空间/outbox/DLQ 路径原样复用。无 `dag` 的多规则 FlowSpec 仍是每规则一个 compute task（`<flow-id>-r<i>`）、经结果 topic 接力，不经本运行时。
- **编译映射**：顶层 `transforms` 前缀 → 节点 `p0..`；规则可以是 `kind:"operator"` 或四种子规则（`consecutive`/`aggregate`/`absent`/`sequence`，均经同一 per-rule 编译路径产生链节点）；规则按 String.compare 排序（短者优先，与既有 FlowSpec 多规则排序一致）`r<i>`：可选 `when` filter `r<i>-when` → `std.keyfield` `r<i>-0` → 规则算子 `r<i>-1` → 可选 HAVING/post filter `r<i>-p<j>`；结果 sink `o<j>` 按 String.compare 排序（短者优先）。`dag.edges` 映射为（`from`：`$source`→前缀尾节点、规则名→规则尾节点；`to`：规则首节点；`when` 原样）图边；`routing` → `edge_routing`；`on_no_match` 原样（`dead_letter` 需顶层 `dead_letter.topic`）；多入边 union 合流、多出边分支、结果 sink 边排在用户边之后。节点/边上限沿用 128/512。
- **状态**：state topic 用 `execution.state.topic` 本体、dead_letter 用顶层本体（不派生 `-r<i>`）；每节点状态在 `{state_scope}/dag/{node_id}`（scope 默认任务名）。改 `dag` 或把无 `dag` flow 切成 `dag` 是状态布局变更，旧状态不迁移/不清空。
- **执行/边界**：`std.keyfield` 让 FlowSpec DAG 首版总是行式（`--engine auto` 回退行式，`--engine columnar` 按名拒绝）；`delivery.outbox` 可沿用（per-sink outbox）；`result_bus`+`dag`、`steps`+`dag`、DAG 分区/`partitions`、`on_no_match` 以外策略拒绝或未暴露；仍至少一次、跨分支/多 sink 不原子（`dag_atomicity=unsupported`）；不改变 `p172` 两条声明。
- **暴露**：`flow plan` 打印 `dag         routing=...; on_no_match=...; nodes=N; edges=M`、`dag rule    <name>: <first>..<tail>`、`node        <id> [transform] ...` / `[sink] ...`、`edge        <from> -> <to>[ when <expr>]`；`flow apply` 写入一个 graph 任务；`pipeline list`/`pipeline plan`/`pipeline run --name` 可见/可跑；MCP `moonflux_flow_plan` 在 `data.tasks[i].dag` 返回 `{routing,on_no_match,nodes,edges,rules}`，`moonflux_flow_apply` 同源校验后保存 graph 任务。
- **契约/门禁**：契约见 [`flow-dag-design.md`](flow-dag-design.md)、[`flow-spec.md`](flow-spec.md) §2.8–§2.9；门禁 `scripts/e2e-p227-flow-dag-operator.sh`（**6 腿**，all pass，与 E2 共用；腿 2 断言 operator 规则保持 `result_bus`/`notify` 形状：plan `result-event`+`projection`、apply `[builtin, builtin, result-event]`；腿 3 含共享前缀 `transforms` + 规则级 `when`：前缀在分支前只跑一次、`when` 在规则链 `r0-when`；且含由既有规则 kind 组成的 DAG：两个 `consecutive` 规则、`first-match` 边路由 `payload.value > 10`→hi / `<= 10`→lo，输出正常 `moonflux.alert.v1` FIRING（`b` HI、`a` LO）——DAG 同时支持 `operator` 与四种子规则）；回归 p73/p74/p88/p189/p207、p194–p198、p202、p214–p226 通过；`core/flow_test` 41/41、`apps/moonflux` 白盒 141/141、`apps/operator-logic` 白盒 12/12；`gates.sh fast` 19/19（native 705/705、wasm-gc 487/487、js 14/14）；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。

## 14. 编辑器 graph 渲染（README 339）

- **内核（`apps/editor-kernel`，ABI 5→6）**：新增单一 reader `editor_document_is_graph`/`editor_parse_document`——spec body 含 `graph` 走 `@pipeline.parse_graph_document`（与 CLI 同一解析器），其余走 `@spec.parse_spec`；页面不选解析器。`mf_editor_view`：graph → `graph_view_model_text`（与 `pipeline view` 逐字节一致），线性 → 原 `view_model_text`；错误保持结构化 `{error:[{path,code,message}]}`。`mf_editor_validate`：graph → `{ok:true, pipeline, topic, topology:"general-dag", edge_routing, on_no_match, partitioning?, runnable, nodes, edges}`（无线性 `processes`）；线性 → 原 process 列表 + 加法 `topic`/`topology:"linear-chain-with-fanout"`；坏图/坏 JSON → `{ok:false, errors:[...]}`。**边 `when` 是 mbel**：浏览器内核不校验 `when`（与线性表达式变换同一分工），节点/CLI 在 apply（`pipeline plan/apply`、节点编译）用 mbel 前端校验。
- **view 模型加法**：`core/pipeline/view.mbt` 的 `graph_view_model` 增 `edge_routing`（`first-match`/`all`）；`VIEW_MODEL_VERSION=1` 不变，线性 view 不变。
- **页面（`web/editor/index.html`）**：load-spec 面板（`#spec-load`、load / back-to-builder、模式指示）加载已有 `PipelineSpec`（线性或 `spec.graph`），由内核 validate/view；builder 编辑自动回 builder 模式。图渲染器按 `model.topology==="general-dag"` 渲染元信息（topology/routing/on_no_match/partitioning）、按模型顺序的每个节点（merge union/keyed/barrier 细节）与每条路由边（挂 source 下、含 `when`）；线性链渲染不变；页面只按模型边做邻接列举，不推导拓扑。`window.moonfluxEditor` 增 `view()`/`loadSpec()`/`clearLoadedSpec()` 与 `loaded`/`loadedGraph`/`activeName`/`activeTopic`。
- **render-only 边界**：加载的线性 spec 仍可部署/运行/消费；加载的 `spec.graph` 在编辑器内只读渲染——deploy/run/consume 禁用并带 guard（提示 `pipeline apply --file` / `pipeline run --name`），`serve apply` 仍线性、图任务经 `pipeline run`/`flow run`。拖拽 builder 仍只产线性；无图编辑/布局引擎；浏览器不渲染/编译 FlowSpec DSL（FlowSpec DAG 由 CLI/MCP 编译成 PipelineSpec graph 任务，其 graph 文档可经 load-spec 渲染）；无编辑器侧 mbel 边校验；MCP 不变（只 plan/apply）。
- **门禁/测试**：`scripts/e2e-p228-editor-graph-render.sh` **3 passes**（① kernel view 与 CLI view 逐字节一致 + 模型/validate/坏图坏 JSON；② 页面自己的渲染函数 + DOM stub 对真实内核模型断言节点/边/`when`/元信息/merge 细节/线性链不变；③ 页面集成静态检查 + `node --check` + 页面/内核 ABI == 6；注册在 p39 之后）；编辑器 JS 测试 **17/17**（+3）；`gates.sh fast` **19/19**（native 708/708、wasm-gc 490/490、js 17/17）；回归 p39 5/5、p40 5/5、p53 4/4、p217 9/9、p172 4/4；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。
- **边界**：渲染切片，不是图编辑器——不做图编辑/改边/加节点、不做布局引擎/像素门禁（DOM stub + 人工浏览器阶段）、不渲染/编译 FlowSpec DSL、不做编辑器侧 mbel 边校验、不支持从编辑器部署/消费 graph；默认 `p172` 两条声明与至少一次/非原子边界不变（**C5a 后仅 `delivery.transactional: true` + `spec.graph` 的 opt-in 事务图声明 `dag_atomicity=supported`；默认图仍 `unsupported`**）。
