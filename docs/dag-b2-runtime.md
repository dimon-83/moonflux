# B2/B3 图运行时：分支、状态隔离、重试与 union 汇合

> **状态**：B2/B3 已实现（2027-01-02，README 决策 326/327）；**B4 的 plan/apply/task-set 暴露未实现**。入口目前是 `pipeline run --spec <graph-doc>`；`pipeline plan`/`apply` 仍走 `parse_spec`，`spec.graph` 在它们那里仍是 `unknown-field`。配套：[`dag-b1-design.md`](dag-b1-design.md)、[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md) §3.2。

## 1. 入口与范围

- **B2**：单任务静态图运行期。`pipeline run --spec` 识别 `spec.graph`，走 `load_run_spec_doc` + `GraphRuntime`；旧线性 spec 继续走原 `BatchDelivery`。
- **B3**：`merge` 节点 `mode:"union"` 的运行时语义。
- **不包含**：跨分支/多 sink 原子提交（C5）、keyed/barrier join（另立）、环/CBO/任意 join 重排、FlowSpec 规则改成 DAG、MCP/编辑器图暴露（B4 之后按需）。
- **执行器**：图路径始终使用行式引擎；`--engine columnar` 在启动时按名拒绝，`auto` 对图选择行式。旧线性路径的列式优化保持不变。
- **默认语义**：至少一次。分支 A 的 sink 成功、分支 B 失败时可能重放 A（`delivery.outbox` 可让 A 跳过）；不宣称跨分支原子。

## 2. 运行语义

- **拓扑序**：`GraphRuntime` 对节点做 Kahn 拓扑排序（节点按声明顺序打破平局，边按声明顺序），每个节点每次批处理只执行一次。
- **输入**：非源节点的输入是各入边记录的并集，按**边声明顺序**拼接；`merge` 与普通 transform 的多入边行为一致（B1 校验要求非源节点有入边，merge union 允许 1..N）。
- **路由**：节点输出沿其出边按 `edge_routing` 分发：
  - `first-match`：按边声明顺序，第一条条件为真的边接收记录，后续边不再看；
  - `all`：所有条件为真的边都接收（同一记录可被复制）；
  - 没有任何边匹配时记录丢弃并计数（stderr：`graph: dropped N record(s) with no matching edge`）；该计数目前只报告，不进入门禁指标。
- **边条件**：`when` 在启动时用宿主 mbel 前端 `@transform.compile_record` 编译；运行时逐记录求值，求值错误整批失败（fail-closed）。无条件边永远为真。
- **状态与命名空间**：每个 transform 节点使用 `"{state_scope}/dag/{node_id}"` 作为 pipeline/state scope，并以单节点链（index 0）调用既有 `apply_nodes_watermark`。因此：
  - wasm/builtin 状态键为 `__moonflux_op__/{scope}/dag/{node}/0/...`；
  - join 状态为既有 `join_state_prefix` 下的 `{scope}/dag/{node}/0/...`；
  - as-of 状态按 `{scope}/dag/{node}/<id>/v/...`；
  - 共享同一 key 的不同分支不会互相覆盖（`e2e-p215` 第 2 腿）。
- **水位与完成**：每个 transform 节点都收到同批的 `watermark`/`finish` 控制（即使该节点本批无记录），因此忙分支上的 TTL、`absent`、窗口关闭仍会推进；`finish_windows` 仍由 `watermark.eof_flush` 控制，join 的 finish 沿用旧语义。
- **union merge**：节点输出即入边记录的按序拼接；不做去重。`all` 路由产生的显式重复会保留（`e2e-p216` 第 2 腿）；单输入 merge 合法；`mode` 非 `union` 在解析/编译期按名拒绝。
- **sink 与 outbox**：每个 sink 节点有自己的记录数组；`flush_graph_sinks` 只向有记录/未完成的 sink 调用一次。`delivery.outbox:true` 时：
  - 每个 sink 节点按 `outbox_sink_key(pipeline, seq, sink_index)` 记录完成；
  - 幂等键为 `"{pipeline}:{seq}:sink-{sink_index}"`（与旧线性路径的 `{pipeline}:{seq}` 不同，避免两个不同分支写同一接收端时被误去重）；
  - 崩溃后重启跳过已成功的 sink，只重试未完成的 sink；所有 sink 完成后才清理 outbox、推进 batch seq、提交分支状态（`e2e-p215` 第 4 腿）。
- **状态提交顺序**：分支状态与 outbox 清理在 sink flush 之后统一 `commit_state`；不是跨分支原子。死信仍走 `spec.dead_letter`；额外源/合并 feed 的 cursor 仍随批提交。
- **列式**：图路径不使用列式；`--engine columnar` 按名拒绝，`auto` 对图回退行式（在启动时决定，不是每批隐式切换）。

## 3. 边界与未完成

- **B4**：`pipeline plan`、`pipeline apply`、`pipeline view`、task set 对 graph 的接受与语义词汇；当前 `spec.graph` 仍在 `parse_spec` 被 `unknown-field` 拒绝，p172 的 `general_dag=unsupported` 声明保持。
- **join/as-of 图节点**：图运行时复用 `compile_node`/`apply_nodes_watermark` 并显式按节点 scope 装载 join/as-of 状态；但尚无专门 E2E 覆盖，B4 前应补一条图内 join/as-of 腿。
- **FlowSpec/MCP/编辑器**：不在此切片；FlowSpec 仍只有规则级 `when`；MCP/editor 仍基于线性 view。
- **指标**：no-hit drop 目前只有 stderr 计数，无 `moonflux_pipeline_*` 指标；分支级重试次数沿用 `RetryState` 日志。
- **跨分支原子**：属于 C5，依赖 C4。不要把本文件的 union/fanout 当成事务原子性。

## 4. 验证

- `scripts/e2e-p214-dag-compile.sh` 4/4：B1 编译/IR/条件 hook，graph 仍拒绝 plan/apply。
- `scripts/e2e-p215-dag-branch.sh` 5/5：条件路由与 no-hit 计数、逐分支状态隔离、`all` fanout、graph outbox 崩溃/重启、列式拒绝与旧线性回归。
- `scripts/e2e-p216-dag-merge.sh` 3/3：union 边序、显式重复、单输入 merge、keyed/barrier 拒绝。
- 旧线性路径回归由 `p214`、`p215` 第 5 腿与既有 `gates.sh fast`/`p172` 保持。
