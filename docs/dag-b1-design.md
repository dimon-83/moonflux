# B1 设计稿：单任务静态 DAG 的 spec、IR 与编译门禁

> **状态**：设计草案（2027-01-02，未实现；B1 只做图 IR/编译器，B2 才接运行期）。配套：[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md) B1、[`architecture-semantics.md`](architecture-semantics.md) §4。
>
> 目标：为单任务静态有向无环图确定一个**唯一规范 IR**，让传统线性 spec 成为同一 IR 的糖；`pipeline plan`/`view` 从 IR 派生；B1 期间 `graph` 仍未接入 apply/run，旧拒绝与 p172 保持。

## 1. 目标与非目标

**目标**

- 一个规范图模型：稳定节点 id、显式边、节点类型、边条件；传统 `source/transforms/sinks` 编译到同一模型。
- 编译期校验：环、悬空边、重复 id、不可达节点、未知字段、非法节点/边、合并 schema 不兼容、sink/topic 约束。
- IR 是 `plan`/`view` 的唯一真相；不产生第二套拓扑。

**B1 非目标**：不接运行期、不放开 `graph`/`nodes`/`edges` 的 apply、不改变 FlowSpec 任务级 `when`、不做汇合/原子提交、不做环、不做 CBO、不做 keyed join 重排。**B1 不是 DAG 功能交付**，B2 才接执行器。

## 2. 现有形状

- `PipelineSpec` 是「主源 + join 附加源 → 有序 `transforms` → 数据 topic → `sinks` fanout」；`core/pipeline` 编译成 `Process` 列表；`view` 从同一编译结果派生。
- 执行器（`apply_nodes_watermark`）、列式路径、`view`/编辑器都按线性链/单输出写；`pipeline plan` 仍声明 `branching=sink-fanout-only`、`general_dag=unsupported`。
- `nodes`/`edges`/`branches` 与 `graph` 目前在 `core/spec` 按未知字段拒绝（p172 钉住前三个）。

## 3. 推荐 spec 形状（待实现时定稿）

采用 **`spec.graph`** 子对象，而不是把 `nodes`/`edges` 混进当前扁平字段；传统 spec 不写 `graph` 时是糖。示例：

```json
{
  "source": {"type": "topic", "name": "events", "from": "beginning"},
  "topic": {"name": "events"},
  "sources": {"lookup": {"type": "file", "path": "lookup.jsonl"}},
  "graph": {
    "edge_routing": "first-match",
    "nodes": [
      {"id": "high", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.score >= 80"}},
      {"id": "low", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.score < 80"}},
      {"id": "merge", "kind": "merge", "mode": "union"},
      {"id": "out", "kind": "sink", "sink": {"type": "topic", "name": "scored"}}
    ],
    "edges": [
      {"from": "$source", "to": "high", "when": "payload.score >= 80"},
      {"from": "$source", "to": "low", "when": "payload.score < 80"},
      {"from": "high", "to": "merge"},
      {"from": "low", "to": "merge"},
      {"from": "merge", "to": "out"}
    ]
  }
}
```

**约定（推荐）**

- `$source` 是虚拟主源节点；join 的附加源仍由顶层 `sources` 声明，join 仍是一个 `transform` 节点。
- `edge_routing`：`"first-match"`（默认；按边声明顺序，首个条件为真的边接收记录；无命中丢弃并计数）或 `"all"`（每个真边都收到记录；显式 fanout）。B1 先只定义；B2 运行时必须按声明实现，不能含糊。
- 边的 `when` 是 mbel 布尔表达式（与 FlowSpec `when`/mbel-record 同一语义）；空串/非法表达式拒绝。B1 的结构校验在编译层，表达式校验由宿主 mbel 同一前端完成（不另写解析器）。
- 节点类型（B1 定义）：`transform`（复用现有 TransformSpec，含 join；`when` 在边上，不在节点上）、`merge`（B1 仅 `mode:"union"`，同 schema 多输入；keyed/barrier join 另立）、`sink`（复用 SinkSpec）。源/汇的既有环与 topic 约束仍适用。
- 写了 `graph` 时，顶层 `transforms`/`sink`/`sinks` 必须省略（不能混两套语义）；`source`/`sources`/`topic`/`state`/`watermark`/`delivery` 等仍按现有语义。`graph` 与 `sinks` 的迁移规则在 B2 前不开放 apply。
- 稳定 id：`[a-z0-9._-]`，1..64，保留 `$source`；id 唯一；边按声明顺序稳定排序。

## 4. 规范 IR

```text
Graph {
  routing: first-match | all
  nodes: [GraphNode]        // 含虚拟 $source + 显式节点，按 id 稳定排序/索引
  edges: [GraphEdge]        // from, to, when?, 声明顺序
}
GraphNode = Transform(id, transform) | Merge(id, mode, inputs)
          | Sink(id, sink)
GraphEdge = {from, to, when?}
```

- 传统等价的 IR：`$source → transform_0 → … → transform_n → sink_i`（每个 sink 一个 sink 节点；原 sink fanout 变成多条到 sink 的边，语义保持同一批 fanout）。
- `plan`/`view` 从 `Graph` 派生，不读第二个拓扑。
- B1 的 `compile_graph`/`graph_from_legacy` 是纯函数，输入不读文件/时钟；错误路径 `Result`/suberror，不 panic。

## 5. 编译期校验（必须可证伪）

- 未知字段/未知节点 kind/未知 merge mode/未知 edge 字段全部按名拒绝。
- 节点 id 非法/重复/保留 `$source`；边引用不存在节点；自环；任意有向环（拓扑排序或 DFS）；不可达节点（从 `$source` 出发）；无 sink；sink 不可从源到达。
- 每个非源节点必须有入边；`merge` 至少 1 个入边（B1 union 允许 1..N；0 拒绝）；`sink` 不允许出边；`$source` 不允许入边。
- 边 `when` 为空/非字符串拒绝；表达式非法由宿主同一 mbel 校验拒绝。
- `merge` 的 N 个输入 schema 必须兼容（B1 先按保守同构/字段存在性检查；具体规则在 B1 编码前固定）；不兼容按名拒绝。
- 沿用 topic/state/sink 环约束（数据主题、状态主题、sink 主题不能自环）；`state` 仍要求单分片能力（B2 会按分支/状态命名空间扩展）。
- 资源上限：节点数/边数/表达式长度/分支数设显式上限（具体数值在 B1 定），超限拒绝。

## 6. 与旧 spec / apply / view 的关系

- 旧 spec 继续按原样编译；`plan`/`view` 输出逐字节不变；内部先改为从同一 IR 派生（或有等价 golden 对拍）。
- `graph` 在 B1 是**编译器/IR 能力**，不进入 `parse_spec` 的可用 apply 面；`apply`/`run` 仍在 B1 按 `unknown-field` 拒绝 `graph`，p172 的声明保持。
- `pipeline plan`/`view` 对旧 spec 仍显示 `linear-chain-with-fanout`；graph 语义声明只在 B2 运行时门禁通过后切换。
- FlowSpec 不在此步改成 DAG；FlowSpec 的 `when` 仍是任务级过滤。

## 7. 门禁计划

1. `graph_from_legacy` 与当前线性编译等价（输出/拓扑/plan golden）；旧 spec 的 `plan`/`view` 字节不变。
2. 图 golden：线性、单分支、双分支汇合、union merge、无命中、嵌套多级；非法图：环、自环、悬空边、重复 id、不可达、未知节点、无 sink、merge 不兼容、非法 `when`。
3. `plan`/`view` 同源：同一 IR 生成的节点/边/进程一致；不出现第二套拓扑。
4. B1 期间 `graph`/`nodes`/`edges`/`branches` 仍按未知字段拒绝（p172 扩展或新门禁）；不宣称 DAG 支持。
5. 与列式/view/编辑器的边界写清：B1 不改它们；B2 前不渲染图。

## 8. 未决问题（B1 开工前）

1. 字段名最终用 `spec.graph` 还是顶层 `nodes`/`edges`？本稿推荐 `spec.graph`；后者会与现有扁平字段和 p172 的拒绝契约纠缠。
2. `edge_routing` 的默认值与命名；是否允许节点级覆盖；多命中 fanout 的统计/无命中策略。
3. edge `when` 用 mbel 还是专用路由表达式；mbel 在纯 `core/pipeline` 中不可直接调用，表达式校验放在宿主哪一层。
4. union merge 的 schema 兼容规则；是否允许单输入 merge；sink 节点的 topic 冲突检查。
5. 节点/边上限与错误码；是否需要把 graph 暴露给 `pipeline plan`（只读）在 B1 还是 B2。

**结论**：B1 只建立「一个 IR、旧 spec 是糖、校验可证伪、plan/view 同源」；B2 才让执行器真正消费分支与逐分支状态/重试。不要把 `sinks[].when` 或 FlowSpec `when` 当作本设计的替代。
