# B1 设计稿：单任务静态 DAG 的 spec、IR 与编译门禁

> **状态**：**B1 已实现**（2027-01-02，README 决策 325；编译器/IR 能力）。B1 只做图 IR/编译器；B2 接运行期、B3 接 union merge、B4 接 plan/apply/task set/view 暴露，均已实现（README 326–328、[`dag-b2-runtime.md`](dag-b2-runtime.md)）；`parse_spec` 仍拒绝 graph，线性路径不变。本文件保留 B1 的 spec/IR/校验设计与当时边界。配套：[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md) B1–B4、[`architecture-semantics.md`](architecture-semantics.md) §4。
>
> 目标：为单任务静态有向无环图确定一个**唯一规范 IR**，让传统线性 spec 成为同一 IR 的糖；`pipeline plan`/`view` 的切换留给 B2/B4，B1 先建立等价 IR 与 golden 对拍。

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

## 3. 已定稿的 spec 形状（B1 已实现）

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

**约定（B1 定稿）**

- `$source` 是虚拟主源节点；join 的附加源仍由顶层 `sources` 声明，join 仍是一个 `transform` 节点。
- `edge_routing`：`"first-match"`（默认；按边声明顺序，首个条件为真的边接收记录；无命中丢弃并计数）或 `"all"`（每个真边都收到记录；显式 fanout）。B1 只定义并编译；B2 运行时必须按声明实现，不能含糊。不设节点级覆盖。
- 边的 `when` 是 mbel 布尔表达式（与 FlowSpec `when`/mbel-record 同一语义）；空串/非法表达式拒绝。B1 的结构校验在编译层，表达式校验由宿主 mbel 同一前端完成（不另写解析器）；host 通过 `validate_graph_conditions` 注入校验回调。
- 节点类型（B1 定稿）：`transform`（复用现有 TransformSpec，含 join；`when` 在边上，不在节点上）、`merge`（B1 初始仅 `mode:"union"`，1..N 输入；后续 B3 实现 union，README 334 扩展 keyed/barrier merge——不是通用 keyed/barrier join，后者另立）、`sink`（复用 SinkSpec）。源/汇的既有环与 topic 约束仍适用。
- 写了 `graph` 时，顶层 `transforms`/`sink`/`sinks` 必须省略（不能混两套语义）；`source`/`sources`/`topic`/`state`/`watermark`/`delivery` 等仍按现有语义。`graph` 与 `sinks` 的迁移规则在 B2 前不开放 apply。
- 稳定 id：`[a-z0-9._-]`，1..64，保留 `$source`；id 唯一。节点按声明顺序进入 IR（虚拟 `$source` 固定首位），边按声明顺序保留；边 `from`/`to` 必须指向 `$source` 或显式节点，重复 `(from,to)` 边按名拒绝。
- 资源上限：显式节点 ≤ 128、边 ≤ 512、单条边 `when` ≤ 1024 字符；超限按名拒绝。

## 4. 规范 IR

```text
Graph {
  routing: first-match | all
  nodes: [GraphNode]        // 虚拟 $source 固定首位，随后按声明顺序；id 为稳定查找键
  edges: [GraphEdge]        // from, to, when?, 声明顺序
}
GraphNode = Transform(id, transform) | Merge(id, mode, inputs)
          | Sink(id, sink)
GraphEdge = {from, to, when?}
```

- 传统等价的 IR：`$source → transform-0 → … → transform-n → sink-0..i`（每个 sink 一个 sink 节点；原 sink fanout 变成多条到 sink 的边，语义保持同一批 fanout）；legacy 多 sink 时 `routing=all`，单 sink 时为 `first-match`。
- `plan`/`view` 从 `Graph` 派生的切换留到 B2/B4；B1 提供 `graph_from_legacy` 等价 IR 与 golden 对拍，不产生第二个拓扑模型。
- B1 的 `graph_from_legacy`/`parse_graph_document`/`validate_graph` 是纯函数，输入不读文件/时钟；错误路径 `Result`，不 panic。

## 5. 编译期校验（必须可证伪）

- 未知字段/未知节点 kind/未知 merge mode/未知 edge 字段全部按名拒绝。
- 节点 id 非法/重复/保留 `$source`；边引用不存在节点；自环；任意有向环（拓扑排序）；不可达节点（从 `$source` 出发）；无 sink；sink 不可从源到达。
- 每个非源节点必须有入边；`merge` 至少 1 个入边（B1 union 允许 1..N；0 拒绝）；`sink` 不允许出边；`$source` 不允许入边；任何节点都必须能到达至少一个 sink（拒绝死端 transform/merge）。
- 边 `when` 为空/非字符串/超长拒绝；表达式非法由宿主同一 mbel 校验拒绝。
- `merge` 的 N 个输入 schema 必须兼容：B1 的保守规则只看可静态推断的形状——`mbel-record` 的 `project` 字段集、`join` 的 `{left,right}`、`as-of` 的 `{probe,table,as_of}`；未知输入（例如保留原对象形状的 transform）不拒绝，留给 B2 运行时 schema 校验；已知形状不一致按名拒绝。
- 沿用 topic/state/sink 环约束（数据主题、状态主题、sink 主题不能自环）；节点/transform/sink 结构校验通过合成线性文档复用 `@spec.parse_spec`，错误路径回指 `$.spec.graph.nodes[i]...`。`state` 要求与 join/as-of/DLQ 规则继续沿用现有校验。
- 资源上限：见 §3（128 节点 / 512 边 / 1024 字符条件）。

## 6. 与旧 spec / apply / view 的关系

- 旧 spec 继续按原样编译；`plan`/`view` 输出逐字节不变。B1 提供 `graph_from_legacy` 等价 IR 与 golden 对拍；执行器/plan/view 的切换留到 B2/B4。
- `graph` 在 B1 是**编译器/IR 能力**，不进入 `parse_spec` 的可用 apply 面；`parse_graph_document` 是独立入口，`apply`/`run`/`plan` 仍按 `unknown-field` 拒绝 `graph`，p172 的声明保持。
- `pipeline plan`/`view` 对旧 spec 仍显示 `linear-chain-with-fanout`；graph 语义声明只在 B2 运行时门禁通过后切换。
- FlowSpec 不在此步改成 DAG；FlowSpec 的 `when` 仍是任务级过滤。列式路径与编辑器在 B1 不改。

## 7. 门禁（B1 已落地）

`scripts/e2e-p214-dag-compile.sh` 4/4：

1. `core/pipeline` 的图测试在 native 与 wasm-gc 均通过：legacy 糖、图 golden、非法图（环/自环/悬空/重名/不可达/无 sink/死端/merge schema/未知字段/路由/边字段）、条件 hook。
2. `apps/moonflux` 的 host 测试证明边 `when` 交给现有 mbel 前端（`@transform.compile_record`）校验，错误路径回指 `$.spec.graph.edges[i].when`。
3. `pipeline plan` 仍以 `unknown-field` 拒绝 `spec.graph`；旧线性 spec 的 plan 语义保持 `general_dag=unsupported`。
4. `e2e-p172` 仍拒绝 `nodes`/`edges`/`branches` 等。

实现：`core/pipeline/graph.mbt`（IR、`graph_from_legacy`、`parse_graph_document`、`validate_graph`、`validate_graph_conditions`）；测试 `core/pipeline/graph_wbtest.mbt`、`apps/moonflux/graph_wbtest.mbt`。B1 不改列式/view/编辑器。

## 8. B1 定稿记录

1. 字段名：`spec.graph`（不采用顶层 `nodes`/`edges`，避免与扁平字段和 p172 契约纠缠）。
2. `edge_routing`：默认 `first-match`；可选 `all`；不设节点级覆盖；无命中在 B2 运行时丢弃并计数。
3. 边 `when`：mbel 布尔表达式；IR 保存原始表达式，宿主通过 `validate_graph_conditions` 注入 `@transform.compile_record` 的前端校验（B1 已由 host 测试覆盖）。
4. merge：B1 初始仅 `union`；允许 1..N 输入；B1 采用 §5 的保守 schema 形状检查，未知形状留给 B2 运行时。后续 README 334 增加 `keyed`/`barrier` 模式（barrier 需 ≥2 入边与 state topic），通用 keyed/barrier join 仍另立。
5. 节点/边上限：128 / 512；`when` ≤ 1024 字符；sink/topic/state 环约束继续复用 `@spec.parse_spec`。
6. graph 只读暴露：B1 不做；plan/view 仍输出旧线性模型。B2 运行期门禁通过后再决定 B2/B4 的暴露方式。

**结论**：B1 已建立「一个 IR、旧 spec 是糖、校验可证伪、host 表达式同源」；B2 才让执行器真正消费分支与逐分支状态/重试。`sinks[].when` 或 FlowSpec `when` 不是本设计的替代。
