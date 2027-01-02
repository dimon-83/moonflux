# W3 FlowSpec DAG + E2：算子规则与多规则 DAG 设计（2027-01-02）

> **状态**：已实现并验证（2027-01-02，README 338 落地记录；门禁/测试/CI 数字见 §4）；PipelineSpec graph 文档的编辑器只读渲染见 README 339（FlowSpec DSL 不在浏览器渲染/编译）。配套：[`flow-spec.md`](flow-spec.md)、[`flow-operator-step-design.md`](flow-operator-step-design.md)、[`dag-b2-runtime.md`](dag-b2-runtime.md)。
>
> **范围**：① E2 —— FlowSpec 新增通用 `kind:"operator"` 规则，把 catalog 中的键控有状态算子（并声明 TTL 能力）接进 FlowSpec，并暴露 `key_ttl`；② W3 FlowSpec DAG —— 多规则/多结果 FlowSpec 可选顶层 `dag`，把多条规则编译成**一个** `spec.graph` 任务（单任务静态 DAG），支持分支、边条件、合流（多入边 union）、规则串联与多结果 sink。旧 FlowSpec（单规则 `steps`、多规则无 `dag`）逐字节不变。
>
> **不做**：默认（非事务）路径的跨分支/多 sink 原子提交（C5；**C5a 起 opt-in `delivery.transactional: true` 的单 lane 事务图在窄闭包内落地，但 FlowSpec `dag` 不表达 `delivery.transactional`、不随之获得原子性**）、FlowSpec DAG 的 `result_bus`、图分区 lane、图 DAG 跨 stage 分布、FlowSpec DSL 的浏览器渲染/编译（PipelineSpec graph 文档可由编辑器 load-spec 只读渲染，见 README 339；无图编辑/布局引擎）、任意 wasm 路径、非 catalog 算子、非键控/无 TTL 能力算子、改变四种子规则路径。

**与 PipelineSpec graph 的关系**：FlowSpec `dag` 只是把 DSL 编译到既有的 opt-in `spec.graph` 图 IR/行式图运行时，不新增图语义，也不替代手写 `spec.graph`；默认 `dag_atomicity=unsupported` 与 `p172` 的两条默认声明（线性 + opt-in graph）保持不变（**C5a 起仅 `delivery.transactional: true` + `spec.graph` 的 opt-in 窄闭包声明 `dag_atomicity=supported`；FlowSpec 不表达 `delivery.transactional`，其 `dag` 仍是至少一次**）。FlowSpec `dag` 不是 EOS/原子能力，也不是新的语义 token。无 `dag` 的多规则 FlowSpec 仍是每规则一个任务、经结果 topic 接力（任务边界即至少一次边界）。

## 1. E2：`kind:"operator"` 规则

```json
"rules": {
  "counted": {
    "kind": "operator",
    "input": "samples",
    "operator": "std.counter@1.0.0",
    "config": {"late": "drop"},
    "key_ttl": "5m",
    "emits": {"schema": "Counted"},
    "when": "payload.value > 0",
    "notify": true
  }
}
```

### 1.1 字段与结构校验

- 允许字段：`kind`、`input`、`when`、`operator`、`config`、`key_ttl`、`emits`、`notify`；未知字段拒绝。`when`/`notify` 语义与现有规则相同（`when` 仍是规则前 `mbel-record` filter）。
- `operator`：必填字符串，形状 `id@version`（两段非空、不能再含 `@`）；必须是 catalog 中精确存在的 `id@version`，且 catalog 条目 `state.keyed=true` 与 `state.ttl=true`。未知 id/版本、非键控、无 TTL 能力在 `flow plan`/`flow apply` 按名拒绝（宿主解析 catalog）。**不接受 wasm 路径/模块文件**；运行时的 builtin/wasm 由 catalog 解析。
- `config`：可选 JSON 对象（缺省 `{}`）；非对象拒绝。FlowSpec 注入 `time_field`/`time_format`（来自源 `eventTime`/`timeFormat`）与 `key_ttl_ms`（规则 `key_ttl`，缺省 0），因此 `config` 不得再声明这三个键，按路径拒绝（避免同一 TTL 两种写法）。其余 config 语义完全属于算子：`flow plan` 只做结构/Catalog/TTL 校验，`flow apply` 在 prepare_task 编译 builtin 算子时拒绝非法 config（如 `std.analytic` 缺 `columns` → `task <name>: transform rejected: builtin operator ...: columns is required`，不落盘、零输出），运行期仍 fail-closed；FlowSpec 不解释。
- `key_ttl`：可选正时长（`ms`/`s`/`m`/`h` 或正整数毫秒）；映射为算子 `key_ttl_ms`。`0`/负数/非法串按现有 `parse_timeout_ms` 拒绝。FlowSpec 源 `eventTime` 是必填字段，因此“缺事件时间”在源校验阶段按名拒绝；TTL 的实际回收仍由宿主水位驱动（`watermark.idle_ms` 或 `watermark.event_time`；`finish` 不回收）。
- `emits`：必填 `{schema}`；schema 必须已声明；结果 `results.<r>.schema` 必须等于规则 `emits.schema`，`results.<r>.key` 必须是结果 schema 字段。FlowSpec 只做结构/引用校验，不校验算子实际输出列（由算子契约决定）。
- 源 `key` 必须是单个字符串字段（既有约束），编译为 `std.keyfield@1.0.0`；算子使用该记录 key。没有 key 的源在源校验阶段拒绝。

### 1.2 编译

`std.keyfield@1.0.0(config={field: <源 key>})` → 规则 `operator` 指定的 `id@version`（config = 用户 `config` + 注入的 `time_field`/`time_format`/`key_ttl_ms`）。`when` 在两者之前（既有 pre-transforms 位置）；结果/store/subscriptions/result_bus 沿用现有 FlowSpec 形状。首版可用算子为声明 `state.keyed=true` 且 `state.ttl=true` 的 8 个：`std.aggregate`、`std.analytic`、`std.counter`、`std.dedupe`、`std.sequence`、`std.threshold-run`、`std.timeout`、`std.timeseries`。`std.dedupe`/`std.counter` 的 `key_ttl_ms: 0` 表示 TTL 关闭并沿用历史状态编码（与其它算子一致）。

### 1.3 能力声明

算子 manifest 的 `state` 增加加法字段 `ttl`（布尔，缺省 false）；`tools/gen_operator_catalog.py` 用 `TTL_CAPABLE` 表钉住“声明支持 `key_ttl_ms` 的算子”，与 `state.encodingVersion` 同法校验；生成目录携带 `state.ttl`。`operator describe --operator <id>[@version]` 打印 `state       keyed=<true|false>; encodingVersion=<n>; ttl=<supported|unsupported>`；MCP `moonflux_operator_describe` 的 `state` 对象同样携带 `ttl`。`ttl` 是声明，不改变算子行为；无能力算子配置 TTL 仍由算子 init 拒绝。

## 2. FlowSpec DAG（`dag`）

仅允许多规则/多结果形态（省略 `steps`）：

```json
"dag": {
  "routing": "all",
  "on_no_match": "drop",
  "edges": [
    {"from": "$source", "to": "first"},
    {"from": "$source", "to": "lagged"},
    {"from": "$source", "to": "big", "when": "payload.value > 10"},
    {"from": "first", "to": "merged"},
    {"from": "lagged", "to": "merged"}
  ]
}
```

- `dag` 允许字段：`routing`（`all` 缺省 / `first-match`）、`on_no_match`（`drop` 缺省 / `dead_letter`，后者需顶层 `dead_letter.topic`）、`edges`（必填非空）。未知字段拒绝。
- 边 `from` 是 `$source`（顶层 `transforms` 前缀之后的流）或某条规则名；`to` 必须是规则名；`when` 可选非空 mbel 表达式，在边离开 `from` 时对记录求值（宿主在 plan/apply 用与其它规则资产相同的 mbel 前端校验）。禁止自环与重复 `(from,to)`；DAG 必须无环；每条规则至少有一条入边；每条边 `to` 必须存在。规则 `input` 仍声明源（决定 schema/key/eventTime 与 join 右源）；**DAG 只有一个主源**：所有规则的 `input` 必须相同，否则按名拒绝。
- 多条入边 = 合流：目标规则按边声明顺序收到各入边记录的并集（图运行时的 union 语义）；多出边 = 分支。`routing` 作用于每个 `from` 节点的全部出边：`all`（缺省）每条条件为真的边都收到一份；`first-match` 只发往声明顺序里第一条条件为真的边。结果 sink 的边排在用户边之后：`first-match` 下从一个路由节点出发时，只有该节点的用户边都不命中才落到结果 sink（叶子规则只有 sink 边，因此照常收到输出）；`all` 下与规则边并行收到记录。
- 规则 `when` 仍是该规则链内部的第一个过滤节点，作用于从所有入边到达该规则的记录。DAG 的每条规则可以是 `kind:"operator"` 或四种子规则（`consecutive`/`aggregate`/`absent`/`sequence`），都经同一 per-rule 编译路径产生链节点；legacy 规则的输出（如 `moonflux.alert.v1`）与 schema/store 语义保持原样。
- 结果：每个 `results.<r>` 自动成为 topic sink 节点，`input` 规则链的尾节点有一条无条件边指向它；结果 topic/key/schema/subscriptions/dispatch 与现有 FlowSpec 相同。result 仍然只能引用规则，且每条规则仍必须被至少一个 result 引用。
- 编译形态：一个任务 `<flow-id>`（不再是 `<flow-id>-r<i>`），其运行时文档是 `spec.graph`（`edge_routing`、`on_no_match`、节点 `transform`/`sink`、边 `from`/`to`/`when`），`source`/`sources`/`topic`/`state`/`watermark`/`delivery.outbox`/`dead_letter` 沿用 FlowSpec 顶层（`state` 用 `execution.state.topic` 本体，`dead_letter` 用顶层 `dead_letter.topic` 本体；data topic 遵循原 flow id——`topic`/`group` 源保留声明的 topic 名，其它源为 `<flow-id>-in`）。节点 id 确定且可读：前缀 `transforms` 链 `p0..` 从 `$source` 开始；规则按 **String.compare 排序**（短者优先，与既有 FlowSpec 多规则排序一致）为 `r<i>`，每条规则链为可选 `when` filter (`r<i>-when`) → `std.keyfield` (`r<i>-0`) → 规则算子 (`r<i>-1`) → 可选 HAVING/post filter (`r<i>-p<j>`)；结果 sink `o<j>` 按 **String.compare 排序**（短者优先）。边顺序：前缀链 → 规则链内部 → `dag.edges` 声明顺序（`from:"$source"` 映射到前缀尾节点；规则名映射到规则尾节点；`to` 映射到规则首节点）→ 结果 sink 边。节点/边限制沿用图 IR（128/512），超出按 `dag` 拒绝。
- 状态：单任务使用 `execution.state.topic` 本体（不是派生的 `-r<i>`）；图运行时把每个节点状态隔离在 `{state_scope}/dag/{node_id}`（`state_scope` 默认任务名，与图任务一致）。因此**把无 `dag` 的多规则 flow 切换为 `dag`（或改动规则/边/结果）是状态布局变更**：旧 `-r<i>` 状态 topic 或旧节点命名空间不迁移/不清空，新布局从空状态开始。
- 执行：由行式图运行时执行（`spec.graph`）；`--engine auto` 对不满足列式子集的图整批回退行式（FlowSpec DAG 链含 `std.keyfield`，首版总是行式），`--engine columnar` 按名拒绝。未命中任何边的记录按 `on_no_match` 处理（默认 drop 并计数；`dead_letter` 写入 `dead_letter.topic`）。仍至少一次、跨分支/多 sink 不原子；`spec.graph` 的语义声明与边界（`general_dag=supported`、`dag_atomicity=unsupported`）不变。
- **不支持**：`dag` + `result_bus`（一条 DAG 任务多个结果只有一个投影任务，首版不做）、`dag` + `steps`、DAG 分区 lane/`partitions`、跨 stage 分布、FlowSpec DSL 的浏览器渲染/编译（编译产物 `spec.graph` 文档可由编辑器 load-spec 只读渲染，见 README 339）、`on_no_match` 以外的图策略、非 primary 源的规则输入。`delivery.outbox` 可沿用（图任务支持 per-sink outbox）。
- 暴露：`flow plan` 打印 `dag` 摘要与逐节点/逐边行：`dag         routing=<all|first-match>; on_no_match=<drop|dead_letter>; nodes=N; edges=M`、`dag rule    <name>: <first_node>..<tail_node>`、`node        <id> [transform] <raw-json>`（或 `[transform] <id@ver> -> builtin (compiled into this binary)` + `              config=<json>`）、`node        <id> [sink] {"type":"topic","name":"..."}`、`edge        <from> -> <to>` 或 `edge        <from> -> <to> when <expr>`；`flow apply` 写入一个 graph 任务（flow record 的 `computes` 记录该任务）；`pipeline list/plan` 可见；`flow run` / `pipeline run --name` 执行。MCP `moonflux_flow_plan` 在 `data.tasks[i].dag` 返回 `{routing, on_no_match, nodes:[{id, kind:"transform"|"sink", transform|sink}], edges:[{from, to, when?}], rules:[{name, first_node, tail_node}]}`；`moonflux_flow_apply` 经同一 `flow_plan_info` 校验（catalog/算子能力/边 `when`/DAG 图校验）后保存一个 graph 任务，summary 报 `compute_tasks` 等计数；保存后可 `flow run`/`pipeline run --name` 运行。

## 3. 拒绝清单（按名，路径）

- 算子规则：未知 kind、`operator` 缺 `@version`/非字符串、非对象 `config`、`config` 重复声明 `time_field`/`time_format`/`key_ttl_ms`、未知算子、非键控算子、无 `state.ttl` 能力、`key_ttl` 非法、`emits` 缺失/未知 schema、结果 schema 不匹配、结果 key 不在 schema、源缺/多 key 或 key 非字符串、未知规则字段。
- DAG：`steps`+`dag`、`dag` 非对象/未知键、`routing`/`on_no_match` 非法、`on_no_match=dead_letter` 缺 `dead_letter.topic`、`edges` 缺失/为空/非数组、边字段未知/缺/类型错、`from` 未知、`to` 未知、自环、重复边、规则无入边、环、规则 `input` 不一致、`result_bus`+`dag`、节点/边超限、非法边 `when`（宿主 mbel 校验）、结果引用/规则未引用等（沿用现有）。

实现路径（2027-01-02）：结构/引用/图校验在 `core/flow`（`compile_flow_tasks`/`compile_flow_dag_task`，错误以 `FlowIssue{path,code,message}` 报出）；catalog/算子能力与边 `when` 的 mbel 校验在宿主（`apps/moonflux/flow.mbt`、`mcp_host_flow.mbt`、`operator_catalog.mbt`）；运行时与状态命名空间复用既有 `spec.graph` 行式图运行时，没有第二套执行器。

## 4. 验证

- 新增 `scripts/e2e-p227-flow-dag-operator.sh` **6 腿**（all pass）：E2 operator 规则 plan/apply/run 与 `key_ttl` 回收、能力/配置拒绝清单、`state.ttl` 查询（腿 2 另断言 operator 规则保持既有 `result_bus`/`notify` 形状：plan 显示 `result-event` + `projection`、apply 存 `[builtin, builtin, result-event]`）；DAG 分支/边条件/合流/规则串联/结果 sink、`on_no_match` drop/dead_letter 与 no-match 信封、单任务图、状态命名空间、plan 逐节点/逐边输出（腿 3 另含共享前缀 `transforms` mbel-record + 规则级 `when` 的 DAG：前缀在分支前只跑一次、`when` 在规则链内 `r0-when` 而非前缀；且含由既有规则 kind 组成的 DAG：两个 `consecutive` 规则同任务、`first-match` 边路由 `payload.value > 10`→hi / `<= 10`→lo，输出正常 `moonflux.alert.v1` FIRING 记录（`b` HI、`a` LO）——DAG 同时支持 `operator` 与四种子规则，所有规则经同一 per-rule 编译器）；MCP flow plan/apply 的 `tasks[i].dag` 节点/边/规则、confirm/stale、apply 与 CLI 等价并可运行、坏边按 CLI 措辞拒绝；旧 FlowSpec 回归。
- 单测：`core/flow_test` **41/41**（新增 7 条，原 34）、`apps/moonflux` 白盒 **141/141**、`apps/operator-logic` 白盒 **12/12**；四项既有规则与 `e2e-p227` 之外的门禁回归（p73/p74/p88/p189/p207、p194–p198、p202、p214–p226）通过。
- `scripts/gates.sh fast` **19/19**（native 705/705、wasm-gc 487/487、js 14/14）；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。
- 编辑器对**编译产物 PipelineSpec graph 文档**的只读渲染由 `e2e-p228-editor-graph-render.sh` **3 passes** 覆盖（README 339：load-spec、render-only、ABI 6）；**FlowSpec DSL 的浏览器渲染/编译未做**（浏览器不编译 FlowSpec；DAG 任务的 graph 文档可加载渲染）。

## 5. 边界与仍未做

- 仍至少一次；跨分支/多 sink/跨 lane 不原子（默认 `dag_atomicity=unsupported`；**C5a 的 opt-in 事务图闭包仅适用于手写 `spec.graph` + `delivery.transactional: true`，FlowSpec `dag` 不表达该字段、不随之获得原子性**），`dag` 不改变这一点。
- 不做：`dag` + `result_bus`、`dag` + `steps`、FlowSpec DAG 的分区 lane（无 `partitions`/`partition_by` 字段）、DAG 跨 stage 分布、FlowSpec DSL 浏览器渲染/编译（PipelineSpec graph 文档的编辑器只读渲染见 README 339；无图编辑/布局引擎）、`on_no_match` 以外的图策略、非主源规则输入、任意 wasm 路径/模块文件、非 catalog 算子、非键控或无 `state.ttl` 能力的算子、四种子规则改道通用 operator 路径。
- 无 `dag` 的多规则 flow 保持任务级接力（`<flow-id>-r<i>`、派生 `-r<i>` 状态/DLQ topic）；只有显式 `dag` 才是单任务图。
- 不声明性能数字；`std.keyfield` 让 FlowSpec DAG 首版总是走行式（`--engine auto` 回退行式）。
- 版本仍是 0.1.9；本项尚未 bump/发版。
