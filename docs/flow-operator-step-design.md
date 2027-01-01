# E2 设计稿：FlowSpec 通用 operator step/规则与 TTL 暴露

> **状态**：设计草案（2027-01-02，未实现；决策 319 已立项 E2）。配套：[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md) E2、[`flow-spec.md`](flow-spec.md)、[`operator-abi-v3-state.md`](operator-abi-v3-state.md)。
>
> **目标**：让 FlowSpec 能引用 catalog 里的有状态算子（`dedupe`/`counter`/`timeseries`/`analytic` 等），再把它们的 TTL 暴露到 FlowSpec；不改变现有四种规则的行为。

## 1. 问题与现状

- FlowSpec 是规则 DSL，`rules.<r>.kind` 只有 `consecutive`/`aggregate`/`absent`/`sequence`；`transforms` 只允许 `mbel-record`/`join`。四种已有规则的 `key_ttl` 都已暴露。
- `dedupe`/`counter`/`timeseries`/`analytic` 是 PipelineSpec 的 catalog 有状态算子（builtin/wasm 两种运行时），**不是 FlowSpec 规则**，故它们的 TTL 只能写在 PipelineSpec 的 transform config 里。
- 只给四个算子硬加四个 TTL 字段不成立：FlowSpec 没有把任意算子放进规则的路径；需要先设计通用 operator step/规则（决策 319 选 B）。

## 2. 推荐形状（待定稿）

在 `rules` 增加通用规则 `kind:"operator"`：

```json
"rules": {
  "counted": {
    "kind": "operator",
    "input": "samples",
    "operator": "std.counter@1.0.0",
    "config": {"late": "drop"},
    "key_ttl": "5m",
    "emits": {"schema": "Counted"},
    "when": "payload.value > 0"
  }
}
```

编译结果：`std.keyfield@1.0.0`（由源 `key` 得到）→ catalog 解析出的 `std.counter@1.0.0`；`key_ttl` 编译成算子的 `key_ttl_ms`，源 `eventTime`/`timeFormat` 注入 `time_field`/`time_format`。`when` 仍编译为规则前 filter；`emits.schema` 与结果 schema/store 沿用现有 FlowSpec 形状。`std.keyconst`/`std.keyfield` 等无状态算子是否允许在 operator 规则中使用，B1/E2 定稿时明确（至少首个切片只支持键控有状态算子）。

## 3. 关键设计点

### 3.1 算子与 key / time 的映射

- 源 `key` 必须存在且为单个字段，才能为键控算子编译 `std.keyfield`；没有 key 或多字段 key 时按名拒绝（不猜）。
- `config` 由用户提供；FlowSpec 只校验它是对象/未知顶层字段由算子 init 拒绝。`time_field`/`time_format` 从源注入；`config` 不得同时提供冲突值（重复定义按名拒绝）。
- `key_ttl` 是规则级字段（与四种现有规则一致）；需要源有 `eventTime`/`timeFormat`，否则 plan 拒绝。算子必须声明 TTL 能力；无能力的算子带 `key_ttl` 时按名拒绝。
- 结果：`emits.schema` 必填，`results.<r>` 的 schema/store 沿用现有 FlowSpec；算子输出字段由 schema 声明，运行时仍由算子实际输出。schema 校验的首期范围（只做结构检查，还是校验算子输出列）在 E2 定稿时写清。

### 3.2 信任边界与校验

- 只接受 **catalog 中的算子 id@version**，不接受任意 wasm 路径/模块文件；未知 id 在 plan 拒绝。
- 算子资产仍是可信资产：builtin 的信任级、wasm 的沙箱/fuel/超时规则沿用 `@spec.parse_spec` 与 catalog 解析；FlowSpec 不包装/改写算子的 config 语义。
- 配置校验分两层：FlowSpec 校验结构（operator 是否在 catalog、config 是对象、`emits.schema`/`input`/`when` 形状、key/eventTime 是否可映射、TTL 能力是否声明）；算子 init/运行期仍是 config 合法性的权威（未知键/非法值 fail-closed，零输出）。
- `key_ttl` 与算子自身 config 的优先级必须唯一：本稿建议 FlowSpec 生成 `time_field`/`time_format`/`key_ttl_ms` 并禁止 config 重复声明，报错点名两个位置；不让“同一 TTL 两种写法”产生歧义。
- 结果 schema 与 `result_bus`/notify 的关系沿用现有规则；不新增第二套结果存储。

### 3.3 能力声明

- 当前 manifest 只有 `state.keyed`/`encodingVersion`；没有 TTL 能力声明。E2 需要可查询的“支持哪些 TTL”的事实（建议在 manifest/catalog 增加 additive 的 `state.ttl` 或 `capabilities` 字段，具体形状与 E3 的第三方 TTL 契约一起定），否则 FlowSpec 无法在 plan 期拒绝“给不支持 TTL 的算子写 `key_ttl`”。
- 首批支持：`std.dedupe`、`std.counter`、`std.timeseries`、`std.analytic`（它们已有 `key_ttl_ms`）；`std.timeout`/`std.sequence`/`std.threshold-run`/`std.aggregate` 已由现有四种规则覆盖，是否也能以 operator 规则出现，由 E2 范围决定。

## 4. 可选方案对比

| 方案 | 内容 | 好处 | 代价 |
| :--- | :--- | :--- | :--- |
| **A `kind:"operator"` 规则（推荐）** | 通用规则 → catalog 算子；规则级 `key_ttl`/`when`/`emits`；源 key/time 自动映射 | 统一扩展面；四算子 TTL 自然可达；与现有规则模型一致 | 需定义 key/time/schema/信任边界；结果 schema 校验要定 |
| B `transforms` 中的 `operator` 步骤 | 只把算子放在规则前变换 | 复用 transform 列表 | 不能直接产出结果/TTL 规则语义；仍要另做规则结果 |
| C 四个专门规则 kind | 每个算子一个 `kind` | 对作者直观 | 规则种类膨胀，后续新算子重复；违背“通用 operator step” |
| D 只在 PipelineSpec 用 | 不做 FlowSpec 扩展 | 最省 | 不满足决策 319 的 B；DSL 割裂 |

**推荐 A**：先定通用 operator 规则的最小合法集合，不扩大到任意表达式/任意插件。与 DAG 的 FlowSpec 接入一起设计算子系统/节点模型，避免以后拆两次。

## 5. 门禁计划（E2）

1. 四种算子各一条 FlowSpec operator 规则 + `key_ttl`，plan/apply/run 到过期（或复用 E2E 的 tombstone 断言）；状态主题与结果 topic 正确。
2. 非 catalog 算子/任意 wasm 路径/缺 `emits.schema`/缺源 key/缺 eventTime/TTL 能力缺失/非对象 config 在 plan/apply 按名拒绝；非法算子 config 在 init fail-closed、零输出。
3. `when` 过滤先于算子；结果 key/store/schema 与现有 FlowSpec 一致；`result_bus`/notify（若纳入）不回归。
4. 既有四种规则（含 `key_ttl`）逐字节回归；FlowSpec 未知字段拒绝不倒退。
5. 能力声明在 catalog/plan 期可查；清单生成器/探针检查（与 E3 协同）。
6. 文档/feature-matrix/flow-spec 同步。

## 6. 未决问题（E2 开工前）

1. 规则名与字段：`kind:"operator"`、`operator`、`config`、`key_ttl`、`emits` 是否定稿；是否允许 `notify`/`delivery` 等既有规则字段。
2. 只支持键控算子还是所有 catalog 算子；key 规则是否只接受单字段源 key。
3. TTL 能力声明放 manifest 哪个字段；与 E3 第三方 WASM TTL 契约如何共用。
4. 结果 schema 校验深度：只做结构 + 算子 init，还是要求输出列与 schema 一致；不一致时如何报错。
5. 是否让现有四种规则也改走通用 operator 路径（为统一，还是先保留专用快速路径）。
6. 与 DAG/B1 的 spec/节点模型如何对齐，避免未来重复造一套算子配置校验。

**结论**：E2 的价值不只是四个 TTL 字段，而是把 FlowSpec 的规则扩展面变成“catalog 算子 + 显式 key/time/config/schema 契约”；先做最小 operator 规则与四种 TTL 暴露，不扩到任意 wasm/插件。
