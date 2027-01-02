# E2 设计稿：FlowSpec 通用 operator step/规则与 TTL 暴露

> **状态**：已实现（2027-01-02；决策 319 立项 E2；README 决策 338 落地记录；契约定稿见 [`flow-dag-design.md`](flow-dag-design.md) §1/§3）。配套：[`rules-roadmap-ii-plan.md`](rules-roadmap-ii-plan.md) E2、[`flow-spec.md`](flow-spec.md) §2.8、[`operator-abi-v3-state.md`](operator-abi-v3-state.md)、[`operator-authoring-guide.md`](operator-authoring-guide.md)。
>
> **目标**：让 FlowSpec 能引用 catalog 里的有状态算子（`dedupe`/`counter`/`timeseries`/`analytic` 等），再把它们的 TTL 暴露到 FlowSpec；不改变现有四种规则的行为。
>
> **落地结果**：`kind:"operator"` 规则只接受 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的 8 个算子（`std.aggregate`/`std.analytic`/`std.counter`/`std.dedupe`/`std.sequence`/`std.threshold-run`/`std.timeout`/`std.timeseries`）；manifest `state` 增加加法字段 `ttl`，`operator describe --operator` 打印 `state       keyed=<true|false>; encodingVersion=<n>; ttl=<supported|unsupported>`，MCP `moonflux_operator_describe` 的 `state` 携带 `ttl`；`std.dedupe`/`std.counter` 的 `key_ttl_ms:0` 表示 TTL 关闭并沿用历史状态编码。E2 与 W3 FlowSpec DAG 一起交付（`e2e-p227-flow-dag-operator.sh` **6 腿**，all pass；`core/flow_test` 41/41、`apps/moonflux` 白盒 141/141、`apps/operator-logic` 白盒 12/12；`gates.sh fast` 19/19：native 705/705、wasm-gc 487/487、js 14/14）；旧 FlowSpec 逐字节不变。

## 1. 问题与现状

- FlowSpec 是规则 DSL，`rules.<r>.kind` 只有 `consecutive`/`aggregate`/`absent`/`sequence`；`transforms` 只允许 `mbel-record`/`join`。四种已有规则的 `key_ttl` 都已暴露。
- `dedupe`/`counter`/`timeseries`/`analytic` 是 PipelineSpec 的 catalog 有状态算子（builtin/wasm 两种运行时），**不是 FlowSpec 规则**，故它们的 TTL 只能写在 PipelineSpec 的 transform config 里。
- 只给四个算子硬加四个 TTL 字段不成立：FlowSpec 没有把任意算子放进规则的路径；需要先设计通用 operator step/规则（决策 319 选 B）。

## 2. 定稿形状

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

编译结果：`std.keyfield@1.0.0`（由源 `key` 得到）→ catalog 解析出的 `std.counter@1.0.0`；`key_ttl` 编译成算子的 `key_ttl_ms`，源 `eventTime`/`timeFormat` 注入 `time_field`/`time_format`。`when` 仍编译为规则前 filter；`emits.schema` 与结果 schema/store 沿用现有 FlowSpec 形状。**定稿**：只支持 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的键控有状态算子（首版 8 个，见 §3.3）；`std.keyconst`/`std.keyfield` 等无状态算子不进入 operator 规则；`notify` 允许并与现有规则同义。字段与拒绝清单见 [`flow-dag-design.md`](flow-dag-design.md) §1/§3。

## 3. 关键设计点

### 3.1 算子与 key / time 的映射

- 源 `key` 必须存在且为单个字段，才能为键控算子编译 `std.keyfield`；没有 key 或多字段 key 时按名拒绝（不猜）。
- `config` 由用户提供；FlowSpec 只校验它是 JSON 对象，其余键语义属于算子（未知键/非法值由算子 init/运行期 fail-closed）。`time_field`/`time_format`/`key_ttl_ms` 由 FlowSpec 注入；`config` 不得同时声明这三个键（按 `rules.<r>.config.<key>` 拒绝，避免同一 TTL 两种写法）。
- `key_ttl` 是规则级字段（与四种现有规则一致）；需要源有 `eventTime`/`timeFormat`，否则 plan 拒绝。算子必须声明 TTL 能力；无能力的算子带 `key_ttl` 时按名拒绝。
- 结果：`emits.schema` 必填，`results.<r>` 的 schema/store 沿用现有 FlowSpec；算子输出字段由 schema 声明，运行时仍由算子实际输出。**定稿**：FlowSpec 只做结构/引用校验（schema 已声明、结果 schema 与 `emits.schema` 一致、结果 key 是结果 schema 字段），不校验算子实际输出列（由算子契约决定）。

### 3.2 信任边界与校验

- 只接受 **catalog 中的算子 id@version**，不接受任意 wasm 路径/模块文件；未知 id 在 plan 拒绝。
- 算子资产仍是可信资产：builtin 的信任级、wasm 的沙箱/fuel/超时规则沿用 `@spec.parse_spec` 与 catalog 解析；FlowSpec 不包装/改写算子的 config 语义。
- 配置校验分两层：FlowSpec 校验结构（`operator` 形状 `id@version`、`config` 是对象、`emits.schema`/`input`/`when` 形状、源 key/eventTime 是否可映射）；宿主按 catalog 校验算子存在性、`state.keyed` 与 `state.ttl`；算子 init/运行期仍是 config 合法性的权威（未知键/非法值 fail-closed，零输出）；其中 builtin 算子的 config 在 `flow apply` 的 prepare_task 阶段就被编译校验并拒绝（如 `std.analytic` 缺 `columns` → `task <name>: transform rejected: builtin operator ...: columns is required`，不落盘、零输出），`flow plan` 只检查结构/catalog/TTL。
- `key_ttl` 与算子自身 config 的优先级必须唯一：本稿建议 FlowSpec 生成 `time_field`/`time_format`/`key_ttl_ms` 并禁止 config 重复声明，报错点名两个位置；不让“同一 TTL 两种写法”产生歧义。
- 结果 schema 与 `result_bus`/notify 的关系沿用现有规则；不新增第二套结果存储。

### 3.3 能力声明

- **定稿**：manifest `state` 增加加法字段 `ttl`（布尔，缺省 false）；`tools/gen_operator_catalog.py` 用 `TTL_CAPABLE` 表钉住声明支持 `key_ttl_ms` 的算子并与 `state.encodingVersion` 同法校验，生成 catalog 携带 `state.ttl`。`operator describe --operator <id>[@version]` 打印 `state       keyed=<true|false>; encodingVersion=<n>; ttl=<supported|unsupported>`；MCP `moonflux_operator_describe` 的 `state` 对象携带 `ttl`。`ttl` 是声明，不改变算子行为；无能力算子配 TTL 仍由算子 init 拒绝。E3 的第三方 WASM TTL 契约仍另立（本次只落 catalog/manifest 侧能力声明）。
- **首批支持（全部 8 个键控有状态算子）**：`std.aggregate`、`std.analytic`、`std.counter`、`std.dedupe`、`std.sequence`、`std.threshold-run`、`std.timeout`、`std.timeseries`（均 `state.keyed=true` 且 `state.ttl=true`）。原四种规则仍走各自的专用编译路径，不改道 operator 规则；`std.timeout`/`std.sequence`/`std.threshold-run`/`std.aggregate` 因此既能经专用规则、也能经 `kind:"operator"` 使用（两者结果形状各自依规则/算子契约，不是同一份输出形状）。`std.dedupe`/`std.counter` 的 `key_ttl_ms:0` 表示 TTL 关闭并沿用历史状态编码。

## 4. 可选方案对比

| 方案 | 内容 | 好处 | 代价 |
| :--- | :--- | :--- | :--- |
| **A `kind:"operator"` 规则（推荐）** | 通用规则 → catalog 算子；规则级 `key_ttl`/`when`/`emits`；源 key/time 自动映射 | 统一扩展面；四算子 TTL 自然可达；与现有规则模型一致 | 需定义 key/time/schema/信任边界；结果 schema 校验要定 |
| B `transforms` 中的 `operator` 步骤 | 只把算子放在规则前变换 | 复用 transform 列表 | 不能直接产出结果/TTL 规则语义；仍要另做规则结果 |
| C 四个专门规则 kind | 每个算子一个 `kind` | 对作者直观 | 规则种类膨胀，后续新算子重复；违背“通用 operator step” |
| D 只在 PipelineSpec 用 | 不做 FlowSpec 扩展 | 最省 | 不满足决策 319 的 B；DSL 割裂 |

**定稿 A**：先定通用 operator 规则的最小合法集合，不扩大到任意表达式/任意插件。与 W3 FlowSpec DAG 一起落地，共用同一规则链节点模型（`when` → `std.keyfield` → 规则算子 → post）；DAG 里的规则链与线性 FlowSpec 的规则链由同一套编译产生。

## 5. 门禁（E2，已实现）

实际门禁以 `scripts/e2e-p227-flow-dag-operator.sh`（**6 腿**，all pass；E2 与 W3 FlowSpec DAG 共用）与 `tools/gen_operator_catalog.py --check` 为准；覆盖：FlowSpec operator 规则 + `key_ttl` 的 plan/apply/run 与状态/结果 topic；未知算子/非键控/无 `state.ttl`/非法 `operator`/非对象 `config`/重复注入键/`emits` 缺失或 schema 不匹配/源 key 缺失等按名拒绝；`when` 先于算子、结果 key/store/schema 与现有 FlowSpec 一致、`result_bus`/`notify` 不回归；既有四种规则（含 `key_ttl`）逐字节回归；`operator describe`/MCP 可查 `state.ttl`；`std.dedupe`/`std.counter` 的 `key_ttl_ms:0` 关闭 TTL 并沿用历史状态编码（`apps/operator-logic` 白盒）；文档/feature-matrix/flow-spec 同步。实际数字：`core/flow_test` 41/41、`apps/moonflux` 白盒 141/141、`apps/operator-logic` 白盒 12/12；`gates.sh fast` 19/19（native 705/705、wasm-gc 487/487、js 14/14）；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。

## 6. 未决问题（定稿结论）

1. **规则名与字段**：定稿 `kind:"operator"` + `operator`/`config`/`key_ttl`/`emits`/`when`/`notify`/`input`；未知字段 `unknown-field`；`delivery` 不是规则级字段（FlowSpec 顶层 `delivery.outbox` 沿用）。规则级 `key_ttl` 与算子 config 的冲突由"注入三个键并禁止 config 重复声明"消解。
2. **算子与 key 范围**：只支持 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的键控有状态算子（首版 8 个）；源 key 仍只接受单个字符串字段（既有约束），无 key 的源在源校验阶段拒绝；无状态/非键控/无 TTL 能力算子按名拒绝。
3. **TTL 能力声明**：放 manifest `state.ttl`（布尔，加法字段），生成器 `TTL_CAPABLE` 表钉住 8 个算子；catalog 与 `operator describe`/MCP `state` 暴露。E3 的第三方 WASM TTL 契约仍另立，本次不扩 ABI。
4. **schema 校验深度**：FlowSpec 只做结构/引用校验（schema 存在、结果 schema 与 `emits.schema` 一致、结果 key 在结果 schema 中）；算子输出列由算子契约决定，不在 FlowSpec 校验。
5. **既有四种规则**：保持专用编译路径与输出，不改走通用 operator；只共享 key/time/TTL 的注入约定与 `state.ttl` 能力声明。
6. **与 DAG/图的对齐**：与 W3 FlowSpec DAG 同期落地；DAG 把每条规则链（可选 `when` → `std.keyfield` → 规则算子 → 可选 post）编成图节点并映射到同一 `spec.graph` IR/行式图运行时，算子配置校验仍只有"FlowSpec 结构 + 宿主 catalog + 算子 init"这一套，没有第二套。

**结论**：E2 已把 FlowSpec 的规则扩展面变成“catalog 算子 + 显式 key/time/config/schema 契约”，并让 8 个键控算子的 TTL 经 `kind:"operator"` + `key_ttl` 在 FlowSpec 中可达；未扩到任意 wasm 路径/插件/非 catalog 算子。门禁/测试数字见 §5；`gates.sh fast` 19/19（native 705/705、wasm-gc 487/487、js 14/14）。
