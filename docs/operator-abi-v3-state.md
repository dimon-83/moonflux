# 算子 ABI v3 设计稿：键控状态（以及窗口如何骑在它上面）

> **定位**：给 moonflux 补上九条缺口里的第 1 条（**服务内持久键控状态**）与第 2 条（**窗口与水位**）的设计。**规约依据**：AGENTS.md §5（内核红线：零 IO、确定性）、§8.1（算子沙箱纪律：ABI 加法、guest 无导入、双预算、fail-closed）、§7（对标规则）。**边界声明**：本文是**设计稿**——按 P26 的惯例（"先改稿再改码"），先定稿再实现；文中每一条"必须"都要在实现时变成门禁腿，做不到的就改设计而不是放宽门禁。
>
> **日期**：2026-10-11 · 状态：**§5 与 §6 腿 1–11 全部落地**。窗口以"键的形状"实现（`apps/operator-tumble`），腿 11 以"复制状态主题即可复现视图"落地。证据：[`scripts/e2e-p31-state.sh`](../scripts/e2e-p31-state.sh)（8 腿）+ `core/spec` / `core/operator` / SDK / `adapters/wasmtime-native` 的单测

## 0. 一句话

**状态不是服务里的一个新对象，而是一条压实过的键控主题；算子通过 ABI v3 把"这批记录的当前状态"当数据收下、把"新状态"当数据交回。** guest 依旧没有导入——状态是数据进出，不是 API 调用。窗口不需要宿主特性：它是"键 = `key@窗口起点`"的普通状态用法，加上一条由**事件时间**推进的水位规则。

## 1. 为什么不是 SDF 的 state 对象

| 维度 | SDF | 本设计 |
| :--- | :--- | :--- |
| 状态的持久化 | 服务内的 state store（arrow-row/scalar 两种 API），由平台管理 | **压实过的键控主题**——复用既有日志、复制、压实、floor |
| 恢复 | 平台从 store 恢复 | **重放状态主题**（上界 = 键数，不是记录数） |
| 复制 | 平台复制状态 | **既有分区复制**，一行代码都不用改 |
| 跨服务读 | `states.X.from` | 消费那条状态主题（今天就能做）；宿主侧 `lookup` 变换是后续候选 |
| 谁拥有"最新值" | state store | **压实**：每键最新，偏移不变（决策 38） |

这不是"用另一种写法做同一件事"：SDF 的状态对象是**平台的第二份持久真相**；本设计坚持**日志是唯一持久真相**（README 决策 31 的直系推论）。代价写在 §7，不藏。

## 2. 语义

1. **键来自记录的 key**。状态更新以记录的 `key` 为键；**空 key 拒绝**（结构化错误，指出记录偏移/位置）——不发明第二套键提取面（不抄 SDF 的签名嗅探）。
   *SDF 的 `partition.assign-key` 在本设计里对应什么*：**批算子可以给它输出的记录设置 key**（信封里的记录本来就带 key；今天的 `operator-flatmap` 选择继承源记录的 key，但换个算子就可以把它设成每个 token）。因此"先分词再按键计数"这类数据流 = `flat-map（设置 key）→ 状态算子`，不需要 `state.key` 这种第二套提取面。这条要在实现时用一个"设置 key 的算子"钉住（否则示例会显得只能吃预先打好键的输入）。
2. **状态主题是该 spec 声明的一条普通主题**（spec 的 `state.topic`），节点的压实策略对它生效；`state.topic` 与数据主题**必须不同**（同名即拒绝：源与状态的环）。
3. **状态值是不透明字节**，与记录值同口径。宿主不解释它；空值 = 删除该键（一条"墓碑"记录，压实后仍保留最新即墓碑）。**同一批内同键多条更新按序应用、后写胜**（宿主按顺序写入；算子通常应当自行去重到每键一条，否则就是写放大——`operator-counter` 就是这么做的）。
4. **每个批是一次事务**：批内所有记录的状态读来自**批开始时的视图**（批内不互相看见），批结束时一次性写回状态主题。这样"同一批的顺序"不影响结果，重放可复现。
5. **确定性**：状态转移只依赖（输入记录、批开始时的旧状态）。旧状态由状态主题的重放决定 ⇒ 同输入同输出（内核红线的直接推论）。
6. **失败 fail-closed**：算子返回失败 ⇒ **记录不落 sink、状态不写回**（半批不落地的既有纪律扩展到状态）。

## 3. 线格式（加法段，不升 v1/v2）

沿用"帧里的可选段"纪律（P18/P22 的先例：段缺失 = 空表，不升版本）：

```
输入信封 v3 = [记录批 v1][状态段]
状态段     = uleb 条数 + 每条 (key_len, key, value_len, value)
输出信封 v3 = [记录批 v1][状态段]        // 宿主只在该模块声明 v3 成对导出时读写
```

导出（**可选且成对**，与 v2 同一条纪律）：

```
mf_op_state_abi_version() -> Int          // 1
mf_op_state_apply(input_ptr) -> ptr       // 走 v1 的 alloc/output_len/last_status/last_error
```

- 只出一个 = 模块损坏（构建门禁拒绝）；一个不出 = v1/v2 模块照旧。
- `mf_op_process` 与 `mf_op_state_apply` **互斥**：宿主按导出选择调用，spec 的同一节点不会既要求状态又走无状态路径。
- 预算：状态段计入既有的批预算（`MAX_BATCH_BYTES` 的派生），**不新增第二个数字**（决策 39）。视图有上限（§5）。

## 4. 宿主侧（apps，不进 core）

| 组件 | 职责 | 不进 core 的理由 |
| :--- | :--- | :--- |
| **状态视图** | 启动时从状态主题的 floor 起重放，构建 `键 → 最新值`；批处理后按新状态增量更新 | 需要日志 IO |
| **写回** | 每批把变更写为键控记录追加到状态主题（`key = k`） | 需要日志写入 |
| **厚度控制** | 视图条目上限（默认 100k 键，`MOONFLUX_STATE_KEYS` 可调）；超限**结构化拒绝**并指出上限，绝不静默淘汰 | 策略属于宿主 |

- 视图是**缓存**，主题是**真相**：任何不一致都以主题重放为准（P16 的"打开一次、句柄归缓存"同源纪律）。
- 状态主题的 retention 由应用给定；`cluster compact` / 后台压实对它同样生效（P28）——"每键最新"因此天然是状态的物化形态。
- 视图重建是 O(状态主题可读记录数)：这是 **floor 的意义**——压得越紧，重启越快。
- **每算子命名空间（决策 170，已实现；显式共享见决策 184）**：逻辑上 guest 仍以记录 key（或窗口键）读写状态；物理状态主题里的键默认是 `__moonflux_op__/<pipeline>/<node-index>/<guest-key>`。宿主在读入、写回与显式 watermark 三处加/剥前缀，因此共享同一状态主题的多个有状态节点默认不再共享键空间，watermark 也只把本节点命名空间的状态交给本节点。spec 可选 `state.scope` 替换 `<pipeline>` 这一段；**显式共享**要求同状态主题、同 scope、同 stateful 节点索引三者一致（不写 scope 时默认按 pipeline 名隔离）。共享只共享键空间，不提供并发写协调；状态主题仍遵守**一个写入者/分区**的前提（P16），典型形状是一个写入者 + 只读观察者。保留键（`__moonflux_host__/`、`__moonflux_progress__`、`__moonflux_op__/`）与空键在加前缀前拒绝。迁移边界：既有未前缀状态行不自动读取，重排 stateful 节点会改变节点索引（需迁移或换状态主题）。

## 5. 窗口：不是宿主特性，是库用法

- **窗口键 = `<key>@<窗口起点>`**（窗口长度由用户声明，单位毫秒，按事件时间切分）。
- **水位 = 已见最大事件时间**（`max(record.timestamp)`，单调不回退）——它是**输入的函数**，因此确定。
- **闭合规则**：当某条记录把水位推过某窗口末端时，该窗口可输出；输出记录的 timestamp = 窗口末端（决定论意义上最自然的取值）。
- **没有 idle 触发器**：没有新记录就没有水位推进，也就没有闭合——这与参考系统自己的文档边界一致（`word-counter` 的 README 把"没有静默触发器"写成已知缺口），也是"无宿主时钟"下的唯一自洽选择。
- **迟到记录**（已实现口径，`std.aggregate` 与 `std.threshold-run`）：默认 `reject`——迟到记录使整批返回结构化错误（按名拒绝、fail-closed，不静默）；`drop` 丢弃该行并累计每键计数（`std.aggregate` 输出窗口带 `late_dropped`，`std.threshold-run` 状态带 `dropped`）。`std.topwords` 仍只有 `reject`（其状态文本不带计数，留作后续）。
- SDK 提供 `@sdk.tumbling_session(len_ms)` 之类的薄助手（纯计算：算桶、维护水位、决定何时发射），宿主对此一无所知。

## 6. 门禁形态（每条都必须可证伪）

| # | 断言 | 形态 |
| :--- | :--- | :--- |
| 1 | 状态跨进程重启存活 | 跑一批 → 杀进程 → 重启 → 读状态主题重放 → 同一批再跑，输出与状态逐字节一致 |
| 2 | 状态主题被压实后最新值不变 | 多版本写同一键 → `cluster compact` → 视图重建后值不变、幸存偏移不变 |
| 3 | 确定性 | 同输入跑两遍（各自全新 data dir）→ 状态主题与 sink 输出逐字节一致 |
| 4 | 空 key 拒绝 | 无 key 记录进状态算子 → 结构化错误含键缺失原因，且**状态未写回** |
| 5 | 视图上限 | 超过上限时结构化拒绝（含上限值），不静默淘汰 |
| 6 | fail-closed | 算子失败 ⇒ 记录不落 sink 且状态主题无新记录 |
| 7 | v3 成对 | 只导出 `mf_op_state_apply` 的模块被构建门禁/探针拒绝 |
| 8 | v1/v2 不受影响 | 既有 `crosscheck-operators.sh` 与 ABI 探针全绿（回归） |
| 9 | 窗口闭合 | 事件时间推进跨过窗口末端 ⇒ 恰好一次输出该窗口；无新记录 ⇒ 不输出（idle 边界） |
| 10 | 迟到策略 | 默认 `reject` 按名拒绝整批；`drop` 时跳过该行、计数写入状态并在输出中报告（`e2e-p92-late-drop.sh`） |
| 11 | 状态与复制的交互 | 两副本各自重放状态主题得到逐字节一致的视图 |

## 7. 代价与边界（写清楚，不藏）

- **写放大**：每次状态变更一条记录（这是"日志即真相"的账单）。压实把它收敛到每键一条。
- **视图是 O(键数) 内存**：上限与拒绝语义是显式的；超过就该换设计（分片/外部存储），而不是让宿主偷偷淘汰。
- **批内不可见**：同一批里的两条记录看不到彼此的状态更新（§2.4）。要顺序语义就把批拆小（或将来引入"逐条状态算子"，那是显式提案）。
- **没有跨服务状态对象**：跨服务读 = 消费状态主题（今天可做）。宿主侧 `lookup` 变换（按记录键查状态视图并合并）是后续候选，**不在本设计内**。
- **没有 SQL**：查询是消费方的事（`sdf-gap-closure-plan.md` §5 的判定不变）。窗口也不引入查询语言。
- **与 SDF 的等价性**：能力等价（键控状态 + 窗口），**架构不等价**（日志是真相 vs 平台第二份真相）。文档与案例 README 都必须这么说。

## 8. 落地顺序（实现阶段）

1. ~~信封段 + SDK 读取器/写入器 + 探针的 v3 成对检查（**不接线**，先有形状与门禁）~~ **已完成（2026-10-10）**：`core/operator` 的 `StateEntry` 与 v3 信封（uleb 前缀 + v1 帧到尾）、SDK 的 `GuestStatefulOperator`/`run_stateful`、探针的 v3 成对规则、C 头；测试 13 + 10 条全绿。**v1/v2 未动**（回归全绿）。
2. 宿主视图与写回 + `spec.state` 解析 + 一个最小状态算子（`apps/operator-counter`）+ 门禁腿 1–8。**进行中**：适配器 v3 调用链路（C 垫片 + FFI + `has_state`/`process_state`）与 `operator-counter` 已完成，并由 `adapters/wasmtime-native` 的真 wasmtime 测试证明"状态接力"（第一次调用产出 `{a:2}`，宿主回喂后第二次得 3）与两条拒绝（无键记录、`mf_op_process` 对状态算子按名拒绝）；**宿主视图与 `spec.state` 待做**。
3. 窗口助手 + 迟到策略 + 门禁腿 9–10。
4. 复制交互（腿 11）与文档/案例：`update-state`、`word-counter`、`word-probe`、`helsinki-transit`、`unreal-engine-analytics`、`bank-processing`、`car-processing`/`ny-transit`（SQL 部分如实排除）。

## 9. 可选 watermark / end-of-input 能力（阶段 5，决策 165）

- guest 可额外导出 `mf_op_watermark_abi_version`（SDK `watermark_abi_version`，当前版本 1）；缺失 = 不支持，是事实不是错误。wasmtime 宿主探测后把结果放入 `OperatorInstance.has_watermark`。
- 控制记录仍走现有 state ABI：host 在正常记录之后，用保留 key `__moonflux_host__/watermark` 发送 `{"watermark":<epoch_ms>}` 或 `{"finish":true}`；只有 `has_watermark` 的 guest 会收到。用户数据使用保留 key 会被 `apply_nodes` 拒绝。
- `std.aggregate` 对水位关闭固定窗口（end <= wm）、session（min(last+gap,start+max) <= wm）、sliding 淘汰水位之外的行；finish 关闭全部未关闭的时间窗口。count 仍按行数语义，finish 不产出 partial。
- PipelineSpec `watermark:{idle_ms?,eof_flush?}` 由宿主决定何时发水位：`eof_flush:true` 在有限输入结束时发 finish（默认关闭）；`idle_ms` 在宿主空闲计时后发当前墙钟 watermark。core/算子不读时钟。
- 边界：idle 水位依赖宿主墙钟与事件时间同一时钟，重放确定性需录制水位；FlowSpec 已暴露顶层 `watermark`（决策 293）；忙流没有事件时间水位的问题由 A0 的 opt-in `watermark.event_time` 解决（决策 321，已实现；见 [`event-time-watermark-design.md`](event-time-watermark-design.md)）。

### 9.1 事件时间 key TTL 能力声明（`state.ttl`，E2）

事件时间 key TTL 是 8 个键控算子的共同契约：`std.aggregate`、`std.analytic`、`std.counter`、`std.dedupe`、`std.sequence`、`std.threshold-run`、`std.timeout`、`std.timeseries`。语义是 watermark 驱动——当宿主水位满足 `last_ts + key_ttl_ms <= wm` 时，算子为该 key 写一条**空值 tombstone** 删除状态（之后同一 key 可重新开始）；`finish` 不回收；不读时钟，也不引入墙钟 TTL。

- **能力落在清单与 catalog**：`operator.json` 的 `state` 形状为 `{keyed, encodingVersion, ttl?}`。`state.ttl: true` 表示算子实现上述 `key_ttl_ms` 契约；无状态算子不得声明；不支持 TTL 的键控算子省略（或 `false`）。`tools/gen_operator_catalog.py` 的 `TTL_CAPABLE` 表列出上述 8 个 id，是"谁支持 TTL"的唯一真相：键控清单的 `state.ttl` 必须为 `true` 当且仅当 id 在表中，`--check`/重新生成在二者不一致时失败。生成物 `apps/moonflux/operator_catalog.mbt` 原样携带 `state.ttl`。
- **可查询**：`moonflux operator describe --operator <id>[@version]` 在 catalog 解析路径（内置与 wasm）打印 `state       keyed=<true|false>; encodingVersion=<n>; ttl=<supported|unsupported>`；`--file` 不打印状态行。MCP `moonflux_operator_describe` 的 `state` 对象直接带 `ttl`（TTL 算子为 `true`）。FlowSpec 在 plan 期据此拒绝给不支持 TTL 的算子写 `key_ttl`。清单字段与查询示例见 [`operator-authoring-guide.md`](operator-authoring-guide.md) §10。
- **`key_ttl_ms: 0` = 关闭**：所有 TTL 算子以 `0` 表示不启用（正值启用）。`std.dedupe`/`std.counter` 的空配置与 `{"time_field":"ts","key_ttl_ms":0}` 等价：保持历史状态编码（dedupe 为值 `"1"`、counter 为十进制计数），并忽略 watermark 控制记录；FlowSpec operator 规则总是注入 `time_field`/`time_format`/`key_ttl_ms`（无 `key_ttl` 时为 `0`），因此二者必须接受 0。配置非空时 `time_field` 必须非空、`key_ttl_ms` 为 `0` 或 `1..2^53-1`；正值行为与错误不变。dedupe/counter 的"历史编码 → TTL JSON"过渡计入 `encodingVersion: 2`；其它 TTL 算子的状态代次见各自 manifest 与 `STATE_ENCODING_VERSION`。`state.ttl` 只是能力声明：不新增状态代次，也不改变关闭 TTL 时的历史编码。
- **门禁**：`scripts/e2e-p210-state-encoding-contract.sh` 跑生成器 `--check` 并核对 catalog 的 `encodingVersion` 与 `ttl`；TTL 行为由 `e2e-p194`–`e2e-p198`/`e2e-p202` 与各算子白盒测试钉住；白盒 `apps/operator-logic` 另含 dedupe/counter 的 `key_ttl_ms: 0` 关闭语义用例。

## 维护规则

- 实现期间任何一条"必须"做不到，**改设计并在此留痕**，不得放宽门禁。
- 落地后把本文状态改为"已实现（日期 + 门禁脚本）"，并把 §6 的每条腿映射到具体脚本行；`compatibility-matrix.md` 与 `feature-matrix.md` 同步。
