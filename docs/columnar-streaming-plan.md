# 列式流式执行与旧链路提速方案（P4 规划）

> **定位**：把默认 `pipeline run`（P1 17-transform）从约 103ms 降到与 Python 同量级的几十毫秒（目标约 20–30ms，Python 原始 JSON→因子约 39.8ms），并给出六段旧 collect 链路的完整提速路线。**状态**：P4-1/P4-2/P4-3 已落地（决策 291/292/294/295；实测见 §9）；P4-4 固定开销优化为可选后续。分析基线为决策 289，实施记录按 §9 回填。
> **依据**：2027-01-01 在 Apple M5 Pro、macOS、release 构建（0.1.7，HEAD `afebdf3`）上的实测；用户复算产物在仓库外 `moonflux_recalc/bench_v0.1.7/`。

## 1. 目标与口径

- Python 对照（同机、同 1250 根日线、27 因子）：`compute_factors` 38.38ms（纯内存计算，不含解析/写盘）；原始 JSON→DataFrame→因子 39.75ms。
- 0.1.7 `pipeline batch` 已证明计算内核够快：同一 17-transform spec 冷启动 **15.95ms（默认 fsync）/12.12ms（--no-fsync）**，包含 raw 解析、计算与 1.17MB 写出，输出逐字节一致。
- 本轮要解决的是**默认 `pipeline run`** 仍走行式引擎的问题（中位 103.4ms；我们的 9 次 telemetry 中位 105.3ms，apply 84ms）；六段旧 collect 链路中位 271.2ms（我们的 5 次复测 239.6ms，受运行波动影响）。

## 2. 默认 `pipeline run`（P1）逐环节耗时

9 次 telemetry 的中位：**wall 105.3ms，apply 84ms，非 apply 约 15–21ms**；用户无 telemetry 复算 wall 103.4ms。节点中位如下（节点号按 spec 顺序）：

| 节点 | 类型 / 作用 | 实测 | 输入→输出 | 热点说明 |
|---:|---|---:|---|---|
| 0 | mbel-record：raw unnest + `key` + 7 字段 prelude | 4ms | 76KB→132.7KB | 逐行 mbel unnest/投影；列式 prelude 快路径约 1ms |
| 1,3,6,8,11 | 仅 `key:"\"002164\""` 的 mbel-record ×5 | **合计 5ms** | 字节大小不变 | 为了改 key，仍逐行 JSON parse→AST→VM→原字节拷贝；纯浪费 |
| 4,9,12,14 | mbel-record 标量 project（9/12/13/20 字段） | **合计 25ms** | 155→177KB、292→281KB、313→314KB、369→482KB | 每行重新 parse JSON、建 `@ast.Value`、逐字段 VM 求值、逐值 `to_json_string`、逐字段 `Json::string(name).stringify()` 后拼 JSON |
| 16 | mbel-record 最终 41 字段标量投影 | **23ms** | 1,294,529→1,170,651 bytes | 输入仅 1.29MB；解析+过滤仅约 5ms；41 个直接字段拷贝版仍要 20ms；真正复杂表达式只多约 2–3ms——**约 15ms 花在逐字段取值/JSON 文本转换/字段名转义/输出构造** |
| 2,5,7,10,13 | std.analytic / std.timeseries | **合计 12ms** | 155→…→369KB | 每条记录重新解码 JSON、维护较重的行态、再编码回 JSON bytes；列式内核中同类节点在总 transforms 3ms 内 |
| 15 | std.aggregate（count 窗口、43 聚合） | **15ms** | 481,861→1,294,529 bytes | 1250 行输入解析 + 43 聚合 × 1191 窗口 + 46 字段输出 JSON 序列化；batch 列式聚合节点约 2ms |
| — | 合计 apply | **84ms** | | |

**非 apply 固定开销（约 15–21ms，来自独立微基准）**

| 组成 | 实测 |
|---|---:|
| 进程启动 + CLI（`moonflux version`） | 2.97ms |
| 空 pipeline（极小文件输入，file sink） | 11.26ms |
| 空 pipeline（stdout sink） | 7.56ms |
| 1191 行/1.17MB 原样拷贝到 file sink | 19.20ms |
| 同上到 stdout sink | 14.86ms |
| file sink + 1.17MB 写入 + F_FULLFSYNC（相对 stdout 的差值） | 约 4.3ms |
| 有状态节点（counter + state topic）相对无状态 keyfield | +4.7ms（状态 topic 初始化/提交） |

结论：P1 的 103ms 中，**84ms 是行式逐节点计算/表示开销，约 15–21ms 是进程、状态与落盘固定开销**。`pipeline batch` 的数据计算只有约 4ms（prelude 1 + transforms 3），证明瓶颈不是 MoonBit native，而是行式引擎在节点间反复做“JSON 文本 → AST → VM → JSON 文本”。

## 3. 六段旧 collect 链路逐阶段耗时

同一 0.1.7 release，5 次中位（本机复测 wall 合计 239.6ms；用户 bench4 中位 271.2ms，差异来自运行波动/首跑冷态）：

| 阶段 | wall | apply | 非 apply | 节点耗时 | 输出 |
|---|---:|---:|---:|---|---:|
| parse | 17.6ms | 4ms | 13.6ms | [4] | 132,705 B |
| obv1（analytic lag） | 21.0ms | 3ms | 18.0ms | [1, 2] | 155,394 B |
| obv2（project + acc_sum） | 25.5ms | 7ms | 18.5ms | [1, 4, 2] | 194,646 B |
| ts1（EWMA ×3） | 21.5ms | 4ms | 17.5ms | [2, 2] | 291,778 B |
| ts2（project + DEA EWMA） | 29.1ms | 10ms | 19.1ms | [2, 6, 2] | 313,428 B |
| factors（collect 60 行 + 27 因子） | 124.9ms | 103ms | 21.9ms | [2, 6, 3, 9, 14, 68] | 1,170,651 B |
| **合计** | **239.6ms** | **131ms** | **108.6ms** | | |

**factors 阶段内部（apply 103ms）**

| 节点 | 作用 | 耗时 |
|---|---|---:|
| 0 | key | 2ms |
| 1 | prelude filter/project（`tp`） | 6ms |
| 2 | analytic lag（prev_close/prev_tp） | 3ms |
| 3 | derive（ret/tr/pf/nf） | 9ms |
| 4 | aggregate count 窗口（10 个 `collect` 60 元素数组 + 15 last_value + count） | 14ms |
| 5 | 最终 mbel（27 个因子，对 60 元素数组做 `mean/map/count/findIndex` 等） | **68ms** |

- aggregate 中间输出 **8,000,473 bytes**（1191 行 × 60 值数组），最终输出 1,170,651 bytes。
- 最终 mbel 的 68ms 主要花在解析约 8MB JSON、构建数组 `@ast.Value`、在 mbel VM 中做数组切片/高阶谓词、再序列化 1.17MB；这是旧 collect 写法的核心成本。
- **六段各自独立进程的结构性开销**：每段 13.6–21.9ms，合计 **108.6ms**。其中进程启动约 3ms/段（6×3≈18ms）、file sink fsync 约 4ms/段、pipeline 初始化/状态主题/中间文件读写占其余。**即使计算降到 0，六段独立进程也无法达到 40ms**；要做到几十毫秒必须合并阶段（单进程/Spec 合并）或改变拓扑，不能只优化算子。

## 4. 根因汇总

1. **节点间以 JSON 文本为唯一表示**：每个节点都做“解码 JSON → 构造 `@ast.Value` → 求值 → 拼 JSON bytes”，包括 5 个仅改 key 的节点。
2. **mbel-record 实现本身低效**：逐行逐字段 `Json::string(name).stringify()`（每次都重新转义字段名）、逐值 `to_json_string`（走通用 JSON 编码路径），即使只是直接拷贝字段也付出接近完整序列化成本；最终节点 23ms 中只有约 5ms 是解析、2–3ms 是真正的 27 个表达式。
3. **状态算子按行处理 JSON**：analytic/timeseries/aggregate 在行式路径里重复解码/编码、维护行态；列式内核只需数毫秒。
4. **collect + 数组表达式仍走旧路径**：8MB 中间 JSON + mbel 数组高阶谓词 → 68ms；列式引擎目前不支持 collect/数组表达式。
5. **固定开销**：默认 file sink 每批 fsync、状态主题初始化/提交、进程启动、pipeline 装配；单进程约 15–21ms，六进程约 109ms。这些是“几十毫秒”目标中的硬成本，只能减少或通过合并进程摊薄。
6. **旧 collect 规格不会自动升级**：P1 滚动标量/`pipeline batch` 只对改写后的配置生效。

## 5. 完整解决方案

总体方向：**一套列式计算内核，两个入口**——`pipeline batch` 继续作为显式离线入口；`pipeline run` 增加自动/显式的列式流式执行路径；行式引擎保留为语义权威与回退路径。同时把行式回退本身的高成本点修掉，并为旧 collect 规格提供数组表达式支持与阶段合并方案。

### 5.1 第一层：行式回退快速修复（低风险，先做）

1. **key-only mbel-record 快路径**：无 filter/project/unnest 且 key 表达式为字符串字面量时，直接复制原 value bytes 并设置新 key，不解析 JSON、不建 AST、不走 VM。P1 预计省约 5ms（不同运行 5–8ms），六段各阶段也受益。
2. **mbel-record 投影序列化快路径**：
   - 编译期预计算每个输出字段的 JSON 键前缀（如 `,"open":`），避免每行逐字段 `Json::string(name).stringify()`；
   - 直接字段拷贝（`payload.x`）走无 VM 的快速取值；数值统一走与 `Double::to_string` 一致的快速输出，保留逐字节格式；
   - 合并小表达式为编译后的数值/字符串栈程序，只在最后拼一次 JSON；
   - 预计最终节点 23→约 10–12ms，其它 project 节点总省约 15–25ms；P1 行式 apply 84→约 55–65ms，wall 约 75–85ms。
3. **行式状态算子输出/输入优化**：复用共享 rolling 内核；减少 `to_json_string`/Buffer 拷贝；预计再省几毫秒。
4. **file sink 直写优化**：对已是 UTF-8 的 JSON 输出避免 decode+encode 两次复制（需保留非法 UTF-8 的 lossy 语义，可在确认有效时走 raw bytes）；预计省 1–2ms。
5. **说明**：这一层能把旧 collect 链路因子阶段 68ms 的序列化部分压低一些，但**不能**消除 8MB JSON 解析/数组 VM；P1 也仍达不到 40ms，作为回退层与后续改造基础。

### 5.2 第二层：`pipeline run` 列式流式快路径（核心）

**目标**：把 P1 默认 `pipeline run` 的 apply 从 84ms 降到约 5–8ms，wall 降到 **20–30ms**，不改变输出字节、状态主题、至少一次、watermark/DLQ/wasm 契约。

设计要点：

1. **编译一次、按批执行**：`PipelineSpec` 编译时判断链是否满足列式子集；是则生成列式计划（prelude、标量表达式程序、analytic/timeseries/aggregate 内核、每节点状态适配器），否则直接走行式链。`pipeline run` 默认 `auto`；可加 `--engine auto|row|columnar` 作为调试/强制回退手段（`row` 用于对拍与回退）。
2. **执行位置与语义边界**：在每个 pull 批次进入现有 `apply_nodes_watermark`/`BatchDelivery` 的位置替换“逐节点 apply”，列式会话接收该批 `Array[Record]`（或源码批次），输出该批 records，并把各 stateful 节点的状态更新以与行式相同的 state entry/namespace 形式交回现有的 staged/commit 流程。**sink、重试、outbox、cursors、DLQ、telemetry 仍走现有宿主路径**，不绕过至少一次与 sink-first。
3. **状态适配器（保证状态主题语义）**：
   - 支持的首批状态算子：`std.analytic` 的 lag/acc_sum、`std.timeseries` 的 alpha EWMA（含时间字段/乱序校验）、`std.aggregate` 的 count 窗口标量滚动聚合（含 `span`、共享 rolling 内核）；
   - 为每个算子提供与行式算子**逐字节相同**的 state JSON 快照/恢复（在对应 `operator-*-logic` 包暴露/复用状态编解码；count 窗口状态包含 sig、seq、events、late_dropped）；
   - 按节点命名空间、每批 touched-key 顺序产出与行式相同的 state entries；sink 成功后才提交；
   - 启动时从 state topic 恢复；若遇到不支持的配置/签名/已有状态格式，**整链回退行式路径**（正确性优先）；后续再扩展更多算子；
   - 多批（`MOONFLUX_OP_BATCH_RECORDS` 变化）下状态跨批续算；跨进程重启恢复；新门禁覆盖批大小 2/17/50、重启续算、状态主题字节级对拍。
4. **时间/控制语义**：
   - count 窗口无需 watermark；若 spec 声明 watermark/EOF/idle 或使用时间窗口/session/sliding，先回退行式（或在后续阶段接控制记录）；
   - 保留每批空批/EOF flush 的调用位置；列式路径不跳过控制点；
   - 失败 fail-closed：任何表达式/配置/记录错误整批失败、无半批 sink 输出；DLQ/on_error=dead_letter 回退行式。
5. **源/汇范围**：首批支持 file 源与 file/stdout 汇（覆盖基准）；其余源/汇由宿主现有适配器提供 records，列式会话只处理已拉取的批次。对 topic/group 流式源，列式会话按批续算状态；不支持时回退。
6. **Prelude**：沿用已实现的 fast prelude（直接 path unnest + 标量 item 投影），不支持的 prelude 形状整链回退行式；后续可把 fast prelude 扩展到更多转换。
7. **回退策略**：只要链中出现 wasm/join/as-of/regex/callout、布尔/数组/非标量表达式、非 count 窗口、时间窗、不支持的 analytic/timeseries 配置、非空且无法恢复的状态，都回退行式路径；每个回退原因形成结构化日志/测试用例。

**预期**：apply 84ms → 列式 4–6ms + 状态快照/恢复约 1–2ms；加固定开销约 15–21ms，wall 约 **20–28ms**；相比 Python 39.8ms 约快 **1.4–2×**，与 `pipeline batch` 的 16ms 处于同一量级（多出的主要是 `pipeline run` 的 state/setup/sink 固定成本）。
**过渡选项（不推荐作为终态）**：若状态适配器排期晚，可先对 fresh-state 用列式数据路径 + 仅运行行式 stateful 节点生成状态（约 +26ms 行式成本），得到约 40–55ms；但这重复计算且难以维护，只作为中间验证。

### 5.3 第三层：旧 collect / 数组表达式与六段合并

1. **列式引擎支持 `collect` 与数组表达式**：
   - 表列新增“数组列”（每个窗口行显示为数值数组）；`std.aggregate` count 窗口支持 `collect`（与行式完全相同的 null 跳过、到达顺序、数字文本格式）；
   - 扩展 mbel 列式表达式编译器：`let` 绑定、`C[a:b]` 切片、`mean/sum/map/count/findIndex/max/min/abs/sqrt`、谓词 `# > 0`、比较与三元；按与 mbel 相同的算术顺序计算，逐字节对拍；
   - 不支持的高阶/对象表达式回退行式；
   - 收益：factors 阶段 68ms 的最终 mbel 与 14ms 的 aggregate collect 可以列式化；8MB 中间 JSON 不再生成；合并的 collect 链可望从 145ms（P0 合并）降到约 **20–35ms**。
2. **六段旧链路的拓扑问题（必须明确）**：
   - 六段独立进程的固定开销约 **109ms**（进程启动 6×3ms、file sink fsync 6×约 4ms、每段 pipeline/state 初始化与中间文件），即使每段计算为 0 也做不到 40ms；
   - 因此“六段旧链路几十毫秒”的完整解法是**阶段合并**：把 6 个 spec 合并为一条 17-transform 流水线/一个进程（`pipeline batch` 或 `pipeline run` 的列式流式路径），或用批量工具一次执行多个 stage spec；可提供 `pipeline batch --stages s1.json,s2.json,...`/`pipeline compose` 形式的显式合并入口，默认保持旧命令兼容。
   - 如果必须保持 6 个独立进程，现实目标应改为约 80–120ms（把每段计算列式化后），而不是 40ms；除非同时接受关闭中间阶段 fsync、减少状态提交等语义/耐久降级（不建议默认开启）。
3. **旧 collect 规格不会自动变滚动标量**：保持兼容；性能模式显式使用列式 `collect`/batch/合并；文档给出迁移到 P1 滚动写法的对照（已可用）。

### 5.4 第四层：固定开销优化（可选，锦上添花）

- file sink 直接字节写入、避免 Buffer 二次复制；
- 状态提交/打开路径减少重复打开与状态日志操作（在缓存/安全约束内）；
- pipeline 装配与 spec/表达式编译复用；启动成本约 3ms 属二进制固定成本，优化空间有限；
- 这些合计量级约 2–5ms；不改变默认 fsync 与至少一次语义。

## 6. 实施顺序与验收

| 阶段 | 内容 | 预计 P1 `pipeline run` | 预计旧 collect |
|---|---|---:|---:|
| P4-0 | 冻结基准/对拍工具；记录节点级 telemetry、中间大小、状态快照 | 103.4ms | 271.2ms（六进程） |
| P4-1 | 行式回退快路径（key-only、mbel 序列化、状态/输出小修） | 约 75–85ms | factors 阶段略降 |
| P4-2 | 列式流式快路径（含状态适配器、自动/显式 engine、回退） | **约 20–30ms** | 合并 P1 滚动链约 15–25ms；未合并 collect 仍走行式 |
| P4-3 | `collect`+数组列式支持，阶段合并入口 | 约 20–30ms | 合并 collect 链约 **20–35ms**；六独立进程仍约 80–120ms |
| P4-4 | 固定开销优化（可选） | 约 17–27ms | 略降 |

**每阶段门禁**：
- 输出逐字节一致（对 0.1.5 参考 `factors_std.jsonl`，以及行式引擎参照运行）；
- state topic 记录逐字节一致；`MOONFLUX_OP_BATCH_RECORDS=2/17/50`、重启恢复、state 主题恢复；
- 回退测试：wasm/join/as-of/regex/callout、非 count 窗口、unsupported analytic/timeseries、已有不兼容状态、布尔/数组未支持表达式；
- `pipeline run --engine row` 与 `auto` 结果一致；`pipeline batch` p187 保持；
- 现有 p62/p64/p89/p90/p92/p174/p179/p182/p186/p187 与 fast gates 全绿；新门禁建议 `scripts/e2e-p188-columnar-streaming.sh`（P1 流式输出/状态/多批/恢复/回退）与 `scripts/e2e-p190-collect-array.sh`（collect/数组/阶段合并）；
- 性能数字只报告、不作 pass/fail（P17）。

## 7. 风险与需要确认的决策

1. **默认 engine 选择**：建议 `pipeline run` 默认 `auto`（支持子集自动列式，否则回退），并提供 `--engine row` 强制行式用于对拍；这会改变默认执行路径，需在 README 决策与用户指南明确。
2. **状态恢复范围**：首批只支持 lag/acc_sum、alpha EWMA、count 窗口滚动聚合；其余状态算子/时间窗回退行式；已有状态主题且不兼容时回退而不是报错重建。
3. **collect/数组支持工作量**：这是六段旧 collect 链路提速的必要项，需扩展列式表类型与表达式编译器；不硬编码 27 因子。
4. **六段独立进程的物理上限**：不合并阶段就无法达到 40ms；需要确认是否接受“合并/单进程”作为几十毫秒目标的前提。
5. **默认 fsync**：不为了性能静默关闭；`--no-fsync` 仅作为显式选项（`pipeline batch` 已有），`pipeline run` 若增加也需同样显式声明。

## 8. 计算规划、内部排序与智能优化（可行性、边界与前置条件）

> 问题：能不能先按优化路径排出“先做什么、后做什么”，再开始计算？能不能根据数据量级、联接关系在内部做智能优化？能做到什么程度、需要什么前置条件？

### 8.1 现状

- 当前 `PipelineSpec` 是**线性 transform 链**（`source → transforms[0..n] → sink/sinks`；`spec.sources` 只服务 `join`/`as-of` 这类宿主侧双输入节点），`pipeline run` 的 `apply_nodes_watermark` **严格按 spec 顺序**逐节点执行；`core/spec` 做校验，`core/pipeline` 只产生拓扑/语义声明与 plan 视图，**没有逻辑计划重写器、统计信息或代价模型**。
- FlowSpec 有 schema 与纯编译（`core/flow`），但规则到算子的顺序固定（例如 `keyfield → threshold-run`、`keyfield → aggregate → having`）；`pipeline plan`/`flow plan` 打印的是拓扑/顺序，不是优化后的物理计划。
- 已有“局部智能”是**能力选择/回退**：`pipeline batch` 只对受支持子集启用列式引擎，prelude 快路径不识别就回退行式；没有基于行数、基数或联接关系的重排。
- 0.1.7 的 `pipeline run` 仍是行式逐节点 JSON/AST/VM；P4-2 的列式流式快路径本身会带来最大的单点收益，智能规划是**在正确引擎之上的第二层收益**。

### 8.2 可优化层次（从安全到激进）

| 层 | 能力 | 典型优化 | 预期收益 | 风险/前置 |
|---|---|---|---|---|
| **L0 局部表达式/节点重写** | 不改变逻辑语义与字节输出 | 删除只改 key 的冗余节点（或免解析快路径）；project/filter 中不用字段裁剪；CSE（重复子表达式一次求值，保持算术顺序）；常量折叠；`mbel-record` 直接字段拷贝走无 VM 路径；无操作节点消除；聚合只计算被下游使用的字段/聚合 | 对宽流水线是 20–50% 的 apply 成本；本基准最终 mbel/project 正是热点 | 需字段血缘与“错误时机/字节一致”验证；不能吞掉可能报错的表达式 |
| **L1 物理执行选择（能力/规模）** | 同一逻辑结果，选择执行实现 | 行式 vs 列式 streaming vs 离线 batch；prelude/record/数组表达式能否编译；batch size/分块；流式 source/sink 是否满足快路径；回退规则；join 的 build/probe 侧（在可用算子范围内） | 把 P1 默认路径从 ~103ms 拉到列式路径量级；按数据量避免大窗口/大基数物化 | 需 P4-2 列式流式引擎、状态适配、准确的支持矩阵与解释信息；状态/watermark 语义不得改变 |
| **L2 基数/选择率驱动重排（CBO）** | 只对可证明等价的计划重排 | 多过滤条件按选择率/成本排序；join 重排（inner join 结合律）；过滤/投影下推；半连接/预聚合；按联接键基数与倾斜选 build 侧/分区/广播；窗口预聚合与增量 vs 物化选择；按数据量选批次和并行度 | 联接型/多源流水线显著减少中间行数与状态；单链基准收益有限（本基准无 join，主要是 L0/L1） | 需要 schema/血缘、统计（行数/NDV/直方图/倾斜）、代价模型、DAG/join tree、状态迁移与差分门禁；本基准以外才有明显收益 |
| **L3 流式自适应/激进优化** | 运行中重规划/非严格字节等价 | 运行时统计反馈、切换物理计划；向量化/并行；浮点重结合/近似聚合（超时/内存兜底） | 大规模流/批的吞吐与内存 | 需要 checkpoint/状态迁移、计划版本、确定性或 opt-in 容差；默认不能破坏逐字节与至少一次语义 |

**关键区分**：

- “内部排出先做什么后做什么”如果指**物理执行顺序**，可以做，但必须以语义等价为前提；当前 spec 顺序本身是语义的一部分（输入顺序、状态窗口、迟到判定、输出顺序、错误时机），不能像 SQL optimizer 那样任意交换任意节点。
- 真正能安全重排的是**无状态、纯函数、无错误差异、无顺序依赖**的表达式/投影/过滤（且必须保持浮点求值顺序与错误语义）；一旦经过 `std.aggregate/analytic/timeseries` 的状态边界、watermark/EOF/idle 控制点、`join`/`as-of` 的输入合并点、`mbel-record` 的 fail-closed/DLQ 错误点，就应视为**重排屏障**。
- 本基准 17-transform 全为 native、单源、无 join、无时间窗：智能规划的主要收益来自 **L0（裁剪/融合/CSE/免 VM）+ L1（列式引擎选择）**；L2 的 join 重排在当前基准上没有可优化对象。

### 8.3 语义边界（不能做的事）

1. **输出顺序与重复**：当前输出按输入到达顺序产生，sink 写出顺序是契约；不能为了并行/重排改变输出顺序、窗口产物顺序或 key 顺序。
2. **浮点字节等价**：mbel 表达式按源码顺序求值；代数重写（`a*b+c`、交换加法、合并同类项、SIMD 重排）会改变 IEEE 舍入，**默认禁止**；如要激进的向量/并行，必须新开显式模式并接受非逐字节结果（同时在 README 决策与门禁中声明）。
3. **错误时机与 DLQ**：`mbel-record` fail-closed（或 `on_error=dead_letter`）；若把 filter 下推到 project 之前、删除“未使用”的表达式，可能把原本会报错/进 DLQ 的记录放过或改变错误文本/顺序，必须做错误语义差分，不能按 SQL “filter 先算”的直觉处理。
4. **状态/水位/窗口**：`std.aggregate` 窗口关闭与事件时间/水位/迟到策略绑定；`count` 窗口/`timeseries` 的乱序与输入顺序绑定；`analytic` 的 lag/acc 依赖到达序；这些节点之间的状态主题编码、批边界与 `MOONFLUX_OP_BATCH_RECORDS` 语义不能因计划变化而悄悄改变。
5. **有副作用节点**：`callout(live)` 可离开进程且非纯；不能复制、删除、越过其副作用边界或与外部调用乱序；sink fanout 的失败语义与顺序也不能被重排破坏。
6. **联接语义**：`join` 有 inner/left/right/full/cross 与事件时间窗口、左右 key、迟到策略、状态保留；outer join 不可随意结合/交换；当前 `spec` 只有线性链 + 每 join 一个右源，**没有通用 join tree / DAG**，因此不能直接做多 join 重排。
7. **状态兼容**：物理计划变化必须保持状态主题的 key/namespace/编码，或附带显式迁移/新 topic；否则重启续算会读到不兼容状态。

### 8.4 前置条件清单

**A. 语义与 IR（必需，最先）**

- 逻辑计划 IR：源、投影/过滤/表达式、聚合/窗口、join/as-of、sink；节点带**顺序/状态/错误/副作用/水位**标注；明确哪些节点是重排屏障。
- 列级血缘与静态类型：每个节点的输入/输出列、类型（数值/字符串/数组/可空）、表达式引用集合、聚合字段、join key 候选与残余谓词。通用 PipelineSpec 当前是 schemaless + mbel 动态表达式；要么为优化子集做静态类型/血缘推断（有回退），要么要求 FlowSpec/显式 schema。
- 字节/错误/顺序契约的可验证定义：哪些重写保留逐字节；哪些只在 `--optimize=aggressive` 下允许；哪些必须差分门禁。

**B. 可执行物理计划与引擎（必需）**

- P4-2：`pipeline run` 的列式流式快路径 + 状态适配；P4-3：`collect`/数组表达式列式；行式作为回退。没有多个物理实现，优化器就没有可选项。
- 物理计划表示与选择接口：子计划/回退点、engine=row|columnar|batch、batch 大小、融合段、join build 侧、窗口实现（增量/物化）等可被 planner 指定并被执行器实现。
- 支持矩阵/拒绝路径：不支持表达式/算子/配置必须能确定性回退，且回退后语义一致。

**C. 统计与代价（做 L2/CBO 必需；L0/L1 可先不用）**

- 源统计：文件行数/字节数/schema（可从文件元数据/采样/显式声明得到；流式 topic/group 没有离线大小，需要运行时采样或显式统计）；列可空率、基数值/直方图/sketch、join key 倾斜；数据新鲜度/统计版本。
- 算子与运行时统计：in/out 行数与字节、每字段宽度、过滤选择率、aggregate 窗口大小/产物数、join 左右行数/匹配率、state 大小、批次数；由现有 telemetry/metrics 扩展（报告值，确定性采集）。
- 代价模型：按硬件校准的算子成本/内存/状态成本；成本和计划决策必须**可复现/可解释/可回退**（同输入/同统计给同计划；stats 变化只影响物理计划，不影响正确结果）；墙钟基准只用于校准，不直接作门禁判据（P17）。
- 统计存储与版本：不能污染核心零 IO；统计作为宿主层元数据/缓存传入纯 planner；需与 spec revision、schema、数据版本一起失效；流式只有在线统计，需定义冷启动默认与学习窗口。

**D. 状态与运行时（做跨计划/流式必需）**

- 计划版本/哈希与状态兼容规则；状态恢复/迁移、checkpoint；切换计划时的在途批次/事务一致性。
- 分批/barrier 语义：改变批边界会影响状态主题历史/可观察行为；需要明确“只允许不改变最终状态的批边界变化”或提供门禁。
- 执行器能力：把逻辑重写后的计划真正映射到物理算子；保留至少一次、sink-first、DLQ、watermark、out-of-order、backpressure 与失败语义。

**E. 验证与门禁（必需）**

- 差分测试：优化计划 vs 未优化计划，对输出字节、**顺序**、错误文本/DLQ、状态主题记录、重启/续算结果做逐字节对照；覆盖 batch 大小、乱序/迟到、空/坏记录、outer join、null。
- 重写属性测试：过滤投影下推、join 重排、CSE、投影裁剪的等价性；浮点舍入/错误时机反例必须保留为测试。
- 新门禁（如 p188/p190 + 规划器 `e2e-p191-query-plan.sh`）；`--optimize=off` 可复现基准；`pipeline plan --explain` 输出选择的物理计划/理由/成本与回退点。
- 性能报告仍是 report-only；plan 决策本身不能依赖墙钟门禁。

**F. 产品与范围（必需）**

- 显式模式：`--optimize=off|safe|aggressive`（默认 safe/能力选择；aggressive 才允许非字节等价重排或激进并行）；`--explain` 可审计。
- 拓扑范围：当前为线性链 + sinks fanout；**多 join 重排需要先支持通用 DAG/join tree** 并定义其输出顺序/状态语义（决策 260 当前声明 `general_dag=unsupported`）。在此之前 L2 只能做节点内部的局部选择（例如单个 join 的 build 侧/分区策略），不能重排多个 join 的连接顺序。
- 边界文档与决策记录：哪些优化默认开启、哪些需显式 opt-in、状态迁移与兼容性承诺。

### 8.5 分阶段建议与“先做什么”

| 阶段 | 做什么 | 何时可做 | 预期 |
|---|---|---|---|
| **Q0** | 轻量 IR + 列血缘/类型推断（先覆盖本基准/FlowSpec schema 子集）+ 重排屏障标注；`pipeline batch`/流式 fast path 的能力选择 | 与 P4-2 并行；无需统计/代价模型 | 立即支撑 L0/L1；为后续 optimizer 打地基 |
| **Q1** | 安全 RBO：projection/filter/aggregate 字段裁剪、CSE（保持求值顺序）、常量折叠、冗余 key-only 节点消除、mbel-record 融合/直接字段路径、batch/列式引擎选择、解释输出；错误/字节差分门禁 | Q0 后即可 | 本基准与宽流水线 apply 显著下降；不改变语义 |
| **Q2** | 基数/代价驱动（CBO）：离线/file 与 FlowSpec 先行；join build 侧、join key 过滤/预聚合、窗口增量/物化、批次大小；如需多 join 重排，扩展 DAG/join tree 并先做 batch 场景 | 需要统计+代价模型+执行器变体+状态迁移；建议离线/批模式试点 | 多源/join/宽流水线收益最大；本基准主要依赖 P4-2 |
| **Q3** | 流式在线统计/自适应重规划、并行/向量化、激进非字节等价模式 | 需要计划迁移/checkpoint 与显式 opt-in；最后做 | 面向大规模流式吞吐；默认路径不启用 |

**本基准的实际建议**：先把 **P4-2 列式流式快路径**和 **Q0/Q1 安全 RBO**做成，P1 默认路径就能从 103ms 进入 20–30ms 量级；不要为了这个单链基准先造通用 join 重排器。联接关系上的智能优化（L2/Q2）是另一条产品线，先需要 schema/血缘、统计、代价模型、DAG/join tree 与状态迁移；适合以 FlowSpec/file-batch 为试点，不应阻塞默认流式基准的交付。

### 8.6 结论

- **可以做到“先规划、后计算”**：先在逻辑计划上做规则化裁剪/融合/CSE 与物理引擎选择，再执行；这不需要立刻引入统计或代价模型，且对当前基准有效。
- **可以做到按数据量级与联接关系做智能优化**：但属于 L2/CBO，必须补齐上述前置条件；当前线性链、无 schema、无 stats、无通用 DAG 的现状下，只能先做局部/能力选择，不能安全地做全局 join 重排。
- **默认必须坚持逐字节/状态/错误/顺序等价**；任何可能改变浮点舍入、错误时机、输出顺序或状态格式的重排只能是显式 opt-in 的 aggressive 模式，并需要独立门禁。


## 9. 实施记录（2027-01-01）

### 9.1 P4-1：行式回退快路径（提交 `0ee3aa9`）

- `apps/transform/record.mbt`：key-only 常量字符串 key 直拷；编译期预计算字段前缀；标量值直接写 `StringBuilder`；嵌套/数组等形状保留通用编码回退。
- 验证：native **550/550**、wasm-gc 348/348、fast gates 19/19；P1 输出 SHA-256 与参考一致。
- 性能（release、Apple M5 Pro）：P1 默认 `pipeline run` 9 次中位 **88.05ms**（0.1.7 行式 105.3ms；apply 84→71ms），节点中位 `[4,1,2,0,3,2,1,3,1,3,3,1,4,4,6,16,17]`。

### 9.2 P4-2：列式流式 fast path（`--engine auto|row|columnar`）

**实现**

- `apps/columnar-batch/stream.mbt`：`plan_stream` 判定受支持子集；`run_stream` 按 `MOONFLUX_OP_BATCH_RECORDS` 切 call-piece，复用列式 prelude/记录/聚合内核，按行式顺序产生 `StreamStateUpdate`；`table_to_records` 保留 key bytes/timestamp/headers。
- `apps/operator-analytic-logic`、`operator-timeseries-logic`、`operator-aggregate-logic`：新增公开快照 API（`analytic_snapshot_text/load`、`timeseries_ewma_snapshot_text/load`、`aggregate_count_snapshot_text/load`），内部复用行式 `state_text`/`parse_state`，避免两份状态编码。
- `apps/moonflux/pipeline.mbt`：`BatchDelivery` 新增 engine/plan 缓存；`--engine` 接入 connector/group/topic 循环。auto：计划或运行期拒绝时整批回退行式；columnar：拒绝即报错；row：强制行式。列式链成功后按节点 namespace 逐更新 `stage_scoped`，随后仍由既有 `deliver` 执行 sink-first/commit；状态暂存错误不回退（避免在已变更的视图上二次应用）。
- `apps/columnar-batch/table.mbt`：表携带精确 key bytes、逐行 timestamp 与 headers，聚合输出 key 为 `group@window_start`，与行式记录元数据一致。

**语义边界**

- 仅当链中含至少一个受支持状态算子且声明 `spec.state.topic` 时启用；首个 transform 必须是 `mbel-record`。
- 支持：`mbel-record` prelude/标量 filter/key/project（数值栈子集，字符串直接透传）、`std.analytic` lag/acc_sum、`std.timeseries` alpha EWMA（`epoch_ms`）、`std.aggregate` count 窗口滚动标量（`span`/mad/mse/slope/argmax/argmin/lag 路径）。
- 回退行式：wasm/join/as-of/callout/regex/函数集/`on_error=dead_letter`、`collect`、非滚动 count 聚合、iso8601 timeseries、watermark/idle/EOF 配置、其他配置或数据形状、状态解析/乱序等运行期拒绝（auto）。
- `--engine auto` 不改变错误语义：运行期拒绝整批回退行式；out-of-order 等错误由行式给出原文并 fail-closed，不写状态/输出。

**验证**

- 新门禁 `scripts/e2e-p188-columnar-streaming.sh` **7/7**：
  1. 75 行流式链（prelude→analytic lag/acc_sum→timeseries EWMA→filter→count 滚动聚合→最终投影，含字符串 group 输出）auto/columnar/row 输出与 state key/value 逐字节一致；
  2. `MOONFLUX_OP_BATCH_RECORDS=2/50` 输出与状态一致；
  3. 拆成 40+35 两段续算：输出拼接与单次运行一致，最终状态视图（last value/key）一致；
  4. 空输入无输出/无状态；
  5. iso8601 timeseries、analytic `latest`、非滚动 count 聚合三种回退形状 auto==row，`--engine columnar` 按名拒绝且无输出；
  6. 乱序输入 auto 回退行式并给出同一错误、不提交状态/输出；非法 `--engine` 拒绝；
  7. 列式路径 telemetry `node_ms` 长度等于 `node_count`。
- 回归：p182 5/5、p186 5/5、p116 2/2、p179 10/10、p66 6/6、p72 5/5、p62 5/5、p64 7/7、p89 3/3、p90 3/3、p92 3/3、p187 6/6 全绿。

**性能（release、Apple M5 Pro；同一 1250 日线/1191×27 spec）**

| 指标 | 0.1.7 行式 | P4-1 行式 | P4-2 默认 auto |
|---|---:|---:|---:|
| P1 `pipeline run` wall 中位 | 103.4ms | 88.05ms | **31.5ms** |
| apply 中位 | 84ms | 71ms | **11ms** |
| 输出 SHA-256 | `706621…2265b` | 同左 | 同左 |
| state topic（key/value） | 15602 B / 6 keys | 同左 | 同左（批大小 2/17/50 逐字节一致） |

- P1 相对 Python 原始 JSON→因子 39.8ms 约 **1.26× 快**；相对 Python `compute_factors` 38.38ms 约 1.22× 快（两者口径不同：moonflux 含进程启动、状态主题 F_FULLFSYNC 与 1.17MB 写出）。
- 六段旧 collect 链路（各段独立进程、`MOONFLUX_OP_BATCH_RECORDS=50`）中位：parse 15.9 / obv1 19.9 / obv2 20.6 / ts1 21.1 / ts2 21.8 / factors 114.3ms（合计 **213.6ms**，0.1.7 为 239.6–271.2ms）；obv1/obv2/ts1/ts2 的状态节点已列式化（节点耗时降到 0–1ms），factors 阶段仍 114.3ms（apply 91ms：aggregate collect 14ms + 最终 mbel 63ms 解析 8MB collect 输出）。
- 六段独立进程固定开销合计约 108.6ms（每段 13.6–21.9ms）不变；即使 factors 阶段计算降到 0，六进程仍 >100ms。P4-3 需同时做 collect/数组列式与阶段合并（合并入口），才能进入几十毫秒。

### 9.3 P4-3：collect 数组、数组表达式与阶段合并（2027-01-01）

**实现**

- `apps/columnar-batch/table.mbt`：新增 `Col::Arr(Array[Array[Double]])`（collect 数值数组列，null 不存储、到达序）；`compact_table`/序列化/直接字段透传统一处理。
- aggregate 列式 kernel（`kernels.mbt` 的 `apply_aggregate`、`stream.mbt` 的 `stream_aggregate`）：支持 `collect` 输出数组（含 span）；流式支持 stats-free count 路径（collect/last_value/fieldless count）与滚动路径；P1 等非 collect 滚动配置保持原快路径。
- `apps/columnar-batch/array_expr.mbt`：按节点编译一次、逐行求值的数组/高阶表达式引擎：
  - `let`/序列、零拷贝数组切片、常量/运行期下标（越界/不支持形状报错→流式 auto 回退行式）、`mean/sum/max/min/abs/sqrt`、`map/filter/count/find/findIndex/findLast/findLastIndex/all/any/none/one`、`#`/`#index` 谓词、`+ - * /`、比较、`&&/||`、一元 `-`/`!`、三元与 `nil`。
  - `mean(map(...))` 融合为无中间数组求和；`findIndex(h, # == max(h))` 一类谓词的不变子表达式每行提升一次；数值数组以 double 模型表示（整数在 ±2^53 内精确）。
  - 不支持函数（如 `median`）明确报错；流式 `auto` 整批回退行式，`--engine columnar` 与离线 `batch` 按名拒绝。
- `pipeline batch --stages s1.json,s2.json,...`（`batch.mbt`/`run_stages`）：逐阶段校验离线批子集、要求 `stages[i].source == stages[i-1].sink`、拼接 transforms 在单进程单趟执行并只写最后 sink；阶段规格的 `state` 在合并单趟中忽略（不持久化状态）；单 `--spec` 仍拒绝 state；`--stages` 与 `--spec` 互斥，路径不匹配按名拒绝且不产出。
- `e2e-p187` 更新为允许 `collect`（旧“拒绝 collect”腿移除）；`e2e-p188` 改为显式 `--engine auto/row/columnar` 以真正覆盖三种选择；新增 `e2e-p190-collect-array.sh`。

**验证**

- `scripts/e2e-p190-collect-array.sh` **6/6**：12 行合成 collect+数组链（21 个数组表达式，含 `let`/切片/下标/mean/sum/max/min/abs/sqrt/map/filter/count/findIndex/三元 nil）row/auto/columnar/batch 输出与 state 逐字节对拍 + 21 个已知值；直接数组输出序列化；`MOONFLUX_OP_BATCH_RECORDS=2/50`；拆段续算 collect 状态；`--stages` 合并输出与逐阶段 row 引擎一致、`--no-fsync` 字节一致、flag/路径拒绝；`median` 自动回退/显式拒绝/离线拒绝。
- `e2e-p187-columnar-batch.sh` **6/6**（collect 现为支持项）；`e2e-p188-columnar-streaming.sh` **7/7**；native **550/550**；p182 5/5、p186 5/5、p116 2/2、p179 10/10、p66 6/6、p72 5/5、p62 5/5、p64 7/7、p89 3/3、p90 3/3、p92 3/3 全绿。

**性能（release、Apple M5 Pro；输出均为参考 SHA-256 `706621…2265b`）**

| 路径 | 0.1.7 | P4-3 后 |
|---|---:|---:|
| P1 默认 `pipeline run`（非 collect） | 103.4ms | **32.55ms**（apply 10ms） |
| P0 合并 collect 流水线（`pipeline run` auto） | 145ms（用户复算；行式） | **48.22ms**（apply 26ms） |
| factors 阶段单独（`pipeline run` auto） | 127.1ms | **48.79ms**（apply 27ms；最终数组节点 16ms） |
| 六段旧 collect 链（未合并，六进程 auto） | 239.6–271.2ms | **189.2ms** |
| 六段旧 collect 链（`pipeline batch --stages` 合并） | — | **33.28ms** 默认 fsync / **28.93ms** `--no-fsync`（内部 28–32 / 24ms） |

- 相对 Python 原始 JSON→因子 39.8ms：P1 约 1.22× 快、P0 约 1.21× 快、合并六段默认约 1.20× 快（`--no-fsync` 约 1.38× 快）；factors 阶段单独约 1.22× 慢（仍包含进程启动/状态 fsync/写盘）。
- 六段独立进程固定开销仍约 108.6ms：未合并 auto 已从 239.6–271.2ms 降到 189.2ms，但物理下界决定到不了几十毫秒；`--stages` 是显式合并入口，旧六条独立命令保持兼容。
- 基准产物与脚本仍存仓库外 `moonflux_recalc/bench_v0.1.7/`；本轮性能数字为同机 21 次（合并）/11 次（P0、factors）/9 次（P1）中位，仅报告不作门禁（P17）。

**边界与后续**

- `--stages` 是离线单趟合并：忽略阶段 `state` 主题、不跨进程续算、不自动替换旧命令；需要流式状态续算时用单条 streaming spec 或分别 `pipeline run`（此时六进程固定开销仍在）。
- 数组表达式为数值数组 + 上述函数子集；`arr[.expr]`、`#acc`、reduce/sortBy/groupBy/median 等不支持（流式 auto 回退行式、离线 batch 拒绝）；混合数组/标量同列不支持；`late:drop`、非 count 窗口、非滚动统计 count 配置流式仍回退行式。
- 数值模型是列式 double（±2^53 整数精确）；超出该范围的 mbel 整数型语义未承诺，必要时回退行式。
- P4-4（file sink 直写、状态装配复用等固定开销优化）与 0.1.8 发布为可选后续。

### 9.4 P4-4：列式图执行（2027-01-02，README 335）

**实现**

- 新增 `apps/columnar-batch/graph_stream.mbt`（`plan_graph_stream` / `run_graph_stream`），列式包新增 `core/pipeline` 依赖；在 `apps/moonflux/pipeline.mbt` 的图路径上按批尝试：`columnar_graph_plan` 一次规划并缓存，`try_columnar_graph_batch` 在整图成功后把状态更新按图节点状态命名空间 `stage_scoped`；`--engine auto` 拒绝/运行期错误在**暂存状态之前**整批回退行式图运行时，`--engine columnar` 报 `engine columnar: ...`；EOF/finish 控制批与空拉取留在行式。启动时不再对图拒绝 `--engine columnar`。
- 支持的图列式子集：至少一个 transform；`mbel-record`（filter/project/key/数组表达式同线性列式，不允许 unnest、函数集、`on_error!=fail`）、`std.analytic` lag/acc_sum、`std.timeseries` alpha EWMA（`epoch_ms`）、`std.aggregate` count 窗口滚动/stats-free；`merge` 的 `union`/`keyed`；`edge_routing` first-match/all 且边 `when` 可用列式布尔表达式求值；`on_no_match=drop`（计数完整）；多个 sink。join/as-of/wasm/callout/regex/scalar、`merge(barrier)`（宿主持久状态）、`on_no_match=dead_letter`（DLQ 要保留原始字节）、无 transform 的 source→sink 图、配置了 watermark/idle/EOF/event-time 控制的图均按名拒绝并回退/拒绝。
- 执行语义与行式逐项对齐：按图拓扑序；源记录转类型化列；边条件列式求值后按 first-match/all 生成各边子表；合并节点拼接入边表（要求非空入边表列名/列类型一致，否则运行时拒绝并回退）；keyed merge 按首见 key 重排；`dropped`/`dropped_by_node`/`edge_matches`/`edge_rejections`/`edge_drops`、`node_ms`（每 transform 一项）、状态命名空间与状态主题 key/value 均与行式对拍；状态更新在整图成功后暂存，随后由既有 sink-first 路径提交。
- **字节保真规则**：行式对 filter/key-only 的 `mbel-record` 保留原始 value 字节，而列式输出从类型化列重建 JSON；因此计划要求每条源→sink 路径至少经过一个“重建值”的 transform（带 `project` 的 `mbel-record` 或受支持的状态内置算子），否则整图留在行式。这样 `auto` 不改变既有输出字节；`--engine columnar` 对此类图按名拒绝。

**验证**

- `scripts/e2e-p224-columnar-graph.sh` **5/5**：first-match 路由/丢弃/边与节点计数器 + `all`/union 重复在 row/auto/columnar 输出逐字节一致且 telemetry 计数器一致；`merge(keyed)` 顺序对拍；key+`std.analytic` 有状态图拆两次运行输出与状态主题 key/value 行对拍、`node_ms`/state_keys/bytes 一致；运行时回退（实际列形状不同的两分支 auto 回退行式、columnar 拒绝无输出；空输入；无 transform 图）；计划期拒绝（barrier merge、dead_letter、join 在 auto/row 仍可用或保持 pending，columnar 按名拒绝无输出）。
- `e2e-p215` 更新为 5/5（合格图 `--engine columnar` 与行式 sink/丢弃一致；barrier 图按名拒绝；线性回归）；`e2e-p188` 7 腿线性列式回归；DAG 回归 p214/p216/p217/p218/p219/p220/p221/p222/p223、p172、p91。

**边界**

- 仍至少一次、跨分支/多 sink 不原子；列式图仅在 `pipeline run` 的图路径，离线 `pipeline batch` 仍是 file→file 线性；barrier/dead_letter/join/as-of/watermark 的列式版本未做（回退行式或按名拒绝）；分区图（README 336）只在行式执行（`plan_graph_stream` 拒绝 `partitions > 1`，auto 回退行式、`--engine columnar` 按名拒绝）；列式图不做分区/物理并发/分布式执行；不声明性能数字（只报告结构正确性，P17）。
