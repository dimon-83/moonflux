# 列式流式执行与旧链路提速方案（P4 规划）

> **定位**：把默认 `pipeline run`（P1 17-transform）从约 103ms 降到与 Python 同量级的几十毫秒（目标约 20–30ms，Python 原始 JSON→因子约 39.8ms），并给出六段旧 collect 链路的完整提速路线。**状态**：分析/规划稿（决策 289），尚未实现；实现按 §6 分阶段进行。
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
- 现有 p62/p64/p89/p90/p92/p174/p179/p182/p186/p187 与 fast gates 全绿；新门禁建议 `scripts/e2e-p188-columnar-streaming.sh`（P1 流式输出/状态/多批/恢复/回退）与 `scripts/e2e-p189-collect-array.sh`（collect/数组/阶段合并）；
- 性能数字只报告、不作 pass/fail（P17）。

## 7. 风险与需要确认的决策

1. **默认 engine 选择**：建议 `pipeline run` 默认 `auto`（支持子集自动列式，否则回退），并提供 `--engine row` 强制行式用于对拍；这会改变默认执行路径，需在 README 决策与用户指南明确。
2. **状态恢复范围**：首批只支持 lag/acc_sum、alpha EWMA、count 窗口滚动聚合；其余状态算子/时间窗回退行式；已有状态主题且不兼容时回退而不是报错重建。
3. **collect/数组支持工作量**：这是六段旧 collect 链路提速的必要项，需扩展列式表类型与表达式编译器；不硬编码 27 因子。
4. **六段独立进程的物理上限**：不合并阶段就无法达到 40ms；需要确认是否接受“合并/单进程”作为几十毫秒目标的前提。
5. **默认 fsync**：不为了性能静默关闭；`--no-fsync` 仅作为显式选项（`pipeline batch` 已有），`pipeline run` 若增加也需同样显式声明。
