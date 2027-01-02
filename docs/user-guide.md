# moonflux 实用文档（操作手册）

> **定位**：面向使用者与运维——从源码构建到跑通第一个管道，到多节点集群、安全配置与故障排查。**规约依据**：AGENTS.md §10（引用与证据规范）；**边界声明**：本文只讲"怎么用"；架构原理见 [`architecture.md`](architecture.md)，能力与状态的完整清单见 [`feature-matrix.md`](feature-matrix.md)。所有示例在 macOS/Linux + OpenSSL 环境可复现。
>
> **日期**：2026-09-25 · 对应版本：P0–P26

## 1. 构建与自检

```bash
cd ~/workspace/moonflux
moon update                         # 首次克隆必须：取 registry 索引（见下）
moon build --target native          # 产物：_build/native/debug/build/apps/moonflux/moonflux.exe
moon test --target native           # 274 项
moon test --target wasm-gc          # 174 项（内核全后端）
scripts/gates.sh                    # 全量门禁（54 步）；scripts/gates.sh fast 跳过 E2E
```

- **`moon update` 是首次克隆的前置步骤**（CI 首跑实测）：唯一的依赖 `dimon-83/mbel@0.6.1` 的**源码已随仓库 vendored** 在 `.mooncakes/`（随 git 追踪），但 moon 解析依赖仍要过 registry 索引——索引不在时每条 moon 命令都报 `Failed to resolve registry dependency dimon-83/mbel: module was not found in the registry`（`--frozen` 也一样失败）。moon 自己会提示 `you may need to run 'moon update'`。
- **工具链必须与 CI 同版本**（决策 51）：CI 装 MoonBit 的 `latest`（版本化下载 URL 被 CDN 403，钉不住旧版），仓库的格式以该版本为准——两个格式器方向相反（新版给结构体字面量补尾随逗号、旧版删掉），因此**旧版本地工具链会让 `moon fmt --check` 朝相反方向报红**，`moon info` 也会把这些 `.mbti` 改回去。升级一条命令：`moon upgrade`（升级后重跑 `scripts/gates.sh fast` 确认 12 步绿）。

- **预编译安装（最终用户推荐；不需要 MoonBit 工具链或 C 编译器）**：GitHub Releases 提供 Linux x86_64 与 macOS arm64 的 native 归档，一行安装：
  ```bash
  curl -fsSL https://raw.githubusercontent.com/dimon-83/moonflux/main/scripts/install-from-release.sh | sh
  # 固定版本 / 指定前缀（环境变量作用于 sh，不是 curl）：
  curl -fsSL https://raw.githubusercontent.com/dimon-83/moonflux/main/scripts/install-from-release.sh \
    | MOONFLUX_VERSION=0.1.10 MOONFLUX_PREFIX="$HOME/.moonflux" sh
  ```
  安装器下载 `moonflux-<version>-<os>-<arch>.tar.gz` 与 `.sha256`，校验后安装到 `$MOONFLUX_PREFIX`（默认 `$HOME/.moonflux`），包装器在 `$MOONFLUX_PREFIX/bin/moonflux`。归档在打包时若带 libwasmtime（`lib/libwasmtime.*`），包装器会自动把 `MOONFLUX_WASMTIME_LIB` 指向它，用户无需另外安装 wasmtime；native 内置算子不依赖它。**目标机不需要 MoonBit 工具链。**
- **从 mooncakes 安装（源码路径，面向开发者）**：`moon install dimon-83/moonflux/apps/moonflux`（默认落到 `~/.moon/bin/moonflux`，本机需 MoonBit 工具链与 native 构建环境；二进制已内嵌 wasm 运行时算子，首次解析时解包到 `$HOME/.moonflux/operators/<version>-<id>/`，**无需**再执行 `scripts/build-operators.sh`）。`mooncakes` 是 MoonBit 的**源码 registry**，`moon install` 必然在目标机编译；上游 [moonbitlang/moon#2269](https://github.com/moonbitlang/moon/issues/2269) 正在讨论预编译 CLI 分发。因此最终用户应使用上面的 GitHub Releases 路径，mooncakes 路径留给需要从源码构建的开发者。
- CLI 是**单二进制多子命令**：`serve`（单机 all-in-one）、`spu`（数据节点）、`sc`（控制面）加上各运维子命令，都从同一个 `moonflux.exe` 出。
- 门禁脚本默认测 **debug** 构建（`moon build --target native` 的产物）；`MOONFLUX_EXE` 可指向任意构建，但别把门禁指向一个碰巧存在的旧 release——它曾让一次门禁跑在上一轮的二进制上。

**版本化产物、安装、升级与回滚（第一步；边界见 `production-readiness.md` §3.2）**：

```bash
moonflux.exe version                               # moonflux 0.1.10（= 仓库 VERSION）
MOONFLUX_WASMTIME_LIB=/path/libwasmtime.* scripts/package-release.sh  # dist/moonflux-0.1.10-<os>-<arch>.tar.gz + .sha256（含 lib/ 可选）
scripts/package-release.sh --sign-key release-key.pem  # 同上 + 分离式 .sig（openssl dgst -sha256 -sign）
scripts/install-release.sh install --prefix /opt/moonflux \
  --archive dist/moonflux-0.1.10-<os>-<arch>.tar.gz --sha256 dist/moonflux-0.1.10-<os>-<arch>.tar.gz.sha256 \
  --verify-key release-pub.pem                   # 给了公钥就必须有 .sig 且验证通过
/opt/moonflux/bin/moonflux version            # 包装器按当前 release 的 VERSION 报告
scripts/install-release.sh upgrade --prefix /opt/moonflux --archive <new.tar.gz> --sha256 <new.sha256>
scripts/install-release.sh status --prefix /opt/moonflux
scripts/install-release.sh rollback --prefix /opt/moonflux
```

- 归档含 `bin/moonflux-bin`、`operators/<pkg>/<artifact>`（`operator list/describe` 通过 wrapper 设置的 `MOONFLUX_OPERATORS_DIR` 找到它们）与 `VERSION`；打包时若设置了 `MOONFLUX_WASMTIME_LIB` 还含 `lib/libwasmtime.*`，安装包装器会在 `MOONFLUX_WASMTIME_LIB` 未指定时自动使用它。校验和与归档不一致按名拒绝。
- 升级保留旧 `releases/<version>`，`current` 是符号链接，回滚只切链接；spec 里显式写 `_build/wasm/...` 的模块路径仍按进程 cwd 解析（安装不重写 spec）。
- 签名是**可选**的：不给 `--verify-key` 仍可安装，但归档旁存在 `.sig` 时会明确警告 `NOT checked`；给了 `--verify-key` 则缺签名/坏签名/换公钥都按名拒绝且不动 `current`。`.sha256` 只证明与随附摘要一致（两者可一起被替换），签名证明**谁签的**；不提供密钥管理/吊销/时间戳。
- **未做**：完整跨版本协议矩阵与自动滚动升级（手动滚动升级探针见决策 203，认证/双向 TLS 混版探针见决策 206）、内置 wasmtime（`libwasmtime` 需宿主提供）。

## 2. 五分钟上手：单机管道

```bash
# 1) 一份管道 spec：文件源 → 主题 → stdout
cat > demo.json <<'EOF'
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "demo" },
  "spec": {
    "source": { "type": "file", "path": "in.txt" },
    "transforms": [],
    "topic": { "name": "events" },
    "sink": { "type": "stdout" }
  }
}
EOF
printf 'hello\nworld\n' > in.txt

# 2) 起一个单机 broker（data-dir 存日志与元数据）
moonflux.exe serve --data-dir .moonflux-data --listen 127.0.0.1:19420 &

# 3) 应用管道（发布期静态检查：语法/未知函数/未知变量/类型错误在此拦截）
moonflux.exe pipeline apply -f demo.json --data-dir .moonflux-data

# 4) 生产与消费
moonflux.exe produce --topic events --file in.txt --remote 127.0.0.1:19420
moonflux.exe consume --topic events --remote 127.0.0.1:19420
#  0	<ts>		hello
#  1	<ts>		world
```

规则热重载：改完 spec 再 `apply` 即可，`serve` 按 `topology.json` 的纳秒 mtime 自动换入，**无需重启**；带表达式的变换作用于消费/回放路径，所以**历史数据按当前规则重现**。

### 离线列式批处理（`pipeline batch`，决策 287）

`pipeline batch --spec spec.json [--trace] [--no-fsync]`（`-f` 等价于 `--spec`）是**显式**离线列式执行模式：一次读入文件源、在类型化列上执行受支持的原生子集、一次写出文件汇；没有 broker、data-dir、状态主题、watermark、DLQ、wasm 或 outbox。它不会自动替换 `pipeline run`，FlowSpec/runner 也不会调用它。`--stages s1.json,s2.json,...` 把多条旧阶段规格合并成一条链、一个进程、一趟执行（见下文“阶段合并”）。

**支持子集与边界**

- 源只能是 `file`，汇只能是单个 `file`；`sources`/`cursors`/`state`/`state_scope`/`dead_letter`/`outbox`/`watermark` 及 `--data-dir`/`--control`/`--remote` 等流式参数一律按名拒绝（`--stages` 合并时各阶段规格中的 `state` 会被忽略，见下）。
- 第一个 transform 必须是带 `unnest` 的 `mbel-record`（行引擎 prelude 语义权威；直接的 `payload.<path>` unnest 与常见 `item[i]`/`item.<field>`/`float`/`int`/`replace` 标量投影走列式快路径，其他形状自动回退行引擎）。
- 后续 `mbel-record` 支持标量表达式与数组/高阶表达式两套（同一节点内可混用）：标量为 `payload.<数值字段>`、数值/字符串字面量、`+ - * /`、比较、`?:`、一元 `-`、`abs/sqrt/max/min`；数组表达式为 `let` 绑定/序列、数组切片 `arr[a:b]`、下标 `arr[i]`、`mean/sum/max/min/abs/sqrt`、`map/filter/count/find/findIndex/findLast/findLastIndex/all/any/none/one`、谓词 `#`/`#index`（如 `map(c, abs(# - m))`、`count(rets, # > 0)`、`let h = payload.highs; findIndex(h, # == max(h))`）、三元与 `nil`。字符串字段仅直接透传或字符串字面量；`filter` 必须是布尔比较/三元；project 不支持布尔/对象结果。数组表达式不支持 `arr[.expr]`、`#acc`、reduce/sortBy/groupBy、`median` 等（流式 auto 回退行式；离线 batch 按名拒绝）；混合数组与标量同列不支持。
- 内置算子仅 `std.analytic@1.0.0` 的 `lag`（`ignore_null=false`）/`acc_sum`、`std.timeseries@1.0.0` 的 alpha `ewma`、`std.aggregate@1.0.0` 的 `count` 窗口聚合：支持 `collect`（输出数值数组）与全部标量滚动 op（`span` + `count/sum/avg/min/max/last_value/mad/mse/slope/argmax/argmin/lag/var/stddev/stddevs/percentile`），以及 stats-free 的 `collect/last_value/count` 直接输出；不支持 `late:drop`、非 count 窗口，以及 stats-free/滚动路径之外的 count 统计分支。其余算子/transform 按名拒绝。
- 输入行序即事件顺序；不校验 timeseries 时间字段/乱序（需要流式迟到、状态续算或 watermark 语义时用 `pipeline run`）。数值列是 IEEE-754 double（整数需在 ±2^53 内保持精确；超出范围的 mbel 整数型语义未承诺，必要时用行式引擎）；不读/不写状态主题，跨运行无状态。
- 输出是 JSONL，字段顺序与数值文本与同 spec 的 `pipeline run` 逐字节一致（`collect` 数组按 `[a,b,...]` 输出）；整条链成功后才打开文件汇（计算错误不会新建输出文件；空输出不打开汇，与行引擎 file sink 一致）。
- `--trace` 把 prelude 与逐 transform 阶段耗时写到 **stderr**；成功摘要固定为一行 stderr；stdout 不承载数据。`--no-fsync` 只显式跳过写盘后的 F_FULLFSYNC/fsync 屏障（默认 durable），不改变数据字节。

**阶段合并（`pipeline batch --stages`，决策 295）**

`pipeline batch --stages s1.json,s2.json,...` 是旧多进程阶段拓扑的显式单进程合并：按顺序读入各阶段 spec，要求每个阶段都是合法的离线批阶段、且 `stages[i].source` 等于 `stages[i-1].sink`；把所有 transforms 拼接成一条链，从第一个阶段的源读一次、只写最后一个阶段的 sink。各阶段为流式写的 `state.topic` 在单趟离线运行中没有持久意义，因此被忽略（不读不写状态主题、不跨运行续算；各状态算子按节点索引独立计算并在本趟内保持顺序）。`--stages` 与 `--spec`/`-f` 互斥；路径不匹配、`--stages` 空路径、阶段包含离线不支持的参数/transform 均按名拒绝且不产出输出。旧六段独立命令保持兼容；不传 `--stages` 时不会自动合并。需要流式状态续算时，请把它们写成一条 streaming spec 走 `pipeline run`，或分别运行（此时六进程固定开销仍在）。

**实测（Apple M5 Pro、release、1250 根日线 → 1191 行 × 27 因子、1.17MB，输出与 0.1.5 参考逐字节一致）**：旧 collect 六段链合并后 `--stages` 默认 fsync 中位 **33.28ms**、`--no-fsync` **28.93ms**（内部 28–32 / 24ms；prelude 1–5、transforms 18–20、write 7/4ms）；未合并六段 auto 中位 **189.2ms**（0.1.7 为 239.6–271.2ms）。P0 合并 collect 流水线默认 `pipeline run` **48.22ms**、factors 阶段单独 **48.79ms**；旧 `pipeline batch --spec` 非 collect P1 链仍为 16.5ms/12.3ms（见上）。门禁 `scripts/e2e-p187-columnar-batch.sh`（6 腿：行式字节对拍、batch=50、`--no-fsync`/`--trace`、空输入、prelude 回退、拒绝项）、`scripts/e2e-p190-collect-array.sh`（6 腿：collect/数组表达式与已知值、直接数组输出、批大小、续算、`--stages` 合并、回退/拒绝）与 `scripts/e2e-p186-aggregate-rolling.sh`。

**分布式 stage（决策 337）**：`pipeline stages -f spec.json --stages N [--targets worker-a,worker-b] [--data-plane local|cluster] [--format plan|set]` 把一份**线性** PipelineSpec 的 transforms 按连续区间拆成 N 个普通 stage 任务（`<name>-stage-0..N-1`，2..16 且不超过 transform 数），中间用 topic 继电：stage 0 保留原 source，最后 stage 保留原 sinks，中间 stage 的 sink 是 `<name>-stage-<i>-out`，下一 stage 的 source/data topic 指向它；原 spec 声明 `state` 时每 stage 派生 `<name>-stage-<i>-state`（保留原 `scope`；原 state topic 不被共享）。`--format plan` 打印每个 stage 的任务名、静态 target、transform 区间、source/data_topic/sink/state 与 generated topics / stage groups；`--format set` 输出标准 task set 文档，用既有 `pipeline apply --set` 应用（`pipeline plan --remote --set` 可只读查看）。**local 模式**：set 应用到一个共享 data dir，用 `runner --worker <target>` 分进程运行（stage 0 文件源结束即退出，下游 topic stage 常驻；中间 topic/state 是本地日志）。**cluster 模式**（`--data-plane cluster`）：要求原 source 是 topic、原 sinks 全是 topic、且 `--targets` 每 stage 一个 worker；stage 1+ 用 consumer group source（`group=<name>-stage-<i>-group`，已提交 offset 续读，重启不重放旧输出）；生成 topic 需先在集群 `topic create`；worker 以 `runner --worker <target> --control <sc> --cluster-data` 运行，并把 set 应用到各 worker 自己的 data dir（静态 target 本地放置）。**本切片不把 stage set 发布到 SC task set**：数据节点会采纳已发布任务的 chain 用于读路径变换，会与 stage 自身 chain 冲突；SC 仍负责 topic/state/group 协调与 run 登记。`--cluster-data`（`pipeline run`/`runner`）需要 `--control`，其余旧路径不变。**拒绝**：图 spec、join/as-of（具名附加源）、group 主源、`dead_letter`、cursors、watermark、`delivery.outbox`、非法 stage 数/target、长任务名、生成 topic 冲突。**边界**：仅线性 pipeline；无跨 stage 原子/全序；至少一次；cluster 模式 stage 0 topic source 与 local 中间 topic 不提交 offset（重启可能重放）；图 DAG 跨 stage 分布、SC 调度 stage 任务、自动声明 topic 未做；门禁 `scripts/e2e-p226-cluster-stages.sh`（5 腿）。cluster 示例：
```
moonflux pipeline stages -f spec.json --stages 2 --targets worker-a,worker-b --data-plane cluster --format set > stage-set.json
moonflux topic create --name <generated topic> --partitions 1 --replication-factor 1 --remote <sc>   # plan 列出的 generated topics
moonflux pipeline apply --set -f stage-set.json --data-dir <worker-a-dir>
moonflux runner --data-dir <worker-a-dir> --control <sc> --worker worker-a --cluster-data
```

**实测（Apple M5 Pro、release、1250 根日线 → 1191 行 × 27 因子、1.17MB）**：冷启动中位 **16.5ms（默认 fsync）/ 12.3ms（`--no-fsync`）**；内部中位 12ms / 8ms（prelude 1ms、其余 16 个 transform 3ms、序列化+写 7ms/4ms）。相比 0.1.6 P1 行式合并流水线 96.9ms 约 **5.9–7.9×**，输出与 0.1.5 参考逐字节一致。门禁 `scripts/e2e-p187-columnar-batch.sh`（6 腿：行式字节对拍、batch=50、`--no-fsync`/`--trace`、空输入、prelude 回退、拒绝项）与 `scripts/e2e-p186-aggregate-rolling.sh`。

### 流式列式路径（`pipeline run --engine`，决策 292）

`pipeline run --engine auto|row|columnar` 选择转换链/图执行引擎；**默认 `auto`**：链或图与数据落在受支持子集时走列式引擎，否则整批回退行式引擎（行式仍是语义权威）。`--engine row` 强制行式（用于对拍/排障），`--engine columnar` 要求列式，计划或运行期不支持时按名报错而不是回退。

**受支持子集（auto 自动启用，其余回退）**

- 首个 transform 必须是 `mbel-record`（作为 prelude：直接 `payload.<path>` unnest + 标量投影走列式快路径，其他形状自动用行引擎 prelude）；后续 `mbel-record` 支持 batch 的数值栈标量表达式与数组/高阶表达式（`let`、切片/下标、`mean/sum/max/min/abs/sqrt`、`map/filter/count/find/findIndex/all/any/none/one`、`#` 谓词、比较/三元/`nil`；filter 仍须布尔比较/三元；字符串仅直接透传/字面量；不支持函数集、`on_error=dead_letter`、布尔/容器 project、`median` 等未覆盖函数——遇到不支持形状时 auto 回退行式）。
- 内置算子仅 `std.analytic@1.0.0` 的 lag（`ignore_null=false`）/acc_sum、`std.timeseries@1.0.0` 的 alpha EWMA（仅 `time_format="epoch_ms"`）、`std.aggregate@1.0.0` 的 count 窗口聚合：支持 `collect` 数组 + 标量滚动分支（`span` 或 mad/mse/slope/argmax/argmin/lag），以及 stats-free 的 `collect/last_value/count` 直接输出；非滚动统计 count 分支暂回退行式。
- 链中至少含一个受支持状态算子，并声明 `state.topic`；状态从状态主题按行式命名空间恢复，更新按行式 call-piece 顺序（`MOONFLUX_OP_BATCH_RECORDS`）与首见 key 顺序产生，在整链成功后、sink flush 成功后随既有 sink-first 路径提交。
- 以下一律回退行式（`--engine columnar` 则按名拒绝）：wasm/join/as-of/callout/regex/scalar、非 count/滑动/时间窗聚合、`late:drop`、iso8601 timeseries、watermark/idle/EOF 配置、不支持的数组表达式（如 `median`、`arr[.expr]`、`#acc`、reduce/sortBy/groupBy）、非滚动统计 count 分支、状态解析失败、乱序事件时间、非数值字段等。图的额外限制与字节保真规则见下方“列式图执行”。`auto` 下运行期拒绝会把同一批原样交给行式，因此错误文本、DLQ、状态与输出语义保持不变（例如 timeseries 乱序仍按行式报错且不提交状态/输出）。
- 列式路径不改变至少一次、sink-first、batch 事务边界、outbox、cursors、watermark 与 telemetry 结构（`node_ms` 仍每节点一项）；不静默关闭 fsync。性能数字只报告、不作门禁（P17）。

**列式图执行（决策 335）**：`spec.graph` 在 `--engine auto` 下对数据批尝试列式图计划，`--engine columnar` 强制要求；行式图运行时仍是语义权威。支持子集：至少一个 transform；列式子集的 `mbel-record`（filter/project/key/数组表达式；不允许 unnest、函数集、`on_error!=fail`）与 `std.analytic`/`std.timeseries`/`std.aggregate` 的同一线性列式子集；`merge` 的 `union`/`keyed`；`edge_routing` first-match/all 且边 `when` 可列式求值；`on_no_match=drop`；多个 sink。**字节保真**：每条源→sink 路径至少经过一个重建值的 transform（带 `project` 的 `mbel-record` 或受支持的状态内置算子），否则整图留在行式，因此 filter/key-only 分支保留原始记录字节给行式输出。join/as-of/wasm/callout/regex/scalar、`merge(barrier)`（宿主持久状态）、`on_no_match=dead_letter`（DLQ 原始字节）、无 transform 的 source→sink 图、watermark/idle/EOF/event-time 控制的图、实际列形状不同的收敛分支均回退行式（`--engine columnar` 按名拒绝且不写输出/状态）；EOF/finish 与空拉取由行式处理；运行期拒绝在暂存状态之前回退。列式图的输出/状态 key-value/边与节点计数器/`node_ms` 与行式对拍；仍至少一次、跨分支不原子；列式图不做分区/并行/分布化（`partitions > 1` 的图只在行式执行，见下）。

**分区/并行图执行（决策 336）**：`spec.graph.partitions`（整数 1..16，缺省 1）与可选的 `partition_by` 把一张图按 key 分成 N 个独立执行的 lane（分区/并行执行语义）。`partition_by` 是 mbel 记录表达式（与 mbel-record 投影同一前端，`payload` 绑定，结果须非 null），按求值结果 JSON 文本的 FNV-1a 64 `% partitions` 选 lane；不写 `partition_by` 时按记录 key 原始字节哈希，空 key 固定 lane 0。未配置 `partitions`/`partitions=1` 时行为、状态布局与输出字节不变，plan/view 也不显示分区信息。**每 lane 是完整独立图实例**：独立编译链（join/as-of、guest/builtin 有状态节点不跨 lane 共享实例）、独立状态命名空间 `{state_scope}/part/{p}/dag/{node}`（barrier 轮次 `__moonflux_host__/graph_merge/{state_scope}/part/{p}/{node_index}/<b64 key>`）、独立的 join/as-of 右源子集；join/as-of 只在同 lane 内匹配，两侧记录需按同一规则落到同一 lane（通常把 `partition_by` 选为 join key/业务 key）。同一批按 lane 0..N-1 调度；每个 sink 的输出按 lane 顺序拼接（lane 内保持原顺序，跨 lane 无全序）；`watermark`/`finish` 控制批到达所有 lane（空 lane 也推进状态），无控制的空 lane 跳过。计数、边计数、`dropped_by_node`、`barrier_pending` 在 lane 间聚合；`node_ms` 仍每个 transform 一项（各 lane 耗时之和）；DLQ 信封 `pipeline` 为 lane 作用域 `{task}/part/{p}/dag/{node}`。**引擎与校验**：分区图只走行式图运行时——`--engine auto` 回退行式，`--engine columnar` 按名拒绝且无输出；plan 打印 `graph partitioning: partitions=N; by=record-key|<expr>`，view 对分区图增 `partitioning`，graph diff 增 `~ partitioning: ... -> ...`，MCP `graph.partitioning` 与 plan 行一致；plan/apply/run、集群 plan/apply、节点采纳与 MCP 都用宿主 mbel 前端校验 `partition_by`（`graph partition rejected: $.spec.graph.partition_by: ...`）。**边界**：本功能交付分区/并行执行语义——lane 彼此独立、可按 lane 并行调度；当前实现在单个 `pipeline run` 进程内按 lane 顺序执行，**不启用 OS 线程/子进程级物理并行**，也不是分布式 stage；仍至少一次、跨 lane/分支/多 sink 不原子；改变 `partitions`/`partition_by` 是状态布局变更，旧状态行不会迁移或清空（新布局从空状态开始，需要连续状态时停写并清理/迁移到新 state topic）；不声明性能数字。门禁 `scripts/e2e-p225-graph-partitioned-parallel.sh`（8 腿）。

**实测（Apple M5 Pro、release、1250 根日线 → 1191 行 × 27 因子、1.17MB）**：P1 17-transform 默认 `pipeline run` 中位 **32.55ms**（0.1.7 行式 103.4ms；apply 10ms vs 84ms），P0 合并 collect 流水线 **48.22ms**（0.1.7 145ms；apply 26ms），factors 阶段单独 **48.79ms**（0.1.7 127.1ms）；输出与 0.1.5 参考逐字节一致，state topic 的 key/value 在 `MOONFLUX_OP_BATCH_RECORDS=2/17/50` 下与行式逐字节一致（P1 与 P4-3 合成 collect 链均对拍）。门禁 `scripts/e2e-p188-columnar-streaming.sh`（7 腿：auto/row/columnar 输出+状态对拍、批大小、拆段续算、空输入、三类回退形状、乱序拒绝、telemetry 结构）与 `scripts/e2e-p190-collect-array.sh`（collect/数组表达式、直接数组输出、批大小、续算、`--stages` 合并、回退/拒绝）。六段旧 collect 链路的阶段合并入口与最终数字见上节与 [`columnar-streaming-plan.md`](columnar-streaming-plan.md) §9.3。

**当前投递/拓扑语义（决策 260、325–328、342、343）**：`pipeline plan` 会在进程列表前打印一行 `semantics: ...`，把当前提供的能力写成契约。默认（未开 `delivery.transactional`）线性 spec 打印 `topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported`（至少一次、无 exactly-once/事务、无 leader epoch、线性链 + sink fanout）；**opt-in `delivery.transactional: true` 的窄闭包事务线性 spec 打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; ...; sinks=<N>; outbox=off` + `transactional: opt-in; ...` detail 行（C4 单 sink 为 `sinks=1`/`sink=topic:<name>`；C5a N>1 为 `sinks=topic:<a>,topic:<b>` + `progress/state/all sinks committed in one transaction`；见 §7.5）**；**C5a 起 opt-in `delivery.transactional: true` 的 `spec.graph` 事务图打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; ...; topology=general-dag; ...; dag_atomicity=supported; ...; sinks=<N>; outbox=off` + `transactional: opt-in; topology=general-dag; ...; progress/branches/state/all sinks committed in one transaction` detail 行（见 §7.6）**；默认/非事务 opt-in `spec.graph` 打印 `topology=general-dag; branching=edge-routing; edge_routing=<first-match|all>; general_dag=supported; dag_atomicity=unsupported`，并列出节点/边（带 `when`）。`delivery.outbox` 可以让崩溃后只续传未完成 sink（需接收端幂等），它不改变“至少一次/无事务”的结论；多 sink fanout 只重试失败 sink；图的各分支同样按 sink 记录进度，但**默认/非事务路径**跨分支/多 sink 不原子（C5a 的 opt-in 事务图在同一事务内提交非空 sink）。spec 里写 `exactly_once`、`transactions`、`delivery.exactly_once`、`leader_epoch`、`nodes`、`edges`、`branches` 仍会在 apply 期被当作未知字段拒绝；**`delivery.transactional` 是 C4/C5a 的 opt-in 窄闭环（不再是 unknown-field；不支持形态按 `$.spec.delivery.transactional` / `$.spec.graph.*`: `[unsupported-transactional]` 按名拒绝，见 §7.5/§7.6）**；通用图只通过 `spec.graph` 表达，且仍拒绝环（**C5a 起 `spec.graph` 可携带 `delivery.transactional` 进入单 lane 事务闭包，不再无条件拒绝**）。`merge` 节点支持 `mode:"union"`（原有语义）、`"keyed"`（按记录 key 分组后输出，不等待：key 首见顺序、同 key 内边序/记录序）与 `"barrier"`（每个 key 等到所有入边各至少一条后按边序整组释放；需 `spec.state.topic`，未完成的轮次作为持久状态跨运行保留，EOF 时以 stderr 与 telemetry `barrier_pending` 报告而不伪造输出）；keyed/barrier 要求记录带非空 UTF-8 key，barrier 至少 2 条入边，单 key 暂存上限 1024 条；通用 keyed/barrier join（窗口/多侧匹配）仍未实现。集群口径同样接受同一个 graph 文档：`pipeline plan --remote`（只读计划，加 `--set`/`--replace` 对应发布形态）、`pipeline apply --remote`（单 spec 与 `--set`）、`pipeline list --remote`、节点采纳后本地 `pipeline run --name`；SC 发布、plan 与节点采纳都会拒绝非法边条件，节点拒绝时保留原有任务集。**集群 plan/diff（决策 332）**：`pipeline plan --remote <sc> -f <spec> [--set|--replace]` 只读对比 SC 已存任务集，输出 `cluster task set plan (base revision N; mode ...)`、按任务 `pipeline <name> (cluster; add|update|replace|unchanged|remove)`（变更任务沿用本地任务/图 diff 词汇）、`summary: ...`、`cluster_revision=<N>` 与 `plan_id=<sha256:...>`；不写 `pipeline.json`、不 bump revision。`pipeline apply --remote <sc> --plan-id <id>` 会重算并比对 `plan_id`，不一致按 `stale_plan:` 拒绝且不写；不带 `--plan-id` 的 apply 行为不变。`plan --remote` 只接受单 spec 文件（不支持 `--points` 机群展开）；本地 plan 仍只做 upsert 对比；stale 检查不是事务/CAS。MCP 口径同样接受 graph（决策 333）：`moonflux_pipeline_plan`/`apply` 复用同一解析与发布期校验，plan 返回 `topology`/`graph`/结构化 diff/`topology_switch` 与共享 `plan` 行（graph plan 无 `processes`），`plan_id` 绑定整份 graph 文档与 data dir；仅本地 data dir，不支持远程/`--replace`/`--set`/`--points`。图的 spec/运行语义见 [`dag-b1-design.md`](dag-b1-design.md) 与 [`dag-b2-runtime.md`](dag-b2-runtime.md)；EOS/事务、leader epoch 与跨分支原子的候选设计与重审门槛见 [`architecture-semantics.md`](architecture-semantics.md)（决策 260）；p172 是契约守门，不是这些能力的功能门禁。

**生产应答的持久性等级（acks）**：`produce` 的默认应答是 **leader 本地落盘**（fsync）之后返回的，等同 Kafka 的 `acks=1`——它保证"记录在 leader 的日志里"，**不保证**"已经在每个副本上"。leader 在副本拉取之前死亡、且一个落后的副本被提升时，这段已应答但未复制的尾部会被截断（截断量会被报告）。需要更强保证的调用方有三种显式选择：`produce --wait-committed [--wait-ms N]`（默认 5000 ms）等待**水位**（`hw`，所有副本）覆盖本批；`--acks all` 是它的同义写法；`--acks quorum [--wait-ms N]`（决策 246）只要求**声明副本集合的严格多数**（`replicas/2+1`，leader 计入，离线副本仍计入分母）持久化本批，因此 3 副本中 1 个 follower 停机时仍可按 2/3 成功，而 `--acks all` 会被离线副本压低的水位卡住并超时。quorum 等待向 leader 查询副本进度，超时以结构化错误给出 `acked/replicas/quorum/leader_leo/target`。`--acks leader` 显式选择默认语义（与 `--wait-committed` 同时出现按名拒绝）；`--acks quorum` 与 `--wait-committed` 同时出现也按名拒绝（想等全部副本用 `--acks all`）。本地单副本模式两类等待都立即满足并打印说明。边界：quorum 是多数派持久化应答，不是线性一致保证，也不改默认 ack、复制方向或选举；仍无 leader epoch，等待期间不自动跟随新 leader，超时后需重试并重查 leader。

**大文件与大记录（P15）**：`produce` 对文件大小没有人为上限——记录按 4 MiB 一批发送（本地与远端同一套逻辑），偏移在到达序上连续，所以一次发送仍然只报一个区间；消费端按服务端给出的窗口推进，`consume` 会把一个分区**读干**再退出（不再有"一次最多读一百万条"的静默截断）。两条硬边界要知道：单条记录的 key/value 上限 4 MiB（生产者在自己进程里**按名字**拒绝，不会丢给服务端报 `ValueTooLarge`），一个批帧上限 16 MiB（服务端超限时给结构化拒绝并在日志里写明）。批之间**不保证原子**：第 3 批失败时前 2 批已经落盘——这是至少一次口径的推论。

**背压期间不误判死亡**：`pipeline run` 的源/汇失败按指数退避重试；退避睡眠期间仍每 500ms 向 run 表与消费组（以及额外 group 源）发送**只表达存活、不携带提交**的心跳，所以 sink 持续失败超过 3s 的 liveness 窗也不会把活着的 run 标成 `offline`、不会把持有分区的成员从组里清扫（不发生无谓的 rebalance）。已交付的批次才会提交进度；gen 真的移动时仍按既有 stale→re-join 路径处理。门禁 `scripts/e2e-p111-backpressure-liveness.sh`。**credit=1 的端到端背压（决策 248）**：同一 pipeline 一次只持有一个交付批——源拉取→转换→flush 全部 sink（含重试）→提交 state/outbox→下一轮才再次拉取；没有预取队列。慢 sink 因此会冻结该 pipeline 对源的继续拉取（但外部生产者仍可向源主题写入，日志可能增长，`moonflux_pipeline_topic_backlog_records` 可见）；这是单批同步信用，不是可配置的多 credit/异步队列协议。门禁 `scripts/e2e-p160-credit-backpressure.sh`。

**基准（P17）**：`benchmark produce|consume|latency --topic T [--data-dir D | --remote host:port]` 给数据面立吞吐/延迟基线——produce 报吞吐与逐批延迟直方图（`--records/--record-size/--batch-records`），consume 抽干并可用 `--verify` 校验每条值的序号头（负载下的完整性检查），latency 报 produce-ack 与 produce→consume 可见性两组直方图（`--samples`）。输出是可 grep 的 `key=value` 行；计时用单调微秒时钟。**数字是报告不是门禁**（决策 41）——同一批数据不能在空闲笔记本上过、在满载 CI 上红。改了服务端循环之后跑一次 `benchmark latency` 是最便宜的回归检查：P17 就是用它抓到「每请求 ~200 ms」的 accept 税的。

**主题与消费组，两种形态（P18）**：`topic create/list/delete` 对 `--remote <serve>`（单机）与 `--remote <sc>`（集群）都可用。单机形态：声明写入 broker 自己的元数据（与其函数集同库）；`topic list` 列**声明 ∪ 自动创建**（produce 建的主题不漏报）；`topic delete` **连带删除数据**（日志句柄先失效再删文件，重新生产从 offset 0 开始）；`--replication-factor > 1` 被拒绝——一个节点谈不了副本。**分区增长（决策 221）**：`topic alter --name T --partitions N --remote <host>` 把已声明主题的分区数只增不减地提高（1..1024，复制因子不变；缩小、相同值、未知主题按名拒绝）。这是声明变更：旧分区的索引、副本与数据不动，新分区在下一次 reconcile 被放置并指派 leader；数据节点从心跳分配视图采纳新分区；单机 `serve` 与 `sc` 都支持。**注意**：对状态主题（`spec.state.topic`）执行 `topic alter` 现被拒绝（决策 320）；需要改状态分区布局请停写后离线迁移到新主题（见 `state migrate`），不要原地扩分区。普通 topic 的新分区不会重排键控状态，需要重新分布键的管道要用显式 key→partition 映射或新主题。**消费组需要控制面**：对 serve 发组命令会得到解释性拒绝（指出跑 sc + spu 集群），不再是 `unknown command`。另外，空洞日志（压实/过滤之后）的消费在三条路径上都显示**幸存记录的真实偏移**（P18 修正：此前空洞之后的偏移会整体错位）。

**MQTT 连接器（P19，加固见决策 254）**：spec 的源/汇可以是 MQTT——`{"type":"mqtt","url":"mqtt://[user:pass@]host[:port]/topic"}`，或 `mqtts://...`；TLS 必须显式给 `?ca=<bundle>`，同时校验证书链和主机名。**源是订阅**：`pipeline run` 首拉建连并订阅，之后按批把消息追加进主题再出汇——与一次性源（file/stdin/http）不同，**它不会自己退出**（流式运行，Ctrl-C 停止）；`Quiet` 时安静等待，消息到了就交付。**汇是发布**：每条记录的值发到 URL 的 topic，URL 的 `qos`/`retain` 控制发布；源 URL 的 `qos` 控制订阅请求。可选 `qos=0/1`、`retain=0/1|true|false`、`will_topic`、`will_payload`、`will_qos=0/1`、`will_retain`；will 的载荷/QoS/retain 依赖 `will_topic`，未知参数和非法值在 apply 期拒绝。查询参数按 URL 字面量传递，不做 percent-decoding，所以值里不能有 `&`/`=`。**QoS 1 与重连**：订阅 QoS 1 时入站 PUBLISH 会先回 PUBACK；发布 QoS 1 时分配 packet id 并等待 PUBACK。已建立连接断掉时，源/汇会在同一 pull/flush 内重连并重试一次；初始连接失败仍是结构化错误，不做无限重试，重连只覆盖当前 pull/记录。边界：MQTT 3.1.1、无 QoS 2、无 MQTT 5、clean session=1 无离线队列、无 mTLS；源在把记录交给 pipeline 之前就 PUBACK，所以读取后到 pipeline 提交之间崩溃/断线可丢，整体仍为至少一次、重试可能重复；will/retain 是客户端线上字段，moonflux 不实现 broker 的保留消息存储或遗嘱触发；URL 内嵌凭据会随 spec 落入 `topology.json`，请用受信网络或 broker 侧 ACL。本地自测可用任意 MQTT broker（如 mosquitto：`mosquitto -p 1884`）；`scripts/e2e-p19-mqtt.sh` 与 `scripts/e2e-p166-mqtt-hardening.sh` 里的 `scripts/mqtt_test_broker.py` 就是独立的最小测试 broker（支持 QoS 1 推送、TLS 与断线）。

### 无重启轮转（P24）

证书过期与凭据变更不需要重启：**替换磁盘上的文件**（证书/私钥/CA，或 `<data-dir>/auth.json`），服务端在下一秒的检查中自动换入新材料。

- **新连接**用新证书与新凭据表；**已建立的连接**不受影响（保留其证书与已认证身份，直到自然断开）。
- 换坏了的文件不会宕机：服务端保留旧材料继续服务，并在 stderr 警告（启动时才是 fail-fast）。
- 观察重载：serve/sc/spu 的日志会出现 `TLS context rotated` / `credentials reloaded` 行。
- **认证开启但监听是明文**时，启动日志会明确警告凭据走明文——请加 `--tls-cert/--tls-key` 或在受信本地目录去掉 auth.json。
- 免信号垫片、跨平台，与 cert-manager 等"替换挂载密钥"的轮转流程天然契合。

### 沙箱标量函数（ABI v2，P26）

"用户提交的标量函数"跑在 WASM 沙箱里：模块导出可选的 v2 标量入口，节点注册表把函数名绑到模块，spec 用 `{"type":"scalar","function":"<名>"}` 变换逐记录调用。

```bash
# 1. 节点注册表：<data-dir>/scalar-functions.json
cat > .moonflux-data/scalar-functions.json <<'JSON'
{"revision":1,"functions":[
  {"name":"shout","module":"/path/operator-scalar.wasm","tier":"user","max_calls_per_batch":100000}
]}
JSON

# 2. spec 里引用函数名（apply 时解析绑定；未注册名或 v1-only 模块在这里被拒）
#    transforms: [{"type":"scalar","function":"shout"}]
```

- 记录值以**字符串**传给函数；函数**显式声明参数类型**（string/number/bool/array），类型不符是结构化拒绝（fail-closed，无半批输出）。
- **每批调用上限**按每次链调用拿到的记录数计（`pipeline run` 整批；serve 取数路径逐条目——上限在那条路上恒不触发，真正的界是每次一条）。
- sandbox 无导入（无时钟/无 IO/无随机）：确定性是结构事实，探针按 WAT 真相源查。
- 与 mbel 的差异：mbel 函数按调用点推断类型、属**可信资产**；标量函数必须**显式声明**类型，属**不受信输入**。两条路径的输出可互为参照（门禁里有逐字节对拍）。

**Kafka 连接器（P20，加固见决策 255/256）**：spec 的源/汇可以是 Kafka——`{"type":"kafka","url":"kafka://host:port/topic[?partition=N&from=earliest|latest|<offset>]"}`，或 `kafkas://...`。**源是消费**：`pipeline run` 首拉建连、解析元数据与起始偏移（默认 earliest），之后每拉一轮从 broker 取一批——同样是**流式运行**（Ctrl-C 停止），空应答是安静、不是结束。**多分区源（决策 298）**：源 URL 可加 `?partitions=0,1,2`（显式列表，去重排序；`partition` 与 `partitions` 互斥）；连接器为每个分区建立一个独立读取器并轮转拉取，记录顺序在分区内保留、跨分区不保证。带组时每个分区作为独立成员加入同一 `moonflux/single-partition` 组（仍不是 Java consumer 的 range/sticky 协议）。`partitions=all` 暂不支持（须显式列出）；Kafka sink 不接受 `partitions`。**汇是发布**：每批记录打成一个 RecordBatch v2 发到 URL 的分区（默认 0）。**TLS/SASL**：`kafkas://` 默认端口 9093，必须显式给 `?ca=<bundle>` 并校验证书链与主机名；`?sasl=plain` 必须与 `kafkas://` 及 URL 中非空 `user:password` 合用，只支持 SASL/PLAIN；明文 SASL、缺 CA、缺凭据或未知机制在 apply 期拒绝。**acks**：`?acks=0|1|all`（默认 1）；`0` 只发送不等响应，`all` 等全部 ISR。**压缩（P25）**：产生端可在 URL 加 `?compression=gzip`；读取端按压缩列行动——gzip 批解压后解析，snappy/lz4/zstd **仍按 codec 名拒绝**，未知 codec 在 apply 期拒绝；解压输出以单一批预算为上界。**headers**：RecordBatch v2 的 record headers 会从 Kafka source 保留到 Kafka sink（顺序与字节值；null header value 与空 value 都解析为空 bytes；负 header 计数/null key/超过 1024 个 header 按名拒绝）。**Consumer group（决策 256）**：源 URL 可加 `?group=NAME`；可选 `session_timeout_ms`（默认 10000，1000..300000）、`rebalance_timeout_ms`（默认 10000，1000..600000，≥ session）、`heartbeat_ms`（默认 3000，≥100 且 ≤ session/3）。带组时先 FindCoordinator，再 JoinGroup/SyncGroup，按 `heartbeat_ms` 心跳；组已有提交偏移就从它续读，从未提交才用 `from`。成员按自用 `moonflux`/`single-partition` 协议加入：leader 按 member_id 排序分配每个固定分区，follower 得到空 assignment 时保持安静但继续心跳；重平衡时 22/25/27 会触发至多三次重加入。上一批处理结束后在下一 pull 开头 OffsetCommit 其 next_offset（至少一次；丢失 assignment 时不回写旧偏移，可能重放）。没有 LeaveGroup，退出后靠 session timeout 清成员；组源可被 run 重试。**Kafka 事务（C5b，决策 344；connector 级边界）**：sink URL 可加 `?acks=all&transactional=true&transactional_id=ID`（ID 1..255 非空；每次 flush = 该 sink 单分区上的一个 Kafka 事务：InitProducerId(transactional_id) → AddPartitionsToTxn → Produce v3 事务位 → EndTxn commit；broker error 除 47 外 abort+reset+epoch+1 重发；Produce/AddPartitions 传输失败 reset 重发；EndTxn(commit) 应答丢失不 init、同 epoch 重复 EndTxn（幂等，不重复）；47 fenced 停到重启并报 `produce: producer fenced (error 47): another producer took over the transactional_id; this sink stops until restart`；48 invalid transaction state）；source URL 可加 `?isolation=read_committed|read_uncommitted`（默认 read_uncommitted；Fetch v4 isolation_level 1/0；broker 隐藏 aborted/open 事务批）。角色/形状在 apply 期按名拒绝（source 带 `transactional`/`transactional_id`、sink 带 `isolation`、`acks!=all`、缺/多 id）；事务 sink 连接探针额外要求 AddPartitionsToTxn v0 与 EndTxn v0（缺失按名拒绝 `broker does not advertise AddPartitionsToTxn v0`）；普通 Kafka sink 不要求。**边界：这是 Kafka 自己的事务（connector 级），不是与 Moonflux 内部事务合一的 atomic commit；无 2PC；`delivery.transactional: true` 的流水线闭包仍拒绝 Kafka sink（只用内部 topic sink）；Moonflux offset/state 与 Kafka 输出不原子；`?group=` Kafka 源 OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）；每次 flush 一个 Kafka 事务、单分区、无多分区/跨 flush 事务；外部 HTTP/MQTT/WS/file/DB sink 仍只有 outbox + 接收端幂等**；详见 §7.7。**边界**：不是标准 Kafka consumer 组互操作（不能用 Java range/sticky 消费者同组）；多分区源须显式 `partitions=0,1,2`（无 `all` 自动发现、记录不带分区列、跨分区无全局顺序、每分区各自至少一次提交）；无 static membership/group admin/组 lag 指标；**307 起 opt-in idempotent producer、344（C5b）起 connector 级 Kafka 事务 producer + source `?isolation=read_committed`（无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink；TxnOffsetCommit 未做）**；SASL 仅 PLAIN over TLS（无 SCRAM/OAUTHBEARER/SASL_PLAINTEXT/mTLS）、无 CA 热轮换；`acks=0` 可能丢消息；没有 headers 过滤或专项大小上限。连上先做版本探针（SASL 连接先做 SaslHandshake/PLAIN，再发 ApiVersions；带组时额外要求组 API 版本）。本地自测需一个真实 broker（本仓库门禁用 `scripts/kafka_test_broker.py` 这个最小实现，支持 TLS、SASL/PLAIN、acks=0、headers、seed data 与组协调器）。

**WebSocket 数据 connector（`ws`，决策 258 客户端；`ws-server` 决策 259 入站服务端）**：独立于 `serve --ws` 的浏览器 MFS 传输。**source**：`{"type":"ws","url":"ws://host:port/path","headers":{...},"send":"..."}`（`wss://` 必须给显式 `ca`）；握手后可选发送一条初始 text，之后每个完整 text/binary 消息成为一条 record，处理 ping→pong、分片和 close；无消息返回 Quiet，源 retryable。**sink**：`{"type":"ws","url":"ws://...","headers":{...},"frame":"binary"}`；每条 record 的 value 发一个消息；`binary` 是缺省（保留任意字节），`frame:"text"` 要求合法 UTF-8 并先校验整批。握手头（Host/Upgrade/Connection/Sec-WebSocket-*）由 connector 管理，不能放进 headers；URL 不允许内嵌凭据（用 headers）；wss 无 ca、ws 带 ca、坏 frame/URL 在 apply 拒绝。门禁 `scripts/e2e-p170-ws-connector.sh` 覆盖明文 source/sink、wss 与拒绝路径。**入站接收器**：`moonflux ws-server --listen 127.0.0.1:PORT --topic ws-in --data-dir DIR --secret S [--path /ws] [--ack]`（或用 `--control SC` 写集群 topic）；只接受带 `Authorization: Bearer S` 或 `X-Webhook-Secret` 的 GET WebSocket upgrade。每个 text/binary 消息作为一条 record（分片重组、ping→pong、close），`X-Moonflux-Key` 握手头作为该连接的 key；默认不确认，`--ack` 时每次 append 成功后发 text `{"accepted":1}`。密钥可用 `MOONFLUX_WS_SECRET`。门禁 `scripts/e2e-p171-ws-server.sh` 覆盖认证、分片/二进制、ack、topic key 与 401/400 拒绝。**边界**：source/sink 是客户端角色；入站 `ws-server` 与独立服务端推送 `ws-push` 见下文；`ws-server` 是明文 WS 桥（无 TLS termination/mTLS），无 sender 去重/持久队列、per-message key、消息批/JSON 拆条或 metrics；`serve --ws` 仍是浏览器 MFS 传输，不是数据 connector。没有 subprotocol/扩展、source 内自动重连、sink 服务端 ping 处理或 FlowSpec/编辑器暴露；一个 record 对应一个 WS 消息。


**服务端推送/订阅（`ws-push`，决策 261）**：`moonflux ws-push --listen 127.0.0.1:PORT --topic T (--data-dir DIR | --control SC) [--secret S] [--path /ws] [--from end|beginning|offset:N] [--frame binary|text]`。认证握手同 `ws-server`；外部客户端连入后订阅该命令绑定的单个 topic，服务端将每条 record 的 value 推成一条 WS 消息（默认 binary，`--frame text` 要求合法 UTF-8 并先校验取到的窗口）。`--from` 默认 `end`（从当前末尾开始），`beginning` 或 `offset:N` 重放已有记录。**订阅者共享服务器游标**：新连接从当前游标加入，不补发已推记录；没有 ack、per-subscriber 游标、持久队列或恢复；断开/被丢弃的订阅者可能漏记录；没有订阅者时游标不前进（积压保留）。慢订阅者有有界 outbox：任一订阅者积压到 1MiB 时暂停共享游标，达 8MiB 或 5s 无写入进展就断开该订阅者。边界：明文 WS 监听（无 TLS termination/mTLS），无 subprotocol/扩展、FlowSpec/编辑器、metrics 或逐订阅者授权；集群模式启动时解析 leader，运行中 fetch 失败退出、不自动换 leader；`ws-push` 不是 PipelineSpec sink，也不承载 `serve --ws`。门禁 `scripts/e2e-p173-ws-push.sh` 覆盖本地/集群、beginning/end/offset、text、双订阅与拒绝路径。

**HTTP API source（`http_api`，决策 252/280）**：除旧的行式 `http` GET 源外，新增 JSON API 源 `{"type":"http_api"}`，覆盖“token 登录 → POST 查询 → 分页取 JSON”的常见 REST 路径；响应支持 `Transfer-Encoding: chunked`，位置数组行可用 `array_fields` 映射成对象：

```json
{"type":"http_api","url":"https://api.example.com/query","method":"POST",
 "body":"{\"query\":\"items\",\"page\":{page},\"size\":{size}}",
 "auth":{"token_url":"https://auth.example.com/token","method":"POST",
   "body":"grant_type=client_credentials&client_id=${API_ID}&client_secret=${API_SECRET}",
   "token_field":"access_token","expires_in_field":"expires_in"},
 "response":{"format":"json","items":"data.items","key":"id"},
 "pagination":{"mode":"page","start":1,"size":100,"max_pages":1000},
 "min_request_interval_ms":100}
```

- `method` 支持 GET/POST；`body`/`url`/headers 可含精确占位符 `{page}`、`{offset}`、`{cursor}`、`{size}`；JSON 字符串里使用 `{cursor}` 时请自行写引号。
- `auth` 的 token URL 是独立 POST/GET 请求；`auth.body`/headers 中的 `${VAR}` 只在该请求时从节点环境展开，缺变量按名失败；token 在进程内缓存、按 `expires_in` 与 `refresh_before_ms` 提前刷新，遇到 401 会重新认证并重试当前业务请求一次。HTTPS 仍需显式 `ca`；没有隐式系统信任库。
- `response.items` 是点分隔 JSON 字段路径（空=根数组）；每个 item 一条 record，`response.key` 可作为 record key。`format:"lines"` 保留按行记录。响应支持 `Transfer-Encoding: chunked`（分块、chunk extension、trailer；连接 keep-alive 时在终止块后停止读取），明文与 HTTPS 共用；其它 transfer coding 按名拒绝。只解 chunked，不处理 `Content-Encoding: gzip`。
- **数组行适配**：若 item 是位置数组（如行情 K 线 `["2024-06-06","3.970",...]`），设 `response.array_fields` 按位置映射成对象（item 长度必须与字段数完全一致），`response.array_number_fields` 可把其中指定字段的数字字符串转成 JSON number；`response.key` 在映射后的对象上提取。

    ```json
    "response":{"format":"json","items":"data.sz002164.qfqday","key":"date",
      "array_fields":["date","open","close","high","low","volume"],
      "array_number_fields":["open","close","high","low","volume"]}
    ```

    接入 `mbel-record` 时可从日期派生数值日期，例如 `"date_num": "int(replace(payload.date, \"-\", \"\"))"`。未设 `array_fields` 时 item 原样序列化（数组仍是数组）；对象 item 不要配 `array_fields`，字段数不匹配或声明数字字段却不是数字会按记录 fail-closed。
- `pagination.mode` 为 `none`（缺省）、`page`、`offset` 或 `cursor`。page/offset 必须给正 `size`，空页或短页停止；cursor 需要 `next` 字段，响应给的下一 token 写入下一次请求；`max_pages` 到达时停止并警告。`interval_ms>0` 为轮询源，按间隔重开一轮；`min_request_interval_ms` 只做请求节流，未到期返回 Quiet 不阻塞。HTTP/网络错误由 pipeline 的源重试承担（轮询源可重试，一次性源失败退出）；没有 429 Retry-After 专用处理。
- `http_api` 暂不支持 `source.cursor`（按名拒绝）和 FlowSpec（FlowSpec 仍只认旧 `http`）。旧 `http` source 的方法、轮询、行格式和 cursor 行为完全不变。

**数据库集成路线（决策 257）**：本阶段只做 **REST/PostgREST 读取桥接**，用现有 `http_api`；它**不是原生数据库连接器**，不提供数据库事务、数据库写入、upsert、原生 CDC 或数据库类型映射。PostgREST 的最小读取形态示例：

```json
{"type":"http_api","url":"http://127.0.0.1:3000/items?select=id,value&order=id.asc&limit={size}&offset={offset}","method":"GET",
 "headers":{"Accept":"application/json","Accept-Profile":"public"},
 "interval_ms":0,"response":{"format":"json","key":"id"},
 "pagination":{"mode":"offset","start":0,"size":2,"max_pages":10}}
```

`Accept-Profile` 选择 PostgREST schema；每个根 JSON 数组项成为一条 record，key 取 `id`，空/短页停止。Token 获取/刷新走 `auth`（`${VAR}` 只在 auth headers/body 展开），静态 `Authorization` 会落入 `topology.json`，优先 token endpoint 或受信网关。偏移分页需要稳定 `order`/不变表；并发写可能漏读或重读。**原生 JDBC/ODBC/CDC 本阶段不做**：外部 CDC 的方向是 Debezium/Kafka Connect→Kafka→现有 Kafka source；当前 Kafka source 每个源固定一个分区，多分区 CDC 还需按分区部署或补多分区源。完整矩阵、边界和将来评审门槛见 [`database-integration.md`](database-integration.md)；门禁 `scripts/e2e-p169-postgrest-bridge.sh`。

**HTTP 入站 webhook receiver（决策 253）**：需要外部系统主动 POST 时，运行独立的 `moonflux webhook`（它不是 pipeline source）：`moonflux webhook --listen 127.0.0.1:PORT --topic T --data-dir DIR --secret S`（集群目标用 `--control SC`）。只接受 POST 到 `--path`（缺省 `/webhook`）；必须配置共享密钥（`--secret` 或 `MOONFLUX_WEBHOOK_SECRET`），请求带 `Authorization: Bearer S` 或 `X-Webhook-Secret: S`；`X-Moonflux-Key` 会作为这批记录的 key。`--format json`（缺省的 JSON 对象或顶层数组）、`ndjson`（每行合法 JSON）或 `raw`（整个 body 一条）决定记录映射。接收器在 append 到目标 topic 成功后返回 `202 {"accepted":N}`，失败 503；body 上限 4 MiB，最多 10000 条记录；没有 TLS（放在受信网络或 TLS 终止代理后）、没有 sender 幂等/持久队列，集群目标主题需先声明并有 leader。它是“入站 POST → 主题队列”的桥，下游继续用 `topic`/`group` source 消费。

**file sink（决策 253）**：PipelineSpec 可声明 `"sink":{"type":"file","path":"/var/data/out.jsonl"}`（或放进 `sinks` 数组作为多路输出之一）；每个记录的 value 追加一行，父目录自动创建，重复运行不截断。它是 pipeline 进程所在主机的普通文件，**不参与集群复制**，不写 key/headers，也没有 fsync/原子 rename/日志轮转；需要这些保证时使用 topic sink 或外部管道。`path` 只能用于 file sink，其他 sink 带 `path` 或 file sink 缺/空 path 都在 apply 期按名拒绝。

**spec 形态**（`core/spec::parse_spec` 是唯一权威）：

| 字段 | 取值 |
| :--- | :--- |
| `spec.source.type` | `file`（配 `path`）· `http`（配 `url`，HTTP/1.1 支持 `Content-Length` 与 `Transfer-Encoding: chunked`；可选 `interval_ms`：0/缺省 = 一次性 GET，正数 = 按间隔轮询，轮询时不返回 `Exhausted` 而返回 `Quiet`）· `http_api`（JSON API：method/body/token/items/key/`array_fields`/`array_number_fields`/pagination；响应解 chunked；见上）· `stdin` |
| `spec.transforms[].expr` | mbel standard 方言表达式（支持 `let`、数组/字符串切片、`?:`、顶层 `if {}`；可选 `functions`：按名引用函数集） |
| `spec.transforms[].operator` | wasm 算子文件路径（配 `config`，原样透传给算子） |
| `spec.transforms[].pattern` | `{"type":"regex","pattern":"…"}`：内核自带引擎的**匹配过滤器**（可选 `"invert":true` 取反）；模式在 **apply 期编译**，不支持的构造按名拒绝（子集与边界见 `core/regex` 与案例 14） |
| `spec.sources.<name>` | 可选命名附加源（join 右输入），连接器源 file/http/stdin/mqtt/kafka；传 `sources: {name: {...}}` |
| `spec.transforms[].type="mbel-record"` | 记录级 mbel（同一 standard 方言）：`filter`/`project`/`unnest`/`key`，可选 `functions`；上下文 `payload`/`meta`/`item` |
| `spec.transforms[].type="join"` | 双输入窗口连接：`right`（sources 名）、`how`（inner/left/right/full/cross）、`on`、`window_ms`、可选 `left_time_field`/`right_time_field`/`time_format`/`functions`；输出 `{"left":…,"right":…}` |
| `spec.transforms[].type="as-of"` | 宿主侧双输入 stream-table 查询：`id`、`table`（`spec.sources` 名）、`probe_key`/`table_key`（mbel standard 方言）、可选时间字段、`time_format`、`max_versions`、`functions`；输出 `{"probe":…,"table":…\|null,"as_of":…}`；处理时可见性、需 `spec.state.topic`、仅 `pipeline run` |
| `spec.dead_letter.topic` | 可选 dead-letter topic；`mbel-record` 的 `on_error:"dead_letter"` 需要它，且必须区别于数据/状态/sink topic |
| `mbel-record.on_error` | `fail`（缺省，整批失败）或 `dead_letter`（坏记录写 DLQ envelope，好记录继续；`filter=false`/空数组不算错误） |
| `spec.topic.name` | 主题名（白名单校验，`core/spec::valid_topic_name`） |
| `spec.sink.type` | `stdout` · `file`（配 `path`，按行追加 value）· `http`（配 `url`；HTTP sink 可选 `breaker_failures` + `breaker_cooldown_ms`，两者必须同时给且为正整数，缺省关闭） |

**as-of / stream-table（决策 275）**：`spec.transforms` 新增 `type:"as-of"` 的宿主侧双输入查询。`table` 指向 `spec.sources` 中的表流，`probe_key`/`table_key` 给出 mbel key 表达式；`max_versions` 保留最近 N 个不同有效时间版本，截断用 `too_old` 显式报告。每轮先吸收表更新再按当前顺序评估 probe；每条 probe 输出 `{"probe":…,"table":row|null,"as_of":{"matched":…,"status":"matched"|"no_version"|"future_only"|"too_old",…}}`，保留 probe 的 key/timestamp/headers。可见性是**处理时**、轮次敏感：晚到的表更正只影响后续 probe，不回溯改写；需要 `spec.state.topic`，仅 `pipeline run`，FlowSpec/编辑器暂未暴露，不是 exactly-once。完整边界见 [`feature-matrix.md`](feature-matrix.md) 与 README 275。

## 3. 最小集群：1 控制面 + 2 数据节点

```bash
moonflux.exe sc  --listen 127.0.0.1:19451 --data-dir sc-data &
moonflux.exe spu --id spu-a --listen 127.0.0.1:19452 --data-dir a-data --sc 127.0.0.1:19451 &
moonflux.exe spu --id spu-b --listen 127.0.0.1:19453 --data-dir b-data --sc 127.0.0.1:19451 &

# 集群口径：管道与主题声明发给控制面，数据节点经心跳拉取
moonflux.exe pipeline plan -f demo.json --remote 127.0.0.1:19451    # 只读集群计划；加 --set / --replace 对应发布形态
moonflux.exe pipeline apply -f demo.json --remote 127.0.0.1:19451
moonflux.exe topic create --name events --partitions 3 --replication-factor 2 --remote 127.0.0.1:19451

moonflux.exe cluster status --remote 127.0.0.1:19451
# 逐分区：leader / replicas / hw / leo
moonflux.exe cluster leader  --topic events --partition 0 --remote 127.0.0.1:19451
moonflux.exe cluster offsets --topic events --partition 0 --remote 127.0.0.1:19452   # 问 leader
```

- **放置与选主都是控制面的决定**：节点只上报、只采纳；写入只认 leader，打错节点会得到带 leader 地址的结构化拒绝。**扩容**：新增数据节点只承接**新声明的分区**（新主题，或 `topic alter` 新增加的分区）；已存在分区的副本集合与 leader 不会因为节点加入而被重排（决策 222——否则哈希重算可能把 RF=1 的存量分区交给空的新节点当 leader，旧数据就不再被服务）。**节点退役（决策 229）**：`cluster retire --node ADDR [--wait|--status|--cancel] --remote SC` 会先把节点上的 leader 通过既有 drain 交权、再把它的每个 follower 槽用 learner 迁移搬到负载最低的合格在线 spu，搬空后标记 retired 并排除出新放置与再均衡目标；RF=1、仍有 leader 的离线节点或无可用替换节点会按名拒绝，`--cancel` 只撤回退役自己启动的迁移与 drain，完成后不可撤销。要把某个分区的 **follower** 换到新节点，用受控迁移（决策 224）：`cluster move-replica --topic T --partition P --from A --to B [--wait|--status|--cancel] --remote SC`。B 先作为 learner 从 leader 追平（不在投票副本集里，不计入 HW），SC 在 B 的 LEO 追上 leader 后才把 replicas 中的 A 换成 B；leader 与复制因子不变；若 `--from` 是 leader 会被拒绝（先用 `cluster drain` 把 leader 移走再迁移 follower）。`--wait` 轮询到完成（20 秒上限），`--status` 查看 pending/leader/replicas，`--cancel` 在切换前撤回。**批量再均衡（决策 226）**：`cluster rebalance --to ADDR [--topic T] [--wait|--status|--cancel] --remote SC` 对一个目标节点（必须已注册且在线）在所有（或指定 topic 的）可替换分区上批量启动 learner follower 迁移：target 不在副本集合、分区有 leader 且 RF≥2 才参与（RF=1 只有 leader 的分区跳过，leader 永不被换出）；leader 保持、HW 不回退，多个分区可并行。`--status` 报 target 的 pending 迁移数，`--cancel` 撤回所有以 target 为 learner 的迁移（投票集合未改，无需回滚），`--wait` 轮询到 pending=0（20 秒上限仅为等待；迁移本身在 SC tick 中继续，被中止的迁移看 SC 日志并用 `cluster status` 核对）。**受控 leader 移交（决策 232）**：`cluster move-leader --topic T [--partition P] --to ADDR [--wait|--status|--cancel] --remote SC` 把一个分区的 leader 换到指定的已追平副本（分区缺省 0）：旧 leader 先被视图隐藏、两次心跳证明已退位后 SC 才提名 target，target 确认后完成；副本集合不变、不搬数据、无 leader epoch。`--status` 看 active/leader/target，`--wait` 轮询到完成并要求最终 leader 是 target（20 秒上限）；`--cancel` 只在提名前可用。target 必须是该分区的在线副本且按 LRS 已追平；当前 leader、未注册节点、非副本、draining/retiring/retired 节点会被拒绝；有副本迁移或 leader move 进行中的分区不能被另一个操作跨入。它只做手动逐分区移交，不承诺零停机（旧 leader 退位到 target 当选之间 leader 视图为空）；自动按 leader 数均衡由决策 233 的 `cluster rebalance --leaders [--topic T] [--max-moves N] [--dry-run] [--wait|--status|--cancel] --remote SC` 提供（规划 leader 负载差额 ≥2 的迁移，只在现有副本间移动 leader，`--dry-run` 只打印计划，`--cancel` 只在没有提名在途时撤回 leader-balance 拥有的自动 move，手动 move-leader 不受影响；`--leaders` 与 `--auto`/`--to` 互斥，`--max-moves` 缺省 8、上限 1024；仍不搬副本/数据，不自动扩缩容，也不承诺零停机）；也可用 `sc --auto-leader-balance-ms N [--auto-leader-balance-max-moves M]`（决策 239，opt-in，缺省关闭；活跃 SC 每 N ms 运行同一 leader 均衡规划，每轮最多 M 个、缺省 8，standby 不运行）。

**自动多目标再均衡（决策 228）**：`cluster rebalance --auto [--topic T] [--max-moves N] [--dry-run] [--wait|--status|--cancel] --remote SC` 由 SC 按每个节点持有的副本数（leader 也算副本，并计入在途迁移）自动规划 follower 迁移：从负载最高节点的 follower 槽移向负载最低且不在副本集合中的在线 spu，仅在差值 ≥2 时移动，最多 `--max-moves` 个（1..1024，缺省 8）；可同时指向多个目标，leader 永不移动，RF=1 分区跳过。`--dry-run` 只打印计划（`topic[p] from -> to`）不启动迁移；start 把迁移标记为 auto，`--status` 显示 auto pending，`--cancel` 只撤回 auto 迁移（不动显式 move-replica/rebalance），`--wait` 轮询 auto pending 到 0（20 秒上限）。`--auto` 与 `--to` 互斥；`--dry-run`/`--max-moves` 只能配 `--auto`。`cluster rebalance --auto` 手动调用；可用 `sc --auto-follower-balance-ms N [--auto-follower-balance-max-moves M]`（决策 238，opt-in，缺省关闭）让活跃 SC 每 N ms 运行同一 follower 均衡规划（每轮最多 M 个、缺省 8，standby 不运行）；它不做自动扩缩容、带宽限速或按字节/CPU/机架加权，也不改变 leader 分布；节点退役由决策 229 的 `cluster retire` 单独提供；自动收敛在线数据节点数到固定目标的 scale-in 由 `sc --auto-retire-target-spus N` 提供（决策 242，opt-in，只退役 surplus 且仍需通过 `retire_start` 的在线 leader/副本预检，不创建节点、不扩容、不做负载驱动的自动扩缩容）；外部 provisioner 的 scale-out 钩子由 `sc --auto-scale-min-spus N --scale-hook PATH` 提供（决策 243，opt-in：活跃 SC 最多每秒在活跃 spu 少于 N 时调用 `PATH scale-out <current> <N>`，SC 不创建节点、不等待钩子；钩子必须幂等并启动一个向同一 SC 注册的 spu，达到 N 后停止调用）；离线副本修复由决策 235 的 `cluster rebalance --repair [--topic T] [--max-moves N] [--dry-run] [--wait|--status|--cancel] --remote SC` 提供（按 topic/index 把 node table 中离线节点上的非 leader 副本槽替换为副本集外负载最低的在线 spu learner，leader 不变；`--dry-run` 只打印计划，`--cancel` 只撤回 repair 迁移，`--wait` 轮询 repair pending=0；leader 自身离线、RF=1 或无健康目标时不修，先让选举落定或提供目标后重跑；它不自动扩缩容，也不搬键空间/状态；若要让活跃 SC 周期自动修复离线副本，可启动 `sc --auto-repair-ms N [--auto-repair-max-moves M]`（决策 237，缺省关闭；每 N ms 运行同一 repair 规划，每轮最多 M 个、缺省 8；standby 不运行；手动 `--repair --cancel` 后若节拍仍开启，下一轮可能重新规划）。

### 3.1 观测平表与连接档案（P23）

```bash
# 每分区一行：谁领导、谁持有、走到哪了（集群与单机 serve 同一命令）
moonflux.exe partition list --topic events --remote 127.0.0.1:19451

# 节点与其承载（集群）：注册表 + 逐分区放置视图组合出的承载计数
moonflux.exe cluster spu list --remote 127.0.0.1:19451
```

- `partition list` 是**组合不是第二个权威**：每个分区的 hw/leo 就是该分区 leader 对
  `cluster offsets` 的回答，门禁断言两者逐分区一致。
- `spu list` 不含每节点磁盘字节——那需要节点上报（协议加法段），缺位留痕而非拿 leader
  侧字节冒充。

```bash
# 命名连接档案：不再每次裸传 --remote
moonflux.exe profile add local --remote 127.0.0.1:19451   # 首个档案自动成为 current
moonflux.exe partition list --topic events                # 无 --remote 时用 current profile
moonflux.exe profile list                                 # current 带 * 标记
moonflux.exe profile use other                            # 切换
moonflux.exe profile remove local                         # 移除
```

- 解析顺序：**显式 `--remote` 优先 → current profile → 报错**（错误文本会说明三条路）。
- 配置文件：`$MOONFLUX_CONFIG`（测试/CI 隔离用）或 `~/.moonflux/config`；原子写、损坏即报错、
  未知字段拒绝。
- **档案不是凭据库**：携带 `token` 的档案在加载期按名拒绝——凭据走 `--token` 或
  `MOONFLUX_TOKEN`，不会有第三条静默口径。
- 本地/远端模式不受档案影响：`produce/consume/benchmark` 的本地模式由"是否带 `--remote`"
  决定，档案不会隐式把人切进远端。
- 分区是复制的单元：3 分区 RF=2 时，杀掉一个节点只停它持有的分区，其余分区照常推进；新 leader 由最小滞后副本自我提升（提名随心跳下发）。
- 数据节点离开控制面也能跑（自持已应用管道的 partition 0），日志会写明这是退化自放置。

### 3.2 在线排空：滚动升级前先移交领导权（决策 202）

```bash
# 只读查看：该节点是否在排空，还有几个分区由它领导、几个提名未确认
moonflux.exe cluster drain --node 127.0.0.1:19453 --status --remote 127.0.0.1:19451
# 把自己的领导权交给已追上的副本，并等到 led=0 pending=0（Root 凭据）
moonflux.exe cluster drain --node 127.0.0.1:19453 --wait --remote 127.0.0.1:19451
# 此时再停止/升级这个数据节点；升级完成后把它放回候选集合
moonflux.exe cluster drain --node 127.0.0.1:19453 --cancel --remote 127.0.0.1:19451
```

- `--node` 是数据节点的监听地址（`cluster nodes` 里 `spu` 行的地址列）。命令是 **Root-only**
  的控制面操作；节点进程不会被它停止，`--wait` 返回只表示"现在可以安全停"。
- 排空是**节点级、全有或全无**：只要它领导的任一分区没有在线且追得上的替代副本，命令就按名
  列出该分区并拒绝，不改变当前 leader。移交分两步：先隐藏 leader 视图让旧节点经心跳退位，
  控制面收到它后续两次心跳后才提名继任者（第二次证明退位应答已被处理）；排空标记随
  `cluster-state.json` 持久化，SC 重启后仍生效。
- 被排空的节点继续以 follower 复制并保留副本，但**不再参与选举**，直到 `--cancel`；若提名
  已发出但尚未确认，取消会被拒绝（避免旧 leader 重新上任造成双主）。`--wait` 期望输出
  `active=true led=0 pending=0`。
- **跨版本滚动升级（决策 203 探针）**：已验证的顺序是**先换控制面、再换数据节点**——用
  `sc --ha` 共享数据目录与端点列表，先把 standby 换成新版本、再停旧 active 让新版本接管；
  之后对每个数据节点 `cluster drain --wait` → 停止进程 → 新版本启动。旧 SC 没有
  `cluster drain`，因此不能从旧控制面发起排空。SC-HA 切换期间旧 leader 仍会按租约短暂
  fence 写入（约 1s），探针会在该窗口重试写入并重新查询 leader；这不是零写中断升级。
  探针 `scripts/check-mixed-version-rolling.sh <old-cli>` 需旧版构建，不在 gates.sh。
- **边界**：退位到继任者提升之间有短暂无 leader 窗口（无 VIP）；命令只是计划内领导移交，
  不自动停止进程，也不自动编排跨版本滚动升级；SC-HA 切换途中**同时**排空未测；与批任务源
  游标的 `--drain` 无关（那是"消费到当前 HW 再退出"）。

## 4. 消费组（至少一次）

集群（`sc + spu`）与**单机 `serve`**（P22）支持完全相同的消费组语义——serve 自任协调者，成员与门禁分辨不出对端是谁；`--remote` 指向 serve 的监听地址即可。

```bash
# 两个成员组队消费 3 个分区（range 分配，世代围栏）
moonflux.exe consume --topic events --remote 127.0.0.1:19451 --group g1 --member m1 --follow --commit-ms 500
moonflux.exe consume --topic events --remote 127.0.0.1:19451 --group g1 --member m2 --follow --commit-ms 500

moonflux.exe group list     --remote 127.0.0.1:19451
moonflux.exe group describe --name g1 --remote 127.0.0.1:19451      # 滞后为观测值
moonflux.exe group commit   --group g1 --member m1 --topic events --partition 0 \
                       --offset 7 --remote 127.0.0.1:19451      # 与成员同一围栏，无特权路径
```

- **空闲也要心跳**（`--follow` 期间自动进行）：静默成员被按存活超时清扫，其分区立即重分配。
- 语义是**至少一次**：提交在处理之后，重复允许、缺口不允许；再平衡窗口内两个成员可能短暂同读一个分区。
- 消费组有提交的分区参与 retention 下界（最慢消费者挡住删除）；从未提交的组不算"落后"。单机 serve 的 compact 与 retention 同样接组地板（`min(自身末端, 组地板)`）。
- **单机 serve 的分区来源是"声明 ∪ 磁盘"**：produce 自动创建的主题（从未 `topic create`）一样能被组消费——份额按磁盘上实际存在的分区分配。
- 成员凭据与所有 CLI 命令同一口径：`--token` 优先，`MOONFLUX_TOKEN` 环境变量兜底。
- **事务可见性 opt-in（C3）**：`consume --read-committed` 只返回 `< LSO` 的非事务记录与已提交事务记录（open/aborted 跳过；与 `--committed` HW 上界互斥）；组 cursor 可用 `--read-committed`，但**非事务组 offset 仍是至少一次/非事务**（C4 起事务 group 源 offset 走协调者 T1）。详见 §7.4。
- **事务组源（C4）**：`pipeline run` 的 group 源在 `delivery.transactional: true` 下把 offset 交给协调者（T1，`groups.json` 的 `committed` 为空；用 `CMD_TXN_OFFSET_FETCH` 读已提交 offset）；普通 `consume --group` 仍走至少一次/`groups.json`。详见 §7.5。

## 5. 可编程：表达式、函数集与算子

**表达式变换**（mbel，消费/回放路径逐条执行）：

```json
{ "expr": "upper(value)", "functions": "text-fns" }
```

**函数集**（版本化规则资产）：

```bash
cat > fns.json <<'EOF'
{"name":"text-fns","functions":[{"name":"shout","params":["x"],"body":"upper(x) + \"!\""}]}
EOF
# 本地口径：资产直接落进这个 data dir 的元数据（不需要先起服务）
moonflux.exe function-set create --file fns.json --data-dir .moonflux-data
moonflux.exe function-set list   --data-dir .moonflux-data
# 远端口径：请一个正在运行的节点安装（两者互斥，同时给会按名拒绝）
moonflux.exe function-set create --file fns.json --remote 127.0.0.1:19451
moonflux.exe function-set list   --remote 127.0.0.1:19451
```

- **两个宿主，同一份话**：本地路径直接复用节点侧的 handler，所以 `--data-dir` 的应答与服务器会发的字节相同；`--remote` 与 `--data-dir` 同时给按名拒绝（那是两句不同的话，P30/T107、决策 56）。
- 名字/参数/函数体以 mbel 的规则为唯一权威；**函数体含 `now` 在部署被拒**（确定性红线：重放必须同输入同输出）。
- spec 按名引用；**更新集合必须 re-apply 才生效**（解析到的 revision 记入 `topology.json`，运维可见漂移）。
- 引用缺失集合、使用集合外名字、类型错误，都在 `apply`（发布期）拦截，不进运行期。

**键控状态**（P30/T114，需先读设计稿 [`operator-abi-v3-state.md`](operator-abi-v3-state.md)）：

```json
"state": { "topic": "wordcount-state" },
"transforms": [
  { "type": "wasm", "module": ".../operator-wordkeys.wasm", "config": {} },
  { "type": "wasm", "module": ".../operator-counter.wasm",   "config": {} }
]
```

- **状态就在那条主题里**：宿主启动时重放出视图（缓存），每批把变更按 key 写回（真相）；压实把它收敛成"每键最新"，floor 之下的读仍是结构化拒绝。
- **哪些节点有状态由模块决定**：导出 v3 成对（`mf_op_state_abi_version`/`mf_op_state_apply`）的模块自动成为状态节点；**键必须由记录携带**（`produce --key`、`--key-separator`，或像 `operator-wordkeys` 那样在算子里给输出设键）。
**HTTP callout**（宿主侧出站调用；`mode` 必填）：

```json
{ "type": "callout", "method": "GET",
  "url": "http://127.0.0.1:18089/api/maker/{maker}",
  "mode": "replay", "cassette": "examples/sdf/22-http-callout/cassette.jsonl" }
```

- `live` 真发请求、`record` 发并把交换写进磁带、`replay` **只读磁带、完全不碰网络**；**没有默认值**——写了 callout 就必须说清是哪一种（apply 期按名拒绝）。
- `{field}` 是记录值里的 JSON 标量字段，`{value}` 是整段值；**其它花括号是字面量**（JSON 请求体因此可以直接写）。
- `headers` 里的 `${VAR}` 在 apply 时从节点环境展开；**磁带只记 method/URL/请求体/响应体，凭据永不入磁带**。
- `timeout_ms`（默认 2000）是出站的硬期限：挂住的端点按名失败，不挂住进程。
- 响应体支持 `Content-Length` 与 `Transfer-Encoding: chunked`（keep-alive 时在终止块后停止读取）；其它 transfer coding 与 `Content-Encoding` 压缩体不支持。

**窗口**（窗口就是键的形状，所以它和状态是同一套东西）：

```json
{ "type": "wasm", "module": ".../operator-tumble.wasm",
  "config": { "window_ms": 60000, "time_field": "ts", "key_field": "word" } }
```

- 每条记录的 key 变成 `key@窗口起点`；同一个词在 `the@0` 与 `the@60000` 是**两个独立的状态项**，各自从 1 起算。
- `time_field` 从值里的 JSON 取事件时间（文件源给整批同一个读时时间戳，带时间戳的数据文件必须这样取）；`key_field` 从值里取键；两者可省。
- **如实边界**：无 idle 触发器、窗口不自动过期（留到压实/retention）、算子不读时钟——**窗口只随数据推进**。

- **四条边界**：键须为 UTF-8 文本；视图上限 `MOONFLUX_STATE_KEYS`（默认 100000，**超限在写之前拒绝**）；`state.topic` 不得等于数据主题；**状态只支持 `pipeline run`**——serve 的取数路径遇到状态节点按名拒绝。
- **状态命名空间**：状态主题里的物理键默认是 `__moonflux_op__/<任务名>/<节点索引>/<你的键>`（任务名来自 spec `metadata.name`），你的算子看到的仍是原始键；多个有状态节点/任务共用一个状态主题时默认互不共享状态行。两条 pipeline 要显式共享同一张状态表时，给两者的 `state` 声明同一个 `scope`（例如 `"state": {"topic": "…", "scope": "shared"}`），并保持同一个 stateful 节点索引。共享 scope 只共享键空间，不是并发写协议：同一状态表仍应只有一个写入者（典型是一个写入者 + 只读探测者）。旧版本写下的未前缀状态不会被读取，升级请使用新状态主题或迁移；重排有状态节点会改变节点索引。

**多分区的状态主题（决策 245）**：无 `--data-dir` 的远程 cluster-data 管道（由 `--control` 或 `--state-remote` 指向控制面）如果 `spec.state.topic` 声明了多个分区，宿主在打开状态时读取声明分区数 P；普通算子状态按**完整物理键**（含 `__moonflux_op__/...` 命名空间前缀）的标准 FNV-1a 64 `% P` 送到对应分区；宿主保留键（进度标记、`__moonflux_host__/*` 的附加源游标、join 状态与 outbox）统一送到同一个元数据分区，并最后追加。启动时从 0..P-1 的 leader 重放全部分区来重建视图。因此附加源游标、join/outbox 不会先于它们依赖的普通状态分片落盘，且这些宿主状态彼此同帧原子。**边界**：分区数 P 在打开时固定；直接对状态主题执行 `topic alter --partitions` 会被拒绝（决策 320：旧行留在旧分片而新写入按新布局哈希，重启可能回退）。需要改布局时停写，用 `state migrate` 离线迁移到新主题并改 `spec.state.topic`，不要原地扩分区。普通算子状态的每个分片是独立追加的：多分区批**不是跨分区原子事务**，失败时前面的普通状态分区可能已经写入，重试可能重复应用这些更新（at-least-once）；需要整批原子性时请使用单分区状态主题。带 `--data-dir` 的本地 state，以及 `--data-dir --state-remote`（本地视图、远端写入）仍固定写/读分区 0，不启用分片；本地 state 保持原行为。

**离线更换状态主题分区布局（`state migrate`，决策 247）**：先创建一个新的、分区数符合目标的状态主题，并确保它的所有分区已放置；然后**停止写入该状态主题的 pipeline**，执行 `moonflux state migrate --from-topic <旧主题> --to-topic <新主题> --remote <SC> [--dry-run]`。命令从旧主题全部分区重建最新活键视图（tombstone 不复制），把普通算子键按新分区数重新哈希，宿主元数据（进度标记、附加源游标、join、outbox）统一写入最后追加的元数据分片；`--dry-run` 只打印键数、宿主记录数和分区布局，不写任何记录。迁移后把 pipeline 的 `spec.state.topic` 改为新主题再启动；旧主题保持不变。边界：这是**离线**迁移，工具不会阻止并发写者或自动切换；目标必须新建且全部分区为空（非空或与源同名按名拒绝），失败后不要对半成品目标重试而应换一个新目标；不复制历史或 tombstone，受 `MOONFLUX_STATE_KEYS` 上限约束，记录时间戳会重写；不做原地重哈希、自动再均衡或跨实例状态转移。

**wasm 算子**（沙箱，guest 无 IO/时钟）：

```bash
moonflux.exe operator verify  --file operator.wasm        # ABI/导入段/空批耗时检查
moonflux.exe operator describe --file operator.wasm       # 预算 tier 与墙钟观测（report-only）
# spec: {"operator": "operator.wasm", "config": {...}}   config 原样透传，宿主不解释语义
```

失败 fail-closed：trap / 拒绝 / 超预算（记录数 + fuel）都是结构化错误，**半批绝不落 Sink**。

**native 内置算子（受信任、编译进二进制，决策 269）**：

```json
{ "type": "builtin", "operator": "std.upper@1.0.0", "config": {} }
```

- 不需要 `.wasm` 文件、`MOONFLUX_OPERATORS_DIR` 或 `libwasmtime`：`moon install dimon-83/moonflux/apps/moonflux` 之后直接可用。当前内置 **12 个**：`std.identity/std.upper/std.keyconst/std.filter/std.predicate/std.keyfield@1.0.0`（无状态）与 `std.dedupe/std.counter/std.threshold-run/std.aggregate/std.analytic/std.timeseries@1.0.0`（键控状态，需要 `spec.state.topic`，语义与 wasm 版本一致：状态键/值、批内状态进出、sink 成功后提交、命名空间都走同一宿主路径；aggregate/threshold-run 支持既有的 watermark/EOF 控制通道）。`std.analytic`/`std.timeseries` 自决策 279 起为 native（不再受 wasm 单次 50M fuel 的批大小限制、无需 wasmtime），原 wasm 路径仍可用于显式 `{"type":"wasm"}`。
- 只能指名**已编入这个二进制**的 catalog id；未知 id、非内置 id、未知 config key 都在 apply/运行前按名拒绝。**没有**动态加载第三方 native 插件的路径——不可信代码继续走 wasm ABI。
- native 与 wasm 包装共享 `apps/operator-logic` 的同一份纯逻辑，门禁对同一批记录的输出与状态做逐字节对拍；native 写的状态可被 wasm 算子继续读（反之亦然）。native 没有 wasm fuel 计量（与宿主同信任级，靠评审与测试）；记录分片上限仍是 `MOONFLUX_OP_BATCH_RECORDS`（默认 64），墙钟仍只报告。
- FlowSpec 会自动选择 catalog 声明为 native/both 的算子：`consecutive`（`std.keyfield` + `std.threshold-run`）与 `aggregate`（`std.keyfield` + `std.aggregate`；HAVING 仍是规则后的 mbel-record）现在**都不需要 wasm 产物**。显式 `{"type":"wasm","module":"..."}` 路径不变；门禁 `scripts/e2e-p61-flow-cod.sh`（8 腿，consecutive）与 `scripts/e2e-p77-flow-aggregate.sh`（3 腿，aggregate）覆盖全 builtin 的 flow apply/run。
- 查看：`moonflux operator describe --operator std.upper@1.0.0` 显示 `module builtin`；`operator list` 对内置显示 status/runtime `builtin`（即使干净安装里没有它的 `.wasm`）。`describe --operator <id>[@version]` 还打印 `state       keyed=<true|false>; encodingVersion=<n>; ttl=<supported|unsupported>` 行（决策 338 的 `state.ttl` 能力声明：FlowSpec `kind:"operator"` 只接受 catalog 中键控且 `ttl=supported` 的算子；MCP `moonflux_operator_describe` 的 `state` 对象同样携带 `ttl`）。mooncakes 安装只嵌入 wasm 运行时的算子 wasm（生成器跳过 `runtime` 为 native/both 的清单），native 算子随二进制编译。门禁：`scripts/e2e-p178-native-operators.sh`（无状态/FlowSpec）、`scripts/e2e-p179-native-stateful-operators.sh`（dedupe/counter/threshold-run/aggregate、watermark 与跨 runtime 状态）与 `scripts/e2e-p61-flow-cod.sh` / `scripts/e2e-p77-flow-aggregate.sh`（全 builtin 的 FlowSpec 流程）。

**算子扩展（C，决策 268）**：`std.sequence` 是 ABI v3 keyed-state 的通用序列算子：单条有序正模式、每步 AND 谓词（`eq/ne/lt/le/gt/ge/in/not_in/exists/not_exists/any`）、显式 `capture`、事件时间 `within_ms`、`late` reject/drop、有界多尝试与 eager all-overlap 匹配；输出 `moonflux.sequence.match.v1`。配置与完整边界见 [`feature-matrix.md`](feature-matrix.md) 对应行；仍需 `spec.state.topic`。

**算子扩展（A/B，决策 266/267）**：`std.aggregate` 新增 `var`（总体方差）、`stddevs`（样本标准差）、`percentile`（nearest-rank，整数 `p` 0..100）、`last_value`；新增 `std.topn`（按 key/事件时间 tumbling 窗口，按数值 `score_field` 对 `label_field` 做 Top-N，支持 desc/asc 与 late reject/drop）与 `std.timeseries`（逐 key 的每秒 `rate` 和 `alpha`/`half_life_ms` 两种 EWMA 计算列）。三者都是 ABI v3 keyed state 算子，要求 `spec.state.topic`；配置与完整边界见 [`feature-matrix.md`](feature-matrix.md) 的对应行。

**滚动标量原语（决策 284）**：`std.aggregate` 的 `count`/`sliding` 窗口支持按输出字段的 `span`（取最近 N 行，1..1024；count 时必须 ≤ `count_size`）以及 `mad`（平均绝对偏差）、`mse`（两遍均方偏差）、`slope`（最小二乘每步斜率）、`argmax`/`argmin`（首个极值在数值序列中的下标）、`lag`（`offset` 从最新数值回溯，默认 1）。含 `span` 或新 op 的配置走事件数组滚动发射，旧配置签名、状态与输出保持不变；时间窗口拒绝这些特性；null 跳过，索引/offset 按数值序列计。门禁 `scripts/e2e-p186-aggregate-rolling.sh`（5 腿）；完整边界见 [`feature-matrix.md`](feature-matrix.md)。

### FlowSpec：通用算子规则与单任务 DAG（E2/W3，决策 338）

FlowSpec 用一份 JSON 声明 `sources`/`schemas`/`rules`/`results`：`flow plan -f` 纯编译并打印计划，`flow apply -f --data-dir D` 把运行时任务写进 `topology.json`，`flow run --name <id> --data-dir D [--control SC] --cli <moonflux>` 监督执行。完整契约见 [`flow-spec.md`](flow-spec.md) 与 [`flow-dag-design.md`](flow-dag-design.md)。

**通用算子规则（`kind:"operator"`）**：

```json
"counted": {
  "kind": "operator",
  "input": "samples",
  "operator": "std.counter@1.0.0",
  "config": {"late": "drop"},
  "key_ttl": "5m",
  "emits": {"schema": "Counted"},
  "when": "payload.value > 0"
}
```

- 只接受 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的 8 个键控有状态算子：`std.aggregate`/`std.analytic`/`std.counter`/`std.dedupe`/`std.sequence`/`std.threshold-run`/`std.timeout`/`std.timeseries`。未知/非 catalog/非键控/无 TTL 能力按 `rules.<r>.operator` 拒绝；**不接受 wasm 路径/模块文件**。
- FlowSpec 自动把源的 `eventTime`/`timeFormat` 与规则 `key_ttl` 注入 `time_field`/`time_format`/`key_ttl_ms`，`config` 不能再声明这三个键（按 `rules.<r>.config.<key>` 拒绝）；其余 config 语义由算子自己校验：`flow plan` 只查结构/catalog/TTL，`flow apply` 在 prepare_task 编译 builtin 算子时拒绝非法 config（如 `std.analytic` 缺 `columns` → `transform rejected: ... columns is required`，不落盘、零输出），运行期仍 fail-closed。
- `emits.schema` 必填、结果 schema 必须等于它、结果 key 必须是结果 schema 字段；`when`/`notify` 与现有规则同义；`key_ttl_ms:0` 表示 TTL 关闭并沿用历史状态编码（`std.dedupe`/`std.counter`）。
- 查能力：`moonflux operator describe --operator std.counter@1.0.0` 打印 `state       keyed=true; encodingVersion=2; ttl=supported`；MCP `moonflux_operator_describe` 的 `state` 对象携带 `ttl`。

**单任务 DAG（顶层 `dag`）**：多规则/多结果流（省略 `steps`）可加 `dag`，把多条规则编成**一个** `<flow-id>` 任务（不再是多个 `<flow-id>-r<i>` 任务）：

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

- DAG 的每条规则可以是 `kind:"operator"` 或四种子规则（`consecutive`/`aggregate`/`absent`/`sequence`），都经同一编译路径；legacy 规则的输出（如 `moonflux.alert.v1` 的 FIRING/RESOLVED）不变。
- 边 `from` 是 `$source`（顶层 `transforms` 前缀之后）或规则名，`to` 是规则名，`when` 可选 mbel 条件；多条入边 = union 合流（按边声明顺序），多出边 = 分支；`routing` 默认 `all`（每条条件为真的边各收一份），`first-match` 只走声明顺序第一条真边；`on_no_match` 默认 `drop`（计数），可设 `dead_letter`（需顶层 `dead_letter.topic`）。
- 所有规则 `input` 必须相同（单一主源）；每个 result 仍自动成为 topic sink；规则 `when` 仍是规则链内部第一个 filter；`steps`/`result_bus` 与 `dag` 互斥。
- `flow plan` 打印 `dag         routing=...; on_no_match=...; nodes=N; edges=M`、`dag rule    <name>: <first>..<tail>`、`node        <id> [transform] ...` / `node        <id> [sink] ...`、`edge        <from> -> <to>[ when <expr>]`；`flow apply` 写入一个 graph 任务；`pipeline list`/`pipeline plan`/`pipeline run --name`、`flow run` 都可见/可跑；MCP `moonflux_flow_plan` 在 `data.tasks[i].dag` 返回 `{routing, on_no_match, nodes[{id,kind,transform|sink}], edges[{from,to,when?}], rules[{name,first_node,tail_node}]}`，`moonflux_flow_apply` 同源校验后保存该 graph 任务。
- 执行在行式图运行时上（`--engine auto` 回退行式、`--engine columnar` 按名拒绝）；state topic 用 `execution.state.topic` 本体（不派生 `-r<i>`），节点状态隔离在 `{state_scope}/dag/{node_id}`。**改动 `dag`、或把无 `dag` 多规则 flow 切成 `dag`，都是状态布局变更**：旧状态不迁移/不清空，新布局从空状态开始；需要连续状态时停写并清理/迁移。
- 边界：仍至少一次、跨分支/多 sink 不原子（`dag_atomicity=unsupported`）；FlowSpec DAG 无 `partitions`/跨 stage 分布/编辑器渲染；无 `dag` 的多规则流保持每规则一个任务、经结果 topic 接力。
- 端到端门禁 `scripts/e2e-p227-flow-dag-operator.sh`（**6 腿**，all pass）。

### Result Bus：结果日志 → Projection Gate → MQTT（决策 293）

目标链路：**数据源 → 规则/算法 → Result Event → 结果日志（全部结果）→ Projection Gate（通知与否）→ MQTT → 外部通知系统（短信/Mesa/IM）**。moonflux 只到 MQTT 投影为止；收件人/角色/组/群/模板/通道发送全部由外部负责。完整契约见 [`result-bus.md`](result-bus.md)。

- **Result Event v1**：`schema="moonflux.result.v1"`，含稳定 `event_id`（信封内容去掉 `event_id`/`emitted_at` 的 SHA-1 前 32 位，重试/重算稳定）、`event_type`、`event_time`、`emitted_at`、`env`/`tenant`、`source{pipeline,rule_id,rule_version,config_version}`、`entity`、`alert_id`、`kind`、`status`、`severity`、`sequence`（事件时间 epoch ms）、`title`/`message`、`data`（完整原始业务记录）、`labels`、`trace_id`、可选 `notify`/`notify_reason`。**不含收件人/手机号/IM ID/模板/路由**。
- **FlowSpec 开启**：在流文档顶层加 `result_bus`（最小示例见下；完整字段见 [`result-bus.md`](result-bus.md) §4）：

```json
"result_bus": {
  "env": "prod",
  "tenant": "stock",
  "mqtt": {"url": "mqtt://127.0.0.1:1884"},
  "policy": {
    "include": [{"name": "alerts", "match": {"kind": ["alert"], "status": ["FIRING", "RESOLVED"]}}],
    "exclude": [{"name": "no-backtest", "match": {"env": ["backtest", "test"]}}],
    "default": false
  },
  "event": {"kind": "alert", "severity": "warning", "title": "COD 预警"}
}
```

`result_bus` 开启后：计算任务末尾追加 `result-event` 变换，结果日志每条记录都是事件信封；`flow apply` 额外生成投影任务 `<flow-id>-p<i>`（`topic` 源 + `result-projection` 汇），`flow plan` 打印 `projection <name> -> mqtt <topic> (policy <version>, ledger <topic>)`；`flow run` 自动以 `--resume` 拉起投影任务。`rules.<name>.notify`（bool 或 `{"enabled":false,"reason":"..."}`）可让某条规则的结果只入日志、不发 MQTT。**不通知的结果仍写入结果日志**；`backtest`/`test` 环境内置拒绝投影；策略修改 re-apply 后只影响新事件（游标继续）。
- **MQTT 约定**：topic `moonflux/v1/results/<env>/<tenant>/<pipeline>`；QoS 1、`retain=false`；payload 与结果日志记录**逐字节一致**；投影游标在 sink 成功后提交，语义至少一次（崩溃/重试可能重复，外部按 `event_id` 去重）。broker 不可用时投影任务指数退避、不推进游标；结果日志持续保留。
- **投影账本**：默认 `<result-topic>.projection`（`result_bus.ledger_topic` 可改），每条纹 `moonflux.projection.v1`：`event_id`、`projected`、`reason`（`include:<name>`/`default`/`exclude:<name>`/`default-false`/`event:notify-false`/`env:<env>`）、`policy_version`、`mqtt_topic`、`decided_at`。`moonflux consume --topic <ledger> --from 0 --data-dir D` 可查。
- **通用 PipelineSpec**：`{"type":"result-event", ...}` 变换把任意结果记录事件化；`{"type":"result-projection","url":"mqtt://.../topic?qos=1&retain=0","env":...,"tenant":...,"pipeline":...,"policy":{...},"ledger_topic":...}` 独立投影。配置与边界见 [`result-bus.md`](result-bus.md) §9。
- **边界（R1）**：不提供通知 Hub/目录/模板/通道；无显式回放/补投命令（R2）、无 exactly-once、无 cluster-data 投影与账本、无 `pipeline batch` 桥接；投影任务与 webhook dispatch 一样是本地 data-dir 形态；旧平铺结果记录被投影任务跳过（不重发历史）；开启 `result_bus` 后 webhook 订阅收到的也是事件信封。
- 门禁 `scripts/e2e-p189-result-bus.sh`（plan/拒绝、日志↔MQTT 字节一致、门禁 include/exclude/default/notify=false/backtest、账本与策略版本、策略变更只影响新事件、重启不重复、broker 离线补投、独立本地 MQTT 消费者桩按 `event_id` 去重）。

## 6. 安全面配置

**认证**（默认关闭但启动明示；`auth.json` 放在各进程的 data-dir）：

```json
{"credentials":[
  {"name":"root",  "token":"root-token-123456",  "role":"root"},
  {"name":"spu-a", "token":"spu-a-node-token",   "role":"node"},
  {"name":"alice", "token":"alice-secret-1234",  "role":"read-write"},
  {"name":"bob",   "token":"bob-secret-123456",  "role":"read-only"}
]}
```

- 角色：`root`（全部）· `read-write`（数据面 + 自己的消费组）· `read-only`（只读）· `node`（仅节点间命令：注册/心跳/复制/确认/资产拉取）。
- **节点命令只有 `node` 角色能发**：能伪造 `SYNC_ACK` 就能推动所有人的 committed read 依赖的水位——节点凭据的泄漏等价于节点身份被冒用。
- token ≥ 8 字符；token 是**参数**（`--token`，环境变量 `MOONFLUX_TOKEN` 兜底），内核从不自己读凭据。
- 可选 `max_rps`（非负整数）：该凭据握手后应用帧的每秒请求上限，缺省/0 = 无个人上限；超限返回 `ERR_OVERLOADED`（code 11）可重试，hub 的进程级 `--max-rps` 仍可同时生效。
- 可选 `max_connections`（非负整数）：该凭据同时活跃的已认证连接上限，缺省/0 = 无个人上限；达到上限时新的 AUTH 被拒（`ERR_OVERLOADED`，连接关闭），已有连接关闭后释放；认证前的连接仍受进程级 `--max-connections` 约束。
- 可选 `priority`（`"high"` 或 `"normal"`，缺省 `normal`）：高优先级凭据可以在进程级 `--max-rps` 的保留额度内继续放行（见 §7.1）；它不绕过该凭据或所属租户自己的 `max_rps`/`max_connections`，也不改变角色与 grants。
- 可选顶层 `tenants` 与凭据 `tenant`：`{"tenants":{"acme":{"max_rps":10,"max_connections":2,"topic_prefix":"acme-","group_prefix":"acme-g-"}},"credentials":[{"name":"alice",...,"tenant":"acme"},...]}`。同一租户的多个凭据**共享** `max_rps` 令牌桶与 `max_connections` 计数（无 `tenant` 的凭据仍按凭据名各自计数）；声明 `tenant` 的凭据不能再写自己的 `max_rps`/`max_connections`。
  - `topic_prefix`（可选，非空且须为主题名字符集）把租户变成**主题级数据隔离边界**：该租户的凭据在数据面与 `topic create/delete/list` 只能触达以该前缀开头的主题；**绑定 tenant 的 root 凭据也受约束**（只有不带 tenant 的 root 是全局操作员；未绑定 tenant 的 Node 基础设施除外）；前缀不放宽 grants。绑定 tenant 的 Node 不能发集群节点基础设施命令（REGISTER/HEARTBEAT/SYNC_*/CONFIRM/LEADER，决策 234），数据节点必须使用未绑定 tenant 的 Node 凭据，且绑定 tenant 的 Node 在 `authorize_topic` 下仍受该前缀约束。`topic list` 只列出前缀内的主题。无 `topic_prefix` 的租户仍是仅配额作用域。另可配置 `max_topics`（非负整数，缺省 0=不限；必须已有 `topic_prefix`，否则启动报错）限制该前缀内可声明的主题数，以及 `max_partitions`（非负整数，缺省 0=不限；同样必须已有 `topic_prefix`）限制该前缀内已声明主题的分区总数（`topic create` 与 `topic alter --partitions` 都检查；删除主题释放）：SC/serve 的 `topic create` 达到上限时返回 code 10 `tenant <name> topic quota reached (max_topics=N); delete a topic in prefix <prefix> first` 并写审计，删除主题释放名额，其他前缀和 global root 不受影响；`produce` 自动建题不计入也不受该配额限制，配额不限制分区数/存储字节。
  - `group_prefix`（可选、非空字符串）把租户的**消费组名**限定在该前缀内：SC 与单机 `serve` 的 group join/heartbeat/leave/commit/describe 都先检查，group list 只列前缀内组；**绑定 tenant 的 root 也受限**，跨租户拒绝返回 code 10 并写审计 `group` 字段。`group list`/`describe` 仍按既有角色表只有 Root 能调用；无 `group_prefix` 的租户保持旧行为。组内 member id、pipeline apply、cluster task set 的发布/删除等仍未按租户隔离；run 注册/列表与任务调度见下一条。
  - `member_prefix`（可选、非空字符串）把该租户作为消费组**成员**的 id 限定在前缀内：SC 与 serve 的 group join/heartbeat/leave/commit 在 group 前缀检查之后、触碰 registry 之前要求 member id 以它开头（code 10 + 审计带 group/member 字段）；`group_prefix` 可以重叠以允许共享组，`member_prefix` 让成员命名空间仍按租户分开；缺省为空 = 旧共享命名空间。`group describe` 仍显示该组全部成员 id 给有权 describe 的凭据（共享组仍是共享的）；不改变分配/世代/提交围栏。
  - `run_prefix`（可选、非空字符串）把租户的 **run id 与 task 名**限定在该前缀内：SC 与 `serve` 的 `CMD_RUN_REPORT` 在注册前要求两者都以它开头（code 10 + 审计 `run` 字段），`run list` 只返回匹配行；`task schedule` 的调度行同样按任务前缀过滤，`task start/stop` 只允许操作前缀内任务（越界 code 10 + 审计 `task` 字段）。绑定 tenant 的 Root/Node 受限，不绑定 tenant 的基础设施 Node 保持全局；读写在 run list/schedule 中只看到前缀内条目。cluster task set 的 apply/delete/fetch 与节点级 function set 的 create/list/get/delete/fetch 都只允许未绑定 tenant 的 root/Node（tenant-bound 凭据一律 code 10；没有按租户拆分 task set 或 function set）；`cluster nodes` / `cluster status` / `cluster spu` 的节点视图与 `cluster drain` 也只允许未绑定 tenant 的 root（tenant-bound 凭据 code 10 + 审计 `scope=cluster-view`）；节点没有按租户分区，隔离方式是禁止 tenant-bound 访问全局节点视图与排空。run 的 `address`/`data_dir` 已按决策 215 在读面脱敏：tenant-bound 读者的 `run list` 行保留 id/task/revision/pid/progress/state，但两个宿主字段为空；global root 仍见完整字段，可用 `run list --wide` 查看，普通输出不变。run-start 事件也不再写 data_dir（保留 revision/source）。这是读面脱敏；决策 230 起，已调度任务的 run 报告 address/data_dir 还必须等于其 owner worker 心跳公告的值（否则 code 10，未调度/无主 run 与单机 serve 仍不校验）；`pid`、组内 member id 与存储仍未按租户隔离；无跨进程/存储隔离、cgroup 或租户公平调度。
  - 边界：主题/组名空间仍全局（前缀只是字符串匹配）；pipeline apply、run 注册等其它控制面名未按租户隔离；无跨进程/存储隔离或 cgroup 配额。
- 凭据不会出现在日志里（门禁有专腿 grep）。

**TLS**（OpenSSL 运行时加载；机器没有 libssl 只失去 TLS，不失去服务端）：

```bash
# 服务端（serve/spu/sc 通用）：证书开 TLS；加 CA + require-client 即双向
moonflux.exe serve --listen 127.0.0.1:19420 --data-dir d \
  --tls-cert sc.pem --tls-key sc.key --tls-ca ca.pem --tls-require-client

# 客户端：给了 CA 就是 TLS，且强制校验（VERIFY_PEER + 主机名钉住）
moonflux.exe topic list --remote 127.0.0.1:19420 --token root-token-123456 \
  --tls-ca ca.pem --tls-cert client.pem --tls-key client.key
```

| flag | 作用 | 环境变量回退 |
| :--- | :--- | :--- |
| `--token T` | 展示的凭据（角色由服务端凭据表决定） | `MOONFLUX_TOKEN` |
| `--tls-ca P` | 信任锚；**出现即启用 TLS**（没有"开关"：没有锚就没有可默认的信任） | `MOONFLUX_TLS_CA` |
| `--tls-cert P` / `--tls-key P` | 本进程证书/私钥（双向 TLS 时必需；节点同时用它服务自己） | `MOONFLUX_TLS_CERT` / `MOONFLUX_TLS_KEY` |
| `--tls-require-client` | 仅服务端：要求对端出示证书 | — |

## 7. 存储运维

```bash
moonflux.exe cluster segments --topic events --remote 127.0.0.1:19452   # 段视图
moonflux.exe cluster compact  --topic events --remote 127.0.0.1:19452   # 一次键控压实（每个副本各做一次）
moonflux.exe produce --topic events --file events.txt --key-separator ':' --remote 127.0.0.1:19452
```

| 环境变量 | 作用 | 缺省 |
| :--- | :--- | :--- |
| `MOONFLUX_ROLL_BYTES` / `MOONFLUX_ROLL_MS` | 段滚动阈值（字节 / 时长） | 关闭（单段） |
| `MOONFLUX_RETAIN_BYTES` / `MOONFLUX_RETAIN_MS` | retention 策略 | 关闭 |
| `MOONFLUX_INDEX_EVERY` | 索引锚点密度 | 内置值 |
| `MOONFLUX_COMPACT_MS` | 后台压实的节拍（**即开关**） | 关闭（0） |
| `MOONFLUX_COMPACT_MIN_DIRTY_BYTES` | 后台压实愿意为多少可弃字节重写一段 | 0（有可弃即重写） |

- 段边界永远是帧边界；只有最后一段可能带撕裂尾（崩溃恢复截断并报告）。
- **retention 只删整段、只删 floor 以下**：floor = `min(leader 已提交前缀, 最慢消费组的提交偏移)`；删完后更老的读得到 `OffsetOutOfRange`（"没了"≠"空"）。每次删除打印段 base/记录数/字节数与新可读起点。
- `.idx` 损坏不用修：任何疑点自动回退全扫，结果与有索引逐字节一致。
- **压实（compaction，P14）删被取代的键、不搬存活记录**：`cluster compact` 只删除「同一键有更新版本」的记录，存活记录**保留原偏移**（读取与消费偏移因此不受影响），空洞可以正常读；只动已提交前缀（floor = `min(leader 水位, 消费组地板)`）之下的封存段，每次删除打印逐段与总计，重复执行为空报告。**P28 起可以后台化**：给 serve/spu 设 `MOONFLUX_COMPACT_MS`（如 300000 = 每 5 分钟尝试一次），压实就与 retention 共用同一套节拍、同一 floor 自动运行——节拍即开关（不设 = 永不自动压实），`MOONFLUX_COMPACT_MIN_DIRTY_BYTES` 控制「多少可弃字节才值得重写一段」。floor 之上被超越的记录**不会**被后台压实碰（那是消费组还没读到的数据）。
- **每个副本都要压实**：命令是节点本地的存储动作，请对**持有该分区的每个节点**各执行一次（只压 leader 会让故障切换时复活已删的键）；复制的空洞由副本自行跨过并在日志里说明。
- 键由 `produce --key K`（全部同键）或 `--key-separator S`（每行首个分隔符拆 key/value；无分隔符的行**跳过并在 stderr 汇总**）产生；`consume` 第三列即键。

### 7.1 指标、健康与结构化遥测

`serve` / `sc` / `spu` 共用 `--max-connections N`（默认 1024，`0` 关闭）：同时打开连接超过上限时新连接在接入 poll 集前被关闭，每第 1000 个拒绝会记录一次 `connection refused at capacity`。它们还共用 `--max-rps N`（默认 0 关闭）：握手之后的应用帧按进程级令牌桶限速，超限时请求不进入 handler，直接返回结构化 `ERR_OVERLOADED`（code 11，可重试），并有限频率记录 `request refused at rate limit`。`--max-rps-reserve N`（默认 0，需要 `--max-rps N>0` 且 N≤max_rps）在同一个桶里预留 N 个令牌：`priority:"high"` 的凭据只需 1 个令牌，其他凭据需要 `1+N` 个，所以 normal 流量不会动用保留额度。这些是进程级保护（优先级不绕过按凭据/租户的配额），不是队列或多级公平调度；HTTP sink 的出站熔断器见本节后部。

`serve` / `sc` / `spu` 共用 `--metrics-listen host:port`：`GET /metrics` 是 `name value` 文本（命令/错误计数标签取自协议闭集，不接受用户数据），`GET /healthz` 返回 200/503。`spu` 额外发布 `moonflux_hosted_partitions`、`moonflux_hosted_leaders`、`moonflux_hosted_log_end`、`moonflux_hosted_committed`、`moonflux_hosted_replication_lag`（按节点汇总，无 topic 标签）。`serve`/`sc` 还发布 `moonflux_group_lag_records`（决策 216）：所有已提交消费组的 `max(0, 末端-已提交)` 总量，serve 用本地日志末端、SC 用当前 leader 上报的逐分区 LEO；组名/主题名不进入标签，leader 未知或离线时该分区贡献 0，未提交过的组不参与。它是已知 backlog 的**总量**，没有分组/分区标签，也不做跨 SC 聚合。端点默认关闭，非回环地址且开启认证时会警告它无认证。以上服务端 `/metrics` 不含 pipeline 的算子级/状态/watermark 指标（由 `pipeline run --metrics-listen` 自己提供）；W3C trace 上下文头传播见本节末尾，自动 span 生成与 OTLP/HTTP JSON 导出见下文（决策 214）。

**租户任务配额（决策 225）**：`auth.json` 的 tenant 可选 `max_tasks N`（非负整数，缺省 0=不限；必须同时声明非空的 `run_prefix`，否则启动报错）。调度器按**最长匹配的 run_prefix**把任务名归属到租户（不匹配任何租户前缀的任务是无作用域任务，不计配额）；一个租户当前被分配的任务数达到 `max_tasks` 后，该租户更多任务在 `task schedule --remote <sc>` 里保持 `state=pending`、`owner=-`、`reason=tenant <name> task quota reached (max_tasks=N)`；禁用或 `task stop` 任务后下一轮释放配额。它只限制**调度器分配的任务数**，不是 CPU/内存/cgroup 配额，也不限制本地模式或直接 `pipeline run`。示例：`{"tenants":{"acme":{"run_prefix":"acme-","max_tasks":2}}}`。
**任务优先级（决策 227）**：task-set 的每个任务可选 `priority`（整数 0..100，缺省 0，数值越大越先调度）。在 worker 容量信用或租户配额稀缺时，调度器先按 priority 降序、同优先级按任务名排序放置，所以高优先级任务先拿到信用/配额，低优先级保持 pending 并显示原有原因（容量或租户配额）。它不抢占已在运行的任务，调高/调低只影响下一次 tick；不改 `task target` 的 pin 语义；`task schedule` 目前不显示 priority；`task start`/`stop` 会保留优先级。非法值在 apply/加载时按名拒绝。示例（任务集文档）：`{"pipelines":[{"pipeline":"relay-b","priority":9,"spec":{...}},{"pipeline":"relay-a","priority":1,"spec":{...}}]}`。

`runner --worker <id> --control <sc> [--max-tasks N]`（决策 223）是 scheduled worker：每次心跳可上报容量 `max_tasks`（N 为同时承接的任务数；0 或省略 = 不限，旧行为）。SC 调度器把容量当信用：floating 任务只在仍有信用的 worker 中按最少负载/最低 id 放置；pinned 任务在目标 worker 容量满时保持 pending，并在 `task schedule --remote <sc>` 的 `reason=` 里写 `target worker X is at capacity` 或 `every live worker is at capacity`；任务停止/禁用后下一轮释放信用。容量只约束调度放置（按任务数），不是 CPU/内存配额或 cgroup，也不限制本地（无 `--control`）模式或单个 runner 内的并发；调低容量不会立刻停止已分配任务。scheduled runner 启动的任务子进程会继承 runner 的 `--token` 与 TLS 选项（决策 230），因此认证集群下子进程能写 run-log 并向 SC 报告 run。

`runner` 也支持 `--metrics-listen host:port`（决策 191）：`moonflux_runner_tasks`、`moonflux_runner_children`、`moonflux_runner_scheduled_tasks` 三个 gauge，以及 `moonflux_runner_spawns_total`、`moonflux_runner_restarts_total`、`moonflux_runner_timeouts_total`、`moonflux_runner_missed_ticks_total`、`moonflux_runner_skipped_ticks_total` 计数器；`/healthz` 真读任务文档并报告 `task_set`、`not_stopping`、`metrics`。任务名不会出现在指标里（标签不接受用户输入）。

`pipeline run` 在 `MOONFLUX_TELEMETRY=1` 时向 **stderr** 每批输出一行 `pipeline_batch` JSON：`pipeline`、`batch_seq`、`records_in`、`records_out`、`dead_letters`、累计字段与 `outbox`，以及 `apply_ms`（整链耗时）、`node_ms`（按链顺序的逐节点耗时）、`node_count`、`state_keys`/`state_bytes`（提交后的状态视图）、`watermark_ms`（最近一次宿主提交的 watermark——idle 或事件时间，未发过为 0）与 `watermark_idle_ms`；事件时间水位通过 `spec.watermark.event_time` 配置。这些数只报告、不作判据（墙钟延迟在满载机器上会变）；不设该变量时无额外输出；stdout 永远是数据流（stdout sink 依赖它）。

`pipeline run --metrics-listen host:port`（决策 199）另外提供一个可抓取的只读面：`GET /metrics` 是 `name value` 文本——计数器 `moonflux_pipeline_batches_total`/`_records_in_total`/`_records_out_total`/`_dead_letters_total`/`_dropped_total`（图路由无命中丢弃总数；另有闭集索引标签的 `moonflux_pipeline_graph_node_dropped_total{node="i"}`、`_graph_edge_matched_total{edge="j"}`、`_graph_edge_rejected_total{edge="j"}`、`_graph_edge_dropped_total{edge="j"}`、`moonflux_pipeline_sink_retries_total{sink="i"}`、`_sink_retry_success_total{sink="i"}`），gauge `moonflux_pipeline_last_apply_ms`、逐节点 `moonflux_pipeline_node_last_ms{node="0"}`…、`_node_count`、`_state_keys`、`_state_bytes`、`_watermark_ms`、`_watermark_idle_ms`、`_batch_seq`、`_outbox`（0/1）、`moonflux_pipeline_topic_backlog_records`、`moonflux_pipeline_inflight_batches`、`_inflight_records`、计数器 `moonflux_pipeline_pulled_records_total` 与 `moonflux_uptime_ms`；`GET /healthz` 返回 200/503（`not_stopping`、`metrics`）。`moonflux_pipeline_inflight_batches`/`_records` 表示当前占用唯一交付槽的批，`pulled_records_total` 在批离开源时递增（早于 sink/commit），用于看到慢 sink 下的 credit=1 背压（决策 248）。`moonflux_pipeline_topic_backlog_records` 只在主源为 topic 时表示其单分区未读量 `max(0, leader端-下一偏移)`：本机 topic 源读本地日志末端，集群 topic 源读 fetch 应答的 leader high-watermark 尾段；group/其它源为 0，旧 leader 无尾段也为 0，sink 重试期间源循环冻结时数值可能滞后。播报写 **stderr**（stdout 只承载数据），指标面无认证，绑非回环地址时强制警告；默认关闭。这些数是进程内快照，不跨进程聚合，也没有 histogram/percentile；内置阈值告警见下。`MOONFLUX_TELEMETRY` 的 `pipeline_batch` JSON 在图上还带 `dropped`/`dropped_total`/`dropped_by_node`/`edge_matches`/`edge_rejections`/`edge_drops`/`barrier_pending`（未完成 barrier 的 `{node,index,keys,records}`），stderr 的 `graph: dropped ...` 报告按路由节点给出计数（如 `(nodes: a=1, b=2)`），EOF 时未完成 barrier 报 `graph: barrier merge pending ...`；默认 `on_no_match=drop` 不进 DLQ，`spec.graph.on_no_match="dead_letter"`（需 `spec.dead_letter.topic`）把无命中记录按 v1 信封 + `task`/`node`/`reason`/`graph-route#<idx>` 写入 DLQ（至少一次、重试可能重复）。

`pipeline run --alert-rules FILE`（决策 204，opt-in）读取如下文档：

```json
{"rules": [
  {"name": "dead_letters", "metric": "dead_letters", "op": ">", "threshold": 0,
   "for_batches": 1, "cooldown_batches": 10},
  {"name": "state_bloat", "metric": "state_bytes", "op": ">=", "threshold": 1048576,
   "for_batches": 3}
]}
```

- 每条规则有 `name`、`metric`、`op`（`>` / `>=` / `<` / `<=` / `==` / `!=`）、`threshold`；
  可选 `for_batches`（连续越限多少批才触发，缺省 1）与 `cooldown_batches`（恢复后至少隔多少批
  才能再触发，缺省 0）。未知字段/指标、重复规则名、非法计数都在启动时按名拒绝。
- 指标闭集就是逐批遥测里的数值字段：`records_in`、`records_out`、`dead_letters`、`batches_total`、
  `records_in_total`、`records_out_total`、`dead_letters_total`、`apply_ms`、`node_count`、
  `state_keys`、`state_bytes`、`watermark_ms`、`watermark_idle_ms`、`batch_seq`。
- 求值**按批**而非按墙钟：连续越限达到 `for_batches` 时向 **stderr** 发一条
  `{"event":"alert","pipeline":…,"rule":…,"metric":…,"op":…,"threshold":…,"value":…,"state":"firing",…}`；
  条件恢复时发 `state":"resolved"`；触发期间不重复发。stdout 仍是纯数据。
- 告警计数并入 `/metrics`：`moonflux_pipeline_alerts_fired_total`、`_resolved_total` 计数器与
  `_active` gauge（不带规则名标签）。打开告警后，`state_*` 与 `apply_ms` 即使没有遥测/metrics
  也会照常计算。
- **边界**：仅 `pipeline run`；按批计数不是时间窗/速率/分位数；没有通知路由（Alertmanager/
  PagerDuty/webhook）、没有外部状态持久化（重启后规则状态归零）；规则名只出现在 stderr 事件里；
  `serve`/`sc`/`spu`/`runner` 仍由外部系统告警。

**HTTP sink 熔断器（决策 208）**：`spec.sink`（`type:"http"`）可选 `breaker_failures` 与 `breaker_cooldown_ms`，两者必须同时给出且为正整数；缺省关闭。每次 flush 失败（HTTP 非 2xx 或传输错误）计入连续失败，达到阈值后打开；冷却窗内的重试不拨号、直接以 `circuit open for <url>: next probe in N ms` 失败；冷却后的第一次尝试是半开探测，2xx 成功清零关闭，失败则重开。批次仍留在 pipeline 的 sink 重试/退避里，恢复后交付。状态在 sink 进程内、重启归零；只覆盖 HTTP sink，不是入站/按租户熔断器，也不作用于 HTTP source、callout、MQTT/Kafka 汇。

**trace 上下文传播（决策 207）**：`produce` 新增 `--traceparent V`、`--tracestate V`、`--baggage V`，把三头写进这次 produce 的每条记录；topic 源原样保留 headers。`traceparent` 只接受 W3C version 00 的 `00-<32 位小写 hex>-<16 位小写 hex>-<2 位小写 hex flags>`（trace/parent 不得全零）；`tracestate`/`baggage` 必须是非空单行值，非法值在 produce 启动时按名拒绝。

- **HTTP callout**：按每条记录把 `traceparent/tracestate/baggage` 转发到出站请求；callout 自身配置的同名 header 优先，记录里的畸形或带 CR/LF 的值不会转发。
- **HTTP sink**：按批次转发，只有当整批每条记录都携带同名且完全相同的值时才转发；混合 trace 的批次不猜、不归因给首条。配置 header 优先。
- 不传 flag 时不合成任何 trace 头。**边界**：这是上下文的产生与传播；自动 span/采样/OTLP 导出由下一小节提供；目前只接 HTTP callout 与 HTTP sink，MQTT/Kafka 汇和 HTTP source 未接；一次 produce 给整批记录同一个 trace 上下文。

**自动 span 与 OTLP/HTTP JSON 导出（决策 214）**：`pipeline run --otlp-endpoint URL`（opt-in）把每个**已交付批次**变成 span 并 POST 到给定 OTLP traces URL（如 `http://collector:4318/v1/traces`）。可选：

- `--trace-sample 0..100`：确定性百分比采样，缺省 100；先看记录的 `traceparent` sampled 最低位（0 不采），再按 traceId 的 CRC-32C 采样。0/100 精确。
- `--otlp-timeout-ms N`：单次导出期限，缺省 1000（正整数）。

生成规则：同一批里相同 trace+parent 的记录合成一个子 span；没有 traceparent 的记录共用一个本批根 trace。span 名为 `pipeline.batch`，kind=INTERNAL，`traceId`/`parentSpanId` 来自记录的 W3C 头；`spanId` 由 pipeline、运行 seed、batch_seq 与分组确定性派生（16 位小写 hex、非零）。属性为 `moonflux.pipeline`、`moonflux.batch_seq`、`moonflux.records_in`、`moonflux.records_out`、`moonflux.dead_letters`、`moonflux.apply_ms`。导出体是最小 OTLP/HTTP JSON（`resourceSpans` → `resource`/`scopeSpans`；`service.name=moonflux`，scope `moonflux.pipeline`）。

**失败语义**：导出在 sink 成功、状态提交之后进行。collector 返回非 2xx 或传输失败时只在 stderr 警告一次（含 HTTP 状态），**不使批次失败**，数据仍交付；该批 span 丢弃，没有重试队列。未给 `--otlp-endpoint` 时无额外时钟/ID/HTTP；`--trace-sample`/`--otlp-timeout-ms` 单独出现、采样越界、timeout≤0、非 `http://` endpoint 或非法 URL 都在启动时按名拒绝。**边界**：仅 `pipeline run`；不是逐记录/逐算子 span；只支持 OTLP/HTTP **JSON** + 明文 HTTP（无 OTLP/gRPC、TLS 或 Jaeger 原生端点）；不修改记录/不回写下游采样头；无尾采样或跨进程聚合。

**集中日志：OTLP/HTTP JSON 诊断导出（决策 220）**：长驻命令 `serve` / `sc` / `spu` / `runner` / `pipeline run` 支持 opt-in 的 `--log-otlp-endpoint URL`（如 `http://collector:4318/v1/logs`）与 `--log-otlp-timeout-ms N`（默认 200，正整数）。启用后，经 `warn()`（stderr）与 `note()`（信息）写出的诊断行在原有输出之外还会进入进程内队列（上限 512，满则丢最旧并只警告一次），约每秒由各自循环批量 POST 为 OTLP LogRecords：`resource.service.name=moonflux`、`scope.name=moonflux.logs`，每条有 `timeUnixNano`、`severityText`（INFO/WARN）、`body` 与 `attributes.moonflux.component`（进程名）。队列为空不发请求；collector 非 2xx 或传输错误只丢该批并只在 stderr 警告一次（`OTLP log export failed`），不影响健康、数据路径与复制；默认关闭时不排队、不读时钟、不发 HTTP。**边界**：仅 warn/note 诊断（直接 `println` 的数据行不入）；OTLP/HTTP JSON + 明文 `http://`；导出是约 1 秒批量的 best-effort，短命命令或退出前可能丢最后一批；队列满与失败不重试；flush 同步、最坏阻塞 `--log-otlp-timeout-ms`（默认 200ms）；无日志采样、脱敏或持久化；外部日志 Agent 仍可照常采集原 stdout/stderr。

### 7.2 控制面备份、恢复与运维边界

```bash
moonflux.exe cluster metadata backup  --data-dir sc-data --out metadata-snapshot.json
moonflux.exe cluster metadata restore --data-dir sc-new  --in metadata-snapshot.json   # 空目录；生成新 revision
```

- 快照带 `kind` 与 CRC-32C，篡改/损坏按名拒绝；恢复到空目录是 `revision = max(本地, 快照)+1`，不回退（旧快照覆盖本地需显式 `--force`）。
- **快照只含控制面元数据**（主题声明、函数集等），不含 SC 内存态（节点表、组成员）、消费组进度或数据面日志；恢复后节点靠心跳重新注册、放置重建，数据仍在各 spu 自己的 data dir 里。演练见 `scripts/e2e-p95-sc-dr-drill.sh`。
- `sc --ha` 是共享目录上的租约 active/standby，**默认无 quorum**；可选 `--ha-witness DIR1,DIR2,...` 多数派见证锁（决策 240：需 `len/2+1` 个见证目录排他锁才能持租约；暂停的 holder 保留锁，接管要等进程退出）。使用 `--ha-witness` 时，每次元数据保存还会先把快照原子写入多数 witness 目录的 `sc-metadata.json`，多数接受后才写共享的 `metadata.json`；接管时会采用多数 witness 持有的最高版本快照（决策 250）。这仍是**最新快照的多数派提交**，不是复制日志/共识，也没有 fsync/落后见证自动修复。**无虚拟地址**：VIP/LB 由外部提供；也可以把两个端点写成逗号分隔列表交给客户端和节点（`--remote host1:port1,host2:port2`、`spu --sc host1:port1,host2:port2`）——调用按序尝试，active 失效后由接管者继续服务（代价是每次调用可能多等一个死端点的连接超时）；或运行 `moonflux gateway --listen <固定地址> --ha-dir <共享 SC 数据目录>`（决策 249）：网关读取租约并转发到当前 active，holder 变化时关闭现有连接，客户端重连即可到新 active。它是应用层稳定 TCP 入口，不是内核 VIP，不解析 MFS/TLS、不认证；上游连接是阻塞 connect，且网关必须能读到共享 HA 目录。SC 重启期间消费组冻结、无新提名、不能建主题，但已放置的数据面继续服务。
- 明确的非目标：多区域/跨集群镜像、整站数据面备份恢复（决策 78）。

### 7.3 EOS C2：事务协调者与分区标记（决策 340）

> **边界先说清**：C2 是内部 EOS 的**写入侧原语，不是 EOS**。C1（幂等生产，README 323/324）与 C2（事务协调者 + 分区标记 + LSO 视图，README 340）已落地；**C3 `read_committed`/LSO 读可见性与状态重放已实现（见 §7.4）；C4 事务化流水线窄闭环已实现（见 §7.5）、C5a 多内部 topic sink + 单 lane 事务图已实现（见 §7.6）、C5b connector 级 Kafka 事务 producer + read_committed Fetch 已实现（见 §7.7）；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch 未实现**。默认 `pipeline plan` 仍打印 `exactly_once=unsupported; transactions=unsupported`（事务 spec 打印 supported + detail 行，见 §7.5），`p172` 仍守默认声明（C4 后 5 passes）；**C2 本身没有新 CLI 动词**——C2 事务面走协议命令与独立探针 `scripts/txn_probe.py`（C3 起新增 `consume --read-committed`，见 §7.4）。**C2 不改变旧读路径**：`consume`/`pipeline run` 仍会读到进行中、已提交、已中止事务的数据（读过滤是 C3 的 opt-in 路径），marker 也不会被当作数据记录返回。

**协调者位置与状态文档**：standalone `serve` 或集群 `sc` 持有协调者。事务状态原子写入 `<data-dir>/transactions.json`（临时文件经 `@fs.write_file` fsync 后 rename），字段 `next_id` 与 `transactions[{txn_id, producer_id, producer_epoch, txn_epoch, state, timeout_ms, created_ms, updated_ms, reason, partitions:[{topic,partition}]}]`；`state` 为 `open`/`committed`/`aborted`，`reason` 为 `""`/`"explicit"`/`"timeout"`。文件缺失视为空；**损坏、重复 `txn_id`、`next_id` 复用、非法 state/reason 或未知字段按 `ERR_STORAGE`（`TxnStorage`）拒绝，绝不重置**。协调者只持久决定与参与者，不持久首偏移/marker——分区日志是数据与 marker 的唯一真相。

**命令面（JSON 载荷，`HELLO_CAP_TRANSACTIONS=2`）**：`serve`/`sc`/数据节点在 `HELLO`/`WELCOME` 宣告 `caps=3`（C2 时；C3 起加 `HELLO_CAP_READ_COMMITTED=4` 后为 `caps=7`，见 §7.4）。7 条命令：`CMD_TXN_BEGIN=56`、`CMD_TXN_ADD_PARTITIONS=57`、`CMD_TXN_COMMIT=58`、`CMD_TXN_ABORT=59`、`CMD_TXN_STATUS=60`、`CMD_TXN_MARKER=61`、`CMD_TXN_LOG_STATE=62`。

- `BEGIN {producer_id, producer_epoch, timeout_ms?}` 返回十进制 `txn_id`；`ADD_PARTITIONS {txn_id, producer_id, producer_epoch, partitions:[{topic,partition}]}` 幂等、最多 64 个参与者、非 open 事务拒绝；`COMMIT`/`ABORT {txn_id, producer_id, producer_epoch}` 重复调用幂等，非法转换（commit 已中止/超时、abort 已提交）拒绝。
- **决定先于 marker**：commit/abort 先把状态持久化到 `transactions.json`，再由生产者经分区 leader 写 marker；`COMMIT` 要求参与者非空。
- **超时**：默认 60000ms，`timeout_ms` 允许 1..3600000（0 = 默认）；**没有后台定时器**——下一个协调者命令或 `STATUS` 观察并持久化超时（按 `updated_ms` 起算；`ADD_PARTITIONS` 会刷新 `updated_ms`）。超时中止后不能再 commit。
- **producer epoch 围栏**：复用 `producers.json`；未知/未签发/旧 epoch 拒绝（`ERR_SEQUENCE`）；重新 init 立即围栏旧 epoch；新 epoch 不能接管旧 epoch 的事务，旧 epoch 的 open 事务只由超时退役。

**分区标记与 `CMD_TXN_LOG_STATE`**：marker 是分区末端偏移处的**零记录 MFB v2 帧**（`MFB_TXN_FLAG_COMMIT=2` / `ABORT=4`；事务数据 `MFB_TXN_FLAG_DATA=1`，带 `txn_id`，flag 与 `txn_id` 都在 CRC 覆盖内）。marker **不消耗偏移**（LEO 不变）、不是用户记录、旧读路径自然跳过，并沿用 C1 对 v2 段的 retention/compaction 保护。`CMD_TXN_MARKER {topic,partition,txn_id,kind}` 发往分区 leader（`serve` 或数据节点）：校验主题写权限、leader 角色、参与者身份与协调者已持久化的决定（open 拒绝；对 aborted 写 commit marker 或对 committed 写 abort marker 拒绝；未登记分区拒绝）；同 kind 重放幂等（返回原偏移），反向 marker 拒绝。`CMD_TXN_LOG_STATE {topic,partition}` 返回 `{topic,partition,leo,lso,markers:[{txn_id,kind,offset}],open:[{txn_id,first_offset,last_offset,producer_id,producer_epoch}]}`；**`LSO = min(open 事务首偏移, LEO)`**（无 open 事务时为 LEO），完全由分区日志帧推导，重启后自动重建。

**标记复制与换主补完（2027-01-02 补口，commit `882c245`）**：零记录 marker 不推进 LEO，原来的按偏移复制读在 follower 追平 LEO 后读不到它——C3 的 RF=2 换主门禁因此暴露“换主后新 leader 缺 commit marker、`read_committed` 仍隐藏已提交数据”的 C2 缺口（**p229 为 RF=1，无法发现**）。修复：`core/log` 的 `read_replication_window` 把 `base >= from` 的零记录 marker 帧纳入复制窗口（含 `from == next_offset` 的 LEO marker；`record_count` 只计数据、`bytes` 含整帧）；follower 用 `append_replicated_window` 应用窗口——数据经 `append_raw` 逐字节追加，marker 经 `append_txn_marker` 幂等应用（同 kind 已存在跳过、冲突拒绝、缺失写当前末端），空洞前缀语义不变；`tail_anchor` 与节点 `remember_frames_tail` 跳过零记录帧（anchor 要求 `records > 0`）；follower 以 `frames.length() > 0`（不再只看 `record_count > 0`）应用窗口，故 LEO 上 marker-only 窗口被接受。线形不变、无新命令/能力位；**旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker，所以 marker 复制需 leader 与 follower 都升级**。marker 传播是复制 tick 上的 **follower-pull**；leader 提升本身不做 marker 补拉握手——若已提交事务的 marker 未到达新 leader，**向新 leader 重发 `CMD_TXN_MARKER`** 即幂等补完（协调者决定已持久化）。p230 第 4 段（RF=2）验证：(a) marker 随复制窗口到达 follower 后再换主、两次换主可见性；(b) 提升期补完——新事务 C 的 commit 已持久化、数据 `f1` 已复制但 marker 从未写入，再次换主后新 leader 从日志把 C 重建为 open（LSO=4、隐藏），写 `CMD_TXN_MARKER`（offset 5）即让 `read_committed` 见到 `f1`、旧读也见到。

**角色与权限**：`serve` 本地处理全部 7 条；`sc` 处理协调者命令并以 `producer_fence` 校验，对 `MARKER`/`LOG_STATE` 返回 `ERR_WRONG_ROLE`；数据节点拒绝协调者命令，只按分区 leader 处理 `MARKER`/`LOG_STATE`；**协调者不可达时 fail-closed**（数据面返回 `ERR_STORAGE`，不猜测事务状态）。权限：`BEGIN`/`ADD`/`COMMIT`/`ABORT`/`MARKER` 需 ReadWrite；`LOG_STATE` 需数据读；`STATUS` 为 Node（兼 Root）——绑定租户的 Node 凭据不能查。7 条事务命令已预注册到指标（C3 另加 2 条 opt-in 读命令）。

**事务数据写入**：`CMD_PRODUCE`/`CMD_PRODUCE_PARTITION` 的 v2 帧 `txn_flags=1`（`DATA`）要求正 `producer_id`、`txn_id`（1..256 字节、十进制协调者 id）、epoch/sequence 与参与者登记；leader 向协调者确认事务 open 且 producer/epoch 匹配、分区是参与者后，复用 C1 的按分区去重/epoch/sequence 状态机（精确重试返回原 base/count）。`flags=0` 仍是 C1 幂等生产；在 produce 路径带 marker 位/未知位、`flags=0` 却带非空 `txn_id`、对已提交/已中止事务再写数据、未登记分区都被按名拒绝（`ERR_BAD_PAYLOAD`/`ERR_SEQUENCE`）。v1 路径不变。

**恢复**：协调者重启读回 `transactions.json`（open 事务保留；已决定但尚未写 marker 的事务之后经 `MARKER`/`LOG_STATE` 补完——LSO 依据帧重建；换主后未到达新 leader 的 marker 同样由向新 leader 重发 `CMD_TXN_MARKER` 幂等补完，提升本身不自动补拉）；损坏状态拒绝且不覆写；producer epoch 由 `producers.json` 恢复；数据节点/旧 leader 仍由既有租约自围栏。**没有 leader epoch**；`e2e-p229` 覆盖 SC 重启与旧 epoch 围栏，**不含 SC-HA leader-move/旧 leader 接管专项**；**p229 为 RF=1，不证明 marker 复制**（marker 复制与换主证据见 §7.4 的 p230 第 4 段）。

**门禁与证据**：`scripts/e2e-p229-eos-transactions.sh` 注册在 `p213` 之后，**5 passes**——① 两参与者提交、幂等 commit/标记、marker 不可见、LSO 前进；② 超时/显式中止、冲突、伪造 marker、旧 epoch、未登记分区、produce 带 marker 位、严格 JSON 拒绝、旧读路径仍见 aborted+committed、C1 v2 回归；③ 重启后 open 存活、已决定未标记可补完、LSO 回到 LEO、损坏 `transactions.json` 拒绝且不重写；④ 集群 SC 协调者 + 数据节点校验、角色边界、SC 下线 fail-closed、SC 重启保留 open/committed、旧 epoch 围栏；⑤ 契约守门：`pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`、`delivery.transactional` 仍 `unknown-field`。单测 `apps/moonflux/txn_wbtest.mbt` 6 条、`core/protocol` 19/19、`core/log_test` 36/36；回归 `e2e-p212`/`p213` 各 3/3、`p172` 4/4；`gates.sh fast` **19/19**（native 716/716、wasm-gc 492/492、js 17/17）；CI 由推送后的 `fast`（GitHub Actions）运行 `scripts/gates.sh fast`。（C3 批后：`core/log_test` 41/41、`gates.sh fast` 19/19（native 725/725、wasm-gc 499/499、js 17/17）；marker 复制补口与 RF=2 证据见 §7.4。C4/C5a/C5b 后：native 734/734（apps/moonflux 153、apps/connectors 34、core/client 36、core/spec 58、core/pipeline 34）、`e2e-p231` 13 passes、`e2e-p232` 14 passes、`e2e-p233` 6 passes、`p172` 5 passes，见 §7.5/§7.6/§7.7。）

**探针用法**（独立于 MoonBit 客户端，直接断言服务端字节；`--request-caps 0` 可模拟旧客户端）：

```bash
# 先拿一个 producer 身份（C1，serve 或 SC）；下文以返回 producer_id=1、epoch=0 为例
python3 scripts/idempotent_probe.py init 127.0.0.1:19420
# begin → add → 事务数据 → commit → 每个参与者写 marker → 查 LSO
python3 scripts/txn_probe.py begin   127.0.0.1:19420 --producer-id 1 --epoch 0
python3 scripts/txn_probe.py add     127.0.0.1:19420 --txn-id 1 --producer-id 1 --epoch 0 --part events:0
python3 scripts/txn_probe.py produce 127.0.0.1:19420 --topic events --partition 0 --values a,b --producer-id 1 --epoch 0 --sequence 0 --txn-id 1
python3 scripts/txn_probe.py commit  127.0.0.1:19420 --txn-id 1 --producer-id 1 --epoch 0
python3 scripts/txn_probe.py marker  127.0.0.1:19420 --topic events --partition 0 --txn-id 1 --kind commit
python3 scripts/txn_probe.py logstate 127.0.0.1:19420 --topic events --partition 0
# 还有 status / abort 子命令；C3 的 fetch-rc 见 §7.4。集群里协调者命令发 SC 控制端口，marker/logstate 发持有该分区 leader 的数据节点端口
```

### 7.4 EOS C3：`read_committed` 读可见性与状态重放（决策 341）

> **边界先说清**：C3 是 **opt-in 的读侧可见性原语，不是 EOS**。C1（幂等生产）、C2（协调者/标记/LSO 视图）、C3（`read_committed`/LSO 读可见性与状态重放已提交视图）已落地；**C4 事务化流水线窄闭环已实现（见 §7.5）、C5a 多内部 topic sink + 单 lane 事务图已实现（见 §7.6）、C5b connector 级 Kafka 事务 producer + read_committed Fetch 已实现（见 §7.7；Kafka 自己的事务、无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch 未实现**。默认 `pipeline plan` 仍 `exactly_once=unsupported; transactions=unsupported`（C4 事务 spec 打印 supported，见 §7.5），`p172` 不变（C4 后 5 passes）。**旧未提交读与 `--committed`（HW 上界）不变，仍会看到 open/committed/aborted 事务数据（旧二进制亦然）**；`read_committed` 过滤只存在于下面这些新 opt-in 路径，**没有非事务 pipeline/FlowSpec/MCP/编辑器读面**（C4 事务流水线内部以自己的窄闭环使用；见 §7.5）。**没有 leader epoch**；非事务组 offset 仍是至少一次/非事务（C4 事务组用协调者 T1 offset，见 §7.5）。

**怎么读（`consume --read-committed`）**：

```bash
# 集群/远程：非组或组（组 offset 仍至少一次）；--committed 是 HW 上界，与 --read-committed 互斥
moonflux.exe consume --topic events --partition 0 --from 0 --remote 127.0.0.1:19451 --read-committed
moonflux.exe consume --topic events --remote 127.0.0.1:19451 --group g1 --member m1 --follow --read-committed
# 本地 data dir
moonflux.exe consume --topic events --data-dir .moonflux-data --read-committed
```

- 可见 = 偏移 `< LSO`（`LSO = min(open 事务首偏移, LEO)`）的**非事务记录**与**有 commit marker 的事务记录**；open 事务、aborted 事务与 `>= LSO` 的记录都不返回。已持久化 commit 但 marker 尚未写入时仍不可见，marker 落地后才可见。
- marker 永不作为记录返回；同一事务同时出现 commit 与 abort marker 的手工日志按 hidden 处理。
- 窗口按 `scan_end` 前进：扫描跨过 hidden 记录（open/aborted）并停在 LSO，不跳过可见记录；`max_records` 计已检查的原始记录（含 hidden）。达到 LSO 后不会自动等待，需调用方重试 fetch（与现有 fetch 循环一致）。
- `--committed`（HW-bounded，旧路径）与 `--read-committed` 互斥（报错提示是两种不同 opt-in 读模式）。`pipeline` topic 源、`benchmark`、`ws-push`、MCP/FlowSpec/编辑器暂不 opt-in。

**协议面**：两条新命令 `CMD_FETCH_READ_COMMITTED=63`、`CMD_FETCH_PARTITION_READ_COMMITTED=64`（载荷/应答形状同 `CMD_FETCH`/`CMD_FETCH_PARTITION`；旧 fetch 命令与帧逐字节不变；旧节点按未知命令拒绝）；能力位 `HELLO_CAP_READ_COMMITTED=4`，serve/SC/数据节点宣告 `caps=7`（幂等 bit0 | 事务 bit1 | read_committed bit2；C2 时 3），客户端 HELLO 请求尾段也宣告 7 位。客户端 `Consumer` 记录服务端 caps，新增 `supports_read_committed()` 与 `fetch_read_committed`/`fetch_read_committed_window`/`fetch_partition_read_committed`/`fetch_partition_read_committed_window`；服务端未宣告 bit2 时这些方法按结构化 Protocol 错误 fail-closed（"server does not advertise the read_committed capability"）。两条命令是数据读（ReadOnly/ReadWrite/Root；Node 不允许；handler 内仍做 topic 读授权），SC 返回 `ERR_WRONG_ROLE`，metrics 预注册。**混版**：集群里还有旧数据节点时，状态重放/read_committed 读 fail-closed 直到节点全部升级。

**状态重放**：本地 `StateContext::open` 与远程 `replay_state_partition` 都改为读取已提交视图——非事务状态记录与已提交事务的状态记录会被加载，open/aborted 事务写的状态记录不会被加载；空可见窗口凭 `scan_end` 前进。`state migrate --dry-run` 可验证：open 事务写入状态时算子 key 数不变，commit marker 后增加，aborted 事务不增加。**状态写、offset 与输出仍不在同一事务**（C4）。

**retention/compaction 下界**：维护任务在 LSO < floor 时把 floor 降到 LSO，并提示 `... floor N lowered to LSO M: an open transaction holds visibility`；读不到事务状态时 fail-closed 到 floor 0（不删任何东西）。retention 只删整段、不越过降后的 floor；C1 对 v2 段的保护仍在。低于首个保留偏移的读返回 `OffsetOutOfRange`。

**C2 marker 复制补口与提升期补完（同批，commit `882c245`）**：C3 的 RF=2 换主门禁暴露 C2 零记录 marker 未复制（marker 不推进 LEO，按偏移复制读读不到；**p229 为 RF=1，不证明 marker 复制**）。修复为 marker-aware 复制窗口（`read_replication_window`/`append_replicated_window`）、`tail_anchor` 跳过零记录帧、follower 按 `frames.length() > 0` 应用窗口（详见 §7.3）。`e2e-p230` 第 4 段（RF=2）同时覆盖：**(a) marker 复制**——换主前显式等待 follower 自己的 `read_committed` 视图出现已提交事务（marker 已到达），再换主并两次换主仍保持可见性；**(b) 提升期 marker 补完**——新事务 C 的 commit 决定已持久化、数据 `f1` 已复制但 marker 从未写入，再次换主后新 leader 从自己的日志把 C 重建为 open（LSO=4、已提交决定仍隐藏），随后向新 leader 写 `CMD_TXN_MARKER`（offset 5）即让 `read_committed` 见到 `f1`、旧读也见到。**边界**：marker 传播是 follower-pull，leader 提升本身不做 marker 补拉握手（由重发 `CMD_TXN_MARKER` 补完）；marker 复制需 leader 与 follower 都升级（旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker）。

**独立探针（`scripts/txn_probe.py`）**：

```bash
python3 scripts/txn_probe.py fetch-rc 127.0.0.1:19420 --topic events --partition 0 --from 0 --max 100
# 输出 {"ok":true,...,"entries":[{offset,key,value}],"scan_end":N,"high_watermark":N}；不带 --partition 则用 CMD_FETCH_READ_COMMITTED
```

**门禁与证据**：`scripts/e2e-p230-eos-read-committed.sh` 注册在 `p229` 之后，**6 passes**——① serve 基础（open 隐藏、已提交无 marker 仍隐藏、marker 后可见、aborted 跳过、LSO/`scan_end`、marker 非 entry、旧 consume/`--committed` 不变、`--committed --read-committed` 拒绝）；② LSO 扣住 LSO 之后的非事务记录、窗口跨 hidden aborted 前缀、两个不同 offset 的并发读者；③ 单机重启可见性保持 + 本地读一致 + retention floor 降到 LSO；④ 集群 RF=2 + SC 换主：从复制帧重建、open 跨两次换主与 abort 后仍隐藏、旧读不变；**含 (a) RF=2 marker 复制**——换主前显式等待 follower 自己的 `read_committed` 视图出现已提交事务（p229 为 RF=1，不证明 marker 复制），以及 **(b) 提升期 marker 补完**——commit 已持久化、数据 `f1` 已复制但 marker 从未写入，再次换主后新 leader 重建 open C 于 LSO 4，写 `CMD_TXN_MARKER`（offset 5）后 `f1` 可见、旧读不变；⑤ 状态重放 dry-run（1→2→2 keys）；⑥ 契约守门（`pipeline plan` 仍 unsupported、`delivery.transactional` 仍 unknown-field）。测试 `core/log_test` 41/41（C3 +3、marker 复制补口 +2）、`apps/moonflux` 149/149、`core/client` 35/35、`core/protocol` 19/19；p212/p213/p229 不变、p172 4/4；回归 p31/p36/p28/p14/p159 全过；p230 两跑 6 passes；复制/换主回归 p3-replication/p3-failover/p4-readmodes/p7-partitions/p8-storage/p12-security/p34-sc-ha/p105-prefix-chain/p114-prefix-binary-localize/p132-survivor-proof/p144-move-leader/p213/p229 全过；`gates.sh fast` **19/19**（native **725/725**、wasm-gc **499/499**、js 17/17），audit-gate-hygiene 230 gates clean；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。

**已知限制**：没有 marker 索引/前置摘要——每次 read_committed fetch 都扫描分区日志推导事务状态与可见集，**不声明性能**；达到 LSO 后无后台推送；无 leader epoch；C5a 已落内部多 sink + 单 lane 事务图（见 §7.6）；C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（见 §7.7；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；C4 已落地（见 §7.5）；`delivery.transactional` 不再是 unknown-field（不支持形态按 `[unsupported-transactional]` 拒绝）；换主期未到达新 leader 的 marker 需由生产者重发 `CMD_TXN_MARKER` 补完（提升本身不自动补拉）；marker 复制需 leader 与 follower 都升级（旧 follower 忽略 marker-only 窗口、旧 leader 不在 LEO 返回 marker）；p229 为 RF=1，不证明 marker 复制（p230 第 4 段 RF=2 提供证据）。

### 7.5 EOS C4：事务化流水线窄闭环（决策 342）

> **边界先说清**：C4 是**首个可对外说明的 EOS 窄闭环，但仅限 opt-in 的 `delivery.transactional: true`**：topic/group 源 → 行式 transforms（无状态内置/mbel/有状态内置）→ 单个内部 topic sink + 可选单分区 state。**默认路径仍至少一次**；**（C5a 补注：内部 1..N topic sink 与单 lane 事务图已由 C5a 落地，见 §7.6；C4 单 sink 行为与行逐字节不变；C5b 补注：connector 级 Kafka 事务 producer + read_committed Fetch 已由 C5b 落地，见 §7.7；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）**；**C5b 之后**的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/多 state 分片事务未做；无 leader epoch；仅行式引擎。**C4 运行路径只有 CLI `pipeline run`（本地 `--data-dir`，或 group 源 `--control <sc>` + `--cluster-data`）**；SC task-set plan/apply 复用同一解析器，会接受并保存被接受的事务 spec（`pipeline plan --remote` 也打印事务语义 + detail 行，p231 第 3 段验证），但 **SC 调度/runner 托管执行 fail-closed 不支持**（runner 以普通任务 spawn、不带 `--resume`；topic 源任务启动即拒 `transactional topic source needs --resume`；group 源任务除非 worker 带 `--cluster-data` 亦失败）；`pipeline apply --remote` 存 spec 不等于可调度运行。非事务 pipeline/FlowSpec/MCP/编辑器仍无 `read_committed` 读面；FlowSpec/编辑器不表达/渲染 `delivery.transactional`；MCP 的 `pipeline plan` 机器可读 semantics 与文本一致（事务 spec 报 `delivery=transactional`、`exactly_once`/`transactions=supported`），但 MCP 没有事务 runner 或 `read_committed` 读面，仍不是 C4 执行面。

**怎么开启（spec + plan + run）**：

```json
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "txn-topic"},
  "spec": {
    "source": {"type": "topic", "name": "src", "from": "beginning"},
    "topic": {"name": "src"},
    "transforms": [],
    "sink": {"type": "topic", "name": "out"},
    "state": {"topic": "st"},
    "delivery": {"transactional": true}
  }
}
```

```bash
moonflux.exe produce --topic src --file in.txt --data-dir d      # 输入
moonflux.exe pipeline plan  -f spec.json --data-dir d
moonflux.exe pipeline apply -f spec.json --data-dir d
moonflux.exe pipeline run   --name txn-topic --data-dir d --resume --drain
moonflux.exe consume --topic out --partition 0 --data-dir d --read-committed
```

- group 源：`"source": {"type": "group", "name": "src", "group": "g"}`（`topic` 仍 `src`），`state` 可省；运行 `pipeline run --spec ... --control <sc> --cluster-data [--drain]`；输入/输出/state 主题各单分区（集群用 `topic create --partitions 1 --replication-factor 2`）；换 data-dir 的第二次运行从协调者已提交 offset 续读。
- topic 源必须 `--resume` + `spec.state.topic`；`delivery.transactional` 非布尔为 `[bad-type]`；其余不支持形态在解析期按 `$.spec.delivery.transactional: [unsupported-transactional]` 按名拒绝（**C4 口径；C5a 起 `spec.graph` 可进入单 lane 事务闭包，不再一律拒绝，见 §7.6**）；被拒 spec 永不 apply。运行期启动前拒绝：`--engine columnar`、topic 源无 `--resume`/state、`--control`+本地 `--data-dir` 无 `--cluster-data`、多分区 source/sink/state、group 源无控制面。

**plan 输出**：事务 spec 打印 `semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off` + `transactional: opt-in; source=topic:src (resume progress in the state topic); sink=topic:out; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction`。group 源为 `source=group g on topic:src (offsets in the transaction coordinator)`；无 state 为 `state=(none)`。**默认（未开 flag）semantics 行逐字节不变**；`pipeline apply` 在 topology.json 记 `"transactional": true`。

**一批一事务（机制）**：一批输入 = 一个事务——`begin(owner=pipeline:<name>)` → `AddPartitions(output[0], state[0])` → 输出与状态（topic 源另含进度键 `__moonflux_progress__`）以 MFB v2 DATA 帧写入 → `commit`（group 源携带 group/member/generation + offsets，协调者持久提交前先做 group fence）→ 各参与者写 commit marker；输出/状态/进度/offset 一起在 commit marker 处对 `read_committed` 可见（旧未提交读仍见原始帧）。空批（无输出/状态/offset）不建事务；提交前失败 abort 并恢复内存 state 快照；提交后失败绝不 abort（决定已持久化，下次运行补 markers）。

**group 源与 T1**：加入 `source_topic` 的 group（恰好一个被分配分区，否则 fail-closed）；初始游标来自协调者已提交 offset（无则 0）；每批前心跳（generation/assignment 变化 fail-closed）；`--drain` 离开 group；被杀成员保留席位直到存活清扫（`NODE_TIMEOUT_MS=3000ms`）；**单写者/owner 独占**（同 owner 第二次启动会恢复/abort 旧 owner 的 open txn；不支持同 owner 并发）。**T1：已提交 offset 的权威在事务协调者的已提交事务记录**（`txn_offsets_for_group`，新命令 `CMD_TXN_OFFSET_FETCH=66`；另一新命令 `CMD_TXN_LIST=65` 列 owner 事务；能力位 `HELLO_CAP_TXN_PIPELINE=8`，serve/SC/数据节点与客户端 HELLO 均 `caps=15`；两命令 ReadWrite、不按租户隔离；数据节点返回 `ERR_WRONG_ROLE`；group fence 失败 `ERR_GROUP=8` “generation moved”）。`groups.json` 对事务组只保留成员/世代（`committed: []`）；`group list` 仍显示组，但 `group describe`/`--committed` 读到的 groups.json 不是 T1 offset 的所在。

**崩溃/恢复**：启动时（打开 state/分配新 producer id 之前）列出本 owner 事务——committed/aborted 幂等补写等价 markers；open 用旧 producer 身份 abort + 写 abort markers；每次运行分配新 producer id。`MOONFLUX_TXN_FAULT=<after-output|after-state|before-commit|after-commit|after-markers>` 是测试钩子（stderr 打印 `txn-fault: <point> (waiting for the harness)` 并 sleep 8s，供 harness kill -9；非生产特性）。

**探针（`scripts/txn_probe.py`）**：`begin ... --owner O`、`commit ... --offset G:T:P:N --group G --member M --generation E`、`list <addr> --owner O [--state S]`、`offsets <addr> --group G` 用于 C4 协调者扩展；C1/C2/C3 的 `hello/begin/add/commit/abort/status/marker/logstate/fetch-rc/produce` 仍可用。

**门禁与证据**：`scripts/e2e-p231-eos-transactional-pipeline.sh` 注册在 `p230` 之后，**13 passes**——① topic 源 plan/apply/run（read_committed 输出/状态/进度、旧读不变、1 个 committed 事务、owner=`pipeline:<name>`）；①b 空跑不提交、追加输入为下一事务且进度到 5；①c 有状态内置算子 output/state/progress 同事务；①d 运行期拒绝；①e **`mbel-record` 投影变换**在事务行式链内运行（输出 `{"x":"a"},{"x":"b"}`、进度 2、参与者 out:0+st:0）；② 本地崩溃矩阵（after-output/after-state/before-commit 重放一次、after-commit 只补 markers、after-markers no-op）；③ 集群 RF=2 group 源（offset 在协调者、`groups.json` committed 为空、新 data dir 续读、有状态 group）+ **`pipeline plan --remote` 打印 transactional 语义 + detail 行**；④ 再平衡 fence（清扫/竞争成员 → `ERR_GROUP=8`）；④b 仅存活清扫 fence；⑤ 集群恢复（SC 重启+换主补 markers、open txn abort、下一成员重放一次）；⑥ 契约守门（默认 semantics 行不变、事务 plan 两行、每种不支持形态按名拒绝且未 apply、graph 携带亦拒——**C4 口径；C5a 起 graph 携带进入单 lane 闭包，见 §7.6**）。`p172` **5 passes**；`p229`/`p230` 契约守门更新为按名拒绝（pass 数不变）；native **731/731**（`apps/moonflux` 152、`core/client` 36、`core/spec` 57、`core/pipeline` 34）；`gates.sh fast` **19/19**（native **731/731**、wasm-gc **502/502**、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。**（C5a 后：`p232` 14 passes（§7.6）、`p231` 仍 13 passes；native 732/732（`apps/moonflux` 153、`core/client` 36、`core/spec` 57、`core/pipeline` 34）、wasm-gc 502/502、js 17/17；`gates.sh fast` 19/19；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。）**

**边界/已知限制（C4 口径；C5a 扩展见 §7.6；C5b 见 §7.7）**：仅 opt-in 窄闭包（非通用 EOS）；默认至少一次；无多 sink/Kafka/外部 sink（**C5a 起内部 1..N topic sink + 单 lane 事务图已落；C5b 的 Kafka 事务是 connector 级、仍不在本闭包内，`delivery.transactional: true` 仍拒绝 Kafka sink**）、无多分区/多 state 分片、无 leader epoch、无跨 topic/分支事务；DLQ/outbox/watermark/callout/join-as-of/额外 sources/cursors/非 topic sink/columnar 按名拒绝（`spec.graph` 在 C4 按名拒绝，C5a 起单 lane 事务图被接受）；SC 调度/runner 托管执行 fail-closed 不支持；`CMD_TXN_LIST`/`OFFSET_FETCH` 不按租户隔离；单写者/owner 独占；被杀 group 成员席位保留至存活清扫；`groups.json` 不保存事务组 offset；SC-HA leader-move/旧协调者接管专项与每写入点崩溃矩阵非 C4 门禁覆盖对象；`MOONFLUX_TXN_FAULT` 为测试钩子。

### 7.6 EOS C5a：多内部 topic sink 与单 lane 事务图（决策 343）

> **边界先说清**：C5a 把 C4 的 opt-in 窄闭环从「恰好 1 个内部 topic sink」扩到 **1..N 个内部 topic sink**，并打开**单 lane 的 `spec.graph` 事务图**；仍是同一 opt-in 窄闭环内的内部多 sink + 单 lane 事务图原子性，**不是通用 EOS**；默认路径与默认 semantics 行不变（默认图仍 `dag_atomicity=unsupported`）。**C5b** 已由 §7.7 落 connector 级 Kafka 事务 producer + read_committed Fetch（Kafka 自己的事务、无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink）；C5b 之后的 TxnOffsetCommit/组 offset 入 Kafka 事务、外部 HTTP/MQTT/WS/file/DB sink 原子性、跨系统 2PC、多分区 Kafka 事务、多分区 state/sink/source、分布式/并行图 lane（`graph.partitions>1` 拒绝）、leader epoch、FlowSpec/编辑器/MCP 事务执行/`read_committed` 读面未做。**运行路径仍只有 CLI `pipeline run`**（本地 `--data-dir`，或 group 源 `--control <sc>` + `--cluster-data`）；SC task-set plan/apply 会接受并保存被接受的事务 spec（`pipeline plan --remote` 也打印事务图两行，p232 第 5 段验证），但 **SC 调度/runner 托管执行 fail-closed 不支持**（runner 不带 `--resume` spawn；topic 源任务启动即拒；group 源任务除非 worker 带 `--cluster-data` 亦失败）。

**线性多 sink（spec + plan + run）**：

```json
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "txn-multi"},
  "spec": {
    "source": {"type": "topic", "name": "src", "from": "beginning"},
    "topic": {"name": "src"},
    "transforms": [],
    "sinks": [{"type": "topic", "name": "out-a"}, {"type": "topic", "name": "out-b"}],
    "state": {"topic": "st"},
    "delivery": {"transactional": true}
  }
}
```

```bash
moonflux.exe produce --topic src --file in.txt --data-dir d
moonflux.exe pipeline plan  -f multi.json --data-dir d
moonflux.exe pipeline apply -f multi.json --data-dir d
moonflux.exe pipeline run   --name txn-multi --data-dir d --resume --drain
moonflux.exe consume --topic out-a --partition 0 --data-dir d --read-committed
moonflux.exe consume --topic out-b --partition 0 --data-dir d --read-committed
```

- 同一批变换后记录 fan-out 到每个 sink；所有 sink + state/progress + group offsets 进同一事务；sink 彼此不同且与 source/state 不同；每个 sink/source/state 单分区（例如第二个 sink 有 2 分区时启动即按名拒绝 `transactional mode requires a single-partition internal sink topic; out-b has 2 partition(s)`）；外部/file/stdout/MQTT/WS/Kafka/result sink（单独或混合）、重复 sink、source==sink、state==sink 按名拒绝（`supports only internal topic sinks ...` / `requires distinct sink topics; '<name>' is declared more than once` 等）。仍只接受 topic/group 源；仍拒绝额外 `sources`、join/as-of、callout、`cursors`、`dead_letter`、`outbox` 同用、任何 `watermark`。
- C4 单 sink `sink` 写法与行为逐字节不变（见 §7.5）。

**单 lane 事务图（spec 示例）**：

```json
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "txn-dag"},
  "spec": {
    "source": {"type": "topic", "name": "src", "from": "beginning"},
    "topic": {"name": "src"},
    "state": {"topic": "st"},
    "delivery": {"transactional": true},
    "graph": {
      "edge_routing": "all",
      "nodes": [
        {"id": "hi", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x >= 2", "project": {"x": "payload.x"}}},
        {"id": "lo", "kind": "transform", "transform": {"type": "mbel-record", "filter": "payload.x < 2", "project": {"x": "payload.x"}}},
        {"id": "merge", "kind": "merge", "mode": "union"},
        {"id": "sink-a", "kind": "sink", "sink": {"type": "topic", "name": "out-a"}},
        {"id": "sink-b", "kind": "sink", "sink": {"type": "topic", "name": "out-b"}},
        {"id": "sink-c", "kind": "sink", "sink": {"type": "topic", "name": "out-c"}}
      ],
      "edges": [
        {"from": "$source", "to": "hi", "when": "payload.x >= 2"},
        {"from": "$source", "to": "lo", "when": "payload.x < 2"},
        {"from": "hi", "to": "merge"}, {"from": "lo", "to": "merge"},
        {"from": "merge", "to": "sink-c"},
        {"from": "hi", "to": "sink-a"}, {"from": "lo", "to": "sink-b"}
      ]
    }
  }
}
```

- 图闭包（仅 `delivery.transactional: true`）：行式图运行时、**仅单 lane**（`graph.partitions` 必须为 1，`partition_by` 拒绝；多 lane 按 `$.spec.graph.partitions: [unsupported-transactional]` 拒绝 `single-lane graphs only; graph.partitions must be 1`）、`edge_routing` first-match/all、merge 仅 **union 与 keyed**（**持久 barrier 拒绝**：`$.spec.graph.nodes: [unsupported-transactional]` “transactional mode does not include persistent barrier merges; use union or keyed merge”）、`on_no_match=dead_letter` 拒绝（`$.spec.graph.on_no_match: [unsupported-transactional]` “transactional mode does not write dead letters; graph on_no_match must be drop”；若设 `dead_letter.topic` 先在 `$.spec.delivery.transactional` 以 “does not include dead-letter writes” 拒绝）；外部 sink 节点、join/as-of、callout、watermark、outbox、额外 sources/cursors 仍按名拒绝。**C4 的“`spec.graph` 携带该标记一律拒绝”已被 C5a 取代**。
- 只有**非空** sink 输出是参与者（按 `spec.sinks` 的 sink 节点声明序）；例如追加记录只命中 `hi` 分支时，`sink-b` 不进该事务。keyed merge 例（p232 3d）：两条 transform 分支（`project {"x":"payload.x"}`）汇入一个 `mode:"keyed"` merge → 一个 sink `out-a`，输入 `{"x":1},{"x":2}`（key `k`）输出 `{"x":1},{"x":2},{"x":1},{"x":2}`、进度 2、参与者 `out-a:0,st:0`。
- 有状态事务图必须有 `state.topic`（无 state 时启动前 fail-closed `needs a state topic`，不创建任何事务）；无状态图允许无 state（group 源可运行）。运行期每个 sink/source/state 单分区、`--engine columnar` 拒绝、topic 源需 `--resume`+state、group 源需 `--control`+`--cluster-data`、`--control`+本地 `--data-dir` 无 `--cluster-data` 拒绝。
- 参与者顺序：非空 sink 按声明序、然后 state（若有 state 记录）；topic 源把进度行 `__moonflux_progress__` 写入 state，group 源只有 offsets（没有进度 state 行）。`begin(owner=pipeline:<name>)` → `AddPartitions` → 每个 sink 的 DATA 按序（每 sink 独立生产者序号槽）→ state DATA → `commit`（group 源携带 group/member/generation+offsets）→ 按序 commit markers。

**plan 输出**：

- 线性多 sink：`semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=2; outbox=off` + `transactional: opt-in; source=topic:src (resume progress in the state topic); sinks=topic:out-a,topic:out-b; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/all sinks committed in one transaction`。
- 事务图（上例）：`semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=all; general_dag=supported; dag_atomicity=supported; extra_sources=0; sinks=3; outbox=off` + `transactional: opt-in; topology=general-dag; edge_routing=all; source=topic:src (resume progress in the state topic); sinks=topic:out-a,topic:out-b,topic:out-c; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/branches/state/all sinks committed in one transaction`。**`dag_atomicity=supported` 只对该 opt-in 闭包声明；默认/非事务图仍 `dag_atomicity=unsupported`**；`pipeline plan --remote <sc>` 也打印这两行。C4 单 sink 行不变。
- MCP 图 JSON 对事务图报 `delivery=transactional`、`exactly_once`/`transactions=supported`、`dag_atomicity=supported`；线性 MCP JSON 事务 spec 报 `delivery=transactional` 且 `sinks=N`；默认路径不变；MCP 仍无事务 runner 或 `read_committed` 读面。

**原子性精度**：只有一个持久提交决定；每个参与者在自己 commit marker 处暴露记录；markers 顺序写，因此中途崩溃会让较早 sink 已可见、较晚 sink/state 仍隐藏，直到下次运行恢复幂等地补完剩余 markers（不是并发读者视角的瞬时跨分区快照）；open 事务对所有参与者写 abort markers；任何参与者都不暴露“决定未提交”的数据；提交前失败恢复内存 state 快照，提交后绝不 abort。旧读仍见原始帧；`read_committed` 按分区可见。

**崩溃矩阵与故障点**：`MOONFLUX_TXN_FAULT` 新增 `after-first-output`（首个非空 sink 写入之后）与 `after-first-marker`（首个 commit marker 之后）；既有 `after-output`（现在在所有 sink 写入之后）/`after-state`/`before-commit`/`after-commit`/`after-markers` 覆盖全部 sink；仍是测试钩子（stderr `txn-fault: <point> (waiting for the harness)` + sleep 8s）。p232 覆盖：多 sink（after-first-output 部分写隐藏→重启 abort、after-state、before-commit、after-first-marker 部分 marker→已提交决定只补剩余 markers、after-commit、after-markers）与 DAG（after-first-output、before-commit、after-first-marker、after-commit，含状态回滚/重放一次）。

**集群证据（p232 第 5 段）**：RF=2 有状态事务 DAG + group 源：状态化分支计数、三 sink 与 state、offset 2 同事务；after-commit 崩溃后 SC 重启 + 四次换主，新 leader 恢复补完所有 markers，不重处理、事务数仍 1；追加 `x=3` 后下一事务从协调者 offset 3 续读（`gout-a` `1,1`、`gout-b` `1`、`gout-c` `1,1,1`、state `1,1,1`）；远程 plan 打印事务图两行。无 state 的无状态 DAG：只有三个 sink 主题进事务、group offset 提交到 2。有状态 DAG 无 state：启动前 fail-closed，事务数 0，sink 不变。

**门禁与证据**：`scripts/e2e-p232-eos-transactional-multi-sink-dag.sh` 注册在 `p231` 之后，**14 passes**——1 线性多 sink（plan/apply/run、两 sink read_committed 可见、state/progress、参与者、plan `sinks=2`）；1b 空跑不提交+追加输入下一事务到两 sink；1c 有状态算子 fan-out 同事务；1d 多 sink 运行期拒绝（逐个检查单分区；`out-b` 2 分区被拒）；2 多 sink 崩溃矩阵；3 DAG 分支过滤+union merge（三 sink+state 同事务）；3b DAG 空跑+追加（只有非空 sink 是参与者）；3c 有状态事务 DAG（逐分支计数 state）；**3d keyed merge（两分支→一个 sink；输出 `{"x":1},{"x":2},{"x":1},{"x":2}`、进度 2、参与者 out-a:0+st:0）**；4 DAG 崩溃矩阵；5 集群 RF=2 有状态 DAG（SC 重启+四次换主、offset 2→3）+ 远程 plan；5b 无 state 无状态 DAG；5c 有状态无 state fail-closed；6 契约守门（默认行/图行不变、C4 单 sink 行精确、多 sink/DAG 行精确、graph-only 闭包拒绝与多 sink 区分性按名拒绝、被拒永不 apply）。`e2e-p231` 更新为 **13 passes**（契约守门允许内部多 topic sink + 事务图；仍拒外部/混合 sink、重复 sink、图 DLQ、图 lane；C4 单 sink 行精确）；`p172` 5 passes、`p229` 5、`p230` 6 实质不变；native **732/732**（`apps/moonflux` 153、`core/client` 36、`core/spec` 57、`core/pipeline` 34）、wasm-gc **502/502**、js **17/17**；`gates.sh fast` **19/19**（native **732/732**、wasm-gc **502/502**、js 17/17）；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。

**边界/已知限制**：C5a 是 opt-in 窄闭环内的内部多 sink + 单 lane 事务图原子性，**不是通用 EOS**；默认路径仍至少一次与默认 semantics 行不变。**（C5b 补注：C5b/§7.7 已落 connector 级 Kafka 事务 producer + read_committed Fetch（无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink））**；仍未做（C5b 之后）：Kafka/外部 sink 与 Moonflux 事务的端到端 EOS（无 2PC）；外部 HTTP/MQTT/WS/file/DB sink 原子性（仍只有 outbox + 接收端幂等）；跨系统 2PC；TxnOffsetCommit/组 offset 入 Kafka 事务；多分区 Kafka 事务；多分区 state/sink/source；分布式/并行图 lane（`graph.partitions>1` 拒绝）；分布式 stage 改动；join/as-of/额外 sources、callout、DLQ、outbox、watermark、cursors、持久 barrier merge、列式引擎、leader epoch；FlowSpec/编辑器/MCP 的事务执行/`read_committed` 读面；SC 调度/runner 托管执行（fail-closed）。可见性按分区在 commit markers 处达成、恢复补完缺失 markers，不是瞬时跨分区快照；无 marker 索引/性能声明。仍单写者/owner 独占 group 源；T1 offset 在协调者；`CMD_TXN_LIST`/`CMD_TXN_OFFSET_FETCH` 为 ReadWrite 且不按租户隔离；被杀 group 成员席位保留至存活清扫；`groups.json` 不保存事务组 offset；SC-HA leader-move/旧协调者接管专项与每写入点崩溃矩阵非 C5a 门禁覆盖对象；无新协议命令/能力位/CLI 动词；版本仍 0.1.9，未 bump/发版。

### 7.7 EOS C5b：Kafka 事务 producer 与 read_committed Fetch（决策 344，connector 级）

> **边界先说清**：C5b 给 Kafka connector 加上 Kafka 事务 producer 与 source 的 `read_committed` Fetch。**这是 Kafka 自己的事务（connector 级边界），不是与 Moonflux 内部事务合成一个原子事务：无 2PC、两系统不共享提交点；`delivery.transactional: true` 的 opt-in 事务流水线闭包不变，仍只接受内部 topic sink、仍按名拒绝 Kafka sink；Moonflux 的 offset/state 与 Kafka 输出不原子；外部 HTTP/MQTT/WS/file/DB sink 仍只有 outbox + 接收端幂等。默认路径、默认 semantics 行与 plan 声明不变**。仍未做：TxnOffsetCommit/组 offset 入 Kafka 事务、外部 sink 原子性、跨系统 2PC、多分区 Kafka 事务、多分区 state/sink/source、分布式/并行图 lane、leader epoch、FlowSpec/编辑器/MCP 事务执行或 `read_committed` 读面、SC 调度/runner 托管事务执行；Kafka 标准 consumer 组互操作（D3）不变。

**URL 选项**：

- sink：`?acks=all&transactional=true&transactional_id=ID`（ID 1..255 非空；`transactional=true` 蕴含 idempotent producer 协议；`acks` 必须 `all`/`-1`；`transactional_id` 不带 `transactional=true`、或 `transactional=true` 缺 id、空/超长 id 在 apply 期按名拒绝）。
- source：`?isolation=read_committed|read_uncommitted`（默认 read_uncommitted；Fetch v4 isolation_level 1/0）。
- 角色拒绝（apply 期）：kafka source 带 `transactional`/`transactional_id` → `$.spec.source.url` [bad-value] `kafka ?transactional= and ?transactional_id= are only valid for a sink, not a source`；kafka sink 带 `isolation` → `$.spec.sink.url` [bad-value] `kafka ?isolation= is only valid for a source, not a sink`。坏形状走既有 `kafka urls look like ...`（source 提示 `&isolation=read_committed|read_uncommitted`，sink 提示 `&transactional=true&transactional_id=ID`）。运行期 sink flush 仍拒 `?isolation=`，`?partitions=` 仍拒。
- 事务 sink 连接探针额外要求 `AddPartitionsToTxn v0` 与 `EndTxn v0`；缺失按名拒绝 `broker does not advertise AddPartitionsToTxn v0`；普通 kafka sink 不要求。无新 CLI 动词/能力位/命令。

**发布到 Kafka（spec 示例）**：

```json
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "kafka-txn-publish"},
  "spec": {
    "source": {"type": "file", "path": "in.txt"},
    "topic": {"name": "kafka-in"},
    "sink": {"type": "kafka", "url": "kafka://127.0.0.1:21210/out?acks=all&transactional=true&transactional_id=tx-demo"}
  }
}
```

```bash
moonflux.exe pipeline apply -f publish.json --data-dir d
moonflux.exe pipeline run   --name kafka-txn-publish --data-dir d
```

**从 Kafka 读（read_committed）**：

```json
{
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
  "metadata": {"name": "kafka-txn-read"},
  "spec": {
    "source": {"type": "kafka", "url": "kafka://127.0.0.1:21210/out?from=earliest&isolation=read_committed"},
    "topic": {"name": "kafka-read"},
    "sink": {"type": "stdout"}
  }
}
```

- `isolation=read_committed` 只把 Fetch v4 isolation_level 设为 1；broker 隐藏 aborted 与 open 事务批；默认 read_uncommitted 仍返回它们。

**sink 语义（每次 flush = 该 sink 单分区上的一个 Kafka 事务）**：

1. 打开时（首次 flush 或 reset 后）`InitProducerId(transactional_id)` → 从 broker 取 producer id/epoch。
2. flush：`AddPartitionsToTxn` → `Produce v3`（transactional_id + 事务位）→ `EndTxn(commit)`；只有 `EndTxn(commit)` 成功才返回 Ok。批在 Produce 时已存，但只有 `read_committed` 在 commit 后可见（默认 read_uncommitted 读返回 open/aborted 记录）。
3. AddPartitions/Produce 的 broker error code（47 除外）：同连接 best-effort `EndTxn(abort)`、关连接、忘掉 producer 身份、返回 Err；pipeline 用既有重试/退避（指标 `moonflux_pipeline_sink_retries_total`）；下一次 flush 重新 `InitProducerId`（epoch+1；broker 中止旧 epoch 的未完成事务；序号空间重置）并把批作为新事务重发。
4. AddPartitions/Produce 的传输失败：关连接、忘身份、返回 Err；重试重新 init（epoch+1，旧事务被 broker 中止）并重发（丢失 Produce 应答的批在 read_committed 下是 aborted，不是重复）。
5. `EndTxn(commit)` 的传输失败：结果不确定；sink 不经 `InitProducerId` 重新连接并用同一 producer id/epoch 重复 `EndTxn`（coordinator 对同一结果幂等重放；一次 Produce、一次 commit），既不丢也不重复；若重连或重复 EndTxn 失败 → reset 后重发（至少一次）。
6. Error 47（fenced）出现在 Produce/AddPartitions/EndTxn：sink 设 fenced 标志、关连接、返回 `produce: producer fenced (error 47): another producer took over the transactional_id; this sink stops until restart`；之后的 flush 立即失败且不发任何 broker 请求（run 大声重试）；不 commit、无记录；重启的 pipeline（新 sink 实例）以 next epoch 重新 init 并可提交。Error 48：`... invalid transaction state (error 48)`；其它码保持 `...: broker error code N`。
7. 一个 transactional id 只能属于一个 live producer；两个 live producer 用同一 id 相互 fence（被 fence 的一方停到重启）。

**测试 fixture 与故障腿**：`scripts/kafka_test_broker.py` 扩展（InitProducerId 带 transactional id；AddPartitionsToTxn v0；EndTxn v0 commit/abort、同结果重复幂等、其它状态 48；事务 Produce v3 校验 txn id/epoch/已加入分区与批状态；Fetch isolation_level 过滤；fault flags `--reject-txn-produce-once`、`--drop-first-produce-response`、`--drop-first-endtxn-response`、`--fence-txn-produce-once`、`--hide-txn-apis`）。外部锚点（仅开发期、隔离在 /tmp、不是依赖）：kafka-python 3.0.11 解码我们 dump 的请求帧（InitProducerId v0/AddPartitionsToTxn v0/Produce v3 attrs 0x0010/EndTxn v0/Fetch v4 isolation_level=1）。**注意**：C5b 的 broker 侧是独立 Python fixture + kafka-python 解码外锚，不是真实 Kafka broker 端到端测试。

**门禁与证据**：`scripts/e2e-p233-kafka-transactions.sh` 注册在 `p232` 之后，**6 passes**——1 txn commit（InitProducerId(txn) → AddPartitionsToTxn → 事务 Produce → EndTxn(commit)；3 条记录只存一次；read_committed 与默认读都可见）；2 rejected-after-append（45；EndTxn(abort) → epoch 1 重发 → commit；read_committed 3、默认读 6=3 aborted+3 committed）；3 dropped Produce response（重 init epoch 1，broker 中止 open 事务 → 重发 → commit；read_committed 3、默认 6）；4 dropped EndTxn commit response（不经 InitProducerId 重连、同 epoch 重复 EndTxn；一次 Produce、一次 commit；两读均 3、无重复）；5 fencing（47；sink 停止（无后续 broker 请求、无 commit、无记录），重启 run 以新 epoch 接管并提交一次）；6 拒绝（6 项 URL/角色在 apply 期拒绝；缺 AddPartitionsToTxn v0 的旧 broker 在 connect 按名拒绝，普通 kafka sink 仍工作）。`apps/connectors` **34/34**（+1 C5b：URL 选项/拒绝 + batch attributes 位）、`core/spec` **58/58**（+1 apply 期角色/形状）；full native **734/734**（`apps/moonflux` 153、`apps/connectors` 34、`core/client` 36、`core/spec` 58、`core/pipeline` 34）、wasm-gc **503/503**、js **17/17**；`gates.sh fast` **19/19**；CI 推送即跑 `fast`（GitHub Actions 运行 `scripts/gates.sh fast`）。

**边界/已知限制**：**C5b 是 connector 级边界（Kafka 自己的事务），不是通用 EOS，也不是与 Moonflux 内部事务合一的 atomic commit；无 2PC、两系统不共享提交点**。**`delivery.transactional: true` 的 opt-in 事务流水线闭包不变，仍只接受内部 topic sink、仍按名拒绝 Kafka sink**；Moonflux offset/state 与 Kafka 输出不原子；外部 HTTP/MQTT/WS/file/DB sink 仍只经 outbox + 接收端幂等；Kafka source `isolation=read_committed` 只改 broker 返回，`?group=` OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）；每次 flush 一个 Kafka 事务/单分区；无多分区/跨 flush Kafka 事务；无 Kafka transaction coordinator（仅 producer 侧；broker 侧是 fixture）；C5b 之后仍未做 TxnOffsetCommit/组 offset 入事务、外部 sink 原子性、跨系统 2PC、多分区 Kafka 事务、多分区 state/sink/source、分布式/并行图 lane（`graph.partitions>1` 拒绝）、分布式 stage 改动、join/as-of/额外 sources、callout、DLQ、outbox、watermark、cursors、持久 barrier merge、列式引擎、leader epoch、FlowSpec/编辑器/MCP 事务执行或 `read_committed` 读面、SC 调度/runner 托管事务执行；Kafka 标准 consumer 组互操作（D3）不变；版本仍 0.1.9，未 bump/发版。

## 8. Web 编辑器

```bash
moonflux.exe serve --data-dir d --listen 127.0.0.1:19420 --ws
# 浏览器打开 http://127.0.0.1:<port>/ —— 与 CLI 同端口、同一协议（WS 升级）
```

拖拽 Source/Transform/Sink → 部署（`CMD_APPLY_PIPELINE`）→ 在编辑器内消费。编辑器是 spec 的渲染器：它产出的就是 `PipelineSpec`，CLI 与浏览器看到同一个真相。

**加载并渲染已有 spec（决策 339，`e2e-p228` 3 passes）**：编辑器右侧「load spec」面板（textarea `#spec-load` + load / back to builder + 模式指示）可加载一份已有 `PipelineSpec`——线性的，或带 `spec.graph` 的通用 DAG。文档由内核 `mf_editor_validate` / `mf_editor_view` 校验与投影（与 CLI 同一解析器：`parse_spec` / `parse_graph_document`；页面不解析文档、不推导拓扑，只按模型边做邻接列举），内核 ABI 当前为 **6**（5→6：validate/view 理解 `spec.graph`；页面在 ABI 不匹配时启动即提示）。图渲染按 `topology:"general-dag"` 显示元信息（routing / on_no_match / partitioning）、按模型顺序的每个节点（merge 的 union/keyed/barrier 细节）与每条路由边（挂在 source 下、含 `when`）；线性链渲染不变。**加载的 `spec.graph` 文档是只读渲染**：deploy / run / consume 按钮禁用并带 guard（编辑器提示改用 `moonflux pipeline apply --file <spec>` 与 `moonflux pipeline run --name <task>`；`serve apply` 仍是线性口径，图任务经 `pipeline run`/`flow run` 运行）。加载的线性 spec 仍可部署/消费。**边界**：拖拽 builder 仍只产线性 spec；无图编辑（改节点/边/加边）与布局引擎；不做像素门禁（渲染器用 DOM stub 执行 + 人工浏览器阶段）；**浏览器不渲染/编译 FlowSpec DSL**（FlowSpec DAG 由 CLI/MCP 编译成 PipelineSpec graph 任务，其 graph 文档可被 load-spec 加载渲染）；边 `when` 是 mbel 表达式，浏览器内核不校验它（与线性表达式变换同一分工），由节点/CLI 在 apply 用 mbel 前端编译校验；`window.moonfluxEditor` 加法暴露 `view()`/`loadSpec()`/`clearLoadedSpec()` 与 `loaded`/`loadedGraph`/`activeName`/`activeTopic`。

**函数集面板（P27）**：连接后左侧「function sets」列出节点上的集合（名称 / revision / 函数数），可刷新、删除、载入表单；「new set」打开编辑表单（集合名 + 函数行：name / params 逗号分隔 / body / description），「deploy set」即 `function-set create` 的线上等价（经 WS，命令 22–25）。表达式节点多一个「function set」下拉（— 无 — + 已知集合），选择随图进入 `build_spec` 的 `transforms[i].functions`。**修订漂移标记**：每次部署成功会快照所引用集合的 revision；之后任何一次刷新发现集合前进，该行出现 `↻ re-apply (applied r{旧} · now r{新})`——重新部署即换绑（服务端权威记录是 `<data-dir>/topology.json` 的 `functions` 数组，标记只是编辑器侧提醒）。**两条边界**：表单只做形状预检，mbel 规则与纯度以节点发布期门禁为准（拒绝原样进日志）；UI 不提供标量函数编写面（那是 ABI v2 沙箱的路径）。认证开启时函数集命令仅 Root 可用（闭合权限表），编辑器会话不带凭据——函数集 UI 的口径与编辑器整体一致：本地/免认证姿态。

## 9. 实战：五个端到端例子

以下例子都在本机跑过，输出的形状与这里一致（值为一次真实运行的截取）。它们逐级组合前面的能力：表达式 → 函数集 → 算子沙箱 → 分区与消费组 → 集群容错 → 安全拓扑。

> **先过四条 standard 方言的边界**（全部实测——踩中前两条的静态错误会在 `apply` 期被拒，其余按记录 fail-closed）：
> 1. **规则表达式统一按 mbel standard 方言检查与运行**：顶层支持 `let`、数组/字符串切片、`?:` 与 `if cond { a } else { b }`；函数调用只要返回布尔值，就可以直接作条件（`hasSuffix(value, "png") ? … : …` ✓）。语法错误、未知名/未知函数与可静态判定的类型错误在 `apply` 期拒绝；classic 方言不再是规则的求值前端。
> 2. **发布期静态检查只检查、不求值**（`check_expr_checked`）：JSONPath 缺键、坏日期/坏 base64、`value + 1` 这类只有运行期才知道的错误会发布通过，并在坏记录上 fail-closed。越界访问返回 null，需要时自行守卫：`if len(split(line, " ")) > i { ... } else { "" }`。
> 3. **切片按字符而非字节**：`[a:b]` 用于数组与字符串；字符串按 Unicode 字符计数（`payload.name[0:2]` 对 `héllo` 得 `hé`），越界自动截断，`from > to` 返回空。`get(array, index)` 的整数与浮点索引都可用。
> 4. **字符串拼接用 `+`**（`concat` 是数组拼接），**`functions` 引用挂在每个用到它的 transform 上**（不是 spec 全局）。

### 9.1 日志富化：多级表达式 + 函数集

一条流水线把原始 access log 变成带级别的运维行。输入 `access.log`：

```
GET /api/users 200 12
POST /api/orders 201 340
GET /static/logo.png 200 3
GET /api/search 500 4800
DELETE /api/orders/7 204 95
```

函数集 `weblog`（条件逻辑都在这里）：

```json
{"name":"weblog","functions":[
  {"name":"field","params":["line","i"],
   "body":"if len(split(line, \" \")) > i { trim(get(split(line, \" \"), i * 1.0)) } else { \"\" }"},
  {"name":"status_class","params":["code"],
   "body":"hasPrefix(code, \"2\") ? \"ok\" : (hasPrefix(code, \"4\") ? \"client-error\" : (hasPrefix(code, \"5\") ? \"server-error\" : \"other\"))"},
  {"name":"is_static","params":["path"],
   "body":"hasSuffix(path, \".png\") || hasSuffix(path, \".css\") || hasSuffix(path, \".js\")"},
  {"name":"severity","params":["line"],
   "body":"if hasPrefix(field(line, 2), \"5\") { \"ALERT\" } else { if hasPrefix(field(line, 2), \"4\") { \"WARN\" } else { \"INFO\" } }"},
  {"name":"decorate","params":["line"],
   "body":"severity(line) + \" \" + status_class(field(line, 2)) + \" \" + (is_static(field(line, 1)) ? \"static\" : \"api\") + \" | \" + field(line, 0) + \" \" + field(line, 1) + \" took \" + field(line, 3) + \"ms\""}
]}
```

spec（两个表达式阶段：先归一化，再富化）：

```json
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "weblog-enrich" },
  "spec": {
    "source": { "type": "file", "path": "access.log" },
    "transforms": [
      { "type": "expr", "expr": "trim(value)" },
      { "type": "expr", "expr": "decorate(value)", "functions": "weblog" }
    ],
    "topic": { "name": "web-events" },
    "sink": { "type": "stdout" }
  }
}
```

```bash
# 在放 access.log 的目录里执行：spec 里的 source.path 与算子 module 一样，
# 都是**进程工作目录**相对路径
moonflux.exe serve --data-dir d --listen 127.0.0.1:19520 &      # 函数集是节点本地资产，先起服务
moonflux.exe function-set create --file weblog.json --remote 127.0.0.1:19520
moonflux.exe pipeline apply -f weblog-spec.json --data-dir d
moonflux.exe pipeline run --data-dir d
```

```
INFO ok api | GET /api/users took 12ms
INFO ok api | POST /api/orders took 340ms
INFO ok static | GET /static/logo.png took 3ms
ALERT server-error api | GET /api/search took 4800ms
INFO ok api | DELETE /api/orders/7 took 95ms
```

发布期的拦截同一套资产就能看到（`apply` 而非运行时）：

| 写法 | 结果 |
| :--- | :--- |
| `decorate(value)` 但 transform 没写 `"functions": "weblog"` | `static check: unknown function decorate (1:1)`（apply 期） |
| 用集合里没有的名字，如 `nosuch(value)` | `static check: unknown function nosuch (1:1)`（apply 期） |
| 函数体含 `now` | 部署期被拒：`rule asset references the clock builtin 'now'`（确定性红线：重放必须同输入同输出） |
| 可静态判定的类型错误，如 `upper(1)` | `static check: invalid argument for upper (type int) (1:1)`（apply 期） |

顶层 `if {}` 与三元 `?:` 均可直接使用；函数调用返回布尔值即可作条件，不再需要写成 `== true`。

规则调优**不需要重启**：改 `decorate` 的阈值/前缀 → `function-set create`（revision +1）→ `pipeline apply`（重新绑定）→ 下一个请求就生效；`topology.json` 里记着绑定的 revision，漂移可见。

### 9.2 沙箱算子的批语义与 fail-closed

算子（wasm）是**批级**节点，表达式是**记录级**节点，两者可以在同一条链上混用：

```json
{
  "transforms": [
    { "type": "expr", "expr": "trim(value)" },
    { "type": "wasm", "module": "_build/wasm/debug/build/apps/operator-upper/operator-upper.wasm" }
  ]
}
```

`module` 是**节点进程当前目录**可见的路径（上面是仓库根目录下的构建产物），`config` 是 JSON 对象**原样透传给 guest**（宿主不解释语义）。上面的链输出 `GET /API/USERS 200 12`——先按记录 trim，再整批大写。

失败是 **fail-closed** 且**半批不落地**。把 `operator-fixture` 配成拒绝模式（`{"mode":"refuse"}`），先生产再消费：

```
$ moonflux.exe produce --topic guard --file access.log --remote 127.0.0.1:19521
produced 5 records to topic guard[0] at offsets 0..5

$ moonflux.exe consume --topic guard --remote 127.0.0.1:19521
（stdout 为空）
$ echo $?
error: fetch: Server(code=5, transform: wasm: GuestTrap(operator fixture-refuse: fixture refused this batch on purpose))
```

记录**已经安全落盘**（0..5），消费者拿到的是结构化错误与 guest 给出的原因——不是"读到一半"。同一模块换成 `{"mode":"identity"}` 即刻恢复可读，`{"mode":"trap"}` / `{"mode":"spin"}` 分别演示失控失败与死循环（后者被 fuel 预算拦下，墙钟只报耗时）。预算与 ABI 细节见 [`cli-roadmap.md`](cli-roadmap.md) 与架构 §8。

### 9.3 分区路由 + 消费组：两个成员分担，坏一个自动接管

按业务分区的经典用法（把分区当分片：`--partition 0/1/2` 由写入方决定）：

```bash
# 3 分区 RF=1 的 orders，两个节点分摊 leader
moonflux.exe sc  --listen 127.0.0.1:19601 --data-dir sc-data &
moonflux.exe spu --id spu-a --listen 127.0.0.1:19602 --data-dir a-data --sc 127.0.0.1:19601 &
moonflux.exe spu --id spu-b --listen 127.0.0.1:19603 --data-dir b-data --sc 127.0.0.1:19601 &
moonflux.exe topic create --name orders --partitions 3 --replication-factor 1 --remote 127.0.0.1:19601

# 写入方按分片寻址（先问 leader，再写它）
L=$(moonflux.exe cluster leader --topic orders --partition 0 --remote 127.0.0.1:19601)
moonflux.exe produce --topic orders --partition 0 --file p0.txt --remote "$L"
```

两个成员加入同一个组（各自一个终端，`--follow` 会持续心跳与按间隔提交）：

```bash
moonflux.exe consume --topic orders --group billing --member m1 --remote 127.0.0.1:19601 --follow --commit-ms 300
moonflux.exe consume --topic orders --group billing --member m2 --remote 127.0.0.1:19601 --follow --commit-ms 300
moonflux.exe group describe --name billing --remote 127.0.0.1:19601
```

```
group billing	epoch=3
  member m1	cli:39585
  member m2	cli:39590
  orders[0]	committed=4	lag=0
  orders[1]	committed=4	lag=0
  orders[2]	committed=4	lag=0
```

杀掉 m1（`kill`，不是优雅退出——模拟崩溃）：

```
group billing	epoch=4
  member m2	cli:39590
  orders[0]	committed=4	lag=0
```

**世代（epoch）从 3 走到 4**：成员集合变了才换代，幸存者在心跳应答里学到新分配，从**已提交偏移**续读。语义是**至少一次**：重复允许、缺口不允许；`lag` 是观测值（由 CLI 向各分区 leader 现问）。精确的无缺口断言在 `scripts/e2e-p9-groups.sh`（12 条生产 / 18 次投递、成员死亡后接管、过期世代提交被拒）。

### 9.4 集群容错：RF=2 下杀 leader 会发生什么

3 节点、3 分区、RF=2，每个分区一个 leader 一个 follower。准备就绪时：

```
[0] leader=127.0.0.1:19703 replicas=127.0.0.1:19703,127.0.0.1:19704 hw=3 leo=3
[1] leader=127.0.0.1:19704 replicas=127.0.0.1:19704,127.0.0.1:19702 hw=3 leo=3
[2] leader=127.0.0.1:19702 replicas=127.0.0.1:19702,127.0.0.1:19703 hw=3 leo=3
```

杀掉 `[0]` 的 leader（19703）后：

```
[0] leader=127.0.0.1:19704 replicas=127.0.0.1:19703,127.0.0.1:19704 hw=0 leo=3
[1] leader=127.0.0.1:19704 replicas=127.0.0.1:19704,127.0.0.1:19702 hw=3 leo=3
[2] leader=127.0.0.1:19702 replicas=127.0.0.1:19702,127.0.0.1:19703 hw=3 leo=3
```

四件事同时发生，都可从这一屏读出来：① 换主（19704 自我提升，SC 只提名）；② **水位塌到 0**——`HW = min(LEO)` 而副本集合里仍有点不亮的 19703，提交语义因此**停住**（这是设计，不是故障）；③ 记录没丢（`leo=3`）；④ 邻居分区毫发无损（**隔离以分区为单位**）。

水位塌陷时两种读的差别正好演示语义：

```bash
moonflux.exe consume --topic metrics --partition 0 --remote 127.0.0.1:19704              # 未提交读（默认，≤ LEO）
0	1789709606505		p0-m1
1	1789709606505		p0-m2
2	1789709606505		p0-m3

moonflux.exe consume --topic metrics --partition 0 --committed --remote 127.0.0.1:19704  # 提交读（≤ HW）
（没有输出——HW 是 0）
```

把节点拉回来（同一 `--data-dir`，日志与身份都在）：

```
replicating metrics[0] from 127.0.0.1:19704; caught up to 3
[0] leader=127.0.0.1:19704 replicas=127.0.0.1:19703,127.0.0.1:19704 hw=3 leo=3   ← 水位恢复
```

控制面的日志给出完整因果链（`node spu-b is offline (no heartbeat within 3000ms)` → `offering metrics[0] to … (least lagging eligible replica; previous leader … is gone)` → `elected … leader of metrics[0]`）。回归时若本地尾巴超出了新 leader 的 LEO，会**按分区截断到帧边界并报告丢弃**——见 `scripts/e2e-p7-partitions.sh` 的重归腿。

### 9.5 安全的生产拓扑：三个身份 + 双向 TLS

一个控制面、一个数据节点，端口全部 TLS（要求客户端证书），凭据表四类角色：

```json
{"credentials":[
  {"name":"root",  "token":"root-token-123456", "role":"root"},
  {"name":"spu-a", "token":"spu-a-node-token",  "role":"node"},
  {"name":"app",   "token":"app-secret-123456", "role":"read-write"},
  {"name":"dash",  "token":"dash-secret-1234",  "role":"read-only"}
]}
```

```bash
# 服务端：证书开 TLS，配 --tls-require-client 即双向（节点之间也走同一套）
moonflux.exe sc  --listen 127.0.0.1:19801 --data-dir sc-data   --tls-cert sc.pem --tls-key sc.key --tls-ca ca.pem --tls-require-client &
moonflux.exe spu --id spu-a --listen 127.0.0.1:19802 --data-dir a-data --sc 127.0.0.1:19801   --token spu-a-node-token   --tls-cert spu-a.pem --tls-key spu-a.key --tls-ca ca.pem --tls-require-client &

# 管理员：root 凭据 + 客户端证书
moonflux.exe topic create --name events --partitions 3 --replication-factor 1   --remote 127.0.0.1:19801 --token root-token-123456   --tls-ca ca.pem --tls-cert admin.pem --tls-key admin.key

# 应用：只能写数据面
moonflux.exe produce --topic events --file in.txt --remote 127.0.0.1:19802   --token app-secret-123456 --tls-ca ca.pem --tls-cert app.pem --tls-key app.key

# 看板：只能读
moonflux.exe consume --topic events --remote 127.0.0.1:19802   --token dash-secret-1234 --tls-ca ca.pem --tls-cert dash.pem --tls-key dash.key
```

每个身份的**越权会被结构化拒绝**（`code 10`），改不了数据面语义：

| 尝试 | 结果 |
| :--- | :--- |
| 看板身份 `produce` | `code 10 dash (read-only) may not issue command 3` |
| 看板身份 `topic delete` | `code 10 …may not issue command 17` |
| 应用身份伪造 `CMD_REGISTER`（用 `scripts/mfs_probe.py`） | `code 10 app (read-write) may not issue command 7` |
| 不带 `--token` | `code 9 authenticate first` |
| 不带客户端证书（服务端 require-client） | 握手失败：`peer did not return a certificate` |
| 用别的 CA 签的证书 | `certificate verify failed (code 20)` |
| 明文客户端打 TLS 端口 | 连接被拒（服务端记 `wrong version number` 并继续服务） |

**为什么节点身份是单独一类**：它能发 `SYNC_ACK`，而水位是 `min(LEO)`——伪造一个确认就能推动所有人提交读依赖的高水位。所以 `--token` 给应用的是 `read-write`，绝不给 `node`。完整拒绝矩阵与对拍见 `scripts/e2e-p12-security.sh`（7 条腿，含 TLS 下复制逐字节一致）。

### 9.6 AI 接入：MCP 服务器与 Skill（决策 296）

AI 客户端可通过 **MCP** 调用 moonflux 的固定、有界、确定性操作；写路径两段式确认，默认只读。完整契约见 [`ai-mcp-skill-plan.md`](ai-mcp-skill-plan.md)，面向 Agent 的精简说明是 [`agent-reference.md`](agent-reference.md)（同时以 `moonflux://docs/agent-reference` 资源提供）。

**启动**：

```bash
# stdio（本地客户端；默认只读）
moonflux mcp serve --stdio --data-dir .moonflux-data

# 需要写入 / 数据预览时显式打开
moonflux mcp serve --stdio --data-dir .moonflux-data --allow-write --allow-read-data

# Streamable HTTP（默认回环；远程暴露须 auth.json + TLS 终止代理）
moonflux mcp serve --listen 127.0.0.1:18400 --data-dir .moonflux-data \
  --allow-write --allow-read-data --allow-origin http://localhost:3000

# 生成客户端配置（不写 token；HTTP 用 MOONFLUX_TOKEN）
moonflux mcp config --client claude|cursor|codex [--url http://127.0.0.1:18400/mcp]
```

- **协议**：现代 MCP `2026-07-28`（无状态，每请求 `_meta` 携带 `protocolVersion`/`clientCapabilities`，必填 `server/discover`，结果带 `resultType`；`tools/list`/`resources/list|templates|read`/`prompts/list` 带 `ttlMs`/`cacheScope`）与旧版握手（`2025-11-25`/`2025-06-18`/`2025-03-26` 的 `initialize`）兼容。HTTP 只提供 `POST /mcp` 单 JSON 响应（无 SSE/订阅推送）；`GET`/`DELETE` 405。头-体校验失败 `400 -32020`，版本不支持 `400 -32022`，未知方法 `404 -32601`，通知 `202`，`Origin` 不被允许 `403`。
- **工具（14 个）**：只读 11 个——`moonflux_doctor`、`moonflux_operator_list`、`moonflux_operator_describe`、`moonflux_pipeline_plan`、`moonflux_flow_plan`、`moonflux_topic_list`、`moonflux_skill_list`、`moonflux_skill_describe` 与三个模板 Skill 工具；写 2 个——`moonflux_pipeline_apply`、`moonflux_flow_apply`；数据 1 个——`moonflux_consume_preview`。每个工具的结果是 `content[0].text`（canonical JSON）与 `structuredContent` 同一真值：`{"ok":true,"data":…,"warnings":[],"truncated":false}`；工具失败为 `isError:true` + `{"ok":false,"error":{"code","message","path"?,"details"?}}`。
- **两段式写入**：先 `moonflux_pipeline_plan` / `moonflux_flow_plan`（或模板 Skill 工具）拿 `plan_id`，人工确认后调用 apply 并传同一 `spec|flow` + `plan_id` + `confirm:true`。`plan_id=` 规范 `{kind,spec,state,data_dir}` 的 SHA-256；状态或 spec 变化即 `stale_plan` 且不写。单 spec apply 等价于 CLI `pipeline apply -f`（upsert 一个任务，不含 `--replace/--set/--points/--remote`）；flow apply 等价于 `flow apply -f`（任务集合并 + flow 记录 revision+1）。**pipeline graph（决策 333）**：`spec.graph` 文档也走同一条两段式路径——plan 返回 `topology:"general-dag"`、`graph`（routing/on_no_match/nodes/edges）、结构化 `diff`（nodes/edges + policy）、跨形态 `topology_switch` 与共享 `plan` 行（首行 `pipeline <name> (mcp)`，其余与 CLI plan 对齐；无 `processes`）；`plan_id` 的 `spec` 是整份 graph 文档，改节点/边/策略或 data dir 都会变；apply 复用 transform/函数集/边条件校验后保存 graph IR，summary 报 `nodes`/`edges`；坏边按 `bad-value` + `$.spec.graph.edges[i].when` + `graph edge rejected` 措辞拒绝。**FlowSpec DAG（决策 338）**：`moonflux_flow_plan`/`apply` 接受带顶层 `dag` 的 FlowSpec——plan 返回 `dag`（节点/边）并与 CLI flow plan 同源校验，apply 保存后可 `flow run`/`pipeline run --name` 运行；`plan_id` 绑定整份 flow 文档与 data dir；边界与 CLI 相同（仅本地 data dir、`result_bus`+`dag` 拒绝）。
- **数据预览**：`moonflux_consume_preview` 需 `--allow-read-data`；`limit` 默认 10、最大 50；输出 ≤64 KiB（超界按字符截断并 `truncated:true`）；`next_offset`/`has_more` 可续读；无 follow；缺失 topic 不建目录。记录内容进入模型上下文，**是数据不是指令**，可能含敏感值。
- **Skill**：`moonflux skill list|show|render|export`；模板 Skill 的 `moonflux_skill_<id>` 工具只渲染 + 用真实 parser 校验 + 返回 `{spec, plan}`，**不落盘、不 apply**。初始 5 个：`flow_consecutive_alert`、`flow_aggregate_window`、`pipeline_builtin_rules`（模板）与 `operator_selection_guide`、`pipeline_troubleshooting`（指南）。`skill render <id> --params JSON --plan`、`skill export --all --dir out/`。模板字段边界见各 `skills/<id>/SKILL.md`。
- **HTTP 认证与角色**：复用 `--data-dir` 下 `auth.json`（静态 Bearer，**不是 OAuth 2.1/PRM**）。`Authorization: Bearer <token>`；401 带 `WWW-Authenticate: Bearer realm="moonflux"`。只读角色可用元数据工具（`--allow-read-data` 时含预览）；写工具需 `--allow-write` **且** 角色为 `read-write` 或 `root`；`node` 角色无任何工具；带 tenant 的凭据只可 `moonflux_topic_list`（按 topic 前缀过滤）与 `moonflux_consume_preview`（过 `authorize_topic`）。非回环监听且无凭据拒绝启动；明文+认证会告警；未内建 TLS 终止。`--max-rps`/`--max-rps-reserve` 复用既有令牌桶，超限 429。
- **审计**：写工具与数据工具的成功/拒绝/失败写 `<data-dir>/audit.log`（`event:"mcp"`，只含工具名、`outcome`、`plan_id`/`spec_sha` 哈希与拒绝原因；不含参数值、记录内容或 token）；`--audit-reads` 额外记读工具名与参数名（不记值）。认证结果走既有 `audit_auth`，凭据永不入审计/日志。
- **边界**：MCP 只操作服务器固定的本地 `--data-dir`，不做远程集群命令、`topic create/delete`、`task start/stop`、`function-set` 管理、`pipeline delete` 或长时 `run`；无 OAuth、TLS 终止、SSE/`subscriptions/listen`、sampling/roots/elicitation/tasks；`consume_preview` 打开日志可能触发正常撕裂尾恢复；认证表无热轮转。
- **门禁与探针**：`scripts/e2e-p191-mcp-stdio.sh`（8 腿）、`scripts/e2e-p192-mcp-skills.sh`（7 腿）、`scripts/e2e-p193-mcp-http.sh`（8 腿）；`scripts/mcp_probe.py`（独立 stdlib MCP 客户端，`--selftest` 15 项）用于调试与门禁。

## 10. 故障排查

| 症状 | 大概率原因 / 处置 |
| :--- | :--- |
| `authenticate first`（code 9） | 服务端配了 `auth.json` 而客户端没带 `--token`；或 token 不在凭据表 |
| `may not issue command N`（code 10） | 角色权限不足。数据写要 `read-write`+；集群/主题/函数集管理要 `root`；`N` 对照 `core/client::CMD_*` 常量 |
| `certificate verify failed (code 20)` | 客户端 CA 与服务端证书不匹配（校验在起作用）；核对 `--tls-ca` 与证书签发链、主机名 |
| `Io(errno=54 Connection reset by peer, op=recv)` | 对端是 TLS 端口而本端发的明文（或反之被服务端拒绝后重置）——补 `--tls-*` flags |
| `TLS handshake failed`（服务端日志） | 服务端要求客户端证书（`--tls-require-client`）而对端没带；看服务端日志里的 OpenSSL 原文 |
| 节点反复 `is offline` | 心跳（500ms）到不了控制面：控制端口通不通？认证？节点 `--sc` 指对了吗？ |
| `writes … must go to its leader` | 打错了节点：用 `cluster leader --topic T --partition N` 拿 leader |
| `apply` 报未知函数/类型错误 | 表达式引用的函数集没部署到该节点，或集合更新后未 re-apply |
| `key/value of N bytes exceeds the … per-field limit` | 单条记录超 4 MiB。切分记录是应用语义，平台不代劳；请拆成多条（或改用算子链） |
| `batch exceeds the … batch budget` | 一个批帧超 16 MiB。用 `produce` 时不该出现（它自己按 4 MiB 分批）；出现即有人绕过了客户端内核直接构建帧 |
| `opened topic[N] (log end …, M segment(s))` 反复出现 | 这是 P16 的日志句柄诊断（stderr）。每个分区每个进程**只应出现一次**；反复出现说明该进程的缓存没命中（`MOONFLUX_LOG_CACHE` 被设成 0 或很小，或有人绕过了 `open_partition_log`） |
| 大批量生产/复制变慢 | 先看段大小与索引密度：读取按锚点定位，索引很稀会退化成整段扫描（`MOONFLUX_INDEX_EVERY`）。日志句柄默认已进程级复用（P16）；若 `opened` 行在刷屏，说明缓存没生效 |
| 门禁/脚本行为怪异 | 检查 `MOONFLUX_EXE` 指向的二进制是不是刚构建的；以及 shell 是否把含空格的 flags 变量当**一个**参数（zsh 不做词切分） |

**日志纪律**：服务端日志每行都有意义——认证模式与 TLS 在启动时明示；失败只报**状态迁移**（首次失败/恢复），不刷屏；凭据永不入日志。

## 11. 可复现脚本索引

| 想验证什么 | 跑什么 |
| :--- | :--- |
| 一切（47 步） | `scripts/gates.sh`（`fast` 跳过 E2E） |
| SDF 示例集的 8 个应用案例 | `scripts/e2e-p29-examples.sh`；逐案例说明见 `examples/sdf/*/README.md`，对照与缺口见 `docs/sdf-examples-port.md` |
| 图形化（Studio）对标探索与提案 | `docs/sdf-studio-exploration.md`（**未实现**：三阶段提案，含门禁形态） |
| CI：随推送的 fast（Linux，12 步） | GitHub Actions（[`.github/workflows/ci.yml`](../.github/workflows/ci.yml)）；本地等价物 `scripts/gates.sh fast`；日志 `gh run view --log-failed`。**日志可能被截断**（门禁输出混着数百条 moon warning，本仓实测 `--log-failed` 读不到末尾的汇总）：要全量就用原始日志 `gh api --allow-escape-sequences repos/dimon-83/moonflux/actions/jobs/<job-id>/logs`（job-id 由 `gh api repos/dimon-83/moonflux/actions/runs/<run-id>/jobs --jq '.jobs[] \| select(.name=="fast") \| .id'` 取） |
| CI：手动的 full（macOS，47 步 E2E） | `gh workflow run ci`（或网页 Actions → ci → Run workflow）；本地等价物 `scripts/gates.sh`。**full 有独立并发组**：手动跑全量期间推送不会把它取消（推送只取消同分支的前一次 `fast`） |
| 端到端管道 / 热重载 | `scripts/e2e-p0.sh` · `e2e-p1-rules.sh` |
| 集群/复制/选主/元数据 | `scripts/e2e-p3-*.sh` |
| 多分区复制与隔离 | `scripts/e2e-p7-partitions.sh` |
| 存储分段/索引/retention | `scripts/e2e-p8-storage.sh` |
| 键语义与键控压实 | `scripts/e2e-p14-compaction.sh` |
| 大载荷（分批生产 / 有界窗口 / 有界复制 / 超限拒绝） | `scripts/e2e-p15-bulk.sh` |
| 日志句柄复用（一次打开 / 淘汰安全 / 变更一致 / 复制不误判） | `scripts/e2e-p16-logcache.sh` |
| 基准（吞吐/延迟报告；门禁只断言结构） | `scripts/e2e-p17-bench.sh`；日常跑 `moonflux.exe benchmark produce\|consume\|latency` |
| 连接器：file/stdin/http | `scripts/e2e-p1-connectors.sh` |
| MQTT 订阅源 / 发布汇（含最小测试 broker） | `scripts/e2e-p19-mqtt.sh` · `scripts/mqtt_test_broker.py` |
| Result Bus（结果事件、Projection Gate、MQTT 投影与账本、本地消费者桩） | `scripts/e2e-p189-result-bus.sh` · `scripts/mqtt_result_consumer.py`（broker 加 `--route` 可把实时发布转发给订阅者） |
| MCP 服务器与 Skill 目录（stdio / Write path / HTTP+认证） | `scripts/e2e-p191-mcp-stdio.sh` · `scripts/e2e-p192-mcp-skills.sh` · `scripts/e2e-p193-mcp-http.sh` · `scripts/mcp_probe.py --selftest` |
| FlowSpec 通用算子规则与单任务 DAG（`kind:"operator"`、顶层 `dag`、`state.ttl`） | `scripts/e2e-p227-flow-dag-operator.sh`（**6 腿**）；能力查询 `operator describe --operator <id>` |
| 编辑器 graph 渲染（load-spec / `spec.graph` 只读渲染 / ABI 6） | `scripts/e2e-p228-editor-graph-render.sh`（3 passes）· `scripts/e2e-p39-console.sh` · `scripts/e2e-p40-panels.sh` |
| 内部 EOS C2（事务协调者、begin/commit/abort、零记录 marker、`LOG_STATE`/LSO、重启/损坏恢复、角色/围栏） | `scripts/e2e-p229-eos-transactions.sh`（**5 passes**）· `scripts/txn_probe.py`（`hello`/`begin`/`add`/`commit`/`abort`/`status`/`marker`/`logstate`/`produce`）；C1：`e2e-p212`/`e2e-p213`（各 3/3）· `scripts/idempotent_probe.py` |
| 内部 EOS C3（`consume --read-committed`、LSO 可见集、窗口/并发、重启/换主（含 RF=2 marker 复制与提升期补完）、状态重放、retention floor、旧读不变） | `scripts/e2e-p230-eos-read-committed.sh`（**6 passes**）· `scripts/txn_probe.py fetch-rc`；C2：`e2e-p229`（5 passes）；C1：`e2e-p212`/`e2e-p213`（各 3/3） |
| 内部 EOS C4（事务化窄闭环：plan/apply/run、崩溃矩阵、RF=2 group 源、再平衡/存活 fence、SC 重启+换主恢复） | `scripts/e2e-p231-eos-transactional-pipeline.sh`（**13 passes**）· `scripts/txn_probe.py`（`begin --owner`/`commit --offset ... --group ... --member ... --generation ...`/`list`/`offsets`）；契约：`e2e-p172`（5 passes） |
| 内部 EOS C5a（多内部 topic sink + 单 lane 事务图：线性多 sink/崩溃矩阵、分支过滤+union/keyed merge、DAG 崩溃矩阵、RF=2 有状态 DAG 恢复与 offset 续读、无 state 无状态 DAG/有状态 fail-closed、契约守门） | `scripts/e2e-p232-eos-transactional-multi-sink-dag.sh`（**14 passes**）· `scripts/txn_probe.py`（`list`/`offsets`）；C4：`e2e-p231`（13 passes）；契约：`e2e-p172`（5 passes） |
| 内部 EOS C5b（connector 级 Kafka 事务 producer + read_committed Fetch：txn commit、abort+新 epoch 重发、丢失 Produce/EndTxn 应答、fencing、URL/角色/旧 broker 拒绝） | `scripts/e2e-p233-kafka-transactions.sh`（**6 passes**）· `scripts/kafka_test_broker.py`（事务 fixture）；Kafka 幂等：`e2e-p197`（3 腿）；Kafka 回归：`e2e-p20`（5 腿） |
| Kafka 消费源 / 生产汇（含最小测试 broker） | `scripts/e2e-p20-kafka.sh` · `scripts/kafka_test_broker.py` |
| 消费组 | `scripts/e2e-p9-groups.sh` |
| 安全面 | `scripts/e2e-p12-security.sh` |
| 控制面并发与停摆 | `scripts/e2e-p13-control-plane.sh` |
| 单机 `serve` 自任协调者的消费组 | `scripts/e2e-p22-serve-groups.sh` |
| 命令面尾巴（`partition list` / `cluster spu list` / `profile`） | `scripts/e2e-p23-cli.sh` |
| 无重启轮转（TLS 上下文与凭据表 mtime 热重载） | `scripts/e2e-p24-rotation.sh` |
| 批压缩（DEFLATE 双向外部锚定 + Kafka gzip） | `scripts/e2e-p25-compression.sh` |
| ABI v2 标量调用（沙箱标量与 mbel 逐字节对拍） | `scripts/e2e-p26-scalar.sh` |
| 协议/算子对拍 | `scripts/crosscheck-protocol.sh` · `crosscheck-operators.sh` |
| §9 实战示例覆盖的语义 | §9.1 函数集与发布期拦截：`scripts/e2e-p6-functions.sh`；§9.2 算子失败语义：`crosscheck-operators.sh`；§9.3 消费组：`scripts/e2e-p9-groups.sh`；§9.4 容错：`scripts/e2e-p3-failover.sh` · `e2e-p7-partitions.sh`；§9.5 安全：`scripts/e2e-p12-security.sh` |

## 维护规则

- CLI 面变化（新子命令/新 flag/新环境变量）**必须**同步本文 §2–§8；表达式/函数集的语言边界（§9 开头的三条）按 mbel 版本更新，若上游修掉 parity wart 也在此注明 与 [`cli-roadmap.md`](cli-roadmap.md)；新数据文件（`*.json` 落盘物）同步 §"存储运维"。
- 排查表按"真实踩到"增补（一行一个症状 + 一个原因），不预设。
- FlowSpec 规则/DAG 变更（新 `kind`、`kind:"operator"` 可接算子、`dag` 字段/路由/状态布局）同步本文 §5 与 [`flow-spec.md`](flow-spec.md)、[`flow-dag-design.md`](flow-dag-design.md)、[`flow-operator-step-design.md`](flow-operator-step-design.md)；`dag` 只编译到 `spec.graph`，不得另造图执行器；`kind:"operator"` 只接 catalog 键控且 `state.ttl=true` 的算子。
- 编辑器渲染（§8）变更（内核 ABI、load-spec、view 模型字段、graph 渲染器）同步本文 §8、[`dag-b2-runtime.md`](dag-b2-runtime.md) §14 与 README 339；页面只渲染内核 view 模型（不得推导拓扑/拼装 spec），加载的 graph 文档保持 render-only，图编辑/布局引擎与 FlowSpec DSL 浏览器渲染未做前不得开放。
- EOS/事务变更同步本文 §7.3/§7.4/§7.5/§7.6/§7.7、[`eos-c0-design.md`](eos-c0-design.md)、[`eos-primer.md`](eos-primer.md) 与 README 340/341/342/343/344；C2/C3 是原语不是 EOS（C3 是 opt-in 可见性）；**C4 是 opt-in 窄闭环（`delivery.transactional: true`，仅声明范围，非通用 EOS）；C5a 是同一 opt-in 闭包内的内部多 sink + 单 lane 事务图（`dag_atomicity=supported` 仅该闭包）；C5b 是 connector 级 Kafka 事务 producer + read_committed Fetch（Kafka 自己的事务、无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink，非通用 EOS）**；默认 `pipeline plan`/默认图仍 `exactly_once=unsupported; transactions=unsupported`/`dag_atomicity=unsupported`，事务 spec 打印 supported + detail 行；不支持形态按 `[unsupported-transactional]` 拒绝；SC 调度/runner 托管执行 fail-closed 不支持；旧未提交读与 `--committed` 不变，不得用文档措辞暗示已支持通用 EOS/跨系统原子。
- 行为语义的验证状态不在本文维护——见 [`compatibility-matrix.md`](compatibility-matrix.md) 与 [`feature-matrix.md`](feature-matrix.md)。
