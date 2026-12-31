# 定时批任务（cron）与统一增量游标方案

> **定位**：回答"moonflux 内建 cron 语义"——按 cron 定期触发一次**有界**批运行，源从上次的水位/标记继续**增量**拉取，计算后落盘（汇）；对标 eKuiper 边缘采集/规则场景（[IIoT](https://ekuiper.org/docs/zh/v2.0/usecases/iiot.html)、[IoV](https://ekuiper.org/docs/zh/v2.0/usecases/iov.html)）里"设备侧定时取数、转换、上云/本地留存"的形态。**状态**：**已实现**（S1–S4；统一门禁 `scripts/e2e-p109-cron-batch.sh` 4 腿，决策 183；落地细节与边界见 §6–§7）。**规约依据**：AGENTS.md §1（金规则）、§5（内核红线：零 IO、零时钟）、§8.1（算子与状态纪律）、§10（文档与留痕）。**边界**：不新增算子 ABI；不改变常驻任务的现有语义；cron 判定只在宿主（runner），内核与 guest 都不读时钟。日期 2026-12-28。

## 0. 决策摘要

| 问题 | 决定 |
| :--- | :--- |
| cron 放哪 | 任务集文档的 `schedule` 字段（部署关注点，与 `restart`/`target` 同级），**不进** `PipelineSpec` |
| 谁判定时间 | runner（宿主，已有 `@env.now()`）；`core` 与算子保持不读时钟 |
| cron 语法 | 5 段（分 时 日 月 周），**UTC**；不支持秒级与 `@reboot`/`@daily` 别名 |
| 触发语义 | 分钟粒度、同一分钟只触发一次；上一轮仍在跑 ⇒ **跳过**本轮（不排队）；停机错过 ⇒ **不补跑**；失败 ⇒ 不立即重启，下一个匹配分钟即重试 |
| 一次触发是什么 | 一次**有界** `pipeline run --name <task>`：源耗尽即退出 0，cron 定义"何时启动"，源定义"何时算一轮结束" |
| 增量起点 | 统一的**源级游标**配置（`source.cursor`）：HTTP 用字段/模板、文件用字节偏移、集群 topic 复用消费组已提交偏移；其余源按名拒绝或走扩展配置 |
| 游标存哪、何时推进 | 宿主数据目录的每任务游标文件（§2.2）；**只在 sink flush 成功之后**推进 ⇒ 至少一次（崩溃可重放，不丢） |
| 重叠/超时/状态 | 任务文档可选 `overlap`（`skip`\|`queue`\|`parallel`，默认 skip）、`max_concurrent`（parallel 时默认 2）、`timeout_ms`（默认 24h 兜底，0 = 关闭）；scheduled 任务持 `<data_dir>/locks/<task>.lock` 排他锁；`<data_dir>/schedules/<task>.json` 持久化同分钟去重、pending 与 skipped/missed/failed/timeouts 计数；`task schedule --data-dir` 显示表达式、下次触发与计数 |
| 边缘运行 | 实测发行版二进制 4.1 MB、`serve`/`pipeline run` 常驻内存约 3–4 MB（macOS arm64）；wasmtime 仅在用 WASM 算子时经 dlopen 加载，边缘最小形态可缺席，见 §8 |

## 1. 模型：何时触发 / 一次运行 / 从哪继续

三件事各自独立，不混在一个概念里：

1. **何时触发** = cron（任务文档，runner 判定）；
2. **一轮做什么** = 一次有界运行（现有的 `pipeline run` 进程，源耗尽/拉到上界即退出）；
3. **从哪继续** = 源级游标（`PipelineSpec` 的源配置 + 任务级持久状态）。

### 1.1 cron 在任务文档，不在 PipelineSpec

`schedule` 与 `restart`、`target` 同属部署关注点：

```json
{
  "name": "daily-orders",
  "schedule": "0 2 * * *",
  "target": "edge-1",
  "spec": {
    "source": {
      "type": "http",
      "url": "https://api.example/orders?since={cursor}",
      "cursor": { "field": "updated_at", "initial": "2026-01-01T00:00:00Z" }
    },
    "transforms": [],
    "topic": { "name": "orders" },
    "sink": { "type": "topic", "name": "orders-curated" }
  }
}
```

- 解析/校验：cron 表达式在任务文档写入路径（本地 apply 与远端控制面）按名校验，非法字段立即拒绝，不等到轮询时才发现。
- 判定位置：runner 的 500ms 对账循环内做分钟粒度匹配（`now_ms / 60000` 与表达式比对），同一分钟只允许启动一次；UTC 由 `@env.now()` 换算，跨节点/跨 worker 一致。
- 为什么不在 core 做：内核零时钟是红线（AGENTS §5）；cron 是宿主调度，不是算子语义，也不是表达式函数。

### 1.2 一次触发 = 一次有界运行

- 每次触发启动一个普通的 `pipeline run --name <task>` 子进程（沿用 runner 现有 spawn/监督/run-log/登记路径）。
- 该进程必须**有界**：源的 `pull` 最终返回 `Exhausted`（一次性源），或租约内的 `group` drain 模式（§2.3）达到本轮上界后退出 0。常驻循环型源（无上界的 topic、MQTT 订阅、Kafka、`interval_ms>0` 的 HTTP 轮询）在带 `schedule` 的任务里**按名拒绝或要求改用 drain 模式**，否则一次触发会变成永不退出的常驻任务，与"定时一轮"矛盾。
- 对带 `schedule` 的任务，runner 不应用 `restart` 的即时重启语义：退出码非 0 也不立刻拉起，等下一个匹配分钟再试（`restart` 字段对这类任务不生效，文档明示）。需要"一轮内重试"的源（如 HTTP 5xx）沿用已有的源/汇重试与退避，那是批内语义。

### 1.3 重叠、错过与启停

| 场景 | 行为 |
| :--- | :--- |
| 上一轮仍在运行，下一匹配分钟到了 | 按任务 `overlap`：默认 `skip`（跳过，不排队；计数 skipped 并在 runner 日志/`runner.log` 记一行）；`queue`（记一个 pending，当前轮退出后立刻起一次，多轮合并）；`parallel`（再起一轮，不超过 `max_concurrent`）。同分钟去重持久化在 `<data_dir>/schedules/<task>.json`，runner 同分钟内重启不会重复触发；`<data_dir>/locks/<task>.lock` 让两个 runner 只有一个能调度该任务 |
| 进程停机/重启期间错过若干分钟 | **不补跑**；恢复后等下一个匹配点 |
| 一轮失败（源/变换/汇失败导致退出非 0） | 本轮失败如实进 run-log/运行表并累计 failed；下一匹配分钟重试；不在同一分钟内拉起 |
| 一轮超过 `timeout_ms`（缺省 24h，0 关闭） | runner 发 SIGTERM，5s 未退则 SIGKILL；累计 timeouts；下一次匹配分钟再试（不把卡死轮次留成永久 skip） |
| runner 长时间不在、错过匹配分钟 | 启动/恢复时按最后一次观察到的分钟计数 missed（扫描上限一年），写入 runner 日志与调度状态；**不补跑** |
| `task stop` / 文档 `enabled=false` | 停掉当前轮（既有 SIGTERM 优雅停），且不再触发 |
| `task start` / `enabled=true` | 等下一个匹配点触发，不立即补一轮 |
| 同分钟重复对账（500ms 循环） | 由"分钟序号已触发"去重；进程被 SIGKILL 后重启，同一分钟可能最多重复触发一次（可接受，至少一次口径） |

## 2. 统一增量游标

### 2.1 原则

- **游标是源侧语义**：它决定"从哪读"，因此配置写在 `PipelineSpec` 的源对象里（发布期校验、随 spec 评审）；游标**值**是宿主运行态的持久状态，不放进 spec。
- **不新建第二套进度真相同步**：moonflux 内部 topic 的持久进度已经是**消费组已提交偏移**（AGENTS P9、`GroupSource`），定时批任务直接复用；`TopicSource` 的固定 `from` 不是进度，cron 下按名拒绝并提示改用 group 源。
- **至少一次**：游标只在 sink flush 成功后推进；崩溃/写游标失败 ⇒ 重放上一段，不丢。
- **从源记录取值，不从 sink 输出取**：变换可能丢字段/改字段，游标字段必须在源记录上。多批运行时逐批推进（每批 sink 成功后），不是整轮结束才推进。
- **不猜**：游标文件损坏、未知 `mode`、占位符与配置不匹配，一律按名拒绝；不静默重置为初始值。

### 2.2 存储与提交

- v1 位置：`<data_dir>/cursors/<task>.json`（原子写：临时文件 + rename；损坏即失败且保留原文件，沿用 `groups.json` 的纪律）。
- 形状（不透明字符串值，模式由源解释）：
  ```json
  { "v": 1, "cursors": { "source": "1756368000000", "right": "4096" } }
  ```
  键是源名：主源为 `source`，附加源为 `spec.sources.<name>` 的 `name`。
- 提交顺序：本批 `sink.flush` 成功 → 状态提交（既有纪律，决策 145）→ 写游标（本批源记录产生的新值）→ 继续下一批。游标写失败按本轮失败处理（已写 sink 的输出在下一轮可能重复 = 至少一次）。
- 节点归属：游标随 worker 的 data dir 走。**任务被调度到另一个 worker 时游标不会跟着走**——v1 要求带游标的 cron 任务钉住 `target`（或单机运行）；集群版把游标放进控制面元数据/状态主题是后续切片（§6）。
- 与源进度不重复：group 源的游标不落这个文件（已提交偏移在协调者），文件里只出现该任务真正用到的其他源。

### 2.3 源侧契约与配置

所有 `cursor` 配置走源级 `mode`（缺省按源类型定；未知 mode 或未知键在 apply 期按名拒绝，沿用"未知字段一律拒绝"）。新增源实现两个钩子即可接入，调度器与内核不改：

- `pull(cursor) -> Records | Quiet | Exhausted`（从该游标开始读）；
- `advance(records_seen) -> new_cursor`（本轮/本批读到之后，新的不透明游标值）。

| 源 | `cursor` 配置 | 起点 | 推进 | 备注 |
| :--- | :--- | :--- | :--- | :--- |
| `http` | `{"mode":"field","field":"updated_at","initial":""}` | 首次用 `initial`；之后把游标值代入 `url` 与 `headers` 值里的 `{cursor}` 占位符（沿用既有 `{标识符}` 约定，字面替换，不做二次转义） | 取本批**源记录**中 `field` 的最大值（JSON 数字按数值、字符串按字典序；类型混合按名拒绝） | `{cursor}` 出现则必须配 `cursor`（否则 apply 拒绝）；配了 `cursor` 但没有任何 `{cursor}` 占位符也拒绝（推进了却用不上是笔误）；`field` 在记录上缺失 ⇒ 本批按名拒绝，不静默沿用旧值；无 `cursor` 配置 = 现状一次性 GET，每轮全量 |
| `file` | `{"mode":"offset","on_rotate":"refuse\|restart"}` | 首次 0；之后从字节偏移继续读 NDJSON（读到 EOF 即 `Exhausted`） | 已消费的字节偏移 | 文件变短或 inode 变化视为轮换：`on_rotate=refuse`（**缺省**）按名拒绝并保留游标；`restart` 才从 0 重读（可见地记一条）；无 `cursor` 配置 = 现状每轮整文件重读 |
| `topic`（集群或本地） | `{"group":"<group>"}` 或建议直接用 `group` 源 | 复用消费组已提交偏移 | 消费组提交（协调者持久化） | cron 下拒绝固定 `from` 的 `topic` 源（无持久进度）；`group` 源在带 `schedule` 的任务里进入 **drain** 模式：拉到本轮开始时观测到的各分区高水位即提交并退出 0，无新数据的分区不阻塞，取不到上界按名失败（不当作空）；仍是至少一次 |
| `stdin` | — | — | — | 不能增量，带 `schedule` 的任务按名拒绝 |
| `mqtt` | —（v1 拒绝） | — | — | 订阅没有"从某标记开始"的起点；要求增量请桥接进集群 topic 后用 `group` 源；后续可加 `mode:"field"`（仅对端支持按标记订阅时） |
| `kafka` | —（v1 拒绝） | — | — | 当前客户端无消费组、偏移在进程内存（README 决策 44）；桥接进 topic 走 `group`，或后续接 consumer group 偏移 |

配置兜底：任何源都可以用 `cursor` 对象声明自己的 mode；平台只认已实现 mode，其余在 apply 期报错并列出该源支持的 mode。这样新增源不需要改调度器、不需要内核改动（"配置项解决，不能一一列举"）。

## 3. HTTP 流式游标的运行流程（示意，单批）

```
runner 分钟匹配
  └─ spawn pipeline run --name T
       ├─ 读 <data_dir>/cursors/T.json（无则按 initial 置空值）
       ├─ 替换 url/headers 中的 {cursor}，发一次 GET（一次性源，读到 EOF）
       ├─ 源记录喂入 → 变换/算子 → 汇聚批
       ├─ sink.flush 成功        ← 失败则本轮失败，游标不动
       ├─ 状态提交（如有）
       ├─ 从源记录取 field 最大值 → 原子写游标
       └─ 源耗尽 → 退出 0（run-log 记 exhausted）
```

- 失败窗口：sink 成功、游标写失败 ⇒ 下一轮重发同一段（重复，不丢）；本轮退出非 0，下一匹配分钟再试。
- 同一任务不并发（runner 跳过重叠）；不同任务互不影响。

## 4. 边界与非目标（v1 明确不做）

- **不做秒级**：5 段 UTC，分钟粒度；六个字段/秒级触发不在本方案。
- **不做补跑/回填**：错过不补、失败下一匹配点重试；历史回填用显式命令（指定起止位置的一次运行），不与 cron 语义混用。
- **不做时区**：UTC；本地时间由表达式换算或调用方负责（跨时区 worker 行为一致）。
- **不做重叠排队/串行合并**：跳过就是跳过，日志可见。
- **不追求恰好一次**：游标在 sink 之后推进 = 至少一次；下游幂等按现有至少一次纪律。
- **不做 cron 任务内的常驻多源**：一轮运行里的源必须能在有限步内耗尽或到达上界；常驻型源单独走现有长跑任务。
- **不做跨 worker 游标迁移**（v1）：带游标的 cron 任务钉住 worker/单机；迁移会丢进度或重放，留到下一步把游标放控制面元数据/状态主题。
- **不在算子/规则/FlowSpec 里加时间触发**：窗口仍按数据驱动（AGENTS P30 决策 61/69/71 的纪律不变）；cron 只是宿主调度批任务。

## 5. 与 eKuiper 边缘用例的关系

eKuiper 的 [IIoT](https://ekuiper.org/docs/zh/v2.0/usecases/iiot.html) 与 [IoV](https://ekuiper.org/docs/zh/v2.0/usecases/iov.html) 用例把"轻量流处理引擎"放在数据源近旁：消费网关（Neuron/NanoMQ/MQTT）送来的数据，做清洗/转换/规则触发，再路由到云或本地留存。本方案覆盖其中"**按周期从源拉增量、计算、落盘/上云**"的一类（设备影子同步、周期性指标聚合、断网本地留存后补传），而不是全部形态：

- 事件驱动的常驻规则（车速 > 70 触发动作、窗口聚合）不需要 cron——现有长跑 `pipeline run` + 规则/算子已覆盖，且不引入定时器；
- 周期取数用 cron + 源游标（HTTP `since` 参数、文件追加偏移、集群 topic 的 group 偏移）；
- 边缘侧不做条件触发兜底：无新数据时不触发（cron 到点照常跑一轮，源返回 `Exhausted`/无变化即空跑退出，不产生输出）；
- 工业协议（Modbus/OPC-UA/CAN）不在 moonflux 内建：由网关（如 Neuron/自建采集）转成 MQTT/HTTP/文件后接入，这与 moonflux 的边界一致。

**边缘运行实测（本机 macOS arm64，release）**：CLI 二进制 4.1 MB（仅链接 libSystem）；`doctor` 峰值 RSS ≈ 2.7 MB、`serve` ≈ 3.25 MB、`pipeline run`（文件源→stdout）≈ 3.5 MB；Docker 运行时镜像 arm64 70.5 MB（README 决策 87，含 wasmtime、示例与 Web 编辑器产物，不是最小边缘镜像）。wasmtime 经 dlopen 可选，非 WASM 算子路径不加载。因此单机/边缘形态的内存与体积与 eKuiper 文档中的"~20 MB 级内存"同量级，甚至更小；代价是边缘最小部署需要自备构建产物（native 依赖 C/clang 构建，未见 ARM32/musl 目标证据），协议生态靠网关补齐，Web 编辑器不必随边缘部署。

## 6. 落地切片（已全部落地，回填）

| 切片 | 内容 | 门禁与测试（`scripts/e2e-p109-cron-batch.sh` 4 腿 + wbtest） |
| :--- | :--- | :--- |
| S1 ✅ | 任务文档 `schedule` + 纯函数 cron 解析/匹配（5 段 UTC，`apps/moonflux/cron.mbt`）+ runner 按分钟触发（同分钟去重、重叠跳过、错过不补、失败不立即重启、`restart` 对 scheduled 任务不生效、stop 禁用） | 腿 1：坏表达式 apply 按名拒绝；当前分钟表达式触发一次且 `restart:always` 不复活；wbtest `cron_wbtest.mbt`（5 条） |
| S2 ✅ | 游标文件 `<data_dir>/cursors/<task>.json`（原子写、损坏按名拒绝）+ HTTP `mode:"field"` + `{cursor}` 占位符（url/headers）+ 源记录字段最大 + sink flush 成功后推进（`BatchDelivery.advance_cursors`） | 腿 2：两轮 `since={cursor}` 只取增量、第三轮无新数据空跑、sink 持续失败时游标不落盘；`cursors_wbtest.mbt` 5 条 + `core/spec` 游标解析测试 5 条 |
| S3 ✅ | 文件 `mode:"offset"`（从字节偏移读到最后一个完整行；尾行不完整不推进）+ `on_rotate:"refuse\|restart"`（`refuse` 缺省） | 腿 3：首轮两行、追加只读新增、无换行尾行不交付、补齐换行后交付、截短按名拒绝；`on_rotate:"restart"` 由 spec 解析测试覆盖 |
| S4 ✅ | `group` 源 drain：scheduled 任务由 runner 传 `--drain`；每分区首见时取本轮 HW 为上界，过滤上界之后的记录，全部追平后提交/离组/退出 0 | 腿 4：两轮不重放已提交偏移、新记录只来一次、无新数据 drain 立即退出；wbtest 走既有 group 源门禁 |

验收口径沿用 AGENTS §6：内核只新增 `core/spec` 的 `CursorSpec` 声明解析（仍零 IO/零时钟），调度/游标存储/文件/HTTP/group 逻辑都在 `apps/moonflux` 与既有源。`moon test --target native apps/moonflux` 86/86、`core/spec` 34/34；`scripts/e2e-p109-cron-batch.sh` 5/5 并已接入 `scripts/gates.sh`。README 决策 183 / feature-matrix 已同步。

## 6.1 上线前加固（决策 188）

在 S1–S4 之上补齐了调度器的兜底与可观测面：

- **同轮超时**：`timeout_ms`（缺省 24h，`0` 显式关闭）从子进程启动时刻起算；超时后 runner 发 SIGTERM，5 秒未退出再 SIGKILL，计 `timeouts`，并在 runner 日志与 `<task>.runner.log` 留痕；下一匹配分钟照常重试。
- **重叠策略**：`overlap: "skip"`（默认，行为与之前一致）/ `"queue"`（一轮在跑时记 pending，退出后立即起一次，多次触发合并为一个 pending）/ `"parallel"`（允许并行，`max_concurrent` 默认 2，超限按 skipped 计数并留痕）。`timeout_ms`/`overlap`/`max_concurrent` 无 `schedule` 时在 apply 期按名拒绝，`max_concurrent` 仅与 `parallel` 搭配，`overlap` 非法值按名拒绝。
- **同分钟去重与多 runner 互斥**：`<data_dir>/schedules/<task>.json` 持久 `last_minute`（触发/跳过/排队/锁占用都算已处理），在 spawn 前原子写盘，所以 runner 在同一分钟内崩溃重启不会二次触发；`<data_dir>/locks/<task>.lock` 用 POSIX `flock`（`fs.lock_exclusive`）持有到任务不再期望且无子进程，另一个 runner 在同数据目录上拿不到锁即跳过并计数。
- **运行状态与计数**：同一状态文件保存 `pending`、`skipped`、`missed`、`failed`、`timeouts`、`last_exit_code`、`last_fire_ms` 与 `last_seen_minute`；runner 恢复时统计停机期间错过的匹配分钟数（missed，扫描上限一年，不补跑）。损坏的状态文件按名失败，不静默重置。
- **触发时刻与状态面**：`task schedule --data-dir <D>` 逐任务显示 `schedule`、`overlap`、`timeout_ms`、`state`、`pending`、`last_fire`、`last_exit`、`skipped/missed/failed/timeouts` 与 ISO-8601 下次触发 `next_fire`；`cron_next_after`/`cron_count_matches`/`cron_iso_utc` 是纯函数并有 wbtest。
- **告警通道**：当前把跳过/超时/错过/失败写入 runner 日志文件与 `task schedule --data-dir` 计数（`runner.log` 由 `task logs --data-dir` 合并显示）；尚无外部告警推送或 `/metrics` 指标导出。

**验证**：`scripts/e2e-p109-cron-batch.sh` 扩到 **5 腿**（新增腿 5：timeout 终止并计 `timeouts=1`、`task schedule --data-dir` 显示下次触发与计数、两 runner 同数据目录只跑一次；腿 1 追加同分钟重启不二次触发与调度视图断言）；`moon test --target native apps/moonflux` 86/86，`core/spec` 34/34。

**仍未覆盖/边界**：`queue`/`parallel` 的端到端门禁需要跨两个匹配分钟，当前由纯函数/状态机代码覆盖而非门禁；`task schedule --remote` 仍只显示原来的放置表（不含 schedule/next_fire/计数），编辑器也未展示；时间仍是 UTC 分钟（无时区、秒级、假期日历）；时钟回拨没有单调时钟防护；没有 backfill / 手动立即触发命令；轮换只能检测文件变短；游标未随任务跨 worker 迁移。

## 7. 待决/开放问题

1. 调度判定在 runner（每个 worker 本地 UTC 时钟）而非控制面统一出触发事件——已按此实现（不新增协议命令、不主动拨号）；代价是节点时钟偏差要求 NTP。
2. 游标跨 worker：v1 钉住 `target`；后续与控制面元数据/状态主题放在一起时，需要定义"游标写入归属"的围栏（避免旧 worker 覆盖新 worker 的游标）。
3. HTTP 占位符转义：已按字面替换实现（与既有 `{标识符}` 约定一致）；对 `&`/空格等不安全值要求操作员选安全格式（epoch ms、ISO-8601）。需要自动编码时再加显式形式，不改变默认。
4. 仍存的边界：cron **只按 UTC、分钟粒度**（无时区/秒级/假期日历、无时钟回拨防护）；**重叠跳过/排队**日志写 runner 日志文件与 stderr（不写 run-log；`task logs --data-dir` 合并显示，`--remote` 视图看不到）；**文件轮换只按"文件变短"检测**（未查 inode，同长度替换检测不到）；**跨 worker 游标迁移未做**；**附加源游标**在 apply 期按名拒绝（只有主源游标）；**MQTT/Kafka 源**仍拒绝 scheduled 任务（桥接进 topic 走 group）；`on_rotate:"restart"` 在截短时重读；**无 backfill/立即触发命令**；`task schedule --remote`/编辑器不显示 schedule/next_fire/计数；`queue`/`parallel` 无跨分钟 e2e。

---

*维护规则：语义变更先改本稿并同步 README「关键决策记录」；每落地一个切片在本节表格状态列回填与门禁实测。*
