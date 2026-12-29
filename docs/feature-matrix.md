# moonflux 功能矩阵

> **定位**：面向使用者与集成者——**平台现在能做什么**：按能力域列出的功能清单、每项的状态与可复现的证据入口。**规约依据**：AGENTS.md §10（证据与状态规范）；**边界声明**：本文是**能力清单**的单一真相；「与 Fluvio 对标语义的验证状态」不在本文——见 [`compatibility-matrix.md`](compatibility-matrix.md)（图例的单一真相）；架构原理见 [`architecture.md`](architecture.md)，操作方法见 [`user-guide.md`](user-guide.md)。
>
> **日期**：2026-12-29 · 覆盖 P0–P29、FlowSpec v1 及其后续、README 决策 160–166 · 图例：✅ 已交付且有门禁证据 · ⚠️ 部分（注明缺口）· ⏳ 未实现（注明触发条件）

## 1. 数据面

| 能力 | 状态 | 说明与证据 |
| :--- | :--- | :--- |
| 分区提交日志（追加 / 偏移分配 / 窗口读） | ✅ | `core/log`；端到端 `scripts/e2e-p0.sh` |
| 生产应答的持久性等级（默认 leader 本地；`--wait-committed` 等到水位覆盖） | ✅ | 默认 ack = leader 本地 fsync（等同 acks=1）；`produce --wait-committed [--wait-ms N]` 轮询 `CMD_OFFSET_INFO` 直到 `hw >= base+count`，超时按名失败。门禁 `scripts/e2e-p3-replication.sh` 第 5 段（副本存活时等到覆盖、副本停机时按名失败）、`scripts/e2e-p93-ack-contract.sh`（3 腿：serve/spu 启动宣告默认 ack、用法行标注）；历史与残余见 `docs/production-readiness.md` §3.11 |
| 崩溃恢复（撕裂尾/损坏帧截断到确认前缀，报告丢弃） | ✅ | `core/log_test`；恢复语义见架构 §5 |
| 多分区（每分区独立日志/水位/选主） | ✅ | `produce/consume/cluster offsets --partition N`；`scripts/e2e-p7-partitions.sh` |
| 段滚动（字节/时长阈值，段边界=帧边界） | ✅ | `MOONFLUX_ROLL_BYTES/_MS`；`scripts/e2e-p8-storage.sh` |
| 稀疏段索引（CRC 校验，疑点回退全扫，逐字节一致） | ✅ | 同上（删 `.idx` 腿） |
| retention（只删整段、floor 以下；结构化拒绝更老读） | ✅ | `MOONFLUX_RETAIN_BYTES/_MS`；`e2e-p8-storage.sh` |
| 键控 compaction（删旧留新，偏移不变） | ✅ | `cluster compact`；键由 `produce --key/--key-separator` 产生；幂等、floor = 提交前缀 ∩ 消费组地板、空键永不淘汰；`scripts/e2e-p14-compaction.sh`（11 腿：8 条语义 + P18 三条**真偏移**——空洞两侧的远端/committed 消费显示幸存者真偏移、本地零重复）+ `core/log_test`（7 条压实测试）；P28 起可后台化（`MOONFLUX_COMPACT_MS`）+ `scripts/e2e-p28-maintenance.sh`（5 腿） |
| **载荷预算**（大记录/大文件全链路） | ✅ | 单一真相 `@protocol.MAX_BATCH_BYTES`（16 MiB）派生所有预算：生产分批 4 MiB（`Producer::send` 与本地 `produce` 同一套，偏移连续）、读取窗口按字节封顶（至少一条/一帧）、fetch 应答带 `scan_end` 加法段、复制窗口 1 MiB、hub 缓冲从协议派生且超限**记日志再关**；单条 key/value 超 4 MiB 由生产者按名拒绝；`scripts/e2e-p15-bulk.sh`（5 腿：20 MiB 逐字节一致 / 偏移精确 / 两处超限的结构化拒绝 / 12 MiB 复制字节一致）+ `core/protocol`/`core/log_test`/`apps/client` 单测 |
| 客户端分片拼接（多段到达的应答） | ✅ | `apps/client` 的 `fill_exact`：每次读只会**追加**到已收前缀之后（此前每次 recv 都写回缓冲区起点，多段到达的应答被静默损坏）；脚本化分片来源的单测 `apps/client/transport_wbtest.mbt` |
| 压缩编解码（P25）：DEFLATE 进 `core/codec`（inflate 三块型 + deflate + zlib/gzip 容器 + 炸弹上界）；Kafka 连接器 gzip 双向（`?compression=gzip` 产生、按压缩列解压读取；snappy/lz4/zstd 按名拒绝）；**自有 MFS 帧仍为未压缩**（显式边界，决策 49） | ✅ | `core/codec_test/deflate_check.mbt`（Python zlib 三容器锚 + 9 条）+ `scripts/e2e-p25-compression.sh`（4 腿双向锚定） |

## 2. 复制与集群

| 能力 | 状态 | 说明与证据 |
| :--- | :--- | :--- |
| follower 拉取复制（原始帧搬运，稳态下字节一致） | ⚠️ | `core/replica`；`scripts/e2e-p3-replication.sh`。等长异内容由内容探针检出并回滚（勘误 E1 第一版）。**边界**：无全前缀摘要链；探针每 8 轮比较一帧、回滚到首个检出帧 |
| 高水位 `HW = min(LEO)`（只前进；未确认不提交读） | ⚠️ | `core/replica_test`；读模式 `--committed`（`e2e-p4-readmodes.sh`）。**已收窄（决策 168）**：SYNC_ACK 可选尾段携带跟随者末帧身份 `(base, count, crc)`，leader 只有在本端同 base 帧身份一致时才把该 LEO 计入 ledger（`observe_follower`）；不一致时水位不前进并记录 `content anchor mismatch`——门禁 `scripts/e2e-p97-content-anchor.sh`（6 腿：分叉尾 LEO=5 的 ACK 被拒，HW 保持 2；探针发现分歧落在已提交前缀后 fail-closed，leader 拒绝提交读，运维重建副本后恢复）。**第二步（决策 175）**：SYNC_ACK 追加 `(chain_first_offset, chain_digest)`；双方同 `first_offset` 且可建链时，leader 比对帧字节 CRC-32C 前缀摘要，不同则记 `content chain mismatch` 且不计入 ledger（末帧锚相同也拒绝）——门禁 `scripts/e2e-p105-prefix-chain.sh`（4 腿：伪造匹配末帧锚但错误链摘要的 ACK 被拒、HW 保持 2；真实 follower 重连后到 7 7）。**第三步（决策 178，G5）**：探针发现 `base < committed_from_leader` 时不自动回滚；本地置 `committed_divergence`，立即经 `SyncAck` 可选字节报告 leader；leader 维护 `diverged_replicas`，`CMD_FETCH_COMMITTED` 返回 `ERR_DIVERGED`（code 12）fail-closed，直到重建副本的“帧锚+链”校验 ACK 清除。**边界**：压实空洞/首偏移不同时回退末帧锚（链证明不覆盖压实场景）；旧发送方无锚尾段时回退数字 LEO（混版升级前不防）；无 F4 二分定位；无自动裁定/重建（依赖运维）；离线副本的陈旧高 LEO 未走 ACK 的路径仍未覆盖 |
| LRS（滞后副本失投票权，追上回归） | ✅ | 同上；语义对标见 compatibility-matrix #15 |
| 集中提名 + 候选自我提升 + 旧 leader 自降 | ✅ | `scripts/e2e-p3-failover.sh`（含 `kill -9` 记录守恒）；**leader 租约自围栏**（决策 167）：有控制面的节点心跳续租（默认 1000ms），到期后写路径立即拒绝并本地自降，follower 写入按名拒绝并指向 leader；独立节点无租约——`scripts/e2e-p96-leader-lease.sh`（5 腿）。边界：不是 leader epoch，不改变截断语义 |
| 分区级隔离与逐分区换主 | ✅ | `scripts/e2e-p7-partitions.sh`（隔离/换主腿） |
| 分歧回归：新 leader LEO 唯一权威，按帧边界截断并报告；**等长异内容由内容探针检出** | ✅ | `truncate_to_boundary`；`e2e-p7-partitions.sh` 重归腿（"本地尾部更长"）；`e2e-p3-replication.sh` 第 5 段（等长异内容：检出 → 回滚 → 重新复制到逐字节一致）。**边界**：探针每 8 轮比较一帧、按记录逐偏移比较，检出后回滚到**首个检出帧**的基址（无二分，靠多轮收敛）；内容锚水位已落地**末帧身份校验**（决策 168：分叉尾的 LEO 不抬高 HW，门禁 p97），但全前缀摘要链与二分定位仍未实现，更早位置的分叉在探针检出前仍可能被计入已提交前缀——见下一行与勘误 E1 |
| 节点存活推导（3s 静默即离线）+ 离线清扫 | ✅ | `sc` 日志 `is offline`；`e2e-p3-nodes.sh` |
| 元数据持久化与调和（放置/提名/主题声明） | ✅ | `scripts/e2e-p3-metadata.sh` |
| 控制面资产下发（管道+函数集；修订不回退；失败保留在跑管道） | ✅ | `scripts/e2e-p11-assets.sh` |
| **过载保护：连接准入 + 请求速率限制 + 凭据/租户配额 + 优先级保留（决策 171/173/174/176/179/187）** | ✅ | 三服务端 `--max-connections N`（默认 1024，0 关闭）：超限连接在 adopt/poll 前关闭并有限频率记录，关闭后槽位释放（`e2e-p100-max-connections.sh` 3 腿）；`--max-rps N`（默认 0 关）：进程级令牌桶在应用帧进入 handler 前 shed，回 `ERR_OVERLOADED`（code 11）并有限频率记录，HELLO/AUTH 不计费（`e2e-p103-request-rate-limit.sh` 4 腿）；`auth.json` credential 可选 `max_rps`/`max_connections`（`e2e-p104`、`e2e-p106`）；顶层 `tenants` + credential `tenant` 让同租户凭据共享这两类配额（`e2e-p107-tenant-quota.sh` 4 腿）；`runner` 对任务子进程施加 `RLIMIT_CPU` / `RLIMIT_NOFILE` / 尽力而为内存 rlimit（`--max-child-*-`，`e2e-p108-runner-limits.sh`，决策 180）；credential 可选 `priority:"high"|"normal"` + `--max-rps-reserve N` 预留进程级令牌（normal 需 `1+N` 个令牌，high 只需 1 个；`e2e-p110-priority-shedding.sh` 4 腿，决策 187）。非法值按名拒绝。**边界**：租户仅配额作用域，不是权限/数据隔离；优先级只有 high/normal 两级且只作用于进程级桶，不绕过凭据/租户配额；没有多级/队列式调度、熔断器、cgroup v2 内存/CPU 配额分摊、租户公平调度，也不能替代显式背压 |
| **metrics + 健康端点**（P35，决策 76） | ✅ | `--metrics-listen`（serve/sc）：`/metrics` 文本计数（闭集标签）、`/healthz` 真读检查；standby 报 503 `lease:failed`；独立端口、无认证但**非回环+认证即警告**；同 poll 集、每轮 ≤4 刮取、250ms 读期限（不让一圈变长）；`uptime_ms` 只报告不被断言（决策 33）。**覆盖边界**：`spu` 已支持同一 `--metrics-listen` 端点（命令/错误计数、连接数、hosted partitions/leaders/log_end/committed/replication_lag gauge；`e2e-p94-observability.sh`）；pipeline 在 `MOONFLUX_TELEMETRY=1` 时向 stderr 写每批 `pipeline_batch` JSON（records_in/out、dead_letters、批次累计，stdout 仍是纯数据）；runner 用 run 表 + run-log + 子任务 stderr；算子级延迟/outbox/watermark 指标与分布式追踪仍不在本端点。`e2e-p35-metrics.sh` 10 腿、`e2e-p94-observability.sh` 3 腿 |
| **控制面 HA（active/standby）**（P34，决策 74） | ✅ | `sc --ha`：共享目录上的租约（holder/epoch/expires）、每轮先续约再服务、**写入按 epoch 围栏**、standby 拒绝一切命令并**指名 active 地址**且不跑存活清扫；**无 quorum、无虚拟地址**（边界写明）；**控制面端点列表**（决策 172）：`--remote host1,host2` 与 `spu --sc host1,host2` 按序故障转移，active 失效后 standby 接管、同一列表继续工作（门禁 `e2e-p102-sc-endpoint-failover.sh` 4 腿；无 VIP 的客户端侧替代，单端点错误文本不变）；备份/恢复的 live 演练：快照→删除 SC 数据目录→恢复→新 sc 在同一端口启动，两 spu 心跳重注册、放置重建、旧记录仍可读（门禁 `e2e-p95-sc-dr-drill.sh` 3 腿；快照只含控制面元数据，不含节点/组成员内存态与数据面日志）。门禁 `e2e-p34-sc-ha.sh` 12 腿 |
| **元数据备份/恢复**（P34，决策 74） | ✅ | `cluster metadata show/backup/restore`：可移植 JSON 快照（kind/版本/修订/**CRC-32C**），恢复与存储共用解码器；篡改、回退（除 `--force`）、非快照三类按名拒绝；**CRC 只能发现损坏、不能发现篡改**（写明） |
| **耐久性原语可查**（P34，决策 75） | ✅ | macOS `F_FULLFSYNC`（回落 fsync）、Linux `fsync`；`moonflux doctor` 报告、`e2e-p8-storage.sh` 按平台断言 |
| **全量门禁在 Linux**（P34，决策 75） | ✅ | CI `full-linux` job（ubuntu 跑完整 `scripts/gates.sh`），与 macOS `full` 并列 |
| 集群间镜像 / 多区域 | ❌ **不做**（决策 78） | 缺三样：跨集群偏移映射、目标侧幂等去重、镜像链路认证。**替代**：用 `kafka://`/`mqtt://` 汇把流导出到另一个集群。**触发条件**：真实需求出现时，第一步是"跨集群 produce 幂等性"设计稿 |

## 3. 消费语义

| 能力 | 状态 | 说明与证据 |
| :--- | :--- | :--- |
| 任意 offset 重放 / 最多 N 条 | ✅ | `consume --from N`；`e2e-p0.sh` |
| 提交读开关（`--committed`，应答带水位） | ✅ | `e2e-p4-readmodes.sh`；compatibility-matrix #11 |
| 消费组：join/heartbeat/commit/leave + range 分配（集群与**单机 serve** 同一语义，P22） | ✅ | `consume --group`；`scripts/e2e-p9-groups.sh`（集群）+ `scripts/e2e-p22-serve-groups.sh`（7 腿，单机） |
| 世代围栏（过期提交拒绝，无特权路径） | ✅ | 同上 |
| 托管偏移持久化（跨控制面重启存活） | ✅ | `groups.json` 原子写；同上 |
| 至少一次投递（无缺口；允许重复） | ✅ | 同上（12 生产 vs 18 投递腿） |
| 恰好一次 / 事务 | ❌ **不做**（决策 78） | 当前语义**明示为至少一次**（决策 32，投递无缺口）。EOS 需要事务性 produce + 读已提交 + 幂等序号三件套。**触发条件**：出现"重复不可接受"的消费者时，第一步是把 `producer_id`/epoch 加进协议（显式帧版本决策） |
| 消费组再平衡的增量协商 | ⏳ | 全量 range 再分配（成员集合变化换代） |

## 4. 可编程层

| 能力 | 状态 | 说明与证据 |
| :--- | :--- | :--- |
| **FlowSpec v1（M1+M3）**：声明式流水线（schema/多源/consecutive 规则 → 算子计划 → append-only 结果日志 → webhook 订阅） | ✅ | `core/flow`（纯编译，未知字段/不支持形态按名拒绝）+ `flow plan\|apply\|list\|run`；规则 `consecutive` 编译为 `std.keyfield@1.0.0 → std.threshold-run@1.0.0`；M3：`sources` 可多个（rule `input` 选主源，其余为 join 右源），可选顶层 `transforms`（仅 `mbel-record`/`join`）经合成 PipelineSpec 校验后置于规则算子之前，`flow_build` 写入 `sources`/`transforms`；`apps/operator-*/operator.json` 生成 catalog，按 `id@version` 解析；`flow run` 复用 `pipeline run`；示例 `examples/flows/cod-alert/`；单测 `core/flow_test` 7 条；门禁 `scripts/e2e-p61-flow-cod.sh`（8 腿）与 `scripts/e2e-p68-flow-multi.sh`（4 腿：plan extra/pre、join→record→consecutive FIRING、未声明右源拒绝、非法预变换拒绝）。**多规则/多结果（B）**：无 `steps` 时 `results.<name>.input` 指向规则；结果按规则合并为任务（后续共享多 sink 落地为每 rule 一个 `<flow>-r<idx>`；旧 `steps` 形态兼容）；`flow plan/apply/run` 支持多 compute；门禁 `scripts/e2e-p73-flow-orchestration.sh`（3 腿：plan 两任务、三结果 topic 各自告警、缺 input 拒绝）；单测 `core/flow_test` 9 条。**规则串联（B）**：source connector 支持 `topic`（data topic=connector.name），flow A 的结果 topic 可作为 flow B 的 source（门禁 `scripts/e2e-p74-flow-chain.sh` 3 腿 + `core/flow_test` 10 条）。**dead_letter**：FlowSpec 顶层 `dead_letter.topic` + 预变换 `mbel-record on_error`（门禁 `e2e-p75-flow-dead-letter.sh` 2 腿）；多 result flow 按任务派生 `<base>-r<idx>` DLQ topic（`core/flow_test` 11 条）。**topic 附加源 join**：FlowSpec `sources.<right>.connector.type="topic"`，门禁 `e2e-p76-flow-topic-join.sh`（2 腿；流式常驻，需停止监督者）。**共享多 sink**：同规则多个 result 合并为一个任务（任务名 `<flow>-r<idx>`、outputs 多个、PipelineSpec `sinks` fanout；单 output 仍写 `sink`）；flow plan 打印每个 output；门禁 p73 覆盖 hot 规则两 result 共享任务。**聚合规则**：`kind:"aggregate"`（tumbling/hopping/session/count/sliding + count/sum/avg/min/max/collect/stddev + 可选 `having` → 规则后 `mbel-record`；schema 增加 `array` 类型；`late` 可选 `reject`/`drop`，consecutive 同样支持），门禁 `e2e-p77-flow-aggregate.sh`（3 腿）、`e2e-p89-aggregate-sliding-ops.sh`（3 腿）、`e2e-p92-late-drop.sh`（3 腿）、`core/flow_test` 15 条。**FlowSpec group connector**：`connector.type="group"`（`name`+`group`，`flow run --control` 必需，主源 data topic=name），单测 `core/flow_test` 15 条、门禁 `e2e-p88-flow-group-source.sh`（3 腿）；**边界**：完全无本地 data-dir 的 cluster-data FlowSpec 尚未实现；每 result 仍一个 store、订阅仅 webhook；fanout 进程内重试只重打失败 sink（决策 162，门禁 p87）；崩溃/重启重复由 opt-in outbox + 幂等键处理（决策 166，门禁 p91）；规则条件/by 仍按主源 schema 校验；view/Mesa bridge、多步 DAG、batch 仍未实现 |
| mbel 0.6.1 eKuiper 兼容纯函数 + check-only | ✅ | 依赖 `dimon-83/mbel@0.6.1`；115 个新注册名覆盖数学/字符串/数组/对象/日期/哈希/JSON/编解码；通过 expr transform 可用；发布期用 `Engine::check_expr_checked`（只检查不求值），JSONPath/base64/日期等运行时错误改为逐记录 fail-closed；门禁 `scripts/e2e-p65-mbel-builtins.sh`（5 腿）与 `scripts/e2e-p1-rules.sh`（静态拒绝 + 运行时失败腿）。**边界**：mbel 0.6.1 的记录语义差异（`repeat`/`array_repeat`、`concat` 重载、时间戳纳秒、`date_diff` 纳秒、`day_of_week` 0-based、`cast("1.9","bigint")` 报错）以其文档为准 |
| mbel 表达式 transforms（消费/回放路径，改规则秒级生效） | ✅ | `apps/transform`；`scripts/e2e-p1-rules.sh` |
| **`mbel-record` 记录级变换（M1）** | ✅ | `apps/transform/record.mbt` + `core/spec` RecordSpec + CLI 接入；`filter`（bool，false 丢弃）、`project`（字段→mbel 表达式，nil→null）、`unnest`（数组展开多行，`item` 上下文）、`key`（字符串 key 重写）、可选 `functions` 函数集；`payload`/`meta`/`item` 上下文；静态检查走 mbel check-only，`item` 无 unnest 按名拒绝；门禁 `scripts/e2e-p66-record.sh`（5 腿）；FlowSpec 预变换接入见 M3 行。**错误策略**：`on_error:"dead_letter"` + `spec.dead_letter.topic` 时坏记录进 DLQ envelope、好记录继续；缺省 fail 整批失败；门禁 `scripts/e2e-p72-dead-letter.sh`（5 腿）；cluster-data 的 DLQ 经 `RuntimePlane` 写集群 topic（决策 161，门禁 p85） |
| **`join` 双输入窗口连接 + `spec.sources` 多源（M2）** | ✅ | `apps/transform/join.mbt` + `core/spec` JoinSpec + CLI 多源循环；支持 `inner/left/right/full/cross`；事件时间窗口 `|Δt| ≤ window_ms`；`on` 表达式（`left.payload`/`right.payload`、`left.meta`/`right.meta`）；同轮左右按事件时间归并、迟到按名拒绝；输出 `{"left":…,"right":…}`（外连接缺边 null）；附加源支持 file/http/stdin/mqtt/kafka/topic/group（group 需要控制面）；fetch/serve 等非 pipeline run 路径遇到 join 按名拒绝；持久状态见下。门禁 `scripts/e2e-p67-join.sh`（4 腿）+ join wbtest 7 条 + spec wbtest。**持久状态**：`left_key/right_key` 分桶；状态主题宿主键 `__moonflux_host__/join/...`，启动恢复、随 sink-first 提交、配置签名/超限拒绝；需 `spec.state.topic`；门禁 `scripts/e2e-p70-join-state.sh`（2 腿：跨 run 恢复、清空右文件仍匹配）。**状态与源**：本地 topic 主源 + topic 附加源已接（`ExtraFeed`；附加 topic 游标 `__moonflux_host__/source/...` 与 join 状态同批提交并随 `--resume` 恢复）；门禁 `scripts/e2e-p71-topic-join.sh`（3 腿）。**group 附加源**：`spec.sources.<name>` 支持 `{"type":"group","name":...,"group":...}`，由 `pipeline run` 加入组并从 leader fetch、sink+state 提交后确认组偏移；门禁 `scripts/e2e-p83-group-extra-join.sh`（3 腿：file 主源+group 右源 join、重启只读新右行、无控制面按名拒绝）。**cluster 主源与状态**：cluster-data 模式支持 `spec.state.topic`（`StateContext::open_remote` 从 leader 重建状态视图、写入经 produce），cluster topic/group 主源均可 join（附加源支持 connector/group；cluster-data 下 topic 附加源已接（`ClusterTopicFeed`：leader fetch、状态游标、2s 读超时重试与 leader 重解析；门禁 p85/p86））；cluster topic 主源支持 `--resume`（状态进度标记）；门禁 `scripts/e2e-p84-cluster-primary-join.sh`（2 腿：topic 主源 join + 集群状态主题键；group 主源 join + 状态键/offset=1/停止后无成员）；`scripts/e2e-p85-cluster-topic-extra-dlq.sh`（3 腿）；`scripts/e2e-p86-cluster-topic-extra-failover.sh`（2 腿）。**边界**：topic 附加源仍按 partition 0（多分区需统一扩展主源与附加源游标）；FlowSpec group connector 已接（见 FlowSpec 行），完全无本地 data-dir 的 cluster-data FlowSpec 仍待做；FlowSpec 尚未暴露 watermark/outbox |

| **`std.analytic` 跨事件分析函数**（ABI v3） | ✅ | `apps/operator-analytic` + manifest；按记录 key 维护状态、每条输入原样输出并追加计算列；覆盖 `lag`（offset/default/ignore_null）、`latest`、`changed_col`、`had_changed`（多字段 OR）、`acc_sum/max/min/count/avg`；状态为带版本与配置签名的 JSON，配置变化后拒绝旧状态；非数值累加按名拒绝且零输出。门禁 `scripts/e2e-p63-analytic.sh`（5 腿：9 函数双 key 交错与 null 语义、跨运行状态延续、配置签名拒绝、非数值拒绝、catalog）。**边界**：`changed_cols` 多列投影、窗口/聚合/join 不在本算子；未接 FlowSpec `rules`；LAG 按到达顺序 |
| **`std.aggregate` 窗口聚合（tumbling/hopping/session/count/sliding）**（ABI v3） | ✅ | `apps/operator-aggregate` + manifest；按记录 key 分组；`tumbling`（`window_ms`）、`hopping`（`window_ms+hop_ms`，重叠窗口、水位到达末端关闭）、`session`（`gap_ms+max_ms`，gap/max 关闭）、`count`（`count_size+count_interval`，行序号 `[start,end)`，无时间字段）、`sliding`（事件触发，每行对 `[ts-window_ms, ts]` 产出）；`count/sum/avg/min/max/collect/stddev`（stddev 为总体标准差，collect 保留到达顺序数值数组）；时间窗口迟到默认拒绝（`late:"reject"`），可选 `late:"drop"`（跳过并计数：输出窗口带 `late_dropped`，状态带 `late_dropped`）、数据驱动关闭（无时钟/无 idle 定时器）；状态为带版本 v4、窗口模式与配置签名的 JSON（仍解析旧 v2/v3/v1）；结果 `key=<group>@<window_start>`，含 window_start/end/group/别名列；配合 `std.predicate` 实现 HAVING。门禁 `scripts/e2e-p62-aggregate.sh`（5 腿）、`scripts/e2e-p64-windows.sh`（7 腿）、`scripts/e2e-p89-aggregate-sliding-ops.sh`（3 腿）、`scripts/e2e-p90-watermark-close.sh`（3 腿：eof_flush/默认/idle_ms 水位）、`scripts/e2e-p92-late-drop.sh`（3 腿：迟到 drop+计数）。**watermark/EOF**（决策 165）：可选 `mf_op_watermark_abi_version` 能力 + 保留控制记录 + `apply_nodes_watermark`；PipelineSpec `watermark:{idle_ms?,eof_flush?}`，EOF 默认不 flush、显式 `eof_flush:true` 才关闭打开窗口；idle 由宿主墙钟发 watermark。**边界**：sliding 延迟触发（三参）未实现；无 var/percentile/last_value/merge_agg/stddevs；FlowSpec 尚未暴露 watermark 配置；idle 水位与事件时间须同一时钟且重放确定性需录制 |
| 表达式函数集（版本化资产 + spec 引用 + re-apply 换绑） | ✅ | `function-set` 命令面；`scripts/e2e-p6-functions.sh` |
| 内核正则引擎 + `regex` 过滤变换（P30/T111） | ✅ | `core/regex`（纯计算、全后端；**Thompson NFA 模拟**：线性、无回溯爆炸）；子集明确（`.`/量词/字符类/`^$`/分组/`\|`/`\d\w\s`），**不支持**者按名拒绝（`\b`/反向引用/环视/命名组/内联 flag/懒惰量词/Unicode 类）；apply 期编译；`scripts/e2e-p29-examples.sh` 腿 13–15（含拒绝腿） |
| 函数集本地存储路径（`--data-dir`，P30/T107） | ✅ | 本地与远端**共用节点侧同一 handler**（应答逐字节同源）；`--remote` 与 `--data-dir` 互斥按名拒绝；无服务即可 create/list/get/update/apply/run/delete；`scripts/e2e-p6-functions.sh` 第 11 条 |
| 发布期静态检查（语法/未知名/类型/纯度拒绝 `now`） | ✅ | 同上 |
| wasm 算子沙箱（ABI v1，guest 无导入，fail-closed） | ✅ | `scripts/crosscheck-operators.sh`（native vs wasm 字节级一致）；作者面 = [算子作者指南](operator-authoring-guide.md) + 稳定 C ABI 头 `apps/operator-sdk/include/moonflux_operator.h`（P30/T112：每次构建校验头部导出名与 ABI 版本与实现不漂移） |
| 双预算（记录数 + fuel；墙钟仅观测） | ✅ | `core/operator` tier + 宿主 fuel；`operator verify/describe` |
| 算子管理命令面（verify/describe/list） | ✅ | `scripts/e2e-p5-operator.sh` |
| 不可信标量函数进沙箱（ABI v2 标量调用，P26） | ✅ | 可选成对导出 `mf_op_scalar_abi_version`/`mf_op_eval`（返回指针、长度沿 v1 的 output_len）；节点注册表 `scalar-functions.json` + `{"type":"scalar"}` 变换；参数类型显式声明；燃料每调用、fail-closed；**与 mbel `upper()` 逐字节对拍**；`scripts/e2e-p26-scalar.sh`（6 腿）+ 设计稿 §7 落地实录（决策 50） |
| JSON 载荷的字段级读写（`fromJSON`/`get`/`toJSON`/`fromPairs`，P30/T108） | ✅ | 发布期用 mbel 0.6.1 check-only（只检查不求值，不再靠探测形状）；未知函数/语法/未知名在发布期拒绝，JSON 解析与字段缺失等运行时错误逐记录 fail-closed；`scripts/e2e-p29-examples.sh` 腿 9–11（含**逐字节恒等往返**）+ `scripts/e2e-p1-rules.sh`（静态拒绝 + 运行时失败腿） |
| **键控状态**（ABI v3 + 状态主题 + 宿主视图，P30/T114） | ✅ | `spec.state.topic` 声明状态主题；宿主启动重放视图（`apps/cli/state.mbt`）、每批按键写回；`{"type":"wasm"}` 模块**导出 v3 成对即自动成为状态节点**；键须 UTF-8、视图上限 `MOONFLUX_STATE_KEYS`（**写前拒绝**）、状态主题≠数据主题、serve 取数路径按名拒绝；**每算子状态命名空间**（决策 170）：物理键默认 `__moonflux_op__/<pipeline>/<node-index>/<guest-key>`，guest 仍用原始键，读取/写回/显式 watermark 都限定在本节点命名空间，保留键在加前缀前拒绝；`spec.state.scope`（决策 184）可在同主题、同 scope、同 stateful 节点索引的两条 pipeline 之间显式共享，默认仍隔离；`scripts/e2e-p31-state.sh` 11 腿、`scripts/e2e-p99-state-namespace.sh` 5 腿（含显式共享与非法 scope 拒绝）+ 真 wasmtime 适配器测试 + `core/spec`/`core/operator`/SDK 单测。**边界**：无键空间再均衡；旧未前缀状态需迁移/新状态主题 |
| **窗口**（tumbling，P30/T114 §5） | ✅ | **窗口即键的形状**：`apps/operator-tumble` 把 key 改写为 `key@窗口起点`（`window_ms` + `time_field`/`key_field`，事件时间可来自记录的 event-time 列、JSON 数字或 **ISO-8601 文本**（`time_format`，必须带 `Z`，亚毫秒按名拒绝）），窗口因此复用键控状态，不需要新 ABI 或宿主支持；**无 idle 触发器、无自动过期、不读时钟**（如实边界）；`e2e-p31-state.sh` 腿 9–10；示例 `examples/sdf/15-word-counter` |
| **宿主侧 HTTP callout**（P30/T115） | ✅ | `{"type":"callout","method":"GET\|POST","url":"…{field}…","body":"…","headers":{"Authorization":"Bearer ${VAR}"},"mode":"live\|record\|replay","cassette":"…","timeout_ms":N}`：`mode` **必填**（确定性是显式选择）；磁带是真实记录的产物，未命中按名拒绝；凭据不进磁带；出站带期限；占位符只认 `{标识符}`；guest 仍无导入。门禁 `scripts/e2e-p32-callout.sh` 9 腿（live 由独立 Python 对端见证、record 产磁带、replay 在**对端已停**时逐字节一致、未命中拒绝、header 出得去且 token 不进磁带、挂住的端点按期限失败、plan 标 `host-io`、无 callout 的管道不回归） |
| **状态提交顺序（B：sink 成功后提交，至少一次）** | ✅ | `apply_nodes` 返回暂存状态，pipeline 各循环在 sink flush 成功后提交状态/进度；失败不提交、不推进游标；崩溃窗口允许重复输出但不丢已提交状态对应的输出；门禁 `scripts/e2e-p69-commit-order.sh`（2 腿：失败 sink 不提交状态；批次可重放）+ 既有 state/relay/flow 门禁回归 |
| **每 sink outbox 与幂等键（阶段 6）** | ✅ | PipelineSpec `delivery.outbox:true`（需 state.topic）；状态主题宿主键 `__moonflux_host__/outbox/<pipeline>/seq` 与 `.../batch/<seq>/<sinkIndex>`；每 sink 成功后提交完成标记，批末随算子状态提交 tombstone + seq+1；崩溃重启跳过已完成 sink；记录 header `moonflux-idempotency-key: <pipeline>:<seq>`，HTTP 转发 `X-Moonflux-Idempotency-Key`，topic sink 持久化该 header；门禁 `scripts/e2e-p91-outbox-idempotency.sh`（3 腿）。**边界**：sink 写入后、完成标记提交前崩溃仍可能重复，接收端需按幂等键去重；未启用 outbox 时为至少一次 |
| 状态示例（word-counter / word-probe / bank-processing / unreal-engine-analytics / car-processing / helsinki-transit / ny-transit / update-state） | ✅ | `examples/sdf/15-word-counter`（每词运行计数 + 续跑）、`16-word-probe`（**两条管道共享同一条状态主题并声明同一个 `state.scope`**：计数写、`operator-probe` 只读且**零写入**）、`17-bank-processing`（参考样本 8 事件原样：`operator-bankevents` 1→2 拆 debit/credit + `operator-balance` 按 iban 累加 → Duncan 770 / Lucy 2610；透支标志 + 选流）；门禁 `e2e-p29-examples.sh` 45 腿全绿（含显式 `state.scope` 共享） |
| 工业现场场景测试用例（非 SDF 移植） | ✅ | `examples/industrial/` 四个冻结字节对拍场景：监测告警（COD 连续超标 + 质量/恢复）、复杂规则（多条件 + `lag` 温升 + 检修抑制）、数据补全（设备台账 left join + 显式默认值）、窗口聚合（10 分钟 tumbling `count/avg/max/min` + HAVING + 迟到拒绝）；门禁 `scripts/e2e-p78-industrial-scenarios.sh` 5 腿。**边界**：不做图像/AI/视频、不含协议采集、无 cron/idle 触发（见 suite README 与决策 154） |
| **定时批任务（cron）与统一增量游标**（决策 183） | ✅ | 任务文档 `schedule`（5 段 UTC；apply 期校验）+ runner 分钟触发（同分钟一次、重叠跳过、错过不补、scheduled 忽略 `restart`）；源级 `cursor`：HTTP `mode:"field"` + `{cursor}` 占位符（url/headers）+ 源记录字段最大、文件 `mode:"offset"`（只消费完整行）+ `on_rotate`、group 源 `--drain`（本轮 HW 内提交后退出）；游标存 `<data_dir>/cursors/<task>.json`（原子写、损坏拒绝），只在 sink flush + 状态提交成功后推进（至少一次）；门禁 `scripts/e2e-p109-cron-batch.sh` 4 腿 + `cron_wbtest`/`cursors_wbtest` + `core/spec` 游标测试。**边界**：仅主源游标；未查 inode（只检测文件变短）；未做跨 worker 游标迁移；stdin/MQTT/Kafka/固定 topic 源仍拒绝 scheduled；跳过日志在 runner 专属日志文件（`task logs --data-dir` 合并显示；`--remote` 不可见） |
| **窗口关闭的 flush**（P31，决策 69） | ✅ | `apps/operator-topwords`：窗口关闭的判据是**来了一条属于更晚窗口的记录**（水位 = 已见最大事件时间 = 输入的函数，**不读时钟**）；关闭那一刻产出一条汇总（top-N，**并列按词升序**保证确定性），窗口内不产出；迟到记录**按名拒绝**（不静默丢弃）；配套 `apps/operator-keyconst`（全局累加器 = 单键，spec 显式声明）。案例 15 与参考逐字节同形，`e2e-p29-examples.sh` 腿 16 |
| **主题源 / 主题汇**（P31，决策 72–73） | ✅ | `{"type":"topic","name":"T","from":"beginning\|end\|<offset>"}` 作为源（**不复制**：`spec.topic` 必须就是它）、`{"type":"topic","name":"T"}` 作为汇；主题源是**常驻**的（追平 = `Quiet`，从不 `Exhausted`）；**跟随者旁路日志缓存**（另一进程是写入者）；环校验四条 apply 期按名拒绝。`scripts/e2e-p33-topic-relay.sh` 11 腿 |
| **`dedupe` primitive**（P31，决策 71） | ✅ | `apps/operator-dedupe`：每个键的第一条通过（1→0）；**期限 = 键的形状**（`keyfield → tumble → dedupe` ⇒ 每窗去重一次，无窗口 ⇒ 永久，且状态上界如实写明）；无键的链在**宿主**处按名拒绝 |
| 窗口（hopping / 定时器触发 flush） | ⏳ | 未立项：与"算子不读时钟"的红线正面冲突，要做先定义事件时间水位的来源；未立项：需要"水位推进才产出"的语义，与"算子不读时钟"的红线冲突，要做就得先定义事件时间水位的来源 |
| **SDF 例子的 native 部署**（决策 86） | ✅ | [`deploy-sdf.sh`](../scripts/deploy-sdf.sh)（start/status/verify/logs/list/stop）+ 部署根（每用例自己的数据目录、共享运行登记 broker、日志、pids、catalog）；三种模式逐行写明（**无静默跳过**）：5 个跑并逐字节验证、3 个跑了但无单一 golden、18 个 deploy-only 带理由；**跨用例主题冲突**（sentence/cars）由"每用例一个数据目录"化解。门禁 `e2e-p41-deploy.sh` 7 腿。指南 [`docs/deployment.md`](deployment.md)。**Docker 部署见下一行** |
| **双语孪生（P2-3）**（[AGENT.md](AGENT.md) 铁律 2） | ⏳ 规则已落地 | **规则**：面向 agent 的规则文件用英文（`AGENT.md` ✓ 5244 字节，两条铁律），**其余一律中文**（决策 / 功能矩阵 / roadmap / 看板 / ticket / 设计稿 / 指南）✓；**双语副本是目标不是现状** ✓ —— 由**读者需要时**再生成、**紧邻原文**放置、**不投机生成** ✓（用户 2026-10-16 明确"可以先记录到文档规则，不生成文档，后面补齐"✓）。**判据**：任何承载英文读者所需规则的**中文**文档，必须**指向** `AGENT.md` 的对应铁律条目（现状：AGENTS.md 顶部已指 ✓）|
| **GuestTrap 文本按 UTF-8 解码（P2-2）**（决策 126） | ✅ | 修用户可见缺陷：算子 trap 的中文消息曾被按 Latin-1 逐字节转字符 ⇒ `ç®å¨ node_name ...`；两处合成一个 `guest_text`，UTF-8 **lossy** 解码（错误路径不 panic）；wbtest **已证明可证伪**（改回旧映射即失败，失败信息就是那串乱码）|
| **持久进度：`{"type":"group"}` 源（P1-2c）**（决策 124） | ✅ | 任务以**组成员**运行：已提交偏移优先、心跳=保活+提交+分配载体、停下提交并离开、重启以新成员从已提交偏移续读；复用 P9 的块（无第二套进度存储）；**至少一次**（SIGKILL 最多丢最后一秒）；门禁 `e2e-p60-group-source.sh` **3/3**（不丢 + 不重放 / 无协调者按名拒绝）|
| **源进集群（P1-2b-ii）**（决策 122） | ✅ | 集群 topic 源（镜像本地循环：leader 查一次、游标按 `scan_end` 推进、等待 = sleep + 空闲心跳）；**任务可端到端只碰集群主题**；无宿主/非同构源按名拒绝；`--resume` 现在从集群状态进度继续（决策 159/161）；门禁 `e2e-p59-cluster-pipeline.sh` **3/3**（完整管道 / `from: end` 不重放 / 无宿主按名拒绝）|
| **汇进集群（P1-2b-i）**（决策 121） | ✅ | 集群数据模式（`--control` 且**不给** `--data-dir`）下 topic 汇写进**数据面宿主**的主题（复用运行日志那段 `append_to_cluster`）；本条历史中“集群 topic 源未实现”已被决策 122/159/161 取代：现支持集群 topic/group 主源、topic/group 附加源、远程状态主题与集群 DLQ；门禁 `e2e-p58-cluster-data.sh` **4/4**（2026-12-29 按当前语义更新：集群 topic 源 + topic 汇；file 源在 cluster-data 模式因 broker 未上集群而按名拒绝），后续见 `e2e-p59`、p84/p85/p86；顺带修"卡在死 sink 的 run 无法优雅停止"（重试循环现在响应停止信号；批不丢，源主题仍在） |
| **运行日志进集群（P1-2a）**（决策 118） | ✅ | 机制早已存在（`RunLog.append` + `append_to_cluster`）但挂在 `--state-remote` 上、runner 从不传 ⇒ 现在 runner 传它，日志落集群；`task logs --remote` **先解析 leader 再读**（控制面不提供数据读，实测 `unknown command 21`），**无宿主时明说** `has no host yet`。门禁 `e2e-p57-cluster-runlog.sh` **5/5**（含边界腿：杀 runner 后仍可读）。**待办**：runner 自动声明运行日志主题 |
| **任务跑在集群数据面（P1-2b）**（决策 117） | ⚠️ 大部分已实现 | [`docs/task-cluster-data-plane.md`](task-cluster-data-plane.md)：`pipeline run --control` 集群客户端模式（不新增协议/端口）：集群 topic/group 主源、topic/group 附加源、topic 汇、运行日志、状态主题（P36/159）、集群 DLQ（161）均已接；`group` 源给持久进度（至少一次）。**边界**：完整 FlowSpec 的无本地 data-dir 执行目标未实现；runner 自动声明运行日志主题仍待办；无任务副本/滚动升级/自动扩缩容 |
| **多点位（P1-1）**（决策 115） | ✅ | `@spec.expand_points`（纯函数：模板+点位清单→任务集）＋ `pipeline apply --points`（两种口径都当整集）；JSON 树内替换（不是文本）、复用决策 66 的 `{标识符}` 约定、笔误占位符与撞名**拒绝**；`core/spec` 21/21；门禁 `e2e-p56-points.sh` 4/4 |
| **门禁安全修复：`pkill -f ""`**（决策 116） | ✅ | 审计器新增"变量模式 pkill 必须有空值守卫"**一次抓出 7 个** ✓，全部补齐；`63 gate(s) clean` |
| **崩溃循环要可见（P0-3）**（决策 113） | ✅ | 调度表新增 `state=crash-loop`（带频率与含义），**盖过 running**、但 `disabled` 仍优先；判据只建立在控制面看得见的事实上（静默而死 + 短命 + 密集 ≥3/60s），**不猜 exit code**；`apps/cli` 68/68（含反例：长寿/优雅停不判定）；门禁 `e2e-p55-crash-loop.sh` 4/4；控制台零改动（面板本就渲染 state+why） |
| **部署并轨管理平面（P0-2）**（决策 112） | ✅ | 工程外部署改为 `sc` + **一个 runner** 管全部任务（两平台四单元 + `make-set.py` + `publish-plane.sh` + `legacy/` 回滚）；`spec-alerts.json` 起点 `beginning→end`；内核 `replay_warnings`（apply 期明说"每次重启重发"）；门禁 `e2e-p54-deployment-plane.sh` **6/6**（含反证腿：改成 beginning 后历史全重发）。**实机验证抓到工程外真缺陷**：取数接口 `PGRST302 匿名访问已关闭` ⇒ 算子 trap ⇒ 崩溃循环 + 每次重启写一条错误记录（潜在，单元从未安装） |
| **管理界面收口（P37-5c）**（决策 111） | ✅ | 页面：调度面板（含 pending 原因）+ start/stop 按钮 + 日志侧栏（原有）；门禁 `e2e-p53-management-panel.sh` **4/4**（页面内核产物 + 真 sc，与 CLI 逐字段对拍）。执行中修：**js 导出清单**（漏一个 = 点了会抛的按钮）、ABI 4→5、**翻转应答只带修订** ⇒ 内核 `has_document` 避免清空面板。内核 14/14 |
| **开发计划排序 + 管理界面第一片**（决策 110） | ✅ | 计划 [`docs/dev-plan.md`](dev-plan.md)（收益排序）；P0-1 内核两帧 `mf_editor_schedule`/`mf_editor_task_enabled` + **js 目标测试进门禁**（此前无人测页面实际运行的目标 ✗）13/13。**未做**：页面面板与浏览器门禁 |
| **安全跑法机制化（监控进 CI + 自检）**（决策 109） | ✅ | `run-watched.sh`（报告不设门禁）+ CI docker 两条重活被监控 + 样本留 artifact；`gates.sh` 前台 TTY 提示；`audit-gate-hygiene.py --suite` 断言"机制在位"（**首跑即抓到 CI 未接管监控的缺口** ✓） |
| **铁律落地：never 不复活 + 运行表有界**（决策 108） | ✅ | CI 抓出 `restart: never` 被对账复活（`Child.done` ✓，期望变化时清除 ✓）；门禁自身竞态修（从 runner 自己的 stderr 取 pid ✓）；`RunTable` 加 `RUN_TABLE_CAP=1024` + 淘汰（**活运行永不淘汰** ✓、淘汰被报出 ✓）+ 2 条 wbtest |
| **铁律：资源受控/释放 + 文档语言政策**（决策 107） | ✅ | 英文 [`AGENT.md`](AGENT.md)（两条铁律，必读，`AGENTS.md` 一行指针）；门禁与平台同等适用；强制手段 `gates-bg.sh`/`resource-watch.sh`/`audit-gate-hygiene.py`/看门狗；其余文档中文，双语副本后补 |
| **task logs = run-log + 子进程 stderr**（决策 106） | ✅ | C 垫片 `mf_cli_spawn_to`（`dup2` 到 2，**仍无 shell**）；每任务 `<data-dir>/logs/<task>.stderr`；`task logs` 一个入口看两类证据。**偏离**：stderr 落**独立文件**而非追加进 run-log（run-log 是主题、一写者纪律）。门禁 p51 **1c** |
| **空闲不是死亡（idle 心跳）**（决策 105） | ✅ | **docker 门禁抓出的真 bug**：空闲的 relay 不上报 → 被 3s 存活窗误判 `offline`。新增 `RunSession::idle`（只心跳不写事件）+ **两个循环**的空闲路径都调；节流 1s < 3s 窗。门禁：p49 **7a**（空闲过窗仍 running，回归护栏）+ 7b（kill→offline）、p51 **1b** |
| **docker 集群测试补全（目标 ④）**（决策 104） | ✅ | p49 动态腿 **9 条**：镜像／两 spu 注册／**调度（钉住+浮动）**／**有输出**（喂输入→容器日志见输出）／**stop 扛过 3s 回收窗口**／start 回来／**kill→offline（restart:never）**／**丢 worker 重分配 + pin 留 pending**／优雅停 runner。**边界**：任务仍用自己数据目录的主题 |
| **带监控跑：真因是"前台跑"**（决策 103） | ✅ | `resource-watch.sh` 脱离式采样（含客户端 RSS）；**实测**：p52 = 3 进程/11MB ✓、整套 = **75 passed, 0 failed**、工作负载峰值 5 进程/116MB、客户端 +151MB、swap 0 ✓ ⇒ 功能与门禁都不是资源杀手，崩溃来自前台跑时的**管道继承**（101） |
| **门禁卫生审计（静态）**（决策 102） | ✅ | `audit-gate-hygiene.py`：读继承 stdin / 无界 wait / 无清理 trap / 无范围 pkill 四类；**59 门禁全清**；修了 p33（在套件里）等 3 处清理 + runner 的 children 无界增长。**排查结论**：MoonBit 版本**不是**原因（工具链 10-12 装、崩溃 10-14 后）、非系统 OOM（48G/92% 空闲） |
| **门禁不拖死调用方（进程/管道）**（决策 101） | ✅ | `gates-bg.sh` 全脱离启动（实测 0.46s 返回）；`gates.sh` 每步独立进程组 + 看门狗（超时整组收掉）。**证伪**：超时压 1s → 4 步被捕获、泄漏进程 0 |
| **控制面对账 + 远程启停**（决策 100） | ✅ | 控制面 desired(集群文档) vs actual(运行注册表) 对成表：`disabled`/`pending`(说明原因)/`assigned`/`running`；放置随**心跳应答**下发（不主动拨号）；钉住先放、浮动给最不忙、**pin 目标死了不重分配**；只在所有权变化时出声。`task start/stop --remote`（Root）、`task schedule --remote`（只读）。门禁 `e2e-p52-control-reconcile.sh` 4 条。**首期不做**：副本/扩缩容/滚动升级/亲和 |
| **输出预算：门禁默认摘要**（决策 99） | ✅ | `gates.sh` 每步全文落盘、控制台一行；失败打有界尾 + 日志路径；`MOONFLUX_GATES_VERBOSE=1` 恢复旧行为；新增 `quiet-run.sh`。**实测 fast：15451 行/931KB → 126 行/8KB** |
| **task start/stop + runner 对账**（决策 98） | ✅ | 任务文档带 `enabled`；`task stop/start` 翻位；runner 每 500ms 对账起停（被停的不按 restart 重启）。门禁 `e2e-p51-lifecycle.sh` 3 条。**未做**：控制面侧（--remote 改集群文档、pending、重分配、心跳下发） |
| **调度到指定节点（target + worker）**（决策 97） | ✅ | 每任务 `target` 进文档；runner `--worker` 只跑自己的任务（absent/any 谁都能跑）；`pipeline list` 显示 target；worker 空闲是合法态。门禁 `e2e-p50-scheduling.sh` 3 条。**未做**：控制面对账循环（pending/重分配）、task start/stop |
| **task status/logs + restart 进文档**（决策 96） | ✅ | `task status`=run list 投影、`task logs`=读 run-log（配 --data-dir）；每任务 restart 进任务集文档、runner 按任务读（--restart 覆盖）。**未做**：task start/stop 写半 + target 调度 |
| **runner 常驻监督器**（决策 95） | ✅ | 按任务集文档起/监督/重启子进程；SIGTERM 优雅停（run-stop→stopped）、SIGKILL→offline；`pipeline run` 补信号处理（两个循环都改）；C 侧 spawn/kill/reap 原语；SIGTERM 只发给仍存活（`pid>0`）的子进程，已回收的 `pid=-1` 不进入 `kill(2)`、也不进入 `waitpid(-1)`（决策 181，单测 `apps/cli/runner_wbtest.mbt`）。门禁 `e2e-p48-runner.sh` 4 条。**未做**：`task start/stop` 调度 + docker 集群测试 |
| **长跑管道：外部失败是重试不是退出**（决策 94） | ✅ | 长跑 http 轮询器取数失败指数退避重试（1s→…→60s、每次可见、恢复可见）、进程不死；一次性源与 mqtt/kafka 保持"结构化错误→退出"（其探测期拒绝是永久性的）；汇失败**重试同一批**（对端恰收到一次）；死端点不崩（无崩溃循环）；退避确定性无抖动；transform 失败仍退出（不静默跳过）。门禁 `e2e-p47-poll-retry.sh` 4 条。**未做**：一个进程跑整个任务集（N 点位仍是 N 进程） |
| **部署产品化（两段管道 + 单元 + 轮转）**（决策 93） | ✅ | A：直连 https → 恒值判定 → 判决落**主题（键＝点位）**；B：判决主题 → `predicate(verdict=STUCK)` → http 汇外发，**汇也支持 headers/ca**（与源对称）；systemd/launchd 单元 + logrotate；**重启即重放**（换进程同输入 → 零决策、状态不变）。门禁 `e2e-p46-deploy-routing.sh` **4 条**（含对端视角与重启重放）。**边界**：随部署的 webhook URL 是占位符 |
| **TLS 发 SNI**（决策 92） | ✅ | shim 补 SNI（走 `SSL_ctrl`，因为 `SSL_set_tlsext_host_name` 是**宏**不是符号 ✗）；**真实端点直连成功、无需桥**；p45 增"夹具拒收无 SNI 握手"的双向腿。另加 `audit-shell-vars.py` |
| **http 源 https/TLS**（决策 91） | ✅ | `parse_http_url` 认 scheme；spec `source.ca`；**https 缺 ca 校验期按名拒绝**；无隐式系统信任库；`plan` 显示 `(TLS, CA …)`。门禁 `e2e-p45-http-tls.sh` **5 条**（缺 ca／错锚零记录／对 ca 通／对端看到头／名字不匹配被拒）；夹具服务支持 TLS。**未解决**：真实端点仍报 `verify failed (code 20)` ✗，而 openssl CLI 用同一 bundle 通过 ✓（服务器发的是**完整 4 证书链** ✓）——差异在平台 TLS 路径，下一轮本地复现后定位 |
| **http 源请求头**（决策 90） | ✅ | `spec.source.headers` + 写进请求头 + `plan` 标明；名字按 token 校验、值里 CR/LF/NUL **直接拒**（头注入/response splitting ✗）；排序确定（比较器方向由测试钉住）。门禁 `e2e-p44-http-headers.sh` 5 条，**断言对端看到的头**（新夹具服务 `http_fixture_server.py` 按 PostgREST 行为：缺头 404）。**https 仍未支持**（下一步） |
| **时间戳解析：微秒与固定偏移**（决策 89） | ✅ | `iso8601` 校验后截断亚毫秒位、接受 `±HH:MM`/`±HHMM` 固定偏移（仍拒绝裸本地时间与命名时区）；理由 = 令真实 feed 可读，而误差上限 1ms 不可能改变以分钟计的判据。wbtest 16 条（native/wasm），含**真实 feed 的精确形状** |
| **点位恒值（卡值）检测算子**（决策 88） | ✅ | `apps/operator-stuck`（ABI v1+v3，状态在状态主题）；判决 OK/NOTICE/STUCK/NO_DATA，**可疑值（满量程）即刻告警**；事件时间驱动（**不读时钟**）、按水位**去重**（重复轮询零决策）、**断流记录但不切断段**、坏质量样本不作为证据、解除告警有迟滞；状态累积本点位段统计供标定。门禁 `e2e-p43-stuck.sh` **7 条**（抓出并钉住两个真 bug）。**直连缺口**：http 源需加**请求头**与 **TLS**（该接口是 https + `Accept-Profile`） |
| **SDF 例子的 Docker 部署**（决策 87） | ✅ | 多阶段 [`Dockerfile`](../deploy/docker/Dockerfile)（**保留仓库相对布局**：`/opt/moonflux` 是仓库根、带目录引用的 debug 算子模块）+ [`compose.yaml`](../deploy/docker/compose.yaml)（broker / console / 一用例一容器 profile `case` / 集群 profile `cluster`）；非 root、`/data` 卷、healthcheck 打 `/healthz`。**本机无 docker 守护进程**，动态证明在 **CI `docker` 作业**（`MOONFLUX_REQUIRE_DOCKER=1`：构建 + doctor + 目录 spec 视图模型 + broker `/healthz` + **容器内跑真实用例与 expected.txt 逐字节对拍**）；`e2e-p42-docker.sh` 在 gates.sh 里只做静态并**明说动态那半未跑** |
| **控制台面板（任务清单 + 运行表）**（P37-3b，决策 85） | ✅ | 两个内核导出（`mf_editor_task_list`/`mf_editor_run_list`）+ ABI 4；**按 request id 读应答**（`CMD_OK` 不区分命令，靠形状猜就是 P27 教训）；页面两个面板只渲染内核解码的 kind；run-log 按钮读 broker 的 `<task>.run-log`（**浏览器不拥有日志**）。门禁 `e2e-p40-panels.sh` 5 腿：node 用页面产物连真 broker，与 CLI 逐字段对拍。**不做像素门禁** |
| **控制台视图模型（只读拓扑）**（P37-3a，决策 84） | ✅ | 模型由内核导出（`core/pipeline/view.mbt`，纯投影：节点=进程、边=成文规则）；CLI `pipeline view` 与**页面加载的 JS 产物**逐字节一致（门禁在 node 里跑真产物）；编辑器内核 ABI 3；页面按边走序渲染、不可运行画虚线；**不做像素门禁**。**P37-3b 未落地**：任务清单/执行记录面板（需 broker 往返）。门禁 `e2e-p39-console.sh` 5 腿 |
| **运行登记（运行对平台可见）**（P37-2，决策 83） | ✅ | `CMD_RUN_REPORT`（Node 类）+ `CMD_RUN_LIST`（只读），`run list`；`sc` 与 `serve` 同一张表、同一静默窗口；**优雅停止（stopped）与被杀（offline）可区分**且回收不碰 stopped；`<task>.run-log` 主题持有结构化事件，**run id 由 run-log 偏移推导**（不读时钟）；`/metrics` 只出无标签计数。**边界**：无 `--control` 不登记、不写 run-log；运行没有地址（pid+主机名）。门禁 `e2e-p38-run-registration.sh` 8 腿 |
| **多任务（一个节点持一组任务）**（P37-1，决策 81/82） | ✅ | `topology.json` v2 集合 + 一个文档级修订（整份采纳）；`apply` 按名 upsert / `--set` 替换全集 / `delete --name` / `list`；**取数按 topic 选链**；同主题冲突按名拒绝；v1 文档内存迁移；`moonflux_tasks` 无标签 gauge。**集群侧（P37-1b，决策 82）**：控制面持同一份集合文档 + 一个文档级修订，`apply --remote` 三形状 + `delete --remote`（Root-only），节点**整份采纳**，坏文档被拒且保留在跑的。门禁 `e2e-p37-multi-task.sh` 11 腿 + `e2e-p37b-cluster-tasks.sh` 6 腿 |
| **有状态管道的跨节点迁移与续算**（P36，决策 77） | ✅ | 状态 = 键控主题（随复制走）+ **进度标记**（状态主题保留键 = 已折算到的输入偏移）+ **写入走集群**（`--state-remote`，一个分区一个写入者）；`--resume` 从标记续算，**不重不漏**；一次批 = 一次 append。**边界**：副本新鲜度决定正确性、无跨节点键空间再均衡、不是分布式事务；状态键带每算子命名空间前缀（决策 170，门禁 `e2e-p99-state-namespace.sh`）——见 [`state-migration.md`](state-migration.md) §3。门禁 `e2e-p36-state-migration.sh` 8 腿 |
| 算子间 shuffle（跨节点键空间再均衡） | ⏳ | 未立项：把键空间在多个运行实例之间切分没有做（管道是进程，跟随所在节点的副本） |
| 沙箱 filter / flat-map 算子（1→0 / 1→N，P29） | ✅ | `apps/operator-filter`（`min_len`/`contains`）与 `apps/operator-flatmap`（`separator`）——过滤与扇出**不能**用 mbel 表达（表达式必须返回字符串），只能落在批算子契约上；配置在 `mf_op_init` 校验（未知键、空分隔符、小数门槛都拒绝）；`scripts/e2e-p29-examples.sh` 腿 2–5 |
| SDF 示例集的 moonflux 应用案例（8 例，P29） | ✅ | `examples/sdf/*`（冻结 spec + 夹具 + expected + 逐例 README）由 `scripts/e2e-p29-examples.sh`（8 腿，字节级对拍）验真；对照表与缺口见 [`sdf-examples-port.md`](sdf-examples-port.md) |
| SDF Studio 式图形化（拓扑视图 / 活指标 / 状态视图） | ⏳ | **未实现，已提案**：三阶段与门禁形态见 [`sdf-studio-exploration.md`](sdf-studio-exploration.md) §4；现有编辑器是 spec 渲染器（`web/editor/` + `apps/editor-kernel`），不画编译后拓扑 |

## 5. 接入与协议

| 能力 | 状态 | 说明与证据 |
| :--- | :--- | :--- |
| 版本化帧协议 v2（HELLO/WELCOME/错误码/rid 回显） | ✅ | `core/client`；`crosscheck-protocol.sh` + 独立 Python 客户端 |
| 单机 TCP 服务（`serve`）与远程读写 | ✅ | `scripts/e2e-p0.sh` |
| serve 单机命令面（P18）：`topic create/list/delete`（声明入 serve 元数据、list = 声明∪自动创建、delete 即删数据且缓存先失效、rf>1 拒绝）；group 命令自 P22 起由 serve 自己协调（P18 的解释性拒绝退役，`e2e-p0` 的 group 腿翻转为协调断言） | ✅ | `scripts/e2e-p0.sh` 的 topic/group 腿 + `scripts/e2e-p22-serve-groups.sh` |
| 连接多路复用（单线程 poll hub，缓冲上限由协议批预算派生） | ✅ | `apps/cli/hub.mbt`（收包按轮 join，超限**报告后**断开）；`scripts/e2e-p5-concurrency.sh`、`scripts/e2e-p15-bulk.sh` 腿 4 |
| 控制面并发服务（`sc` 同 hub；沉默对端不伤害他人） | ✅ | `scripts/e2e-p13-control-plane.sh` |
| WebSocket 网关（同端口，浏览器与 CLI 同协议） | ✅ | `serve --ws`；`scripts/e2e-p4-ws.sh` |
| 连接器：file / stdin / http（source+sink） | ✅ | `apps/connectors`；`scripts/e2e-p1-connectors.sh`；HTTP 源可选轮询（`interval_ms`，P30/T109）：0 = 一次性 GET，正数 = 按时重取，轮询期说 `Quiet` 永不说 `Exhausted` |
| 明文 HTTP 出站期限（读与写；`MOONFLUX_HTTP_TIMEOUT_MS`，默认 30 s） | ✅ | `SO_RCVTIMEO` + 新增 `SO_SNDTIMEO`（`adapters/net-native` 的 `set_send_timeout_ms`）；对端接受后不应答 ⇒ 按名失败而非挂住。门禁 `scripts/e2e-p1-connectors.sh` 末段（300 ms 证明）+ `adapters/net-native/net_wbtest.mbt` 两条白盒测试 |
| **MQTT 连接器（P19）**：订阅源 + 发布汇（手写 MQTT 3.1.1，零依赖） | ✅ | `mqtt://[user:pass@]host[:port]/topic`；三态 pull（流式源不退出、一次性源语义不变）；QoS 0 边界与 URL 凭据提示见 README 决策 43；`scripts/e2e-p19-mqtt.sh`（5 腿，对端 = 独立 Python broker）；**增量源批量**：`pipeline run` 成为流式循环，消费按批追加 + 变换 + 汇 |
| **Kafka 连接器（P20）**：消费源 + 生产汇（手写五个锁定版本 API + RecordBatch v2 + CRC-32C） | ✅ | `kafka://host:port/topic[?partition=N&from=earliest\|latest\|<offset>]`；连接期版本探针按名拒绝不兼容 broker；无压缩/无消费组/acks=1 等边界见 README 决策 44；开发期经 kafka-python 3.0.11 解码对拍（ticket 83）；`scripts/e2e-p20-kafka.sh`（5 腿，对端 = 独立 Python broker 且**校验收到的批 CRC**） |
| 认证（握手期 CMD_AUTH + 凭据表 + 常数时间比较） | ✅ | `core/auth`；`scripts/e2e-p12-security.sh` |
| **细粒度授权与审计（P21）**：按主题 grants（收窄不放大）+ `audit.log`（拒绝/认证/生命周期，凭据永不入） | ✅ | `core/auth.authorize_topic`；`apps/cli/audit.mbt`；`scripts/e2e-p12-security.sh` 腿 8–10 |
| 授权（闭合权限表，四角色，节点身份独立） | ✅ | 同上（客户端凭据伪造节点命令被拒） |
| TLS 传输（服务端 + 客户端强制校验 + 双向可选） | ✅ | `adapters/tls-native`；`e2e-p12-security.sh`（错 CA/无证书/明文均拒） |
| 节点间安全（复制/控制调用带凭据与 TLS） | ✅ | 同上（TLS+认证下复制逐字节一致） |
| 细粒度 ACL（按主题 grants，只收窄不放宽）/ 审计日志 | ✅ | P21：`e2e-p12-security.sh` 腿 8–10（决策 45） |
| 无重启轮转（P24）：TLS 上下文与凭据表按 mtime 监视热重载（新连接用新材料；在途连接不受影响；坏文件保旧并大声警告）；明文+认证的组合启动即警告 | ✅ | `scripts/e2e-p24-rotation.sh`（4 腿）+ `apps/cli/rotation_wbtest.mbt`（3 条）（决策 48） |
| SASL（自有面挑战-响应认证） | ⏳ | **边界声明而非缺口**（决策 48）：token-over-TLS 覆盖同一威胁；明文端口由警告明示。Kafka 连接器侧的 SASL/TLS 是互操作候选（决策 44 边界） |

## 6. 产品面

| 能力 | 状态 | 说明与证据 |
| :--- | :--- | :--- |
| CLI（单二进制多子命令；数据/集群/运维/管道四族） | ✅ | `apps/cli`；`produce --key/--key-separator`（无分隔符行跳过并告警）、`cluster compact`；命令面盘点 [`cli-roadmap.md`](cli-roadmap.md) |
| 分区观测平表（P23）：`partition list --topic T`（PARTITION/LEADER/REPLICAS/HW/LEO；集群与单机同一实现，与 `cluster offsets` 逐分区一致） | ✅ | `scripts/e2e-p23-cli.sh`（腿 1/5） |
| 节点承载视图（P23）：`cluster spu list`（注册表 + 客户端组合的承载计数；磁盘字节需节点上报，缺位留痕） | ✅ | `scripts/e2e-p23-cli.sh`（腿 4） |
| 连接档案（P23）：`profile add/list/use/remove` + `resolve_remote` 单点解析（显式 --remote 优先；档案不是凭据库——token 条目按名拒绝） | ✅ | `scripts/e2e-p23-cli.sh`（腿 3）+ `apps/cli/profile_wbtest.mbt`（4 条） |
| PipelineSpec v1alpha1（JSON；plan 差异预览 / apply 发布期检查） | ✅ | `core/spec`；`scripts/e2e-p0p.sh` |
| Web 拖拽编辑器（spec-first；同端口 WS；浏览器闭环） | ✅ | `apps/editor-kernel` + `web/editor/`；`scripts/e2e-p4-editor.sh`（浏览器阶段人/agent 驱动） |
| 客户端内核（native + wasm-gc 双后端同一份逻辑） | ✅ | `core/client`；`moon test --target wasm-gc` |
| 编辑器函数集 UI（面板/表单/选择器/漂移标记） | ✅ | `scripts/e2e-p27-editor-functions.sh`（3 腿）+ `apps/editor-kernel` wbtest 11 条；决策 52 |
| 多语言客户端 SDK（Rust/Python/…） | ⏳ | 线协议与第二实现（Python 探针）已证明可复制；SDK 未立项 |
| **版本化发布与安装/升级/回滚**（决策 169） | ✅（第一步） | `VERSION` + `moonflux version`/`--version`；`scripts/package-release.sh` 产出 native release 归档（`bin/moonflux-bin`、`operators/<pkg>/<artifact>`、`VERSION`、`.sha256`）；`scripts/install-release.sh install\|upgrade\|rollback\|status --prefix` 维护 `releases/<version>`、`current` 符号链接、`previous-version` 与稳定 wrapper（设置 `MOONFLUX_OPERATORS_DIR`/`MOONFLUX_VERSION_FILE`）；`operator list` 尊重 `MOONFLUX_OPERATORS_DIR`。门禁 `scripts/e2e-p98-release-install.sh`（5 腿）。**同版本滚动重启**：RF=2 集群依次重启 follower 与 leader，期间写入、恢复后记录守恒且副本逐字节一致、HW/LEO 追上（`scripts/e2e-p101-rolling-restart.sh` 3 腿；leader 重启有一只读窗口，无 VIP）。**边界**：第二归档为同二进制改 VERSION 标签，仅验证机制；**混版复制**已用上一提交构建实测（`SyncRequest/SyncResponse` 的 `supports_chain` 能力协商；新 leader+旧 follower、旧 leader+新 follower 均字节一致，探针 `scripts/check-mixed-version.sh`，决策 177）；完整跨版本矩阵、在线排空、签名、内置 libwasmtime 未做 |
| K8s 部署（CRD 元数据后端 + operator/Helm） | ⏳ | **明确排到最后**（用户裁定，[`project-roadmap.md`](project-roadmap.md) §3）：元数据接口可插拔，本地存储是第一个实现 |
| Benchmark 工具（吞吐/延迟直方图） | ✅ | `benchmark produce/consume/latency`（本地 `--data-dir` + 远端 `--remote`；值头序号做负载下完整性校验；单调 µs 时钟 + nearest-rank 直方图 min/avg/p50/p90/p99/max）；对标 `fluvio benchmark`（其 consumer 基准未发布，本工具补了 consume 与 e2e 可见性）；**数字只报告，门禁只断言结构**（决策 41）；`scripts/e2e-p17-bench.sh`（6 腿） |

## 7. 工程质量面（能力的地基）

| 能力 | 状态 | 说明与证据 |
| :--- | :--- | :--- |
| 一内核多后端（native/wasm/wasm-gc/js 编译矩阵） | ✅ | `supported_targets` fail-fast；`scripts/gates.sh` 四后端步 |
| 确定性重放（内核零时钟/零随机，注入式） | ✅ | AGENTS.md §5 红线；预算语义 fuel（决策 33） |
| 日志句柄复用（进程级有界缓存，淘汰安全） | ✅ | `apps/cli/logcache.mbt`：`open_partition_log` 命中即复用；变更经同一句柄故无需失效；`MOONFLUX_LOG_CACHE` 控制上限与 LRU 淘汰；每次真实打开在 stderr 记一行；`scripts/e2e-p16-logcache.sh`（6 腿） |
| 门禁体系（126 个 step，含故障注入与对拍） | ✅ | `scripts/gates.sh`；`fast` 19 步随推送（Linux），`full`/`full-linux` 手动全量；每步独立进程组 + watchdog（超时整组回收）、stdin 脱离、日志落盘；`MOONFLUX_GATES_RESOURCE=1` 输出每步 `RES peak_rss`（仅报告，CI 已开），默认保留最近 20 个 `/tmp/moonflux-gates.*`；重型门禁 600s 超时，Linux CI 可选 `MOONFLUX_GATES_HEAVY_MEM_MB=4096`（`ulimit -v`）；`audit-gate-hygiene.py` 禁止任何 `pkill`/`killall`，门禁清理走 `scripts/gate-reap.sh`。**边界**：`peak_rss` 是步骤及子进程的最大 RSS，macOS 无内存硬上限；p4/p27 编辑器门禁需浏览器驱动，不在自动套件 |
| golden vectors + 协议第二实现 | ✅ | `tools/gen_protocol_vectors.py` + `scripts/mfs_probe.py` |
| 可观测性（结构化错误、状态迁移日志、凭据不入日志） | ✅ | 各门禁断言；`RecoveryReport`/`over_time_hint` 等报告位 |
| 元数据存储可插拔（本地文件已实现；CRD 是第二个实现） | ⚠️ | 接口就位（`MetadataStore`），第二个后端随 K8s 立项 |

## 维护规则

- **本文只管"有什么、什么状态、哪里验证"**；对标语义的验证状态在 [`compatibility-matrix.md`](compatibility-matrix.md)，架构解释在 [`architecture.md`](architecture.md)。同一事实出现两处时，以各自单一真相为准并互相链接。
- 新能力落地：先在本文对应域入表（⏳，注明触发条件），取得门禁证据后转 ✅ 并附脚本入口；行内证据一律指向**可运行的脚本或测试**，不写"看起来能跑"。
- 状态图例与 compatibility-matrix 保持一致（✅/⚠️/⏳）。
