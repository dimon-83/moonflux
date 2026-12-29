# moonflux 生产就绪度评估（快照）

> **定位**：对当前快照（P0–P29、FlowSpec v1 及其后续、README 决策 160–166）的**生产就绪度评估**——分级结论、支撑证据、会变成事故的缺口、以及不开发新功能即可执行的最小生产化清单。**规约依据**：AGENTS.md §10（证据与状态规范）；**边界声明**：本文是**评估**，不是能力承诺——能力状态的单一真相在 [`feature-matrix.md`](feature-matrix.md)，对标语义在 [`compatibility-matrix.md`](compatibility-matrix.md)，进度在 [`project-roadmap.md`](project-roadmap.md) 与 [`progress-board.md`](progress-board.md)。结论只对文末「评估方法与局限」列出的证据范围成立；未做的验证（压载 / 长稳 / 跨版本升级）不在此承诺。
>
> **日期**：2026-12-29 · 评估对象：P0–P29 + FlowSpec v1/后续 + 决策 160–166（本地 `gates.sh fast` 19/19，native 388 / wasm-gc 267 / js editor-kernel 14；本轮另跑 26 条 E2E 回归通过；CI 的 `full`/`full-linux` 配置见 §2，本轮未在本地重跑 full 全量）；历史交付项按维护规则回填第 2/3/4 节（复核留痕见 §5）。

## 1. 分级结论

- **受控场景下可以，但有明确前提**（内部管线、单机房、受信网络、有人看护、RF≥2，且接受 §3.8/3.9/3.11/3.12 的边界）：单集群数据面的耐久性、复制、故障注入与恢复证据较完整——应答前落盘、逐帧 CRC、撕裂尾截断恢复、副本逐字节一致、消费组至少一次无缺口；P36 的状态主题/进度续算、阶段 0–6 的统一交付、集群源/汇、DLQ、watermark 与 outbox 进一步补齐了运行时能力。**但“可以托付”依赖**：不能依赖无内容校验的同偏移副本、控制面与数据节点不得长期单侧失联、生产写对 ack/幂等有明确选择、保留/压实不得继承陈旧高 LEO 地板。
- **通用/对外/合规场景不可以**：剩余缺口既有工程/运维面（控制面无 quorum/VIP、发布/升级工程、全链路可观测、多租户资源治理、数据治理），也有数据面正确性边界（§3.8/3.9/3.11/3.12）。P21 ACL/审计、P24 无重启轮转、P25 压缩、P26 标量沙箱、P34 控制面 HA/备份/全量 Linux CI、P35 metrics/health、P36 状态迁移、阶段 0–6 的交付抽象都已落地，但**不能把“原先点名的开发缺口已清”理解为“现在可以对外承诺 SLA”**。
- **一句话**：在给定运维边界下它能替你**保住数据**，但还不能替你**值夜班**，也不能对外承担 SLA。

## 2. 够生产的部分（有可复现证据）

| 维度 | 事实 | 证据入口 |
| :--- | :--- | :--- |
| 耐久性 | 每批 append **fsync 后**才回应答（ack 即落盘）；每帧 CRC；撕裂尾/坏帧截断到确认前缀**且报告丢弃量**；索引可疑一律回退全扫、两路径逐字节一致 | `core/log`（`append` → `file.flush`）；`e2e-p8-storage.sh` |
| 复制正确性 | follower-pull；HW 单调（迟到低报忽略）；分歧截断报告丢弃量；副本逐字节一致（含 TLS 之下） | `e2e-p3/p7/p8`；`e2e-p12-security.sh` 腿 7 |
| 故障注入 | 杀 leader / 换主 / 控制面重启 / 撕裂尾 / 分区隔离 / 慢客户端——门禁全部可复现，含反例腿 | `scripts/gates.sh`；本轮 26 条 E2E 回归（p36–p91 相关脚本）通过 |
| 持续集成 | `fast`（当前 19 项：fmt/生成物/接口/四后端编译/双测试套件/算子构建）随推送在 **Linux** 运行；`full`（macOS）与 **`full-linux`（ubuntu，手动 `workflow_dispatch`）** 都运行完整 `scripts/gates.sh`（后者含 E2E）。**注意**：本文旧口径里“Linux 未跑过 E2E”已过时，`full-linux` job 已配置为跑完整套件；本轮未取得该 job 的新一次绿色运行证据 | `.github/workflows/ci.yml` |
| 连接器与流式源 | HTTP/文件/stdin 一次性源 + **MQTT 订阅源**（P19：手写 3.1.1、QoS 0、会话复用）+ **Kafka 消费源**（P20：手写锁定版本协议与 RecordBatch v2、CRC-32C 外部锚点、连接期版本探针）；汇：stdout / HTTP / MQTT / Kafka；门禁对端是独立 Python 实现（线上字节断言 + 批 CRC 校验） | `e2e-p1-connectors.sh`；`e2e-p19-mqtt.sh`；`e2e-p20-kafka.sh` |
| 授权与审计 | 四角色闭合表 + **按主题 grants**（P21：收窄不放大；无 grants 凭据行为不变）+ **`audit.log`**（拒绝/认证/生命周期，凭据永不入）；审计 append 即落盘、写失败 stderr 可见 | `core/auth.authorize_topic`；`e2e-p12` 腿 8–10 |
| 语义 | 至少一次且**无缺口**（重平衡窗内允许重复，文档化）；偏移是身份；真偏移（空洞两侧） | `e2e-p9-groups.sh`；`e2e-p14` 腿 9–11 |
| 安全面（**默认关闭，必须开启**） | 握手期认证 + 四角色闭合权限表 + mTLS（客户端强校验）；判定在分发入口一处、解析之前；凭据不入日志；**证书与凭据表按 mtime 热重载（P24）**——轮转是换文件而不是换进程，在途连接保留其身份，坏文件保旧并警告 | `e2e-p12-security.sh`；`e2e-p24-rotation.sh` |
| 可编程层 | WASM 算子沙箱（fuel 确定性预算、fail-closed、双后端字节级对拍）；mbel 规则热重载；版本化函数集；**不可信标量函数（P26，ABI v2）**——可选成对导出 + 节点注册表 apply 绑定 + 每调用 fuel，与 mbel `upper()` 逐字节对拍、无半批输出 | `crosscheck-operators.sh`；`e2e-p1-rules.sh`；`e2e-p6-functions.sh`；`e2e-p26-scalar.sh` |
| 性能基线 | 本地回环 produce ~116k recs/s（批 512×256B）；e2e 可见性 p50 ~189µs；批级 fsync 是成本来源，**批大小即吞吐旋钮** | `e2e-p17-bench.sh`；`benchmark produce/latency` |
| 编排与有状态处理 | FlowSpec 多规则/多结果、共享多 sink、topic/group source、aggregate（tumbling/hopping/session/count/sliding；collect/stddev；可选 HAVING）；state topic 本地/集群读写；cluster topic/group 主源与附加源 join；集群 DLQ；显式 watermark/EOF/idle 窗口关闭；per-sink outbox + 幂等键（opt-in） | 决策 160–166；`core/flow`；`e2e-p73`…`p91` |
| 可观测性基础 | `serve`/`sc`/`spu` 的 `--metrics-listen` 提供 `/metrics` 与 `/healthz`（含 HA standby 503；spu 带命令/错误计数与 hosted 分区/日志端/提交前缀/复制滞后 gauge）；`pipeline run` 的 `MOONFLUX_TELEMETRY=1` 输出每批 JSON 遥测；`run-log`/task stderr、运行表、审计日志、Web 任务/运行面板；**不覆盖** 算子级延迟/backlog/outbox/watermark 统一指标与分布式追踪 | `e2e-p35-metrics.sh`、`e2e-p94-observability.sh`、`p38`、`p40`、`p12` |

## 3. 会变成事故的缺口（不开发功能就一直在）

1. **控制面单点**（最大风险）：~~无 HA、无备份/恢复工具~~ **已收窄（P34，决策 74）**：`cluster metadata backup/restore`（可移植快照 + CRC-32C + 修订不回退）给了"磁盘损坏"一条退路；`sc --ha` 给了"进程死亡"一个替补（租约式 active/standby + epoch 围栏写入，接管在租约窗口内、旧 active 醒来后 STEPPED DOWN 且写不进去），门禁 `e2e-p34-sc-ha.sh` 12 腿。**仍然存在的边界**：无 quorum/共识（租约是带过期的共享文件，依赖共享目录）、**无虚拟地址**（客户端/节点要指向接管方的地址，VIP/LB 是外部的事）、SC 的内存态（节点表、组成员）不迁移——接管对数据面是一次控制面重启。SC 宕机仍等于消费组冻结、无新提名、无法建主题（数据面继续服务，P11 腿证实）。**2026-12-29 增补**：新增控制面灾备演练门禁 `scripts/e2e-p95-sc-dr-drill.sh`（3 腿）——备份快照后删除 SC 数据目录、恢复进新目录、启动新 sc，两个 spu 重新注册、放置重建、既有数据仍可读；**演练边界**：快照只覆盖控制面元数据（主题声明、函数集等），不包含节点/组成员内存态、消费组进度或数据面日志；多区域镜像与整站数据面备份明确未做（决策 78）。
2. **平台与工程面**：远端仓库已就位；**CI 已接线**——`fast` 在 Linux 上随推送运行，`full`（macOS）与 **`full-linux`（ubuntu，手动 `workflow_dispatch`）** 都配置为运行完整 `scripts/gates.sh`（`full-linux` 含 E2E；旧快照里“Linux 未跑过 E2E”已不成立）。**仍然存在**：唯一产物仍是 debug 构建；无版本/打包/安装/升级面，跨版本兼容与滚动升级未测；本轮未在本地重跑 full 全量。
3. **可观测性**：~~无 metrics、无健康端点~~ **已交付（P35，决策 76）**：`serve`/`sc` 的 `--metrics-listen` 提供 `/metrics`（连接数、按命令码/错误码的计数、主题/分区/成员 gauge、`uptime_ms` 只报告）与 `/healthz`（200/503，检查是**真读**：元数据可加载、已应用拓扑、以及 HA 下"我是否持租约"——standby 报 503 + `lease:failed`，负载均衡据此不导流）。**2026-12-29 增补**：`spu` 复用同一 `--metrics-listen` 端点（命令/错误计数、连接数、hosted partitions/leaders/log_end/committed/replication_lag gauge）；`pipeline run` 在 `MOONFLUX_TELEMETRY=1` 时向 stderr 输出每批 `pipeline_batch` JSON（records_in/out、dead_letters、批次累计），stdout 保持纯数据；runner 仍通过 run 表 + run-log + 子任务 stderr 可观察。门禁 `scripts/e2e-p94-observability.sh`（3 腿）。**仍存边界**：算子级延迟、outbox/watermark 指标、consumer lag 的集中指标面与 OpenTelemetry/分布式追踪没有统一；runner 没有自己的 `/metrics`。**剩下的运维事**：告警规则、抓取周期、长期存储由操作员决定；本仓库只保证**事实可读**。
4. **合规面**：~~按主题/用户的 ACL 与审计日志~~ **已交付（P21，2026-09-25）**；~~证书轮转~~ **已交付（P24：mtime 热重载，新连接用新材料、在途连接不受影响）**；**SASL 为边界声明而非缺口**（决策 48：token-over-TLS 覆盖同一威胁，明文端口由启动警告明示；Kafka 连接器侧的 SASL/TLS 是互操作候选）。**仍缺**：没有用户/团队/租户管理、SSO/OIDC/LDAP；审计只覆盖认证/授权拒绝与主题生命周期，不是完整数据访问/工作区活动审计；无静态加密/KMS 记录；无租户级配额与隔离。
5b. **有状态管道的迁移**：~~未立项~~ **已交付（P36，决策 77）**：状态随复制走 + 进度标记 + `--resume`，门禁 8 腿；边界见 [`state-migration.md`](state-migration.md) §3（副本新鲜度、无键空间再均衡、不是分布式事务）。
6. **容量与成本**：单线程每进程（容量按主题/节点手工切分）；~~无批压缩~~ **Kafka 侧已交付（P25：DEFLATE 进 `core/codec`、gzip 双向、炸弹上界）**，**自有 MFS 帧与段文件仍不压缩**（决策 49 的显式边界而非遗漏——压自有协议要先重定义预算语义）；单机 `serve` 恒 RF=1，**不能当生产数据面**（生产须 `sc` + `spu`，RF≥2）。
6b. **平台细节**：~~macOS 的 `fsync` 只到驱动缓存~~ **已修（P34，决策 75）**：`mf_fs_flush` 在 Apple 平台走 `F_FULLFSYNC`（`ENOTSUP`/`EINVAL` 回落 `fsync`），`moonflux doctor` 报告所用原语、`e2e-p8-storage.sh` 按平台断言——"ack 即落盘"现在在两个平台上都成立，而 Linux 侧的全量门禁由 `full-linux` job 提供（回到第 2 条）。
7. **运维手工性**：无随仓库交付的 K8s operator/Helm 或 systemd 单元（有 `deploy/docker` 示例与工程外部署示例）；压实需配置 `MOONFLUX_COMPACT_MS`（默认关闭，可后台化）；`pipeline run`/runner 的 SIGTERM 优雅停止与 stopped/offline 区分已实现（P37-2），但无滚动升级、排空/drain 或自动扩缩容。
8. **等长异内容分歧既不识别也不恢复**（2026-10-15 勘误 E1，**正确性缺口**）：换主分歧只覆盖"本地尾部比 leader 更长"——判定是纯 LEO 比较（`core/replica.resolve_rejoin`），拉取请求只带 `from = my_leo`（重叠前缀永不重读），水位 `HW = min(各副本最近上报 LEO)` 是纯数字。于是一个副本可以在**记录数相同、字节不同**的日志上被算作"已同步"：已提交前缀内的记录可以在同偏移处是另一份内容。实测见 `scripts/probe-equal-leo-divergence.sh`（探针，非门禁）：`offsets -> 5 5`、无 divergent 报告、副本字节不一致、`--from 3` 在 leader 读 `L3/L4`、在 follower 读 `X3/X4`。**对第 1 节的判断意味着**："受控场景下可以托付数据"这条结论现在要先减去一个前提：**不能依赖"两个副本的同一偏移是同一份数据"**——即故障切换后按提交读续读的消费者可能读到内容被替换过的偏移。识别与恢复机制（逐帧内容锚 + 前缀摘要链 + 二分回滚 + 内容锚水位 + 已提交分歧 fail-closed）见 `项目申报.md` 同名小节与 `docs/compatibility-matrix.md` 勘误 E1。**（2026-10-17 已修补第一版）** 内容探针已落地：跟随副本每 8 轮用一轮按记录逐偏移比较一帧，检出等长异内容后回滚到首个检出帧并重新复制（`apps/cli/node.mbt` 的 `verify_prefix_once`；门禁 `scripts/e2e-p3-replication.sh` 第 5 段；探针 `scripts/probe-equal-leo-divergence.sh` 契约已翻转）。**仍存**：检出前的窗口内分叉记录仍可能已计入提交前缀（水位仍是纯数字）；无二分定位（回滚到首个检出帧、多轮收敛）；无前缀摘要链；G2/G5 未闭环。

9. **与控制面失联的旧 leader 仍接受写入（双主窗口）**（2026-10-17，**正确性缺口，此前未留档**）：leader 身份是节点**本地状态**——`apps/cli/node.mbt` 的请求路径只问 `host.is_leader()`，而自降发生在**控制面心跳应答告知之后**（心跳处理器打印 `stepped down: {leader} leads {partition} now, this node follows`）。因此在"新 leader 已提升"与"旧 leader 收到下一次心跳"之间（或旧 leader 与控制面网络分区期间），旧 leader 会继续接受 produce 并分配偏移。数据面**没有 leader epoch，也没有 fencing token**（AGENTS P3 把"无 epoch"定为对标事实，代价就是这里），控制面 HA 的 epoch 围栏只覆盖**元数据写入**，不覆盖数据面。**门禁侧同样没有断言**：`ERR_WRONG_ROLE`（非 leader 写入被拒）只出现在 `core/client/protocol.mbt`、`apps/cli/node.mbt` 与 `apps/cli/metrics.mbt` 中，`scripts/e2e-*.sh` 里没有任何一条腿断言"向跟随者写入必被拒绝"，也没有任何一条构造"分区后的旧 leader 继续写入"。既有 `e2e-p3-failover.sh` 覆盖的是**进程停摆后回归自降**（SIGSTOP / kill -9），那需要旧 leader 先停下来——分区不要求它停。**这意味着**：第 1 节的"受控场景下可以托付数据"还依赖一个运维前提——**控制面与数据节点之间的网络不能长时间单侧断开**；单侧断开时 HW 只由副本上报的数字决定，双主写入会产生勘误 E1 之外更难恢复的分歧（两条不同偏移序列都自称已提交）。**最小闭环**：给数据面下发租约或 fencing token 使旧 leader 的写入可被证伪地拒绝（或明确"单一控制面 + 人工隔离"的运维边界并把它写进最小生产化清单），并补两条门禁腿：非 leader 写入被拒；分区后的旧 leader 不再接受写入。

10. **`--resume` 路径在状态提交之后、Sink 投递之前退出（静默丢交付）**（2026-10-17，**正确性缺口，此前未留档**）：`apps/cli/rules.mbt` 的 `apply_nodes` 在返回输出**之前**执行 `ctx.commit`，因此"Sink 已写而状态写失败"这一顺序不存在（提交失败则 Sink 不被调用）；但**反向顺序的两条路径语义不一致**。长跑路径（`pipeline.mbt` 的 `group_source_loop`、`cluster_topic_source_loop` 与不带 `--resume` 的 `topic_source_loop`）对同一批做指数退避重试，批次仍在源主题可重放；而 **`--resume` 路径**（`topic_source_loop` 在 `apply_nodes(..., progress = Some(next_cursor))` 之后调用 `sink.flush`）一旦刷新失败即 `fail(...)` 退出，重启时从进度标记继续，**该批永远不会到达 Sink**。这条路径既无文档说明也无门禁覆盖（`scripts/e2e-p36-state-migration.sh` 与 `scripts/e2e-p47-poll-retry.sh` 都没有构造它）。**这意味着**：第 1 节的"至少一次、投递无缺口"在 `--resume` 模式下不成立——缺口恰好出现在"状态与进度已提交、Sink 未收到"的那一批。**最小闭环**：写清提交与投递的顺序或幂等性（Sink 确认之前不推进进度标记，或为 Sink 定义幂等键并允许重放），并补一条门禁腿：Sink 在提交之后失败时，重启后该批仍会到达 Sink。**（2026-12-29 复核：已解决）** 决策 145 已将状态提交移到 sink flush 成功之后；阶段 0 统一 `BatchDelivery` 后，`--resume` 路径与其他主源循环一样走 sink-first（`e2e-p69-commit-order.sh` 回归）。本条保留为历史；sink 成功后、状态/outbox 提交前崩溃的重复由 §3.15/outbox 与接收端幂等键处理。

11. **Produce 应答是 leader 本地应答，不等复制（acks=1，无 quorum ack）**（2026-10-17，**正确性缺口，此前未留档**）：`apps/cli/serve.mbt` 的 `dispatch_produce` 在 `log.append`（落盘）之后立即回 `CMD_OK`，`apps/cli/node.mbt` 的 `CMD_PRODUCE` 分支随后只调 `sync_leader_leo()` 更新水位算术，**没有任何"等到 HW ≥ 所写偏移再应答"的模式**。因此 leader 在副本尚未拉取前死亡并被一个落后 follower 取代时，已应答的尾部被 `truncate_to_boundary` 截断——**生产者收到过 ack 的记录会消失**。"先落盘后应答"（生产就绪度 §2）与"至少一次"（决策 32）合起来会被读成"ack 即安全"，而机制只保证"ack 即写入 leader 本地日志"。`e2e-p3-failover.sh` 的"kill -9 记录守恒"验证的是**已复制**记录的守恒，不覆盖"ack 之后、复制之前"的窗口。**最小闭环**：明确 ack 语义（leader 本地持久化，等同 Kafka acks=1），或增加"等待已提交"的应答模式，并补一条门禁腿：ack 之后 leader 即刻死亡，ack 过的记录要么可读、要么有结构化说明。**（2026-10-17 已修补一半）** 增加 `produce --wait-committed [--wait-ms N]`：发送成功后轮询 `CMD_OFFSET_INFO`，直到水位覆盖本批（`hw >= base+count`）才返回成功；超时以结构化错误失败并给出 `hw/leo/目标偏移`（`apps/cli/produce.mbt` 的 `wait_for_committed`）。门禁 `scripts/e2e-p3-replication.sh` 第 5 段两条腿：跟随副本存活时等到水位并打印覆盖范围；跟随副本停机时按名失败。**仍存**：默认 ack 仍是 leader 本地应答，`--wait-committed` 是调用方的显式选择；"ack 后 leader 即刻死亡"的截断仍可能发生在未使用该开关的调用方身上。**（2026-12-29 契约产品化）** `serve` 与 `spu` 启动时打印 `ack semantics: leader-local fsync (acks=1)` 并指向 `--wait-committed`，CLI 用法行同样标注默认 ack；门禁 `scripts/e2e-p93-ack-contract.sh`（3 腿）。默认值是明确的产品契约而非待猜行为；需要更强保证的调用方必须显式等待水位（或依赖接收端按幂等键去重）。

12. **保留与压实的地板继承破损的纯数字水位（勘误 E1 的二阶后果）**（2026-10-17，**正确性缺口，此前未留档**）：`apps/cli/node.mbt` 的 `PartitionHost` 注释写明"leader 的地板是它的 ledger 高水位"，而该水位是 `min(各副本上报 LEO)`（无存活过滤、无内容校验）。当离线副本的陈旧高 LEO 把 HW 抬高时，保留与压实会删除**从未真正复制到存活副本的数据**。即内容锚水位不仅是读正确性的前提，也是**存储安全**的前提，二者必须一起修。**最小闭环**：内容锚水位落地后，保留与压实的地板取"已核验一致的前缀"，并把"陈旧高 LEO 不得抬高地板"作为门禁断言。

13. **迟到记录"按名拒绝"是整批失败即关闭，无降级路径**（2026-10-17，**正确性/可用性缺口，此前未留档**）：`apps/operator-topwords` 对落在已关闭窗口的记录返回结构化错误；状态算子失败即关闭 ⇒ 该批无 sink 输出、无状态写；长跑路径对含该记录的批做无限退避重试（批内永远带着那条迟到记录），或按一次性语义直接退出。于是任意乱序或迟到的输入都会使管道停摆或空转，没有"跳过迟到记录并计数"、侧输出或死信的降级路径；且 `docs/operator-abi-v3-state.md` §5/§6 写"迟到默认计入并重发"，与实现的"按名拒绝"相矛盾（文档漂移）。**最小闭环**：为迟到定义可配置策略（拒绝/丢弃并计数/侧输出），让"单条迟到"不再等于"整批失败"，并修设计稿与实现的三处漂移。**（2026-12-29 复核：已解决）** 阶段 5 为聚合窗口增加了显式 watermark/EOF/idle 关闭（决策 165）；随后为 `std.aggregate` 与 `std.threshold-run` 增加 `late:"drop"`（跳过晚到行、per-key 计数持久化；聚合输出窗口带 `late_dropped`，threshold-run 状态带 `dropped`），FlowSpec 的 aggregate/consecutive 规则暴露该策略，默认仍为 `late:"reject"`（按名拒绝整批）。设计稿与实现的三处漂移已同步到 `docs/operator-abi-v3-state.md` §5/§6。门禁 `scripts/e2e-p92-late-drop.sh`（3 腿）。**边界**：`std.topwords` 仍只有 reject（其状态文本不带计数）；无通用 DLQ/侧输出迟到路径。

14. **明文 HTTP 出站无期限（与"出站调用必须携带期限"的纪律不符）**（2026-10-17，**健壮性缺口，此前未留档**）：`apps/connectors/connectors.mbt` 的 `http_exchange` 在 `https` 分支走 `https_exchange`（有 `HTTP_HANDSHAKE_TIMEOUT_MS` 与 `HTTP_IO_TIMEOUT_MS`），而 `http` 分支 `TcpStream::connect` 后 `send_all`、再 `recv` 到 EOF，**循环内无任何读期限**；`http_get`（http 源）与 http 汇都走这条分支。对端接受连接后不关闭响应时，源或汇被挂住，只能等进程被杀——这正是 AGENTS P12"出站调用必须有期限"要防的情形，只是该纪律此前只落在 TLS 与 callout 上。**最小闭环**：给明文分支加读写期限（或明确"明文 http 仅用于测试"并从生产源/汇排除），并补一条门禁断言：对端接受后不发送时按期限结构化失败。**（2026-10-17 已修补）** 明文分支设置 `SO_RCVTIMEO` 与新增的 `SO_SNDTIMEO`（`adapters/net-native` 的 `set_send_timeout_ms` / `set_recv_timeout_ms`），超时按名失败并写明"对端接受后未读/未完成响应"；期限由 `MOONFLUX_HTTP_TIMEOUT_MS` 配置（默认 30 s，非法值回落默认而不是关闭期限）。门禁 `scripts/e2e-p1-connectors.sh` 末段：对端接受后不应答 ⇒ 运行在 300 ms 内以 `timed out after 300 ms` 失败；适配器层另有两条白盒测试钉住"静默对端变错误"与"负值被拒"。

15. **outbox/effectively-once 是 opt-in，不是默认事务**（阶段 6，决策 166）：`delivery.outbox:true` 才启用每 sink 进度与幂等键，且必须有 `state.topic`；每 sink 成功后的完成标记是单独状态 append，sink 写入成功但标记未提交前崩溃仍可能重复，需要接收端按 `moonflux-idempotency-key`/`X-Moonflux-Idempotency-Key` 去重。HTTP 与 topic sink 已覆盖；MQTT/Kafka 的幂等键转发未单独验证。没有事务性 produce/多 sink 原子提交（决策 78 显式不做）。
16. **状态键空间没有按算子/节点命名空间**：`StateContext` 的状态键是记录 key；多个 stateful 节点共用状态主题时会共享键空间，watermark/EOF 会把所有非宿主状态键交给 capable 聚合节点（决策 165 的边界）。需要每节点状态前缀和键空间再均衡；当前无跨节点键空间 shuffle。
17. **资源治理与多租户隔离不足**：当前只有主题级 ACL/grants 与进程/沙箱隔离；无租户模型、CPU/内存配额、cgroup 限制、准入控制、限流、熔断、租户公平调度。单进程单线程，容量按主题/节点手工切分；无自动扩缩容、分区自动扩展或滚动升级。
18. **全链路可观测性与治理**：`serve`/`sc`/`spu` 都有 `/metrics` + `/healthz`；pipeline 有 opt-in 的每批结构化遥测（`MOONFLUX_TELEMETRY=1`）；但无分布式追踪、无算子级延迟/backlog/outbox/watermark 指标、无内置告警/集中日志；无数据目录/血缘、字段级影响分析、DQ 指标与规则引擎、归档/冷热分层/合规删除。schema 仍是声明/编译期校验，不是运行时 DQ 框架。
19. **FlowSpec 与批任务边界**：FlowSpec 已支持多规则/多结果、group/topic source、aggregate 等；但完全无本地 `data-dir` 的 cluster-data FlowSpec 执行目标未实现，`watermark`、`delivery.outbox` 尚未在 FlowSpec 暴露，`view`/Mesa bridge/多步 DAG/batch 未实现；cron/增量游标仅有设计稿（决策 154），未实现。

## 4. 最小生产化清单（不开新功能，配置与运维可补）

- [ ] 拓扑：`sc` + ≥2×`spu`，RF=2；**不用**单机 `serve` 承载生产数据
- [ ] 安全：`auth.json`（TLS + token）+ 角色分离（写/Root 最小化）；网络边界隔离
- [ ] 备份：定期快照 SC 的 data dir（一个 `metadata.json`）；接受"SC 挂掉期间协调面短暂停"
- [ ] 看护：外部编排（容器/外部 systemd 单元）+ 日志采集；抓取 `serve`/`sc` 的 `/metrics` 与 `/healthz`，配置外部告警；用 CLI 轮询消费滞后/水位
- [ ] 交付：关键 sink 启用 `delivery.outbox:true` 并要求接收端按幂等键去重；window 业务按需设置 `watermark.eof_flush`/`idle_ms`（FlowSpec 目前需在 PipelineSpec 配置）
- [ ] 状态：多个 stateful 节点共享状态主题时避免撞 key，或暂按单状态算子/已分桶 key 部署；实施前复核 §3.16
- [ ] 调优：按负载调大生产批（吞吐 ↔ fsync 成本）；配置 `MOONFLUX_RETAIN_*`/`MOONFLUX_COMPACT_*`；窗口/outbox 状态主题容量预留
- [ ] 已知接受项（书面化）：**自有协议不压缩**（P25 边界）、SASL 未做（token-over-TLS 替代）、无 exactly-once/事务（决策 78；outbox+幂等键为 opt-in）、无跨集群镜像/多区域（决策 78）、无多租户资源配额、组随 SC 停机冻结、升级 = 停机重启（同版本协议 v2）

## 5. 评估方法与局限

- **已做**：通读耐久性关键路径（`core/log` 的 append/flush/恢复/压实）；结论逐条回链门禁腿或实测（P17/P18 的基准与洞实验）；对平台级事实（fsync 语义、无端点、无信号处理）做了源码核对。
- **未做（不在此承诺）**：压载与长稳（无 soak/longevity 测试）、混载下的延迟抖动分布、本轮未在 Linux/生产内核上重跑完整门禁（CI 已配置 `full-linux`）、跨版本升级/滚动升级、磁盘满 / fd 耗尽 / 时钟回拨等极端场景的注入。
- **使用方式**：把本评估当**上线评审的输入清单**，不要当通过证书；每轮里程碑收口后复核（与 [`progress-board.md`](progress-board.md) 同步）。
- **本轮复核（2026-09-25）**：按维护规则复核第 2/3/4 节并回填 P21–P26 的交付项（ACL/审计、证书轮转、Kafka 侧压缩、ABI v2 标量）；第 1 节的分级结论随之改写（开发缺口已清，剩下的是运维与工程面）。**未重新评估**的是第 3 节第 1/3/6/7 条（控制面单点、可观测性、fsync 语义、运维手工性）——它们与 P22–P26 无关，仍然成立。
- **本轮复核（2026-09-27）**：CI 接线后按证据更新 §2（新增"持续集成"行）与 §3 第 2 条——Linux 从"从未验证"收窄为"**fast 层已验证**"（四后端编译 + 双测试套件在 ubuntu 上通过，run `36324100660`），但 31 条 E2E 腿仍只在 macOS 上跑。缺口等级未变（仍不可对外），变的是**可证伪的范围**：上一轮这里写的是"CI 未接线、Linux 从未验证"两句声明，现在它们各自有了清单与边界。
- **本轮复核（2026-10-10）**：P27（编辑器函数集 UI）、P28（后台压实加入维护节拍）、P29（SDF 示例集应用案例与 Studio 提案）均未触及第 2/3 节的结论——前两者是产品面与存储运维面的收口，后者是**对标表达能力的压力测试**：它产出的 9 条缺口（服务内键控状态、窗口/水位、SQL、arrow-row state、Rust 工具链、split 拓扑、topic 源、函数集本地创建、云侧连接器）里只有最后一条是平台缺口，其余都是有意的范围边界。**对生产就绪度的判断不变**：能在受控场景托付数据，不能对外承担 SLA。
- **本轮复核（2026-12-29，统一口径）**：对照当前 `feature-matrix.md`、`.github/workflows/ci.yml`、`scripts/gates.sh` 与阶段 0–6 实现重核：① 更新 §1/§2 中“无可观测端点 / Linux 未跑 E2E / 门禁 54 步”等过期口径——metrics 仅 serve/sc 已交付、`full-linux` job 已配置跑完整 `gates.sh`、本地 `fast` 为 19/19；② 补充阶段 0–6 的交付面与 §3.15–19（outbox opt-in、状态键空间、资源/多租户、全链路观测/治理、FlowSpec 边界）；③ 更新已解决项：`--resume` 状态提交先于 sink 的缺口已由决策 145 + 阶段 0 统一 `BatchDelivery` 关闭，明文 HTTP 出站期限已修（§3.14）；④ 保留历史未闭环项：控制面 quorum/VIP、E1 内容锚水位/保留地板、旧 leader 双主窗口、默认 ack 语义、迟到记录降级、发布/滚动升级与长稳。**结论仍为：受控单集群可托付但依赖明确运维前提；对外/合规/多租户 SLA 尚不可。**

## 维护规则

- 评估只对快照日期成立；里程碑收口时复核第 2/3/4 节并更新日期。
- 第 3 节的缺口被补齐（或第 4 节清单执行完毕）时，在本文留痕并回链证据；不删历史结论。
