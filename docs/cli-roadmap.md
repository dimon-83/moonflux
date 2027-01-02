# moonflux CLI 命令工具规划（对标 Fluvio CLI）

> 定位：CLI 是 moonflux 的产品化入口，也是 PipelineSpec 的权威编译/执行器（README 决策 5 spec-first）。
> 本文档盘点现状、对标 Fluvio CLI 命令面（评估报告第二章各节实录）、给出缺口的分阶段映射与设计原则。
> **边界声明**：本规划不改变当前 P2（WASM 算子沙箱）进行中的工作；各命令批次在实际启动时按惯例立 ticket（`.scratch/moonflux-p{N}/issues/`）。

## 1. 现状（已交付，P0–P12 门禁全绿）

单二进制多子命令形态（`apps/moonflux`，AGENTS.md §1.2 的"单程序多子命令"设计），构建产物
`_build/native/debug/build/apps/moonflux/moonflux.exe`（`moon build --target native` 的产物；门禁脚本默认测它，
`MOONFLUX_EXE` 可覆盖——**别**把门禁指向一个恰好存在的 release 二进制，那曾让一次门禁跑在上一轮的构建上）：

| 命令 | 语义 | 门禁证据 |
| :--- | :--- | :--- |
| `produce --topic T --file F [--data-dir D \| --remote host:port]` | 文件源 → 本地日志追加 / 经 `serve` 远端追加 | `scripts/e2e-p0.sh` |
| `consume --topic T [--from N] [--data-dir D \| --remote host:port]` | 打印 `offset\ttimestamp\tkey\tvalue`；任意 offset 重放 | `scripts/e2e-p0.sh`（`--from 7`） |
| `serve --data-dir D --listen host:port` | TCP 帧协议服务（v2 握手 + 每请求热规则重载） | `scripts/e2e-p0.sh`、`scripts/e2e-p1-rules.sh` |
| `pipeline plan -f spec.json` | spec 编译 + 线上差异预览（不落盘） | `scripts/e2e-p0p.sh` |
| `pipeline apply -f spec.json` | 发布期静态检查（mbel）+ 落盘 `topology.json` | `scripts/e2e-p0p.sh`、`scripts/e2e-p1-rules.sh` |
| `pipeline run [--spec P] [--name N]` | 单进程执行编译拓扑（source → topic → transform → sink） | `scripts/e2e-p0p.sh`、`scripts/e2e-p1-connectors.sh` |
| `flow plan\|apply\|list\|run` | FlowSpec v1：规则编译为 catalog 算子 + append-only 结果日志 + webhook dispatch；`result_bus` 额外生成 Result Event 变换与投影任务（`<flow>-p<i>`） | `scripts/e2e-p61-flow-cod.sh`、`scripts/e2e-p189-result-bus.sh` |
| `mcp serve\|config` | MCP 服务器（stdio / Streamable HTTP，现代 2026-07-28 + 旧版握手）与客户端配置生成；工具白名单 14 个，默认只读、plan→apply 两段式、`consume_preview` 有界 | `scripts/e2e-p191-mcp-stdio.sh`、`scripts/e2e-p192-mcp-skills.sh`、`scripts/e2e-p193-mcp-http.sh` |
| `skill list\|show\|render\|export` | 版本化 Skill 目录：清单/参数 Schema/模板渲染（真实 parser 校验 + plan）/SKILL.md 导出 | `scripts/e2e-p192-mcp-skills.sh` |

- 实现文件：`apps/moonflux/{main,produce,consume,serve,pipeline,rules,store}.mbt`；数据布局 `<data-dir>/topics/<topic>/partition-0.log`，应用状态 `<data-dir>/topology.json`。
- 已知现状缺陷见 §5 勘误（含 `usage()` 帮助文本滞后）。

### 1.1 安全面 flags（P12，决策 35）

凭据与传输是**进程级**配置，落在每个需要出网/收网的命令上，语义一致：

| flag | 作用 | 环境变量回退 |
| :--- | :--- | :--- |
| `--token T` | 该连接展示的凭据（角色由服务端的凭据表决定，客户端不声明角色） | `MOONFLUX_TOKEN` |
| `--tls-ca P` | 信任锚；**出现即启用 TLS**（没有"--tls 开关"式的旗标：没有锚就没有可默认的信任） | `MOONFLUX_TLS_CA` |
| `--tls-cert P` / `--tls-key P` | 本进程的证书与私钥（双向 TLS 时服务端要求）；节点进程同时用它们**服务**自己的端口 | `MOONFLUX_TLS_CERT` / `MOONFLUX_TLS_KEY` |
| `--tls-require-client` | **仅服务端**（`serve` / `spu` / `sc`）：要求对端出示证书 | — |

要点：① 客户端**永远校验证书**（`VERIFY_PEER` + 主机名钉住）——"装了 CA 却不校验"比不做 TLS 更糟；② 没有凭据/CA 时行为与 P11 完全一致，但启动**明说**当前模式；③ 节点进程（`spu`/`sc`）用同一套 flags 既服务又出站，`PeerLink{token, tls}` 贯穿所有节点间调用；④ 消费组成员（`consume --group`）从环境读同一组变量——成员可能是 CLI 调用，也可能是被环境配置的进程，两者都要能连上 TLS 控制面。

## 2. 对标基准：Fluvio CLI 命令面（评估报告 §2.x 实录）

> 在线索引：[Fluvio CLI overview](https://www.fluvio.io/docs/fluvio/cli/overview)（cluster start / topic create·list / produce / consume / partition list / cluster spu list / SmartModule / benchmark 等）；本节各命令语义以评估报告对应章节（离线、已核验）为准。

| 命令族 | 代表命令 | 报告依据 |
| :--- | :--- | :--- |
| 集群生命周期 | `fluvio cluster start --local/--k8`、`check --fix`、`status`、`shutdown`、`delete`、`upgrade`、`resume`、`diagnostics` | §2.10.1–2.10.3 |
| Topic 管理 | `fluvio topic create/list/describe/delete`、`add-partition -c N`、`--dedup` | §2.2.2–2.2.4、§2.7 |
| 分区观测 | `fluvio partition list`（LEADER/REPLICAS/SIZE/HW/LEO/LSR 列） | §2.2.3 |
| 生产 | `fluvio produce <topic>`（stdin 逐行 / `-f` / `--raw` / `--key-separator` / `--delivery-semantic`） | §2.3.4 |
| 消费 | `fluvio consume`（起点 `-B/-H/-T/--start`、终点 `--end`、`-p/-A`、输出 `-O/-F`、`-d` 读完退出） | §2.4.5 |
| 消费偏移 | `fluvio consumer list/delete`（托管偏移，无消费组） | §2.4.4 |
| SmartModule | `fluvio smartmodule create/list/watch/delete/test`；收/发挂算子 `--smartmodule/--transforms` | §2.6.2、§2.6.4 |
| Profile | `fluvio profile add/switch/rename/delete/sync/export`（`~/.fluvio/config`） | §2.10.5 |
| SPU/SPG | `fluvio cluster spu register/unregister/list`；`spg create` | §2.10.4 |
| 镜像 | `fluvio remote register/export`、`home connect`、`topic create --mirror` | §2.8.2 |
| 基准工具 | `fluvio benchmark`（producer 吞吐 + 延迟直方图） | §2.12 |
| Pipeline（moonflux 先行项） | `fluvio pipeline apply/plan/delete -f`（报告建议形态，参考系统尚无） | §6.3.3 路线 2 |
| 插件机制 | `fluvio-<cmd>` 外部插件（hub/cdk 即经此路径） | `docs/fluvio-reference-guide.md` §2、报告 §2.1 |

**差异说明**：Pipeline 命令族是 moonflux 的先手（P0′ 已交付 `apply/plan/run`，报告 §6.3.3 路线 2 只给出 apply/plan/delete 三形态）；其余命令族 moonflux 均处空白或雏形，见 §3。

## 3. 缺口 → 分阶段映射

### 3.1 现在可做（无新内核依赖，可与 P2 并行）

| 命令 | 对标 | 前置 / 说明 |
| :--- | :--- | :--- |
| `topic create/alter/list/describe/delete` | §2.2.3、§2.2.4 | 无（现有 `<data-dir>/topics/` 布局即可）；命名校验复用 `core/spec.valid_topic_name`；list/describe 先输出本地可见字段（分区数=1、段大小、水位），retention/compression 等字段待 P3 元数据 |
| `consume` 对标补齐 | §2.4.5 | 起点/终点 `-B/--beginning`、`-H/--head N`、`-T/--tail N`、`--end N`（现仅 `--from N`）；输出 `-O json/table`、`-F` 模板（现为固定 TSV）；`-d` 读完退出在本地路径即现行为 |
| `produce` 输入形态补齐 | §2.3.4 | stdin 逐行（`produce <topic>` 无 `-f` 时）、`--key-separator`、`--raw`；connectors 已有 stdin/file source 可复用 |
| `profile` 连接配置 | §2.10.5 | 多环境 profile（本地文件，如 `~/.moonflux/config` 或 data-dir 内），替代每次裸传 `--remote`；`sync k8\|local` 属远期 |
| `pipeline delete` | §6.3.3 路线 2 | 删除 topology.json / 取消执行；补齐报告建议的 apply/plan/**delete** 三形态 |
| `codec` 协议工具 | §4.4.2（P1 行"codec 校验/编解码 CLI"） | 帧/批解码与校验子命令；能力已在 `apps/vectortool` 内，提升为正式子命令即对标完成 |
| 帮助与用法 | —（自身质量项） | `usage()` 补 `pipeline` 与各命令帮助（§5 勘误 1）、增加 `--help` 非错误退出 |

### 3.2 P2 伴随项（WASM 算子沙箱）

- `pipeline plan/run` 与 spec 校验对 wasm transform 的呈现（capability 标记 `wasm-p2`）——**已含于 P2 ticket 17**；
- 算子管理雏形：`operator create/list/delete`（对标 `fluvio smartmodule create/list/[watch/]delete`，§2.6.4）——**本规划新增提议，尚未立 ticket**；命名与注册目录约定随 P2 收尾确定；
- 消费挂算子：对标 `fluvio consume --smartmodule`（§2.6.2，SPU fetch 路径执行）——与 README 决策 10（规则作用于消费路径）同构，wasm 算子作为 mbel 表达式并列的 transform 类型。

### 3.3 P3（控制面就绪后）

- `partition list`：对标 §2.2.3 列集；依赖多分区与元数据（compatibility-matrix 行 10）；
- `topic add-partition -c N`：对标 §2.2.4；依赖多分区；
- `consumer` 托管偏移管理（list/delete）：对标 §2.4.4；moonflux 偏移托管语义本身属 P3（compatibility-matrix 行 11）；
- `cluster`/`spu` 命令族：随"单程序多子命令 all-in-one / sc / spu"拆分落地（AGENTS.md §1.2），本地多进程即最小集群；对标 §2.10.1–2.10.4，其中 K8s 专有项随 P4 可选部署；
- `benchmark`：对标 §2.12（producer 基准先行，consumer 基准参考系统亦未发布）；
- （远期、未排期）镜像命令族：对标 §2.8.2，依赖多集群能力。

#### 3.3.1 落地回填（2026-09-16，P3 达成）

已交付（命令面与证据）：
- `topic create --name T [--partitions N] [--replication-factor R] --remote SC` / `topic list` /
  `topic delete --name T`：声明式主题管理，写元数据 store（`<sc data-dir>/metadata.json`，
  版本单调、重名与非法名写入前拒绝）；门禁 `scripts/e2e-p3-metadata.sh`。
- `cluster nodes --remote SC`：在线节点（id:role、地址、LEO）；
  `cluster status --remote SC`：节点 + 主题 + **每分区 leader/副本数/水位**（水位向 leader 问，
  不是 SC 的记忆）；`cluster leader --topic T` / `cluster offsets --topic T`：放置与水位查询。
- `spu --id A --listen host:port [--data-dir D] [--sc SC]` 与 `sc --listen host:port`：
  节点形态（`serve` 保留为全在一体形态，向后兼容）。

仍未交付（属 P4 或后续）：
- ~~`partition list`~~、~~`cluster spu list` 完整字段~~、~~`profile`~~ —— **已于 P23 交付**（见 §3.3.4）；
  `consumer` 托管偏移（矩阵 #11 另一半）由 `group list/describe/commit` 承担（P9/P22）；
  SmartModule/算子管理命令族已随 P5 交付（`operator verify/describe/list`）。

#### 3.3.4 落地回填（2026-09-25，P23 达成）

- `partition list --topic T --remote <sc|serve>`：平表 PARTITION/LEADER/REPLICAS/HW/LEO——
  **纯客户端组合**（topic list 定分区数 → 每分区 LEADER + OFFSET_INFO），集群与单机（serve 自
  P22 起应答 LEADER/OFFSET_INFO）同一实现；无 leader 显 "election pending"、不可达显 "?"。
  顺带补齐 serve 的 `CMD_OFFSET_INFO` 臂（该命令对 serve 此前从未通过——`cluster offsets`
  与 `group describe` 的滞后列在单机因此可用）。
- `cluster spu list --remote SC`：SPU/ADDRESS/ROLE/LEO/HOSTED-PARTITIONS/TOPICS——注册表
  加**客户端组合**的承载计数（逐分区 LEADER 视图里数副本归属）；**每节点磁盘字节需要节点
  上报（协议加法段），缺位留痕而非用 leader 侧字节冒充**。
- `profile add|list|use|remove`：命名连接档案（`$MOONFLUX_CONFIG` 或 `~/.moonflux/config`，
  原子写、损坏即报错、未知字段拒绝）；`resolve_remote` 单点解析——显式 `--remote` 优先 →
  current profile → 报错说明三条路。**档案不是凭据库**：携带 token 的档案在加载期按名拒绝
  （凭据已有 --token / MOONFLUX_TOKEN 两条口径，第三条静默口径是替用户做的安全决定）。
  模式切换型命令（produce/consume/benchmark 的本地模式）**不受档案影响**——本地/远端由
  是否带 `--remote` 决定，档案不隐式切换。
- `usage()` 补齐 pipeline/profile/partition 行（§3.1 的"帮助与用法"项就此关闭；`--help`
  非错误退出仍未做，留痕）。
- **`topic add-partition` 明确不做**（对标 §2.2.4）：加分区是放置调和事件，属元数据面的
  扩展，不是命令面尾巴——如实标注未排期，不混入命令面收口。
- 门禁：`scripts/e2e-p23-cli.sh`（5 腿）+ wbtest 4 条（config 往返/token 拒绝/未知字段/
  解析优先级）。

#### 3.3.3 落地回填（2026-09-22，P17 达成）

- `benchmark produce|consume|latency --topic T [--data-dir D | --remote host:port]`：
  吞吐/延迟基线工具，对标 `fluvio benchmark`（报告 §2.12：producer 吞吞吐 + 延迟直方图；
  参考系统 consumer 基准隐藏未发布，本工具补了 consume 与 produce→consume 可见性两模式）。
  produce 报吞吐 + 逐批 ack 直方图（`--records/--record-size/--batch-records`，一批一帧），
  consume 抽干至 `scan_end` 且 `--verify` 校验值头序号（= 偏移，负载下完整性检查），latency
  报 produce-ack 与 e2e 两组直方图（`--samples`）。**数字只报告、门禁只断言结构**（README
  决策 41）；门禁 `scripts/e2e-p17-bench.sh`（6 腿）。执行中抓掉 accept 先于 poll 的
  「每请求一 tick」税（ticket 75，`apps/moonflux/hub.mbt`）。

#### 3.3.2 落地回填（2026-09-18，P14 达成）

- `produce --key K` / `--key-separator S`：键进入记录（互斥；无分隔符行跳过并在 stderr 汇总）；
  对标报告 §2.3.4；门禁 `scripts/e2e-p14-compaction.sh` 腿 1。
- `cluster compact --topic T [--partition N] --remote <node>`：一次键控压实，逐段报告
  （帧数前/后、删除记录数、字节前/后）+ 总计；对**持有该分区的每个节点**各执行一次
  （副本必须一致），floor 由节点自己算（提交前缀 ∩ 消费组地板）；门禁同上（腿 2–8）。
- 更早的 P5/P6/P8 命令面（`operator` / `function-set` 覆写、`cluster segments`）见各自阶段的
  ticket 与 `scripts/e2e-p5-operator.sh`、`e2e-p6-functions.sh`、`e2e-p8-storage.sh`。

#### 3.3.4 落地回填（2026-09-23，P18 达成）

- `topic create/list/delete --remote <serve>`：单机命令面落地（此前 `unknown command 15`）——
  声明入 serve 自己的元数据库（与函数集同库同版本），list 为**声明 ∪ 自动创建**的并集，
  delete 即删数据且日志缓存先失效（P16 预言的第二写入路径第一条实例）；rf>1 结构化拒绝。
- `group describe/list --remote <serve>`：解释性拒绝（协调者是控制面，先例 = 数据节点拒绝
  放置命令）；serve 上做完整协调需要放置与 leader 地址发现，未立项（独立小票候选）。
- 语义修正：fetch 应答按连续偏移段分帧——压实/规则过滤的空洞之后逐记录偏移曾整体错位；
  布尔 flag（`--committed`/`--follow`/`--verify`/`--ws`/`--tls-require-client`）不再吞掉
  下一个参数（`--committed --remote X` 曾静默变本地消费）。

#### 3.3.5 落地回填（2026-09-23，P19 达成）

- MQTT 连接器：spec 源/汇支持 `{"type":"mqtt","url":"mqtt://[user:pass@]host[:port]/topic"}`
  ——源为**订阅**（`pipeline run` 首拉建连订阅，流式运行不自行退出；三态 pull 的
  `Quiet`/`Exhausted` 语义见 AGENTS §2 P19 块），汇为**发布**；QoS 0 边界与 URL 凭据提示
  见 README 决策 43。对标：参考系统的生产连接器在外仓（本仓只有框架）——MQTT 客户端是自建
  （零依赖，手写 3.1.1）。门禁 `scripts/e2e-p19-mqtt.sh`（5 腿，对端 = `scripts/mqtt_test_broker.py`）。
- `pipeline run` 从「一次 pull 一次性执行」变为支持流式源的循环（一次性源语义不变）——
  cli-roadmap §1 的 `pipeline run` 行按此口径理解。
- Kafka 连接器仍未交付（协议面远大于 MQTT，单独立票）。

#### 3.3.6 落地回填（2026-09-23，P20 达成）

- Kafka 连接器：spec 源/汇支持 `{"type":"kafka","url":"kafka://host:port/topic[?partition=N&from=earliest|latest|<offset>]"}`——手写五个锁定非 flexible 版本 API（ApiVersions v0/Metadata v1/ListOffsets v1/Produce v3/Fetch v4）+ RecordBatch v2；连接期版本探针按名拒绝；边界（无压缩/无消费组/无幂等/acks=1/分区 0）见 README 决策 44（**2027-01-02 现状：255 加 TLS/SASL/acks/headers，256 加自用 consumer group（仍非标准组互操作），307 加 `?idempotent=true`，344（C5b）加 connector 级 Kafka 事务 producer（`?acks=all&transactional=true&transactional_id=ID`：每次 flush 一个 Kafka 事务 InitProducerId(transactional_id) → AddPartitionsToTxn → Produce v3 事务位 → EndTxn commit/abort；47 fenced 停到重启）与 source `?isolation=read_committed`（Fetch v4 isolation_level=1）；无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink；无 TxnOffsetCommit/多分区 Kafka 事务；无标准 consumer 组互操作（D3）**）。**定位**：Kafka 是互操作端点，不是对标参考系统（AGENTS §7）。门禁 `scripts/e2e-p20-kafka.sh`（5 腿，对端 `scripts/kafka_test_broker.py`）；Kafka 事务/read_committed：`scripts/e2e-p233-kafka-transactions.sh`（6 passes）。
- 开发期证据：kafka-python 3.0.11（隔离安装）解码我们发出的三类请求与自建 RecordBatch（ticket 83）。
- 至此 `fluvio-<cmd>` 命令面对应的连接器尾巴（MQTT/Kafka）两半均收口；剩余命令面缺口见 §1 与 §3.3.1。

#### 3.3.7 落地回填（2026-12-30，在线排空/滚动升级前置）

- `cluster drain --node ADDR [--status] [--wait] [--cancel] --remote SC`：Root-only 计划内领导移交。
  `--node` 接受数据节点的监听地址；`--wait` 等到 `active=true led=0 pending=0` 才返回（这是停止
  节点前的安全条件）；`--cancel` 让节点重新参与选举（提名未确认时拒绝）；`--status` 只读。
  控制面新命令 `CMD_NODE_DRAIN=44`，请求为地址+操作、应答为 `active/led/pending`；排空集合持久化在
  `cluster-state.json`，节点需经两次心跳证明已收到退位视图后才提名继任者。
- 门禁 `scripts/e2e-p118-online-drain.sh`（3 腿）；README 决策 202。边界：不自动停进程、不编排跨版本
  滚动升级、SC-HA 切换中途未测；与组源 `--drain`（消费到当前 HW）无关。

#### 3.3.8 落地回填（2026-12-30，pipeline run 告警规则）

- `pipeline run --alert-rules FILE`（opt-in）：规则文档 `rules[]` 的字段为
  `name/metric/op/threshold`，可选 `for_batches`（缺省 1）与 `cooldown_batches`（缺省 0）；指标是逐批
  遥测的 14 个数值字段闭集。连续越限触发一次 `firing`，恢复发 `resolved`，按批冷却后再触发；
  事件为 stderr NDJSON，stdout 保持纯数据。`/metrics` 增 fired/resolved/active 三个告警指标。
- 非法规则文档在启动时按名拒绝；告警开启时 state 与 apply_ms 值仍会计算（即使没有遥测/metrics）。
- 门禁 `scripts/e2e-p119-alerts.sh`（5 腿）；README 决策 204。仅 pipeline run；无时间窗、通知路由、
  跨进程聚合或状态持久化。

#### 3.3.9 落地回填（2026-12-30，trace 上下文）

- `produce --traceparent V / --tracestate V / --baggage V`：将 W3C trace 头写入记录 headers；traceparent 只接受 version 00、小写 hex、非零 trace/parent，tracestate/baggage 必须单行非空。非法值启动即拒绝。
- HTTP callout 按记录转发三个 trace 头（配置头优先）；HTTP sink 仅在整批记录同名同值时转发（混合批省略）。core/protocol 提供唯一 `valid_traceparent` 校验。门禁 `scripts/e2e-p121-trace-context.sh`（4 腿）；README 决策 207。边界：自动 span/OTLP 导出已由下一节补齐；未接 MQTT/Kafka 汇与 HTTP source。

#### 3.3.10 落地回填（2026-12-30，自动 span 与 OTLP/HTTP JSON 导出）

- `pipeline run --otlp-endpoint URL [--trace-sample 0..100] [--otlp-timeout-ms N]`（opt-in）：每个已交付批次按入站记录的 traceparent 分组生成 `pipeline.batch` span；无 traceparent 时生成确定性根 trace。span 属性含 pipeline/batch/records/dead_letters/apply_ms；OTLP JSON 以 `service.name=moonflux` 与 scope `moonflux.pipeline` 导出。
- 采样先尊重 W3C sampled 位，再按 traceId CRC-32C 做确定性百分比；0/100 精确。导出在 sink 与状态提交之后；collector 非 2xx/传输错误只警告一次，不使批次失败。非法参数（单独采样 flag、越界、timeout≤0、https/非法 URL）启动即拒。
- 门禁 `scripts/e2e-p128-otlp-export.sh`（4 腿）；README 决策 214。边界：仅 pipeline run、OTLP/HTTP JSON + 明文 http、非逐记录/逐算子 span、失败不重试、无 gRPC/TLS/Jaeger 原生端点；集中日志导出见 3.3.12。

#### 3.3.11 落地回填（2026-12-30，run 列表 --wide 与宿主字段脱敏）

- `run list --remote host:port [--wide]`：普通输出不变；`--wide` 在每行末尾追加 `address=…` 与 `data_dir=…`。tenant-bound 读者从服务端收到的这两个字段为空，因此 `--wide` 只对 global root/未绑定 tenant 的凭据显示真实宿主信息。
- run 的 `run-start` 事件不再写 `data_dir`（保留 `revision`/`source`）；`mfs_probe.py --decode runs` 可独立解码 CMD_RUN_LIST。门禁 `scripts/e2e-p129-run-fields-isolation.sh`（3 腿）；README 决策 215。边界：读面脱敏；决策 230 起已调度任务的报告 address/data_dir 由 owner worker 心跳精确绑定（未调度/无主 run 仍未校验）；pid 与组内 member id 仍未按租户隔离。

#### 3.3.12 落地回填（2026-12-30，集中日志 OTLP 导出）

- `serve`/`sc`/`spu`/`runner`/`pipeline run` 支持 opt-in `--log-otlp-endpoint URL [--log-otlp-timeout-ms N]`：`warn()`/`note()` 诊断额外进入上限 512 的进程内队列，约每秒由各自循环 flush 为 OTLP/HTTP JSON LogRecords（service.name=moonflux、scope=moonflux.logs、severityText/body/moonflux.component）；队列空不发请求，collector 失败只警告一次且不影响服务。
- 门禁 `scripts/e2e-p133-otlp-log-export.sh`（4 腿）；README 决策 220。边界：仅 warn/note（不截 println 数据）、明文 http、约 1 秒同步批量（最坏阻塞 timeout，默认 200ms）、退出可能丢尾批、无重试/采样/脱敏/持久化。

#### 3.3.13 落地回填（2026-12-30，topic alter 分区增长）

- `topic alter --name T --partitions N --remote host`：只允许增长（1..1024，拒绝缩小/相同/未知主题），复制因子不变；metadata revision +1；新命令 `CMD_TOPIC_ALTER=46`（Root-only）由 SC 与 serve 的 topic 分发器处理，租户 `topic_prefix` 仍生效；审计记 `alter partitions`。
- 新分区由下一次 reconcile 放置并指派 leader，旧分区数据/偏移不变；键控状态不自动重分布。门禁 `scripts/e2e-p134-topic-partition-growth.sh`（2 腿）；README 决策 221。边界：手动、只增、不改 RF；无自动扩缩容/键空间 shuffle/自动分区扩展。

#### 3.3.14 落地回填（2026-12-30，worker 容量信用）

- `runner --worker <id> --control <sc> [--max-tasks N]`：scheduled worker 心跳新增可选 `max_tasks` 尾字段（0=不限；编码时仅 >0 才写，旧 SC 忽略、新 SC 读旧心跳得 0）。SC `WorkerRegistry` 记录容量，`Scheduler::tick` 只在信用内放置；超额任务 pending 并写 reason（`every live worker is at capacity` / `target worker X is at capacity`）；任务停止/禁用后释放信用。
- 门禁 `scripts/e2e-p136-worker-capacity.sh`（2 腿）；README 决策 223。边界：按任务数的调度放置限制，非 CPU/内存/cgroup；不限制本地模式或 runner 内并发；无优先级/公平份额/自动扩缩容。

#### 3.3.15 落地回填（2026-12-30，受控 follower 副本迁移）

- `cluster move-replica --topic T [--partition N] --from A --to B [--wait|--status|--cancel] --remote SC`：Root-only `CMD_REPLICA_MIGRATE=47`。SC 记 learner 迁移（持久化 cluster-state.json），给 learner 发 follower 分配而不进投票集合；leader 忽略非 replica ACK，并在副本集合变化时重建 ProgressLedger（新副本按旧高水位播种，HW 不回退）；learner 的 LEO ≥ leader 的 LEO 后 SC 一次替换 from→to（leader/RF 不变，from 成 leader 则中止）。拒绝移动 leader、非副本 from、已在副本集的 to、from==to、未知分区、并发迁移与离线 to。
- 门禁 `scripts/e2e-p137-controlled-replica-migration.sh`（4 腿）；README 决策 224。边界：手动、单个 follower、不迁移 leader；无历史快照/learner 限速/进度持久化（普通复制追平）；`--wait` 20 秒仅 CLI 等待；节点退役由决策 229、自动再均衡由决策 228 提供。

#### 3.3.16 落地回填（2026-12-30，cluster rebalance 批量再均衡）

- `cluster rebalance --to ADDR [--topic T] [--wait|--status|--cancel] --remote SC`（Root-only `CMD_CLUSTER_REBALANCE=48`）：对一个目标节点在所有/指定 topic 的可替换分区批量启动 learner follower 迁移（target 不在副本集合、有 leader、RF≥2、无进行中迁移；from 取首个非 leader 副本，leader 不动；RF=1 与已含 target 的分区跳过）；复用决策 224 的持久化 migrations 与 tick（HW 不回退）；`--wait` 轮询 pending=0，`--status`/`--cancel` 按 target 操作；受集群基础设施租户边界。
- 门禁 `scripts/e2e-p139-cluster-rebalance.sh`（4 腿）；README 决策 226。边界：`--to` 形式手动、单目标；自动选点/多目标规划由下方 3.3.18 提供；不迁移 leader；pending=0 不保证全成功；无限速；节点退役由决策 229 提供；无自动扩缩容。

#### 3.3.17 落地回填（2026-12-30，任务优先级）

- task-set 任务可选 `priority`（整数 0..100，缺省 0）：`Scheduler::tick` 放置前按 priority 降序、同优先级按任务名排序（pinned 仍先于 floating；表仍按任务名输出），高优先级先占用稀缺的 worker 容量信用与租户配额，低优先级保持 pending 及原有原因；无抢占；`task start/stop` 重写保留优先级；非整数/越界按名拒绝。
- 门禁 `scripts/e2e-p140-task-priority.sh`（2 腿）；README 决策 227。边界：只在调度放置时排序；非 CPU/内存/cgroup 配额；不改 task target；无抢占/份额/老化/优先级队列；`task schedule` 不显示 priority。

#### 3.3.18 落地回填（2026-12-30，自动多目标再均衡）

- `cluster rebalance --auto [--topic T] [--max-moves N] [--dry-run] [--wait|--status|--cancel] --remote SC`（Root-only `CMD_CLUSTER_BALANCE=49`）：按节点副本数（含 leader、计入在途迁移）挑收益 ≥2 的 follower 迁移，from 为分区非 leader 副本中负载最高者、to 为不在副本集合的在线 spu 中负载最低者；可多目标，leader 不动，RF=1 跳过，确定性排序/平手。`--dry-run` 只返回计划；start 持久化 `auto` 标记迁移、重启可续；status 统计 auto pending，cancel 只撤回 auto 迁移；`--wait` 轮询 pending=0（20 秒上限）。
- 门禁 `scripts/e2e-p141-auto-balance.sh`（4 腿）；README 决策 228。边界：手动 `cluster rebalance --auto`，或由决策 238 的 `sc --auto-follower-balance-ms` 周期运行（opt-in）；按副本数量平衡在线 spu；不动 leader、不平衡 leader 分布；无带宽限速、自动扩缩容、单次计划身份或按字节/CPU/机架加权；节点退役由决策 229 单独提供。

#### 3.3.19 落地回填（2026-12-30，节点退役）

- `cluster retire --node ADDR [--wait|--status|--cancel] --remote SC`（Root-only `CMD_NODE_RETIRE=50`）：`retire_start` 全有/全无预检（已知 spu、无指向它的 learner、每个持有分区 leader 在线/无迁移/副本数>1、leader 有在线 handoff 候选、副本集外有在线非 draining 目标）；通过后持久化 retiring，leader 走既有 drain，follower 槽由 `retire_tick` 用 learner 迁移到负载最低的合格在线 spu（`retire:true`）；搬空后 retired 并在新放置与 auto balance 目标中排除。`--status` 显示 active/retired/replicas/led/pending；`--cancel` 只撤回 retire-owned 迁移与退役启动的 drain，完成后不可撤销。
- 门禁 `scripts/e2e-p142-node-retire.sh`（4 腿）；README 决策 229。边界：手动、需在线 leader 与替换节点；离线且仍领导分区/RF=1/只剩一个数据节点拒绝；不改 RF、不搬键空间/状态；retired 仍在节点表与 assigned 中但零副本；无 unretire、自动扩缩容或自动节点替换；`--wait` 20 秒。

#### 3.3.20 落地回填（2026-12-30，已调度 run 宿主绑定）

- SC 的 `WorkerRegistry` 由 worker 心跳保存 address/data_dir；`Scheduler::owner_of` 给 owner；`CMD_RUN_REPORT` 在 run_prefix 后调用 `authorize_run_host`：有 owner 且有公告 host 时 address 与 data_dir 必须精确相等，否则 code 10 且不入表；本地/无主 run 与单机 serve 不校验。
- scheduled runner 的 `spawn_task` 把 PeerLink 的 token 与 TLS 选项传给子进程，修复认证集群里 scheduled 子进程无法写 run-log/注册 run 的缺口。
- 门禁 `scripts/e2e-p143-run-host-binding.sh`（3 腿）；README 决策 230。边界：只绑定 SC 调度任务，host 是 worker 自述、不是身份认证或租户前缀校验；owner/host 变化后旧子进程报告被拒；凭据经子进程 argv 传递。

#### 3.3.21 落地回填（2026-12-30，受控 leader 移交）

- `cluster move-leader --topic T [--partition P] --to ADDR [--wait|--status|--cancel] --remote SC`（Root-only `CMD_MOVE_LEADER=51`）：只把一个分区的 leader 换到指定且按 LRS 已追平的副本，副本集合不变。旧 leader 先在视图中隐藏，两次心跳证明后退位，再提名 target；确认后完成。预检拒绝当前 leader、未注册/非副本、draining/retiring/retired、已有迁移/待提名/进行中的 leader move；与 replica migration、自动平衡、退役和 drain 的互斥/跳过规则见决策 232。
- `--status` 显示 active/leader/target；`--wait` 轮询到 inactive 且要求最终 leader=target（20 秒上限）；`--cancel` 只在提名前可用；`leader_moves` 持久化但心跳证明重启后重置。
- 门禁 `scripts/e2e-p144-move-leader.sh`（3 腿）；README 决策 232。边界：手动单分区；自动 leader 分布均衡由下方 3.3.22 及决策 239 的周期节拍提供；target 必须为副本且已追平；旧 leader 先退位再提名 target，存在短暂无 leader 视图窗；无 leader epoch/quorum ack；提名后不可取消；`--wait` 20 秒。

#### 3.3.22 落地回填（2026-12-30，自动 leader 分布均衡）

- `cluster rebalance --leaders [--topic T] [--max-moves N] [--dry-run] [--wait|--status|--cancel] --remote SC`（复用 Root-only `CMD_CLUSTER_BALANCE` 的 op 4..7）：按每节点 leader 数（含在途 leader move 承诺）规划差额 ≥2 的 leader 迁移，source 是分区当前 leader、target 是该分区按 LRS 已追平且 leader 数最低的在线副本；只挪 leader、不动副本/数据，确定性排序，max_moves 1..1024（缺省 8）。
- `LeaderMove.auto` 持久化：dry-run 不启动、start 标记 auto、status 统计 auto、cancel 全有/全无（任一 auto move 提名在途则拒绝；只撤 auto，保留手动 move-leader）；wait 轮询 auto pending=0（20 秒上限）。与 `--auto`/`--to` 互斥；--leaders 与 --auto follower 平衡是两个独立命令。
- 门禁 `scripts/e2e-p145-leader-balance.sh`（4 腿）；README 决策 233。边界：手动触发；只在现有副本间移动 leader；不搬数据/副本；不自动扩缩容/节点替换；旧 leader 先退位→target 当选的视图空窗；无 leader epoch/quorum ack/零停机；status/cancel 只涉及 leader-balance 的 auto move；提名在途不可取消；离线 leader 槽计数静态；无按机架/权重/字节加权。

#### 3.3.23 落地回填（2026-12-30，节点基础设施的租户围栏）

- `core/auth`：`is_cluster_node_infrastructure_command` 与 `tenant_bound_may_issue_node_infrastructure`——任何带 tenant 的凭据不得 REGISTER/HEARTBEAT/SYNC_FETCH/SYNC_ACK/SYNC_DIGEST/SYNC_SURVIVOR/CONFIRM；tenant-bound Node 也不得 LEADER，tenant-bound Root/ReadWrite 保留只读 LEADER；未绑定 Node/Root 保持基础设施；`authorize_topic` 对 tenant-bound Node 强制 topic_prefix。
- SC 控制分发与 spu 数据分发在角色表后、解析前调用 `authorize_cluster_node_identity`（code 10，审计）；worker heartbeat/run report 与全局资产 fetch 仍走各自既有规则。
- 门禁 `scripts/e2e-p146-tenant-node-infra.sh`（3 腿）；README 决策 234。边界：不做按租户节点分配；数据节点必须使用未绑定 tenant 的 Node 凭据；tenant-bound Node 仍可 worker/run report（受 run_prefix 约束）；升级前用 tenant-bound Node 注册的节点需改用未绑定凭据。

#### 3.3.24 落地回填（2026-12-30，离线副本自动修复）

- `cluster rebalance --repair [--topic T] [--max-moves N] [--dry-run] [--wait|--status|--cancel] --remote SC`（复用 `CMD_CLUSTER_BALANCE` op 8..11）：按 topic/index 扫描，把 node table 报告离线的非 leader 副本槽换成副本集外负载最低的在线 spu learner；leader 不动、数据不动、HW 不回退；`--max-moves` 1..1024（缺省 8）。
- `ReplicaMigration.repair` 持久化：dry-run 不写、start 再校验后启动、status 统计 repair、cancel 只撤 repair、wait 轮询 repair pending=0（20 秒）；与 `--auto`/`--leaders`/`--to` 互斥。
- 门禁 `scripts/e2e-p147-repair-offline-replica.sh`（4 腿）；README 决策 235。边界：手动 `cluster rebalance --repair`，或 opt-in 的 `sc --auto-repair-ms N` 周期运行同一规划（决策 237）；只修 node table 报告离线的副本；需在线 leader 与副本集外健康目标；leader 离线/RF=1/无目标先选举再重跑；目标为 learner 不需 LRS 资格；源恢复后仍替换；不自动扩缩容/退役/周期自愈；一次最多 max_moves；不修键空间/状态；无 quorum/leader epoch。

#### 3.3.25 落地回填（2026-12-30，租户成员前缀）

- tenant 可选 `member_prefix`（非空；缺省空=旧共享命名空间），经 TenantPolicy/Identity/Credential 继承；`tenant_allows_member` 要求成员 id 以它为前缀。SC 与 serve 的 group join/heartbeat/leave/commit 在 group 前缀检查之后、registry 之前经 `authorize_tenant_member` 拒绝（code 10，消息含 member/group/tenant/prefix），审计带 group+member 字段；group list/describe 的可见性不变。
- 门禁 `scripts/e2e-p148-member-prefix.sh`（2 腿）；README 决策 236。边界：opt-in；共享组仍共享数据/成员列表；describe 仍显示全部成员 id；不改分配/世代/围栏；无存储/cgroup 隔离。

#### 3.3.26 落地回填（2026-12-30，周期自动修复离线副本）

- `sc --auto-repair-ms N`（正整数；缺省关闭）与 `--auto-repair-max-moves M`（1..1024，缺省 8）：活跃 SC 的 housekeeping 每 N ms 调用 `start_repair(table, "", M)`，对所有主题规划离线副本修复；日志 `auto-repair: started N offline-replica migration(s) (max M)`。
- 复用决策 235 的 `repair:true` 迁移与 learner/tick（重启可续、standby 不跑、`replica_load` 计入在途迁移）；没有新协议。非法间隔/批量在启动时按名拒绝。
- 门禁 `scripts/e2e-p149-auto-repair.sh`（2 腿）；README 决策 237。边界：opt-in、仅活跃 SC、计时不持久化、每轮最多 M；不自动扩缩容/节点替换；leader 离线/RF=1/无目标不修；源恢复后仍替换；手动 cancel 后节拍仍开则可能重新规划；无租户/主题过滤、无 quorum/epoch。

#### 3.3.27 落地回填（2026-12-30，周期自动 follower 均衡）

- `sc --auto-follower-balance-ms N`（正整数，缺省关闭）与 `--auto-follower-balance-max-moves M`（1..1024，缺省 8）：活跃 SC 的 housekeeping 每 N ms 调用与手动 `--auto` 相同的 `start_balance(table,"",M)`，只搬 follower、leader 不动、每轮最多 M 个，日志 `auto-follower-balance: started N learner migration(s) (max M)`。复用 `auto:true` 迁移与 learner/tick，重启可续、standby 不跑；没有新协议。
- 门禁 `scripts/e2e-p150-auto-follower-balance.sh`（2 腿）；README 决策 238。边界：opt-in、仅活跃 SC、计时不持久化、每轮最多 M；只 follower 不平衡 leader；不搬字节/键空间；与 auto-repair 独立；手动 cancel 后节拍仍开可能重新规划；无自动扩缩容/节点替换。

#### 3.3.28 落地回填（2026-12-30，周期自动 leader 均衡）

- `sc --auto-leader-balance-ms N`（正整数，缺省关闭）与 `--auto-leader-balance-max-moves M`（1..1024，缺省 8）：活跃 SC 的 housekeeping 每 N ms 调用同手动 `--leaders` 的 `start_leader_balance(table,"",M)`；只移 leader、不改副本集/数据、每轮最多 M 个，日志 `auto-leader-balance: started N leader move(s) (max M)`；复用 `LeaderMove.auto` 持久化、重启 beats 重置、standby 不跑；无新协议。
- 门禁 `scripts/e2e-p151-auto-leader-balance.sh`（2 腿）；README 决策 239。边界：opt-in、仅活跃 SC、间隔与证明不持久化、每轮最多 M；只现有副本间移 leader；旧 leader 退位→target 当选空窗、无 epoch/quorum/零停机；手动 cancel 后节拍仍开可能重新规划；与 follower 均衡/repair 独立；不自动扩缩容/节点替换；无按机架/权重/字节加权。

#### 3.3.29 落地回填（2026-12-30，SC-HA 多数派见证锁）

- `sc --ha --ha-witness DIR1,DIR2,...`（opt-in；目录互异/非空，必须配 `--ha`）：每个见证目录持有 `sc-quorum.lock` 的排他 flock，取得 `len/2+1` 个锁才能续约/接管共享目录租约；失败释放部分锁、不改租约并 standby（返回 holder 或 no quorum）；未过期他人 holder 时释放自己的锁。暂停的 active 保留多数派锁，standby 等其进程退出才可接管；默认无 witness HA 行为不变。
- 门禁 `scripts/e2e-p152-ha-quorum-witness.sh`（3 腿）；README 决策 240。边界：opt-in 多数派文件锁，不是共识/复制日志；无 VIP、元数据仍共享单目录；暂停 holder 阻塞接管；所有 SC 需相同见证列表且目录存在可写；无跨地区；不改 epoch 围栏/数据面 quorum ack。

#### 3.3.30 落地回填（2026-12-30，租户主题数量配额）

- auth.json tenant 可选 `max_topics`（非负整数，0=不限；必须带 `topic_prefix`，否则启动按名拒绝）；`tenant_topic_caps` + `tenant_topic_cap` 读取。SC 与 serve 的 `CMD_TOPIC_CREATE` 在 `authorize_tenant_topic` 后经 `authorize_tenant_topic_quota` 统计已声明前缀内主题数，达到上限 code 10 `tenant <name> topic quota reached (max_topics=N); delete a topic in prefix <prefix> first` 并审计；删除释放、其他前缀/global root 不受影响；tenant-bound root 受限。
- 门禁 `scripts/e2e-p153-tenant-topic-quota.sh`（3 腿）；README 决策 241。边界：仅显式 topic create，produce 自动建题不计入/不受限；删除才释放、alter 不改计数；重叠前缀按 starts_with 统计全部；不限制分区/复制因子/存储字节/cgroup；无存储隔离。

#### 3.3.31 落地回填（2026-12-30，自动 scale-in）

- `sc --auto-retire-target-spus N`（正整数，缺省关闭；0/非法启动按名拒绝）：活跃 SC 最多每秒检查在线 spu（排除 retiring/retired/draining），数量超过 N 时按副本数最少→leader 数最少→地址挑候选，调用 `retire_start` 安全预检后退役；日志 `auto-scale-in: retiring X to keep N active spu(s)`；预检失败静默重试。只缩容、不创建节点，复用退役状态机（leader drain + learner 迁移）。
- 门禁 `scripts/e2e-p154-auto-scale-in.sh`（3 腿）；README 决策 242。边界：仅 scale-in、固定目标非负载驱动；不扩容/不创建或删除节点；目标需通过 `retire_start` 预检（RF 不满足时反复失败）；仅活跃 SC、计时不持久化、最多每秒一次；候选按副本/leader 数非租户/机架；不改 RF/键空间；无 epoch/quorum ack。

#### 3.3.32 落地回填（2026-12-30，自动 scale-out 钩子）

- `sc --auto-scale-min-spus N --scale-hook PATH`（正整数；两者必须成对，0/缺一启动拒绝）：活跃 SC 最多每秒统计在线 spu（排除 retiring/retired/draining），活跃数 < N 时用 `cli_spawn_to` 调用 `PATH scale-out <current> <N>`（stderr 到 `<data_dir>/scale-hook.log`，不等待/不读取退出码），日志 `auto-scale-out: asked ...`；SC 不创建节点，钩子负责启动并注册 spu；达到 N 后不再调用；默认关闭无新协议。
- 门禁 `scripts/e2e-p155-auto-scale-out-hook.sh`（2 腿）；README 决策 243。边界：仅外部 provisioner 触发钩子；不等待/不跟踪钩子退出；钩子必须幂等/自限速/以相同 auth/地址启动并注册节点；最多每秒一次、低于 N 重复调用；固定 minimum 非负载驱动；不含 scale-in（决策 242）；计时不持久化、standby 不运行；无 quorum/epoch。

#### 3.3.33 落地回填（2026-12-30，租户分区数量配额）

- auth.json tenant 可选 `max_partitions`（非负整数，0=不限；必须带 `topic_prefix`，否则启动按名拒绝）；`tenant_partition_caps` + `tenant_partition_cap`。SC 与 serve 的 topic create/topic alter 经 `authorize_tenant_topic_creation`/`authorize_tenant_topic_change` 用 `authorize_tenant_partition_quota` 统计前缀内分区总数（alter 减旧计数加新总数），超限 code 10 并审计；删除释放、其他前缀/global root 不受限。
- 门禁 `scripts/e2e-p156-tenant-partition-quota.sh`（3 腿）；README 决策 244。边界：仅显式声明主题，produce 自动建题不计入/不受限；删除才释放、alter 不能缩小；重叠前缀按 starts_with 统计全部；非每主题上限、非存储字节/cgroup/存储隔离；与 max_topics 独立、无跨 SC 独立计数。

#### 3.3.34 落地回填（2026-12-30，状态主题键空间分片）

- 远程 cluster-data 的 state 主题声明多分区（P）时，`StateContext::open_remote` 先经 `CMD_TOPIC_LIST` 捕获 P；普通算子状态按完整物理 key 的标准 FNV-1a 64（`UInt64`，offset basis `14695981039346656037`、prime `1099511628211`）`% P` 分 shard，宿主保留键（进度、附加源游标、join、outbox）统一到 `state_shard_of(__moonflux_progress__)` 的元数据 shard 且最后追加；各 shard 查自己的 `CMD_LEADER` 并经 `Producer::send_partition`（`CMD_PRODUCE_PARTITION`）追加；view 启动时重放全部分区。本地 state、`--data-dir --state-remote` 与单分区路径不变。
- 门禁 `scripts/e2e-p157-state-keyspace-sharding.sh`（2 腿：3 分区首轮每分区有非 progress key 记录、第二次运行四个 key 计数都为 2 证明全分区重放）；`state_wbtest` 4 条；README 决策 245。**边界**：多分区批是每 shard 独立追加，**不是跨分区原子事务**（失败可能留下已写普通 shard，重试可能重复应用；元数据 shard 最后且同帧，游标/outbox 不越过普通状态）；P 在 open 时固定，改分区数不自动迁移/重哈希；无存量键迁移/再均衡、无跨实例 owner 转移；无协议/ABI 变化。

#### 3.3.35 落地回填（2026-12-30，多数派生产应答）

- `produce --acks leader|quorum|all [--wait-ms N]`：默认仍 leader-local acks=1；`all` 等同 `--wait-committed`（等水位覆盖全部副本）；`quorum` 等声明副本集合的严格多数（`replicas/2+1`，离线副本仍计入分母）。新增数据只读命令 `CMD_ACK_INFO=52`，请求 `AckQuery{topic,partition,target}`、应答 `AckInfo{leader_leo,acked,quorum,replicas}`；leader 用 `ProgressLedger.ack_count(target)`，serve 单副本为 1/1。`core/client`/`core/replica` `.mbti` 已同步；非法模式与冲突 flag 按名拒绝。
- 门禁 `scripts/e2e-p158-acks-quorum.sh`（3 腿：RF3 杀 follower 后 2/3 quorum 成功而 all 超时、serve 1/1、参数拒绝）；`protocol_wbtest` 1 条、`core/replica_test` 1 条；README 决策 246。**边界**：只改 CLI produce 的等待条件，不改复制/HW/选举；仍无 leader epoch；等待不跟随新 leader；库级 Producer::send、Kafka sink、pipeline/state 写入不变。

#### 3.3.36 落地回填（2026-12-30，离线状态主题迁移）

- `state migrate --from-topic A --to-topic B --remote SC [--dry-run]`：经 `StateContext::open_remote` 取源主题最新活键视图；按目标已声明分区数用 `state_record_shard` 重哈希普通键，宿主元数据（进度/附加源游标/join/outbox）统一到最后追加的元数据分片；目标必须已放置且每分区 log end 0，源/目标须不同；真实运行逐 shard `append_to_cluster_partition`，只写目标，源/声明不变；`--dry-run` 只打印计数与布局。无协议/ABI 变化。
- 门禁 `scripts/e2e-p159-state-migrate.sh`（4 腿：3 分区源计数 1 + 进度标记；dry-run 不写；3→5 迁移后恰一个进度标记且重启计数全到 2；非空目标与同源目标按名拒绝）；README 决策 247。**边界**：必须离线（工具不强制锁）、仅最新活键视图、目标必须新建/为空、失败后换新目标、不原地/不自动/不删除源、记录时间戳重写；无协议/ABI 变化。

#### 3.3.37 落地回填（2026-12-30，端到端单批信用/背压可见性）

- 复核确认 `pipeline run` 为单批同步交付（credit=1，无预取队列）；新增 `moonflux_pipeline_pulled_records_total` 计数器与 `moonflux_pipeline_inflight_batches`/`_inflight_records` gauge，`BatchDelivery::deliver` 占用/释放唯一交付槽。门禁 `scripts/e2e-p160-credit-backpressure.sh`（2 腿：慢 HTTP sink 阻塞首批时源端新增记录不被预取；恢复后才拉取下一批并提交 4 条/2 批，HTTP 5 POST=3 失败+2 成功）；README 决策 248。**边界**：credit=1 非可配置多信用；无跨节点 credit/异步预取/并行 sink/队列化重试；慢 sink 冻结该 pipeline 的源拉取但外部仍可写源日志；未改重试/liveness/outbox 语义。

#### 3.3.38 落地回填（2026-12-30，SC-HA 稳定接入网关）

- `gateway --listen host:port --ha-dir DIR [--max-connections N]`：每 100ms 读共享 HA 租约 holder，对新连接代理到 active，双向非阻塞转发，每方向 1 MiB 高水位，holder 变化关闭现有连接；默认/上限 60 连接（poll 限制）；不解析 MFS/TLS/认证、不参与租约/元数据；门禁 `scripts/e2e-p161-sc-gateway.sh`（2 腿：经网关建题/列出；杀 active 后同一网关地址成功）；README 决策 249。**边界**：应用层稳定端点非 VIP；依赖共享 HA 目录；上游 connect 阻塞；租约变化断连、不重试/缓存；无跨网关 HA/配额。

#### 3.3.39 落地回填（2026-12-30，`--ha-witness` 元数据多数派快照）

- `--ha-witness` 下 `fenced_metadata_store` 先把 `encode_metadata_text` 快照原子写到各 witness `sc-metadata.json`，多数接受才写共享 `metadata.json`；不足报 `metadata not committed: only C of N witness copies accepted (quorum Q)`；`load` 采用多数持有且文本相同的最高版本快照（与本地版本比较）；`decode_metadata_text` 共用解析。门禁 `scripts/e2e-p162-ha-metadata-mirror.sh`（3 腿：三份一致；杀 active/删共享 metadata 后 standby 从多数快照恢复；2/3 成功、1/3 按名拒绝且不可见）；README 决策 250。**边界**：最新快照多数派非复制日志/共识，无 fsync/落后见证自动修复/leader epoch/线性一致读；仅 `--ha-witness`，共享目录仍为基准。

#### 3.3.40 落地回填（2026-12-31，HTTP API source）

- 新增 source 类型 `http_api`（旧 `http` 不变）：`method` GET/POST、`body` 模板、`interval_ms`、`min_request_interval_ms`、`ca`；`auth` token endpoint（env 展开、token 缓存、`expires_in` 提前刷新、401 重新认证重试一次）；`response` json/lines、items/key 点路径、`array_fields`/`array_number_fields`（位置数组→对象、声明字段的数字字符串→JSON number）；`pagination` none/page/offset/cursor（`{page}`/`{offset}`/`{cursor}`/`{size}` 精确替换，短页/空页或响应 `next` 停止，`max_pages` 警告）。JSON item→record、key 在整形后提取、环境变量凭证、POST 默认 JSON/token 默认 form Content-Type；HTTP/1.1 响应解 `Transfer-Encoding: chunked`（chunk extension/trailer、终止块停读，keep-alive 不等 EOF），明文/HTTPS 共用；其它 transfer coding 按名拒绝。门禁 `scripts/e2e-p163-http-api-source.sh`（2 腿：page 模式 401 刷新/重试 + JSON items + key + 最小请求间隔；cursor 模式 next 驱动）与 `scripts/e2e-p185-http-chunked-array.sh`（4 腿：HTTP chunked keep-alive + 数组整形 + mbel、HTTPS chunked、截断 chunked 拒绝、callout 共用 chunked 读取）；`core/spec` 4 条解析测试、`apps/moonflux` 4 条整形白盒。**边界**：FlowSpec 未接、`source.cursor` 拒绝；点路径无数组下标/next-link/并行页；`array_fields` 要求数组 item 长度与字段数完全一致，只处理数组 item；只解 chunked，不处理 gzip Content-Encoding/其它 transfer coding；无 429 Retry-After；token/分页进程内；无 HTTP client mTLS。无新协议/ABI；README 决策 252/280。

#### 3.3.41 落地回填（2026-12-31，HTTP 入站 webhook receiver + file sink）

- 新增独立命令 `webhook --listen host:port --topic T (--data-dir D | --control SC) [--secret S] [--path /webhook] [--format json|ndjson|raw]`：共享密钥必需（flag/env，Bearer/X-Webhook-Secret），POST+Content-Length、4 MiB/10000 条上限、`X-Moonflux-Key` 作 key；json/ndjson/raw 映射；append 到本地或集群 topic 成功才返回 202，失败 503；poll 非阻塞读、最多 64 连接；无 TLS/持久队列/sender 去重。门禁 `scripts/e2e-p164-http-webhook.sh`（3 腿：对象+数组本地追加、拒绝路径、SC 集群追加）；README 决策 253。
- PipelineSpec 新增 `file` sink（`path`）：逐行追加 record value，父目录自动创建、不截断；不是集群复制主题，不写 key/headers，无 fsync/轮转；非 file sink 带 path、缺/空 path 拒绝。门禁 `scripts/e2e-p165-file-sink.sh`（2 腿：嵌套父目录写出、二跑追加）；`core/spec` 解析测试；README 决策 253。两项暂未接入 FlowSpec。

#### 3.3.42 落地回填（2026-12-31，MQTT 3.1.1 加固）

- MQTT 客户端新增 `mqtts://`（默认 8883，显式 `?ca=`，校验证书链与主机名；无隐式系统 CA）；`?qos=0|1`、`?retain`、`?will_topic/will_payload/will_qos/will_retain`，未知键/非法值与 will 交叉约束在 apply/解析期拒绝；CONNECT 发 will，SUBSCRIBE 请求 QoS 1，入站 QoS 1 PUBACK，出站 QoS 1 packet id+等待 PUBACK，retain 位按配置设置。已建立连接失败时同一 pull/flush 内关闭重连并重试一次（初始连接失败仍结构化错误，三态 pull 不变；源 10s 无 I/O 发 PINGREQ）。门禁 `scripts/e2e-p166-mqtt-hardening.sh`（3 腿：TLS 源 will/QoS1/断线后 beta 到达；TLS 汇 QoS1+retain+packet id 1/2；缺 CA/错 CA fail-closed），p19 回归。**边界**：MQTT 3.1.1、QoS≤1、clean session=1 无离线队列、无 mTLS/MQTT 5/QoS 2；源在 pipeline 提交前 PUBACK（崩溃窗口可丢、重试可重复）；will/retain 无 broker 侧实现；FlowSpec 暂未暴露新 URL 选项。无新协议/ABI；README 决策 254。

#### 3.3.43 落地回填（2026-12-31，Kafka 互操作加固第一段）

- `kafka://` 保留；新增 `kafkas://[user:pass@]host:port/topic?ca=<bundle>`（默认 9093，显式 CA、校验链与主机名）；`?sasl=plain` 仅 TLS + 非空 userinfo（PLAIN，先于 ApiVersions 的 SaslHandshake v0 + 原始 token）；`?acks=0|1|all` 默认 1（acks=0 不等响应）；RecordBatch v2 的 record headers 双向保留（顺序/字节值；null value→空 bytes；负/超 1024 header/null key 拒绝）。门禁 `scripts/e2e-p167-kafka-hardening.sh`（4 腿：TLS+SASL acks=all 往返；acks=0；Kafka→Kafka headers；缺 CA/明文 SASL/缺凭据/错 CA/错密码 fail-closed），p20 回归。**边界**：仍无 consumer group、无幂等/事务、无 SCRAM/OAUTHBEARER/SASL_PLAINTEXT/mTLS、无 CA 热轮换、无 headers 过滤或专项大小上限；未接 FlowSpec。无新协议/ABI；README 决策 255。

#### 3.3.44 落地回填（2026-12-31，Kafka consumer group）

- `?group=NAME`（1..255）+ `session_timeout_ms`/`rebalance_timeout_ms`/`heartbeat_ms`（默认 10000/10000/3000；无 group 调参拒绝，heartbeat ≤ session/3，rebalance ≥ session）。FindCoordinator v0/JoinGroup v1/SyncGroup v0/Heartbeat v0/OffsetFetch v1/OffsetCommit v2；自用 `moonflux`/`single-partition` 组协议（单源固定 topic/partition，leader 按 member_id 分配，follower 空 assignment）。组内已有提交偏移优先，否则回退 `from`；心跳/世代 fence/有界重加入；下一 pull 开头 OffsetCommit 上一批 next_offset（至少一次，丢 assignment 不回写旧偏移）；组源 retryable=true，无 LeaveGroup。门禁 `scripts/e2e-p168-kafka-consumer-group.sh`（3 腿：单成员提交/重启续读；双成员归属/leader 死后接管；组 URL 校验），p167/p20 回归。**边界**：不是标准 Kafka consumer 组互操作，无 range/sticky、无 static membership/group admin/组 lag 指标、每源固定一分区；提交窗口可重放；无幂等/事务。README 决策 256。

#### 3.3.45 落地回填（2026-12-31，WebSocket 数据 connector 客户端）

- 新增 `source/sink` 类型 `ws`（独立于 `serve --ws` 浏览器 MFS 传输）：`ws://`/`wss://`、headers、显式 CA、source 可选初始 text `send`、sink `frame:"binary"|"text"`（binary 默认）。source 处理握手、掩码帧、ping/pong、分片，每个 text/binary 消息一条 record，retryable/永不 Exhausted；sink 每条 record 一条消息，text 整批 UTF-8 预校验，连接跨 flush 复用。保留握手头和非法 URL/ca/frame/send 在 apply 拒绝，调度任务拒绝 ws 源。SHA-1/Base64 下沉 `core/codec`，`cli/ws.mbt` 保留兼容包装。门禁 `scripts/e2e-p170-ws-connector.sh`（4 腿：plain source headers/订阅/ping/分片/二进制、sink binary+text、wss 显式 CA、apply 拒绝）；p169/p168/p167/p20 回归。**边界**：只有客户端角色；入站 WS server connector 未实现；无 subprotocol/扩展、source 内自动重连、sink 服务端 ping 处理、FlowSpec/编辑器暴露。README 决策 258。

#### 3.3.46 落地回填（2026-12-31，WebSocket 入站服务端接收器）

- 新增独立命令 `ws-server --listen host:port --topic T (--data-dir D | --control SC) [--secret S] [--path /ws] [--ack]`：共享密钥必需（`--secret`/`MOONFLUX_WS_SECRET`，Bearer/X-Webhook-Secret 常量时间校验）；GET upgrade 握手（Upgrade/Connection/Version 13/Key），错密钥 401、错路径 404、非 WS GET 400；掩码客户端帧、text/binary 消息一条一 record、分片重组、ping→pong、close；text UTF-8 校验；`X-Moonflux-Key` 为连接级 record key；`--ack` 时 append 成功后发 text `{"accepted":1}`，失败发错误并关闭；复用 `webhook_append` 写本地或集群 topic。poll 驱动非阻塞读、最多 64 连接、message 受 record 预算；明文 WS，无 TLS termination。门禁 `scripts/e2e-p171-ws-server.sh`（2 腿：认证文本/分片/二进制 + ack + topic key；错密钥 401 与 plain GET 400）；p170/p169/p168/p167/p20 回归。**边界**：不是 `serve --ws` 的 MFS gateway；无 sender 去重/持久队列、per-message key、消息批/JSON 拆条、metrics；服务端推送/订阅 sink 未做。README 决策 259。

#### 3.3.47 落地回填（2026-12-31，架构语义的声明与守门）

- `pipeline plan` 新增 `semantics:` 行：`delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=N; sinks=N; outbox=on|off`。这是现状声明，不是开关；`spec`/`delivery` 中的 `exactly_once`/`transactions`/`leader_epoch`/`nodes`/`edges`/`branches` 仍按 unknown-field 拒绝。门禁 `scripts/e2e-p172-architecture-semantics.sh` 3 腿；设计稿 [`architecture-semantics.md`](architecture-semantics.md)。EOS/事务、leader epoch、通用 DAG 均未实现。README 决策 260。

#### 3.3.48 落地回填（2026-12-31，WebSocket 服务端推送/订阅 ws-push）

- 新增命令 `ws-push --listen host:port --topic T (--data-dir D | --control SC) [--secret S] [--path /ws] [--from end|beginning|offset:N] [--frame binary|text]`：共享密钥认证；外部 WS 客户端订阅一个 topic，服务端推每条记录的 value；本地 `open_topic_log_shared` follower 读、集群经 SC/leader fetch；每连接非阻塞 outbox（1MiB 高水位暂停、8MiB/5s 无进展断开）；最多 64 连接。门禁 `scripts/e2e-p173-ws-push.sh` 6 腿。**边界**：实时共享游标 fanout，无 ack/per-subscriber 游标/resume/持久队列；不是 PipelineSpec sink，也不是 `serve --ws`；明文 WS、无 TCP TLS termination。README 决策 261。

#### 3.3.49 落地回填（2027-01-02，EOS C5b：Kafka 事务 producer + read_committed Fetch，connector 级）

- Kafka sink URL 新增 `?acks=all&transactional=true&transactional_id=ID`（ID 1..255；`transactional=true` 蕴含 idempotent producer 协议；每次 flush = 该 sink 单分区上的一个 Kafka 事务：InitProducerId(transactional_id) → AddPartitionsToTxn v0 → Produce v3（transactional_id + batch attributes bit 4/0x10）→ EndTxn v0 commit/abort；broker error 除 47 外 best-effort abort + reset + epoch+1 重发；Produce/AddPartitions 传输失败 reset 重发；EndTxn(commit) 丢失应答不经 InitProducerId 重连、同 producer id/epoch 重复 EndTxn（coordinator 幂等，不丢不重）；47 fenced 返回 `produce: producer fenced (error 47): another producer took over the transactional_id; this sink stops until restart` 并停到重启；48 invalid transaction state）。Kafka source URL 新增 `?isolation=read_committed|read_uncommitted`（默认 read_uncommitted；Fetch v4 isolation_level=1/0；broker 隐藏 aborted/open 事务批）。角色/形状在 apply 期按名拒绝（source 带 `transactional`/`transactional_id` → `$.spec.source.url` [bad-value]；sink 带 `isolation` → `$.spec.sink.url` [bad-value]；`acks!=all`、缺/多 id 拒绝）；事务 sink 连接探针额外要求 AddPartitionsToTxn v0 与 EndTxn v0（缺失 `broker does not advertise AddPartitionsToTxn v0`），普通 kafka sink 不要求。无新 CLI 动词/能力位/命令。门禁 `scripts/e2e-p233-kafka-transactions.sh` **6 passes**（txn commit / rejected-after-append 45 / dropped Produce response / dropped EndTxn commit response / fencing 47 / URL·角色·旧 broker 拒绝 + plain kafka sink 仍工作）；`scripts/kafka_test_broker.py` 扩展事务 fixture，开发期 kafka-python 3.0.11 解码请求帧作外锚。`apps/connectors` 34/34、`core/spec` 58/58；README 决策 344。
- **边界**：**这是 Kafka 自己的事务（connector 级边界），不是与 Moonflux 内部事务合一的 atomic commit；无 2PC、两系统不共享提交点**；`delivery.transactional: true` 的 opt-in 事务流水线闭包不变，仍只接受内部 topic sink、仍拒绝 Kafka sink；Moonflux offset/state 与 Kafka 输出不原子；外部 HTTP/MQTT/WS/file/DB sink 仍只经 outbox + 接收端幂等；`?group=` Kafka 源 OffsetCommit 仍独立且至少一次（无 TxnOffsetCommit）；每次 flush 一个 Kafka 事务/单分区；无多分区/跨 flush 事务；无 Kafka transaction coordinator（仅 producer 侧；broker 侧是 fixture）；TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区 Kafka 事务/多分区 state/sink/source/并行图 lane/leader epoch/FlowSpec·编辑器·MCP 事务执行与 read_committed 读面/SC 调度·runner 托管事务执行仍未做；Kafka 标准 consumer 组互操作（D3）不变；版本仍 0.1.9。

### 3.4 P4（全平台体验）

- CLI 契约稳定化：与 native + wasm 客户端 SDK 对齐（README 能力对标表"客户端 SDK"行）；
- 编辑器 spec-first 闭环：UI 是 spec 渲染器（决策 5），CLI 仍是 spec 的权威执行器——编辑器的部署/回滚直接复用 `pipeline apply/plan` 语义；
- 插件机制（`moonflux-<cmd>` 对标 `fluvio-<cmd>`，`docs/fluvio-reference-guide.md` §2）：可选，视生态需要。

## 4. 设计原则

1. **spec 单一真相**：声明式命令一律围绕 PipelineSpec（决策 5/7/9），CLI 不引入第二真相；
2. **本地优先**：每条命令的本地闭环（`--data-dir`）先于远端/集群形态；远端与集群命令在控制面就绪后接管（决策 9 执行形态的延伸，AGENTS.md §1.2）；
3. **可证伪门禁**：每个命令批次附 e2e 脚本（`scripts/e2e-*.sh` 既有模式）与负例（非法输入被拒绝、退出码非零）；
4. **留痕**：对标语义逐条引用报告章节；本规划决策记入 README「关键决策记录」13；新增对标语义按需入 `docs/compatibility-matrix.md`；
5. **不越界**：不改变 P2 进行中工作；批次启动时立 ticket 并回填本文档状态。

## 5. 勘误（本次盘点发现，未修，供后续 ticket）

| # | 发现 | 位置 | 状态（2026-09-16） |
| :-- | :--- | :--- | :--- |
| 1 | `usage()` 帮助文本仍为 P0 版：缺 `pipeline` 命令 | `apps/moonflux/main.mbt` 的 `usage()` | ✅ 已修（并随 P3 补齐 `spu`/`sc`/`cluster`/`topic`） |
| 2 | 待办行"P1 启动"未勾选，与路线图"P1 达成"不一致 | `README.md`「待办（下一步）」 | ✅ 已修（待办区随 P1/P2/P3 达成逐步更新） |
| 3 | 生成接口滞后：工作区 `spec.mbt` 已含 `HttpSource`/`StdinSource`/`HttpSink`，`.mbti` 未随 `moon info` 重生成 | `core/spec/pkg.generated.mbti` | ✅ 已修（`moon info` 已重生成并入库） |

---

*维护规则：命令批次启动/交付时更新 §1 与 §3 的状态；本规划随阶段演进，重大调整同步 README 决策记录。*
