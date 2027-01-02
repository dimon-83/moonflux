# AI 交互面：MCP 服务器与 Skill 目录

> **定位**：让 AI 客户端（Claude Desktop / Claude Code / Codex / Cursor 等）以标准 **MCP（Model Context Protocol）** 调用 moonflux，并提供版本化、受信任的 Skill 目录。**状态**：S1–S3 与 S4 的嵌入文档/`SKILL.md` 导出/配置生成已实现（2027-01-01，决策 296；原立项决策 277）；发布归档安装后的 MCP 实跑与远程只读工具留作后续（§11）。**范围**：宿主入口与纯协议包，不新增 MFS 命令、数据面语义、算子或存储格式。**规约依据**：AGENTS.md §1（spec-first）、§5（内核红线）、§8.1/§8.2、§10（文档留痕）、P12/P13/P15（认证、事件循环、载荷预算）。
>
> **本稿已按 2027-01-01 的代码与官方 MCP 规范重新核定**；与初版规划（2026-12-31）的差异见 §1。所有协议字段以 [MCP 2026-07-28 规范](https://modelcontextprotocol.io/specification/2026-07-28) 与官方 Python SDK 2.4.1 为准，不从二手文章抄字段。

## 0. 摘要

Mesa 的 MCP 形态是“平台内建 workflow → 声明参数与描述 → 得到 MCP 工具（skill）→ AI 客户端调用”。moonflux 不复制托管平台，而是把**已有的确定性能力**做成两样东西：

1. **`moonflux mcp serve`**：宿主侧 MCP 服务器，把固定白名单操作暴露成有类型、有边界的工具。传输：`--stdio` 与 **Streamable HTTP**（`POST /mcp`，默认回环）。
2. **版本化 Skill 目录**：`skills/<id>/skill.json` + 模板 + `SKILL.md`，由 `tools/gen_skill_catalog.py` 嵌入二进制；同一份清单生成 `moonflux_skill_<id>` 工具与 `moonflux skill ...` CLI / `SKILL.md` 导出。

三条不妥协（核定后仍成立）：

- **不新增数据面语义、不新增 MFS 协议命令**。MCP 是宿主入口；`core/mcp` 只做纯协议/校验/模型，全部可全后端编译；`core/client` 与浏览器编辑器不变。
- **默认只读；写入两段式**。写工具需 `--allow-write`（HTTP 还受角色约束），且必须 `plan → plan_id → apply(confirm:true, plan_id)`；`plan_id` 不匹配按 `stale_plan` 拒绝且不写。数据读取需 `--allow-read-data`。
- **没有内置 LLM、没有任意 shell/文件/URL/工具、没有远程 Skill 下载**。工具只映射到固定白名单操作；Skill 只来自嵌入清单，渲染后仍过真实 `@spec`/`@flow` 解析器。

## 1. 再次核定：计划 vs 现实（2027-01-01）

| 项 | 初版计划 | 核定结论（已按此实现） |
| :--- | :--- | :--- |
| 现代协议生命周期 | `initialize → notifications/initialized → tools/list`，含 `ping` | **2026-07-28 移除了 initialize/initialized/ping**：改为无状态 per-request `_meta`（`protocolVersion` + `clientCapabilities`）、必填 `server/discover`、每个结果带 `resultType:"complete"`、可缓存结果带 `ttlMs`/`cacheScope`。旧版 `initialize` 作为**兼容路径**保留（2025-11-25 / 2025-06-18 / 2025-03-26，stdin 首条/HTTP 首请求判定）。 |
| 版本协商 | `initialize` 返回最新共同版本 | 现代请求不支持版本时返回 `-32022`（`data.supported`/`requested`，HTTP 400）；旧版 `initialize` 不支持时回落到最新支持的旧版。 |
| HTTP 头/状态 | 笼统“按规范” | 2026-07-28：`MCP-Protocol-Version`、`Mcp-Method`、`Mcp-Name`（`tools/call`/`prompts/get`/`resources/read`；支持 `=?base64?…?=`）必须与 body 一致，否则 `400 -32020`；未知方法 `404 -32601`；通知 `202` 无 body；`GET`/`DELETE` `405 Allow: POST`；`Origin` 不合法 `403`；无 `Mcp-Session-Id`（现代）；`Accept`/`Content-Type` 校验；请求体上限 256 KiB。 |
| 旧版兼容 | 未要求 | 真实验证：现代与旧版客户端均可用；旧版 HTTP 只在 `initialize` 时发 `Mcp-Session-Id`，后续请求无会话 `400`；现代响应不发/不认会话。 |
| 结果形状 | “`text` 或 `structuredContent` 二选一” | 规范：`content` 必填，`structuredContent` 可选且若声明 `outputSchema` 必须符合；**推荐同时给序列化文本**。实现：二者同时提供且逐字节同一真值（`content[0].text == canonical(structuredContent)`），由门禁断言。 |
| 参数 Schema | 把 `additionalProperties:false` 当 MCP 要求 | MCP 只要求根 `type:"object"` 与合法 JSON Schema；`additionalProperties:false` 是 moonflux 的**内部纪律**（拒绝拼写错误），作为更严格子集实现并在生成器校验。 |
| 工具面 | S1 6 个 + S2 4 个 + skill；`data_dir` 可选 | 最终 14 个：**11 只读元数据**（含 3 个模板 Skill 工具）、**2 写**、**1 数据预览**。**MCP 不接受 `data_dir` 参数**：每个服务实例固定 `--data-dir`，避免把任意目录路径交给模型。 |
| `topic list` | “复用 CLI topic list” | CLI `topic list` 是**远程 only**（`resolve_remote`）。本地语义只在 serve 的 `CMD_TOPIC_LIST`（声明 ∪ 磁盘）。宿主新增 `local_topic_rows`（同一 `list_topics`/`disk_partition_end`/tenant 过滤）供 MCP 使用；结果按名排序。 |
| `consume_preview` | 本地 consume；`--partition` 忽略 | 新写有界预览：`partition_has_bytes` 预检（缺失 topic **不建目录**）、`open_partition_log_uncached`（能看见他进程 append）、`read_bounded`、≤50 条、≤64 KiB（文本值过界按字符截断并标 `truncated`）、`has_more`/`next_offset`、无 follow。读取仍可能触发正常的撕裂尾恢复/索引写（与 `consume` 同源），文档明示。 |
| HTTP 写权限 | “HTTP：ReadWrite/Root 才能写” | 实现为**显式闭合的 MCP 能力表 × 服务器开关 × 角色**：写工具需 `--allow-write` **且** 角色 ∈ `{read-write, root}`；数据预览需 `--allow-read-data` 且非 Node；Node 无任何 MCP 工具；租户凭据仅可 `topic_list`/`consume_preview`（`topic_list` 按前缀过滤，预览过 `authorize_topic`）。CI 断言。 |
| 认证 | 复用 `auth.json`/`core/auth` | 复用（静态 Bearer），但**明确边界**：这不是 OAuth 2.1/PRM，官方客户端若强制 OAuth 发现则不适用；非回环且未启用认证**拒绝启动**；明文+认证启动告警。MCP HTTP 暂不内建 TLS，远程部署需置 TLS 终止代理。 |
| 宿主实现 | 改造 CLI 函数为 Result；此外 `flow/pipeline plan` 同源 | 新文件 `mcp_host*.mbt` 复用同一批纯函数/校验（`@spec.parse_spec`、`@pipeline.compile/diff`、`@flow.compile_flow_tasks`、`@flow` 的 task 构建、`compile_node`/`resolved_function_sets`/`task_json`/`validate_tasks`/`write_task_set`、`operator_catalog_*`、`list_topics`/`disk_partition_end`、`@log` 读取、`doctor_facts`）。CLI 既有文本输出保持不变；`cmd_doctor` 已改调同一 `doctor_facts()`。 |
| 门禁编号 | p182/p183/p184 | **p182 已被 native-series 占用，p190 已被 collect-array 占用**；落地为 `e2e-p191-mcp-stdio.sh`（8 腿）、`e2e-p192-mcp-skills.sh`（7 腿）、`e2e-p193-mcp-http.sh`（8 腿），均进 `gates.sh` full；fast 增加 `gen_skill_catalog.py --check` 与 `gen_agent_docs.py --check`。 |
| 计划/审计哈希 | `plan_id` 用 SHA-256 规范 JSON | `core/codec` 新增纯 SHA-256（NIST 向量锚定）；`core/mcp` 提供 canonical JSON（code-unit 排序）与 `plan_id(kind, spec, state, data_dir)`；`state` 是完整任务集 + flow 记录（排除时间戳）；`spec_sha` 入审计。 |
| 交付阶段 | S1–S4 约 10–13 人日 | S1/S2/S3 与 S4 的嵌入文档/SKILL.md 导出/配置生成均已落地；远程集群只读工具与 OAuth 明确留作后续（§11）。 |

## 2. 设计原则

1. **同一份话**：plan/apply/doctor/operator/topic/preview 的语义来自同一批纯函数与校验；CLI 渲染文字，MCP 渲染 JSON。MCP 写路径与 CLI 写路径在门禁中做任务集逐字段对拍。
2. **core 保持纯**：`core/mcp` 无 IO、无时钟/随机；JSON-RPC 2.0 编解码、现代/旧版常量与协商、`_meta`/`resultType`/缓存提示、JSON Schema 子集、工具模型与结果封装、canonical JSON/SHA-256/`plan_id`、Skill 模板渲染。全后端编译；native 与 wasm-gc 测试均绿。
3. **固定操作面**：工具是编译期白名单；不接受文件路径、目录覆盖、任意 URL、外部 Skill、算子上传；`operator_describe` 只收 catalog id。
4. **默认只读、写入确认**：见 §1 权限矩阵。
5. **有界**：输入 JSON ≤256 KiB（HTTP 请求体上限 + schema 约束）；工具结果 ≤64 KiB（`consume_preview` 文本超限截断并标 `truncated`；其他结果由白名单大小约束）；`consume_preview` ≤50 条；无 follow/长流；HTTP 连接有读/写超时与连接上限（≤120，poll fd 预算）。
6. **确定性**：工具表按名字 code-unit 排序；列表/资源按名排序；`plan_id` 不含时间/随机；模板渲染是纯函数。
7. **可对拍**：`scripts/mcp_probe.py`（仅标准库、独立实现现代+旧版 client/SSE 解析、自带 selftest 15 项）驱动门禁与调试；协议边界用原始 stdlib HTTP/行协议直接断言。
8. **stdio 通道保护**：宿主库仍可能从旧路径 `note()` 到 stdout；MCP 调用期间用 C 垫片把 fd1 暂指 stderr，回复前恢复；启动/生命周期日志一律 stderr；门禁逐行断言 stdout 全是 JSON-RPC。

## 3. 架构与文件

```text
AI 客户端 ── stdio（NDJSON）或 Streamable HTTP（POST /mcp）
   ▼
apps/moonflux/mcp.mbt            cmd_mcp / serve / config；mcp 配置生成
  ├─ mcp_stdio.mbt               stdio 行读取、旧版/现代切换、stdout 守卫封装
  ├─ mcp_http.mbt                poll 循环、HTTP 解析、认证/限流、Origin、
  │                              头-体校验、旧版会话、非阻塞 outbox
  ├─ mcp_runtime.mbt             方法分发、resources/prompts、MCP 审计
  ├─ mcp_tools.mbt               工具白名单、Schema、能力/角色判定、参数校验
  ├─ mcp_host*.mbt               结构化宿主 API（doctor/operator/pipeline/flow/topic/preview）
  ├─ skill_runtime.mbt           嵌入清单解析、Skill 渲染 + 真实 plan
  ├─ skill.mbt                   skill list|show|render|export
  ├─ core/mcp                    JSON-RPC/协议/Schema/工具/模板/canonical/plan_id
  └─ core/codec/sha256.mbt       纯 SHA-256（NIST 向量）
skills/<id>/                     skill.json + 模板 + SKILL.md（5 个）
tools/gen_skill_catalog.py       → apps/moonflux/skill_catalog.mbt
tools/gen_agent_docs.py          → apps/moonflux/agent_docs.mbt（base64 嵌入三份文档）
scripts/mcp_probe.py             独立 stdlib MCP 客户端
scripts/e2e-p191/192/193-*.sh    三组门禁
```

**plan 不落盘**：plan 只读任务集/flow 记录并编译；`apply` 在写之前重算 plan 并比对 `plan_id`，随后复用发布期校验（transform 编译、函数集解析）和同一个 `write_task_set`/flow 记录写路径。flow apply 与 CLI 一致：写任务集 → 写 flow 记录（revision+1）→ 返回摘要。

## 4. 协议规格（已实现）

- **传输**：stdio 为一行一个 JSON-RPC 消息；HTTP 为单端点 `POST /mcp`，每请求一条消息（拒绝 batch）。
- **现代（2026-07-28）**：`server/discover` 必需；所有请求 `params._meta` 必带 `io.modelcontextprotocol/protocolVersion` 与 `clientCapabilities`（缺 → `-32602`/HTTP 400）；结果带 `resultType:"complete"` 与 `_meta.io.modelcontextprotocol/serverInfo`；`server/discover`、`tools/list`、`resources/list`、`resources/templates/list`、`resources/read`、`prompts/list` 带 `ttlMs`/`cacheScope`；未知方法 `-32601`（HTTP 404）；不支持版本 `-32022`（HTTP 400，`data.supported/requested`）；头-体不一致/缺失 `-32020`（HTTP 400）。
- **旧版（2025-11-25 等）**：stdio 首条 `initialize` + `notifications/initialized`；HTTP `initialize` 返回 `Mcp-Session-Id`，后续须带；`ping` 可用；结果不加 `resultType`；`server/discover` 不可用。未知/过旧版本在 `initialize` 中回落到 `2025-11-25`。
- **能力声明**：`tools`/`resources`/`prompts` 均为 `listChanged:false`；`resources.subscribe:false`；无 `subscriptions/listen`、无 SSE 推送、无 logging/setLevel、无 MRTR、无 sampling/roots/elicitation。
- **错误分层**：协议/权限错误走 JSON-RPC error（`-32602` 未知工具、`-28000` 权限、`-28001` 限流、`-28002` 未认证为非 JSON-RPC HTTP 401 的 body 码）；工具执行/参数校验错误走 `result.isError:true` + `{"ok":false,"error":{code,message,path?,details?}}`。应用码放在 JSON-RPC 保留区间之外（`-28000..`）。
- **认证**：`Authorization: Bearer <token>`；认证与限流在解析 JSON body/路由之前；401 带 `WWW-Authenticate: Bearer realm="moonflux"`；`--max-rps`/`--max-rps-reserve` 复用既有 token bucket（进程级 + 凭据级 `max_rps`），超限 429。

## 5. 工具白名单与契约

**只读元数据（11）**：`moonflux_doctor`、`moonflux_operator_list`、`moonflux_operator_describe`、`moonflux_pipeline_plan`、`moonflux_flow_plan`、`moonflux_topic_list`、`moonflux_skill_list`、`moonflux_skill_describe`，以及三个模板工具 `moonflux_skill_flow_consecutive_alert`、`moonflux_skill_flow_aggregate_window`、`moonflux_skill_pipeline_builtin_rules`。

**写（2）**：`moonflux_pipeline_apply`、`moonflux_flow_apply`。输入 `spec|flow`、`plan_id`、`confirm`；`confirm!=true` → `rejected`；plan 重算不一致 → `stale_plan`；成功分别等价于 CLI `pipeline apply -f`（单 spec upsert，不含 `--replace/--set/--points/--remote`）与 `flow apply -f`。写与拒绝写均审计。

**pipeline graph（决策 333）**：`moonflux_pipeline_plan`/`apply` 接受 opt-in `spec.graph`（`parse_graph_document`；线性仍 `parse_spec`）。plan 返回 `topology`、`semantics`（`text` 与 CLI 逐字一致）、`graph`（routing/on_no_match/nodes/edges）、结构化 `diff`（nodes/edges 各 add/update/remove + policy）、跨形态 `topology_switch`（`{from,to,full_replace}`）与共享 `task_plan_body` 渲染的 `plan` 行（首行 `pipeline <name> (mcp)`，其余与 CLI plan 一致；graph plan 无 `processes`）；apply 复用发布期校验（transform/函数集/边 `when`）并保存 graph IR，summary 报 `nodes`/`edges`。坏边返回 `bad-value` + `path:"$.spec.graph.edges[i].when"` + `task <name>: graph edge rejected: ...`；悬空边 `edges[i].to`；`on_no_match=dead_letter` 缺 `spec.dead_letter.topic` 回指 `on_no_match`。边界：仅本地 data dir，不含远程集群/`--replace`/`--set`/`--points`/删除/启停/长时运行；MCP 不做图编辑/渲染（编辑器 graph 渲染由 editor-kernel/page 提供，见 README 339）；不含 FlowSpec DAG 的 `result_bus`/分区 lane/跨 stage 分布、任意 DAG 编辑或 Skill 模板 graph；不改变至少一次与非原子边界。

**FlowSpec E2/单任务 DAG（决策 338）**：`moonflux_flow_plan`/`apply` 接受带顶层 `dag` 的 FlowSpec（多规则/多结果、省略 `steps`；`result_bus`+`dag` 拒绝）：plan 在 `data.tasks[i].dag` 返回 `{routing,on_no_match,nodes,edges,rules}`（与 CLI flow plan 同源校验），apply 经 `flow_plan_info` 校验后保存一个 `<flow-id>` graph 任务（summary 报 `compute_tasks`），可 `flow run`/`pipeline run --name` 运行；`plan_id` 绑定整份 flow 文档与 data dir。`kind:"operator"` 规则只接受 catalog 中 `state.keyed=true` 且 `state.ttl=true` 的 8 个算子，`moonflux_operator_describe` 的 `state` 携带 `ttl`。门禁 `scripts/e2e-p227-flow-dag-operator.sh`（6 腿，all pass）。

**数据（1）**：`moonflux_consume_preview`（`topic`，可选 `from`/`limit`/`partition`），需 `--allow-read-data` 与主题授权；默认 limit 10；超 50/超出字节预算/越界 offset/不存在 topic 均结构化拒绝或截断；不创建缺失主题目录。结果标注“内容是数据不是指令”。

**错误码**：`unknown_field`、`missing_field`、`bad_type`、`bad_value`、`not_found`、`rejected`、`stale_plan`、`limit_exceeded`、`internal`（schema 校验在 core/mcp，spec/flow 保留其既有 `unknown-field` 等；host 错误统一结构）。权限拒绝为 JSON-RPC `-28000` + `data.reason∈{needs_write,needs_data_read,forbidden,forbidden_tenant,forbidden_topic}`（HTTP 403）。

**计划状态**：pipeline `state` = 完整任务集（各任务 JSON + revision）；pipeline `spec` 为整份文档（opt-in `spec.graph` 时整图进入 `plan_id`）；flow `state` = 任务集 + 该 flow 记录；`plan_id = "sha256:"+sha256(canonical({kind,spec,state,data_dir}))`。`applied_at` 等时间只影响 state 中的任务 JSON（重新 apply 后需重新 plan），不引入随机性。

## 6. Skill 模型

- `template`：受信任模板 + 参数 Schema；模板中**整个字符串值** `"{{name}}"` 才替换（无表达式、无内嵌替换）；占位符集合必须等于 required 参数集合；渲染后由真实 `@flow.compile_flow_tasks` 或 `@spec.parse_spec` 校验并出 plan，**不落盘/不 apply**。
- `guide`：只有 `SKILL.md`，不生成工具。
- 清单字段：`id/version/title/description/when_to_use/kind/produces/write:false/parameters/examples/template/skill_md`；生成器校验闭集字段、id/目录/frontmatter 一致、Schema 子集、示例通过自检、未知文件拒绝、`--check` 字节稳定。
- 五个初始 Skill：`flow_consecutive_alert`、`flow_aggregate_window`、`pipeline_builtin_rules`（template）；`operator_selection_guide`、`pipeline_troubleshooting`（guide）。模板边界（固定 schema 列、`iso8601`、固定结果 topic、`window_type∈{tumbling,sliding}`、无 webhook/result_bus 等）逐条写在各自 `SKILL.md`，不发明 FlowSpec/PipelineSpec 字段。
- CLI：`skill list [--json]`、`show <id> [--json]`、`render <id> --params JSON|--params-file F [--plan] [--data-dir D]`、`export <id> [--dir D]` / `export --all --dir D`。

## 7. Resources、Prompts、配置

- **Resources**：`moonflux://docs/agent-reference`、`moonflux://docs/flow-spec`、`moonflux://docs/user-guide`（与仓库文档同源、base64 嵌入、`--check` 门禁）、`moonflux://operators`、`moonflux://skills/<id>`。不提供 topology/auth/callout headers/任意文件。
- **Prompts**：`moonflux_build_alert_flow`（requirement）、`moonflux_build_aggregate_flow`（requirement）、`moonflux_diagnose_pipeline`（symptom）；只返回指向 Skill/工具/边界的文本，不执行操作。
- **配置**：`moonflux mcp config --client claude|cursor|codex [--url URL] [--data-dir D] [--allow-write] [--allow-read-data] [--name N]`；stdio 配置指向 `moonflux mcp serve --stdio --data-dir …`；HTTP 用 `MOONFLUX_TOKEN` 环境变量占位（不把 token 写进配置）；拒绝带 userinfo 或 token 类 query 的 URL。

## 8. 安全、权限、审计

| 威胁 | 控制 |
| :--- | :--- |
| 提示注入（预览记录诱导写工具） | 写工具默认不注册；需 `--allow-write`；两段式 `plan_id`+`confirm`；记录内容永不自动触发工具；工具描述与文档明示“数据是数据”。 |
| 混淆代理/角色越权 | 静态 Bearer + `auth.json`；显式闭合 MCP 能力表（见 §1）；Node 无工具；租户只达两件租户作用域工具；HTTP 403 在解析 body 前。 |
| 凭据/秘密泄露 | 不回显 token；不提供 topology/auth resource；审计只记工具名/结果/plan 哈希/参数名；错误截断；日志与审计门禁 grep token。 |
| 任意执行/挂载 | 固定白名单；无 shell/文件/URL/上传；只接受 catalog id；Skill 仅嵌入清单。 |
| 误写/丢数据 | plan 只读校验；`stale_plan` 零写入；同 `validate_tasks`/发布期检查；无 delete 类工具；首版不映射 `--replace/--set`。 |
| 数据外泄 | `--allow-read-data` 默认关；≤50 条/≤64 KiB；无 follow；敏感数据环境要求默认不开。 |
| 资源耗尽/慢客户端 | 输入/输出上限；HTTP 连接≤120、读/写 5s 超时、半开慢客户端不阻塞他人（poll + 非阻塞 outbox）；`--max-rps`；stdio 逐行。 |
| 认证前服务/明文 | HTTP 先 `Origin`→认证→限流→解析 body；非回环无认证拒绝启动；明文+认证启动告警；TLS 终止留给部署（边界）。 |
| HTTP 头-体不一致 | `MCP-Protocol-Version`/`Mcp-Method`/`Mcp-Name` 校验（含 base64 哨兵）、路由头重复拒绝、`-32020`。 |
| 协议漂移 | 以官方规范 + 官方 SDK 2.4.1 行为为锚；`mcp_probe.py` 独立实现客户端并自测；门禁钉住头/状态/错误码。 |

审计事件：`event:"mcp"`，字段 `tool/outcome(ok|denied|error)/plan_id/spec_sha/arg_names?`；写工具与数据工具失败/拒绝必记，读工具默认不记，`--audit-reads` 只记工具名与参数名（不记值）。`audit_auth` 记认证允许/拒绝（不记 token）。

## 9. 验证与门禁

- **`scripts/e2e-p191-mcp-stdio.sh`（8 腿）**：discover/能力/缓存提示；只读工具集精确且排序；doctor/operator 与 CLI 同值；pipeline plan 与 CLI 语义行一致、不写盘、非法 spec 点名；flow plan 与真实编译器同源、不写盘、非法 flow 点名；未知工具/方法/参数、缺 `_meta`、不支持版本、坏 JSON、通知无响应、会话继续；旧版 2025-11-25 握手/ping/工具；资源列表/嵌入文档/Skill/算子资源读取与 Prompt 文本（未知 URI / 缺参数拒绝）；EOF 与 SIGTERM 干净退出；stdout 全是合法 JSON-RPC、stderr 有生命周期行、单行 ≤64 KiB。
- **`scripts/e2e-p192-mcp-skills.sh`（7 腿）**：五个 Skill 清单/`SKILL.md`/导出；每个模板示例经 `skill render --plan` 由真实 parser 校验；MCP 只读 Skill 工具与 Schema 拒绝；flow 写路径（拒绝/过期/成功/再 apply 过期）与 CLI 任务集/记录逐字段对拍；pipeline 写路径与 CLI 对拍；`consume_preview` 权限门、50 条/64 KiB 截断、越界/缺失 topic 无副作用；审计只记哈希/结果且 `--audit-reads` 只记参数名。
- **`scripts/e2e-p193-mcp-http.sh`（8 腿）**：回环无认证现代全流程、与 stdio 同值、405/404/Origin 403/202；`400 -32602/-32020/-32022`、`404 -32601`、坏 JSON/batch/Content-Type/Accept；半开慢客户端不阻塞；旧版会话（无会话 400）；非回环无认证拒启；静态 Bearer 401、只读/读写/root/node/租户、认证先于路径/body、token 不入审计/日志；服务器开关与角色交集；`--max-rps` 429 与恢复。
- **单测**：`core/mcp` wbtest（JSON-RPC/协议/Schema/模板/plan_id/结果封装）native + wasm-gc；`core/codec_test/sha256_test.mbt` NIST 向量与填充边界；`apps/moonflux/skill_catalog_wbtest.mbt` 清单/示例/真实 parser/占位符一致性；既有套件全量回归。
- **生成物**：`gen_skill_catalog.py --check`、`gen_agent_docs.py --check` 进 `gates.sh` fast 的生成物步骤；`moon info` 生成 `core/mcp/pkg.generated.mbti` 与 `core/codec` 新增 `sha256`。
- **外部锚点**：官方 Python SDK 2.4.1 的行为（`server/discover`、头镜像、`resultType`、legacy 回退）在实现期逐模块核对；独立 `mcp_probe.py --selftest` 15 项作为快速锚点。未把第三方 SDK 加入 CI 依赖。
- **边界**：`gates.sh full` 含 p191–p193（2027-01-01 实测 **212 passed, 0 failed**）；fast 含生成物、fmt/info、四目标构建、native+wasm-gc 测试、js editor-kernel 测试（当前 **17/17**；fast 19/19 步）。性能与负载只报告，不作门禁（决策 33/41）。

## 10. 落地记录

- 新包：`core/mcp`（jsonrpc/protocol/schema/tools/template/plan + wbtest）；`core/codec/sha256.mbt` + 测试。
- 宿主：`apps/moonflux/mcp*.mbt`、`skill_runtime.mbt`、`skill.mbt`；`main.mbt` 接入 `mcp`/`skill` 与布尔 flag；`cli_shim.c` stdout 守卫；`moon.pkg` 引入 `core/mcp`；`cmd_doctor` 复用 `doctor_facts`。
- 资产：`skills/` 五个 Skill；`tools/gen_skill_catalog.py`；`tools/gen_agent_docs.py`；`docs/agent-reference.md`；生成的 `apps/moonflux/skill_catalog.mbt`、`agent_docs.mbt`。
- 客户端/门禁：`scripts/mcp_probe.py`、`scripts/mcp_gate_common.py`、`scripts/e2e-p191/192/193-*.sh`；`scripts/gates.sh` 接入。
- 文档：`README.md` 决策 296、文档导航；`docs/feature-matrix.md`、`docs/user-guide.md`（AI 接入节）、`docs/architecture.md`（包/入口）；本稿。

## 11. 未做与后续（边界）

- **远程集群工具**：首版 MCP 只操作本地 `--data-dir`；`--remote` 只读集群工具（status/offsets/run list 等）、`topic create/delete`、`task start/stop`、`function-set` 管理、`pipeline delete`、长时 `run` 仍走 CLI/运维路径。理由：销毁性/长时操作需人确认，等只读+apply 有真实使用证据再扩。
- **OAuth 2.1 / Protected Resource Metadata**：未实现；静态 Bearer 是明确的部署级自定义认证策略。需要标准 OAuth 的客户端应经支持 OAuth 的网关/代理接入，或使用 stdio。
- **TLS**：`mcp serve --listen` 不内建 TLS（明文回环/内网）；远程暴露请置 TLS 终止代理并在 `auth.json` 启用凭据。
- **SSE/推送**：不提供 `subscriptions/listen`、`list_changed` 推送、SSE 响应流；`GET`/`DELETE` 405；服务端只回单 JSON。
- **MRTR / sampling / roots / elicitation / tasks**：不接；`inputResponses`/`requestState` 按 name 拒绝。
- **x-mcp-header**：工具参数未标注 `x-mcp-header`；未验证 `Mcp-Param-*`（规范允许不使用）。
- **`--replace`/`--set`/`--points`/`--remote` 语义**：MCP 写工具只覆盖单 spec upsert / flow apply；其余留给 CLI。
- **`consume_preview` 只读字面性**：打开日志仍可能触发既有撕裂尾恢复与索引重建（与 consume 同源）；不建缺失 topic 的目录。需要严格零写读取需内核提供只读打开，另行立项。
- **Skills**：无远程市场/用户上传；模板固定字段边界见各 `SKILL.md`；`flow_aggregate_window` 只支持 tumbling/sliding。
- **认证轮转**：MCP HTTP 启动时读一次 `auth.json`；未接 P24 的 mtime 热重载（与现有 server 的 rotation 机制可后续复用）。
- **多实例/多租户全局持锁**：单进程单 `--data-dir`；多进程共享同一 data-dir 的写并发不在本切片。
- **指标**：MCP 未暴露 `/metrics` 或按工具计数。
- **EOS/事务面**：MCP 不暴露事务工具（无 `CMD_TXN_*` begin/add/commit/abort/status/marker/log-state，无 read_committed 选项）与 `read_committed` 读面，也不提供事务化流水线运行面；默认 `moonflux_pipeline_plan` 仍返回 `exactly_once=unsupported; transactions=unsupported`。内部 EOS 已落地 C1 幂等生产、C2 事务协调者 + 分区标记 + LSO 视图、C3 `read_committed`/LSO 读可见性与状态重放、C4 事务化流水线窄闭环与 C5a 多内部 topic sink + 单 lane 事务图（opt-in；`delivery.transactional: true`；README 323/324/340/341/342/343；`dag_atomicity=supported` 仅该闭包），走协议命令、CLI `consume --read-committed`/`pipeline run` 与独立探针（`scripts/txn_probe.py`）；C3 只是 opt-in 可见性（旧未提交读与 `--committed` 仍暴露事务数据）；C4/C5a 运行路径只有 CLI `pipeline run`（本地或 `--control`+`--cluster-data`），**SC 调度/runner 托管执行 fail-closed 不支持**；FlowSpec/编辑器/MCP 不表达/渲染 `delivery.transactional`（C5a 起 MCP 图 JSON 对事务图报 transactional 字段 + `dag_atomicity=supported`，但仍无事务 runner/`read_committed` 读面），非事务 pipeline 不 opt-in `read_committed`；C5b 已落 connector 级 Kafka 事务 producer + read_committed Fetch（README 344；Kafka 自己的事务、无 2PC、与 Moonflux 事务不合一、事务流水线仍拒绝 Kafka sink；MCP 仍不暴露事务工具/`read_committed` 读面）；C5b 之后的 TxnOffsetCommit/外部 sink 原子性/跨系统 2PC/多分区/并行 lane/leader epoch 未实现。

## 12. 决策与证据索引

- 立项：[`README.md`](../README.md) 决策 277；落地：[`README.md`](../README.md) 决策 296。
- 本稿：`docs/ai-mcp-skill-plan.md`（状态/边界/契约）；`docs/agent-reference.md`（嵌入给 Agent 的精简版）。
- 门禁：`scripts/e2e-p191-mcp-stdio.sh`、`scripts/e2e-p192-mcp-skills.sh`、`scripts/e2e-p193-mcp-http.sh`；`scripts/mcp_probe.py`。
- 生成物：`apps/moonflux/skill_catalog.mbt`、`apps/moonflux/agent_docs.mbt`（`--check` 进 gates）。
