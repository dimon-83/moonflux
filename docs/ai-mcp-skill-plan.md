# AI 交互面规划：MCP 服务器与 Skill 目录

> **定位**：让 AI 客户端（Claude Desktop / Claude Code / Codex / Cursor 等）能以标准 **MCP（Model Context Protocol）** 调用 moonflux，并提供像 [Mesa MCP](https://docs.getmesa.com/tools/mcp) 那样的“可被 AI 直接调用的 Skill”。**状态**：规划稿（未实现，决策 277）；**范围**：纯规划，不改变任何现有协议、算子、存储或发布语义。**规约依据**：AGENTS.md §1（spec-first）、§5（内核红线）、§12（安全面纪律）、§8.1（算子沙箱纪律）、§10（文档与留痕）；[`docs/flow-spec.md`](flow-spec.md)、[`docs/architecture.md`](architecture.md)。

## 0. 摘要（先看这个）

Mesa 的 MCP 形态是：**在平台里建一个 workflow → 声明参数与描述 → 得到一个 MCP 工具（他们也叫 skill）→ AI 客户端连接后调用**（[MESA MCP 文档](https://docs.getmesa.com/tools/mcp)、[Mesa MCP 博客](https://www.getmesa.com/blog/universal-mesa-mcp-server-for-ai)）。moonflux 不需要复制它的托管平台，而是把**已有的 spec/编译/apply/算子/查询能力**做成两样东西：

1. **`moonflux mcp serve`**：一个宿主侧 MCP 服务器，把 moonflux 的固定操作暴露成有类型、有边界的工具（第 4 节）。
2. **版本化 Skill 目录**：每个 Skill 是一份受信任的清单 + 模板/指南，生成 MCP 工具和面向编码 Agent 的 `SKILL.md`，与算子目录同样嵌入二进制、同样有 `--check` 生成物门禁（第 5 节）。

三条不妥协：

- **不新增数据面语义、不新增 MFS 协议命令**。MCP 只是宿主入口（与 `serve`/`sc`/`flow` 同级），每个工具映射到已有操作或其纯编译函数；`core` 只新增**纯**的 JSON-RPC/工具模型包，不读网络、不读文件。
- **默认只读；写入两段式**（`plan → 返回 plan_id → apply(confirm, plan_id)`），并且服务器默认不注册写工具，需显式 `--allow-write` / 角色凭据。读取记录数据也需要显式 `--allow-read-data`。
- **没有内置 LLM、没有任意 shell/文件/URL 工具、没有远程 skill 下载**。MCP 服务器不替 Agent 思考，不执行 Agent 生成的任意代码；它只是把 moonflux 的确定性能力讲清楚、验严格、执行受控。

分四步落地（第 7 节）：**S1** 只读 stdio 服务器 + 纯 `core/mcp` + 结构化 host API；**S2** 写路径两段式 + Skill 目录（`moonflux skill`）；**S3** Streamable HTTP + 认证/角色；**S4** 文档嵌入、配置生成、`SKILL.md` 导出与发布。总计约 10–13 人日。

## 1. 对标：Mesa 的 MCP 是什么，moonflux 要做什么

| Mesa 的能力（公开文档） | moonflux 对应设计 | 不照搬的部分 |
| :--- | :--- | :--- |
| 在 Mesa 里建 workflow，加一个 MCP trigger；给参数写清类型与描述；给工具起清楚的名字与描述，AI 才选得对 | Skill 清单（`skill.json`）→ 生成 `moonflux_skill_<id>` 工具：参数 JSON Schema + 面向模型的 `description`/`when_to_use` | Mesa 的 workflow 在平台里可视化编排；moonflux 的 Skill 是仓库里的受信任清单 + 模板，走 spec 校验 |
| 连接信息交给 AI 客户端（Mesa 文档示例：Claude Desktop 配 `npx mcp-remote https://…/sse/ID/KEY`） | `moonflux mcp config --client claude\|cursor\|codex` 生成配置；stdio 一行可接 | **不把凭据放 URL 路径**；用 `Authorization` 头/本地 stdio（AGENTS P12；凭据不进日志） |
| “Skill” 有名字、描述、参数，可被 AI 选中与链式调用 | Skill 目录：`moonflux skill list\|show\|render\|export`；同一清单既生成 MCP 工具也生成 `SKILL.md` | 不做远程/用户上传 Skill 市场；首版只信任随仓库发布的 Skill |
| 请求有时限与限流（Mesa 文档：单请求上限 60s、按套餐限流） | 每个工具有结果字节上限与超时；HTTP 端点有每会话/每凭据限流（复用现有 max-rps 机制） | 不做按套餐计费/配额产品化 |
| MCP 配置 JSON 像密码一样保管 | 文档与 `mcp config` 输出明确说明；服务器不回显 token；审计不记凭据 | — |

补充：MCP 规范在 2026-07-28 修订中把核心改为无状态、Streamable HTTP 去掉了 GET 流端点、列表结果可缓存、并加严了授权（参考 [规范修订说明](https://modelcontextprotocol.io/specification/2026-07-28/changelog)、[Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)）。实施时**以官方规范与官方 SDK 探针逐字段确认**，不从二手文章抄字段；首版只声明支持的协议版本集合，未知版本按名拒绝。

## 2. 设计原则（红线）

1. **同一份话**：`pipeline plan/apply`、`flow plan/apply`、`operator list/describe`、`doctor` 等操作必须有**一份结构化实现**；CLI 把它渲染成文字，MCP 把它渲染成 JSON，两者不得各写一套判断（参考仓库既有的“两个宿主，同一份话”）。测试对拍 CLI 与 MCP 的同一操作。
2. **core 保持纯**：`core/mcp` 只有 JSON-RPC 2.0 消息类型、协议版本与能力协商、工具/资源元数据模型、参数校验辅助函数、错误码——全部纯函数、`Result` 返回、无 IO、无时钟/随机、全后端可编译（native + wasm-gc 测试）。stdio/HTTP 循环、认证、审计、门禁放 `apps/moonflux`。
3. **MCP 不是新协议面**：不新增 `CMD_*`，不改 `core/client`；远程集群操作仍走既有客户端/控制面命令，权限仍由 `core/auth.permit` 的闭集表判定。新增服务端入口必须“认证前不服务任何命令”（AGENTS P12）。
4. **固定操作面**：工具是白名单，每个工具映射到一个已知宿主操作。没有 `run_shell`、`read_file`、`fetch_url`、`upload_operator` 之类通用能力。spec 以 JSON 对象传入，不接受任意文件路径（`--file` 的语义留在 CLI）。
5. **默认只读、写入确认**：服务器启动默认只注册读工具；`--allow-write` 才注册写工具；写工具必须带 `plan_id` + `confirm`；数据读取工具需要 `--allow-read-data`。HTTP 下用 token 角色映射同样约束。
6. **有界**：每个工具输入有上限（JSON 字节、数组长度、分页）；输出有上限（默认上限 + `truncated` 标志）；禁止 `--follow`/无限流式工具；`consume_preview` 固定 `limit ≤ 50`、字节 ≤ 64 KiB。超时是硬期限，超时返回结构化错误，不挂住会话。
7. **确定性**：工具输出稳定排序（工具按名字排序、列表按既有 CLI 顺序）；`plan_id` 是规范 JSON 哈希（不含时间戳）；不读时钟、不写随机值进内容。没有 LLM 调用、没有采样。
8. **可对拍**：自带脚本客户端（Python 标准库，独立实现 MCP 客户端侧）是门禁；另用官方 MCP SDK 客户端做**外部锚点**（探针，不进 fast 门禁，因为它引入第三方依赖）。

## 3. 总体架构

```text
AI 客户端（Claude Desktop / Claude Code / Codex / Cursor / 任何 MCP 客户端）
        │  stdio（S1）或 Streamable HTTP（S3）上的 MCP / JSON-RPC 2.0
        ▼
apps/moonflux/mcp.mbt            ← 新命令 `moonflux mcp serve`（宿主，apps 层）
  ├─ core/mcp                    ← 新包：JSON-RPC 2.0 + 协议版本 + 工具/资源模型 + 参数校验（纯）
  ├─ apps/moonflux/mcp_host.mbt  ← 结构化 host API：Result[Json, ApiError]（新）
  │     ├─ core/spec、core/flow、core/pipeline、core/operator（纯编译/校验，已有）
  │     └─ 既有宿主函数：operator catalog、pipeline/flow apply、doctor、topic list、consume（已有）
  ├─ apps/moonflux/skills.mbt    ← Skill 渲染 + Skill 目录（清单嵌入，类似 operator_catalog）
  ├─ apps/moonflux/audit.mbt     ← 审计（已有，写与拒绝才记）
  └─ 认证/角色（core/auth，已有；S3 起 HTTP 用）
```

包与文件计划：

| 路径 | 内容 | 阶段 |
| :--- | :--- | :--- |
| `core/mcp/`（`moon.pkg` + `jsonrpc.mbt`、`protocol.mbt`、`schema.mbt`、`spec.mbt` + wbtest） | 纯协议模型：`Request`/`Response`/`Error` 编解码；`tools/list`、`tools/call`、`resources/*`、`prompts/*` 的参数结构；JSON Schema 子集校验（`type`/`properties`/`required`/`additionalProperties:false`/`enum`/`minimum`/`maximum`/`maxLength`）；工具结果 `isError` 与错误码常量；协议版本常量与协商函数 | S1 |
| `apps/moonflux/mcp_host.mbt` | 把 CLI 背后的操作抽成结构化函数：`doctor_json`、`operator_list_json`、`operator_describe_json`、`pipeline_plan_json`、`flow_plan_json`（S1）；`pipeline_apply_json`、`flow_apply_json`、`topic_list_json`、`consume_preview_json`（S2）。错误为稳定码 + 路径 + 消息 | S1–S2 |
| `apps/moonflux/mcp.mbt`（+ `mcp_stdio.mbt`、S3 的 `mcp_http.mbt`） | `moonflux mcp serve --stdio` / `--listen 127.0.0.1:port`；工具注册表、调用分发、审计、超时/上限；日志只写 stderr（stdio 的 stdout 是协议通道） | S1/S3 |
| `skills/<id>/skill.json` + `skills/<id>/SKILL.md` | Skill 源文件（受信任，随仓库发布） | S2 |
| `tools/gen_skill_catalog.py` → `apps/moonflux/skill_catalog.mbt` | 生成嵌入清单；校验 id/version/工具名唯一/模板存在；`--check` 进 `gates.sh`（与 `gen_operator_catalog.py` 同一模式） | S2 |
| `apps/moonflux/skill.mbt` | `moonflux skill list\|show\|render\|export` 命令 | S2 |
| `scripts/mcp_probe.py` | Python 标准库 MCP 客户端探针（独立实现，不依赖官方 SDK），门禁与调试共用 | S1 |
| `scripts/e2e-p182-mcp-stdio.sh`、`scripts/e2e-p183-mcp-skills.sh`、`scripts/e2e-p184-mcp-http.sh` | 三阶段门禁 | S1–S3 |
| `docs/agent-reference.md` | 面向 Agent 的精简参考（spec 字段、命令、边界），生成嵌入或随文档分发 | S4 |

**为什么把 host API 抽出来而不是在 MCP 里 `popen("moonflux …")`**：子进程要解析人类可读输出，语义会漂移，而且 `moonflux` 不一定在 PATH。S1 只抽 5 个只读操作为最小切片；写操作在 S2 抽。CLI 原有文字输出保持不变（用 goldens / 既有门禁兜底）；抽取是“把计算与渲染分开”，不是重写规则。

**工具如何注册**：`core/mcp` 定义 `ToolSpec`（名字、描述、输入 schema、读写级别）；`apps/moonflux` 持有实际 handler 表。工具表是编译期常量/生成物，**不接受运行时注册**；Skill 工具也由嵌入清单生成。新增 `mcp`、`skill` 子命令要同步 `apps/moonflux/main.mbt` 的 `is_command`/分发（`scripts/audit-verbs.py` 会核对两表一致），新 flag 同步 `scripts/audit-flags.py`。

## 4. MCP 服务器规格

### 4.1 传输与生命周期

- **stdio（S1，主路径）**：`moonflux mcp serve --stdio`。stdin/stdout 上每行一个 JSON-RPC 2.0 消息；stdout **只**输出协议消息，所有日志/警告走 stderr（与 `opened` 行同一纪律）。本地使用即生成客户端配置：`{"command":"moonflux","args":["mcp","serve","--stdio"]}`（若命令在 PATH）。
- **Streamable HTTP（S3）**：`moonflux mcp serve --listen 127.0.0.1:PORT`，`POST /mcp` 承载 JSON-RPC；协议版本走 HTTP 头（按当前规范）；默认只绑回环。以 2026-07-28 修订为基线（无状态核心；该修订移除了 GET 流端点），**首版不做 SSE 长连接推送**；旧客户端若只认 SSE，文档明确不支持并指向 stdio。
- **生命周期**：`initialize`（协商协议版本，返回 `serverInfo`、`capabilities`）→ `notifications/initialized` → `tools/list` / `tools/call` / `resources/list` / `resources/read` / `prompts/list` / `prompts/get` / `ping`。能力声明只含 `tools`、`resources`、`prompts`（`listChanged:false`、`subscribe:false`）；**不实现** `sampling`、`roots`、`elicitation`——服务器不向客户端要模型回合，不做模型调用。
- **版本**：`core/mcp` 维护 `SUPPORTED_PROTOCOL_VERSIONS`；`initialize` 返回双方都支持的最新版本，否则返回规范化错误并在错误信息里列出支持集合。HTTP 请求带不支持的协议版本头时按规范返回错误（具体状态码与 JSON-RPC 码按官方规范实现，不从回忆里抄）。
- **错误**：JSON-RPC 层用标准码（`-32700` 解析错误、`-32600` 无效请求、`-32601` 方法不存在、`-32602` 无效参数、`-32603` 内部错误）；工具业务失败用 `result.isError=true` + 文本 JSON `{"ok":false,"error":{"code":"…","message":"…"}}`，**不泄露**堆栈、内部路径、凭据。未知参数一律拒绝（与 spec 的未知字段纪律一致），错误里点名参数。

### 4.2 工具总表（首版目标集合）

工具名带 `moonflux_` 前缀，避免与其它服务器冲突；工具描述里写明“何时用/何时不用”，因为模型靠描述选工具。下表是完整白名单——**不在表里的能力首版不提供**。

**S1（只读、仅元数据，不需要 `--allow-write`/`--allow-read-data`）**

| 工具 | 复用操作 | 输入 | 输出（canonical JSON 的 `data`） | 备注 |
| :--- | :--- | :--- | :--- | :--- |
| `moonflux_doctor` | `doctor --json` | 无 | 平台事实（flush 模式、wasmtime 库路径等既有字段） | 已有 JSON 输出，直接复用 |
| `moonflux_operator_list` | `operator list` 的健康判定 + catalog | 无（可选 `dir`？首版不给路径） | 每个 catalog 条目：id、version、status（ok/builtin/unusable）、category、runtime（builtin/wasm）、mode | 排序稳定；与 CLI 的健康语义同一函数 |
| `moonflux_operator_describe` | `operator describe --operator <id>` | `operator`（catalog id，可带 `@version`） | builtin：module/runtime/分片上限；wasm：module、size、abi_version、budget tiers、wall-clock 说明 | **只接受 id**，不接受文件路径（不提供任意文件读取） |
| `moonflux_pipeline_plan` | `pipeline plan` 的编译与差异 | `spec`（PipelineSpec JSON 对象）；可选 `data_dir`（默认服务器启动时的 `--data-dir` 或 `.moonflux-data`） | `{processes:[{name,capability,detail}], diff:{add,update,remove}, semantics:{…}, plan_id}` | 只读：plan 不落盘；当前拓扑来自 data-dir 的 `topology.json` |
| `moonflux_flow_plan` | `flow plan` 的 `flow_build` | `file`？→ 改为 `flow`（FlowSpec JSON 对象）；可选 `data_dir` | `{id, title, tasks:[{name, transforms:[{operator_id,version,runtime,module|"builtin",config}], result topics, dispatches}], plan_id}` | 与 CLI `flow plan` 同源；不写 `flows/<id>.json` |
| `moonflux_skill_list` | Skill 清单 | 无 | `{skills:[{id,version,title,description,when_to_use,write,produces}]}` | S2 之前可只有骨架/空集；S2 填充 |
| `moonflux_skill_describe` | Skill 清单 | `id` | 完整参数 schema、模板说明、示例参数、`SKILL.md` 文本 | 只读 |

**S2（写与数据读取；服务器启动必须显式打开）**

| 工具 | 启用条件 | 输入 | 行为与边界 |
| :--- | :--- | :--- | :--- |
| `moonflux_pipeline_apply` | `--allow-write`（HTTP：ReadWrite/Root 角色） | `spec`、`plan_id`、`confirm`（必须为 `true`） | 先用同一 plan 函数重算；`plan_id` 不匹配（拓扑/策略已变）→ `stale_plan` 拒绝；成功后返回与 CLI `pipeline apply` 等价的结果摘要；审计一行 |
| `moonflux_flow_apply` | 同上 | `flow`、`plan_id`、`confirm` | 同上（`flow apply` 的 existing/merge/revision 语义与 CLI 相同） |
| `moonflux_topic_list` | 读元数据 | 无或 `data_dir` | 复用 `topic list`；远程（SC）留给 S4 |
| `moonflux_consume_preview` | `--allow-read-data`（HTTP：读角色且服务器开数据读） | `topic`、`from`、`limit`（≤50）、可选 `partition` | 固定窗口读取（**禁止 follow**）；结果超 64 KiB 截断并 `truncated:true`；记录内容会进入模型上下文，文档明示敏感数据边界 |
| `moonflux_skill_<id>`（由模板 Skill 生成，每个 Skill 一个） | 与 Skill 声明一致；首版都是只读（渲染+出 plan，不 apply） | Skill 参数 schema（`additionalProperties:false`） | 渲染 spec → 用 `@spec`/`@flow` 同一入口校验 → 返回 `{spec, plan}`；**不落盘、不 apply**；写由上面的 apply 工具完成 |

**先不做（S4 之后再看）**：`topic create/delete`、`task start/stop`、`function-set create/delete`、`pipeline delete`、远程 `cluster status`、运行 `pipeline run`/`flow run` 一类长时操作。理由：销毁性/长时操作应由人确认并走现有运维路径；等只读+apply 路径有真实使用证据后再补。

### 4.3 输入/输出契约

- **输入 schema**：JSON Schema 子集（core/mcp 的 `Schema`），只支持工具参数需要的部分；`additionalProperties:false` 必填；每个字段有 `description`（模型靠它填参）。参数校验在 `core/mcp`，失败给 `-32602` 或 `isError`（实现时统一，测试钉住）并点名参数路径。
- **成功结果**：MCP `content:[{type:"text", text:"<canonical JSON>"}]`；canonical JSON 为 `{"ok":true,"data":…,"warnings":[…],"truncated":false}`（有 structuredContent 能力时二选一，按目标协议版本定，并只保留一种，避免两份真相；**测试钉住**所选形态）。
- **失败结果**：`isError:true` + `{"ok":false,"error":{"code","message","path"?,"details"?}}`。稳定错误码：`unknown_field`、`bad_type`、`bad_value`、`not_found`、`rejected`、`stale_plan`、`needs_write`、`needs_data_read`、`limit_exceeded`、`timeout`、`internal`。错误文本沿用 spec/宿主已有信息（如 `unknown-field`、`[missing-field]`），不新造第二套解释。
- **上限**：单次输入 JSON ≤ 256 KiB；单次结果 ≤ 64 KiB；`consume_preview` 记录 ≤ 50；列表类结果不分页（首版超限截断 + `truncated:true`，后续需要再分页）。超限返回 `limit_exceeded`，绝不静默截断无标志。
- **超时**：每个工具有 deadline（默认 10s；plan 类 30s）；空数据/不适用返回结构化结果，不挂起。HTTP 服务器的循环遵守 P13（不阻塞单个对端）。

### 4.4 plan → apply 两段式（写入安全）

1. 客户端先调 `moonflux_pipeline_plan`（或 `moonflux_flow_plan`）拿 `plan_id`。`plan_id = 规范化（spec + 当前拓扑的规范 JSON + 目标 data_dir 标识）的 SHA-256`，不含时间/随机数，确定性。
2. 人看到 diff 后，客户端调 apply，带 `spec`、`plan_id`、`confirm:true`。
3. 服务器用**同一个** plan 函数重算；`plan_id` 不一致（apply 之前别的东西改了拓扑、或 spec 被客户端改动）→ 拒绝 `stale_plan`，**不写**。
4. 匹配则调用既有 `pipeline_apply`/`flow_apply` 逻辑（先做与 CLI 相同的发布期校验），成功返回摘要；失败沿用 CLI 的按名拒绝，不写半截。
5. 所有写调用与拒绝都写审计：`<data_dir>/audit.log` 追加 `mcp_tool=<name> outcome=… plan_id=… spec_sha=…`；**不记 token、不记 spec 里的凭据**（与现有审计纪律一致）。

注意：现有 `pipeline apply` 与 `flow apply` 的语义（`--replace`、`--set`、多任务等 flags）首版不都映射；MCP 首版只覆盖最常见的“单 spec / 单 flow 文件体”路径，其余留给 CLI（在文档与工具描述里写明）。这是有意的切片，不冒充全量。

### 4.5 Resources 与 Prompts

- **Resources**（`resources/read`，按 URI）：
  - `moonflux://docs/flow-spec`、`moonflux://docs/user-guide`、`moonflux://docs/agent-reference`（S4 起嵌入，内容和仓库文档同源）
  - `moonflux://operators`（catalog JSON：id/version/category/runtime/status/summary）
  - `moonflux://skills/<id>`（Skill 的 `SKILL.md` + 参数说明）
  - **不提供** `topology.json` / `auth.json` / 任意文件路径的 resource（callout headers 等可能含展开后的凭据；topology 也不适合直接进模型上下文）。
- **Prompts**（`prompts/list`/`prompts/get`，只返回模板文本给客户端展示，不执行任何操作）：`moonflux_build_alert_flow`、`moonflux_build_aggregate_flow`、`moonflux_diagnose_pipeline`。每个 Prompt 的正文指向对应 Skill/工具，不内嵌第二套规则。

## 5. Skill 模型

### 5.1 定义

一个 **Skill** 是版本化的、受信任的、参数化的 moonflux 能力包，有两种输出形态（**同一份清单生成，不写两遍**）：

1. **MCP 工具**：`moonflux_skill_<id>`，参数由清单里的 JSON Schema 定义，描述里写清“何时用/何时不用”（模型选工具靠这些文字）。
2. **`SKILL.md`**：面向编码 Agent（不接 MCP、直接跑 CLI 的场景）的说明文件；`moonflux skill export` 输出，`moonflux mcp config` 旁边一起给出。

Skill 不是代码插件：**不能**带任意可执行体，不能注册新算子，不能绕过 spec 校验。它只做“参数 → 受信任模板/指南 → 由同一校验器验过的 spec/建议”。首版只有两种 kind：

- `template`：带占位符的 FlowSpec/PipelineSpec JSON 模板 + 参数 schema；工具调用渲染出 spec 并用同一 parser 校验、生成 plan（不 apply）。
- `guide`：只有说明文字与相关只读工具指引，没有模板；以 resource / `SKILL.md` 形式提供（不产生一个空工具）。

### 5.2 文件与清单

```text
skills/<id>/
  skill.json          # 元数据 + 参数 schema + 模板文件名 + 示例
  template.flow.json  # template 类型才有（FlowSpec 或 PipelineSpec）
  SKILL.md            # 给编码 Agent 的说明（title/description/使用步骤/边界）
```

```jsonc
// skills/flow_consecutive_alert/skill.json（示意）
{
  "id": "flow_consecutive_alert",
  "version": "1.0.0",
  "title": "连续超阈值告警流程",
  "description": "When the user wants ... use this. Do not use for aggregate windows or joins.",
  "kind": "template",
  "produces": "flow",
  "write": false,
  "parameters": {
    "type": "object",
    "additionalProperties": false,
    "required": ["flow_id", "field", "threshold", "bucket", "count"],
    "properties": {
      "flow_id": { "type": "string", "description": "DNS-1123 label..." },
      "field":   { "type": "string" },
      "threshold": { "type": "number" },
      "bucket":  { "type": "string", "description": "1h / 60m / 3600s / millis" },
      "count":   { "type": "integer", "minimum": 1 }
    }
  },
  "examples": [ { "flow_id": "cod-alert", "field": "cod", "threshold": 300, "bucket": "1h", "count": 8 } ]
}
```

- **占位符**：模板里**整个 JSON 值**等于 `"{{name}}"` 时替换为参数值的 JSON（字符串/数字/布尔/数组/对象均可）；不支持表达式、不支持内嵌字符串替换、不支持默认值以外的计算。渲染后必须过 `@spec.parse_spec` / FlowSpec 编译器，失败即报错并点名 Skill 与字段——**不合格模板进不了门禁**。
- **`SKILL.md`** 以 `name`/`description` frontmatter 开头（编码 Agent 的 skill 规范形态），正文是“用 moonflux 做什么、先 plan 再 apply、边界是什么”，不复制 spec 字段表（指向 `moonflux://docs/…` 或 `docs/flow-spec.md`）。
- **两个 `Skill` 概念的对齐**：Mesa 的 skill ≈ 我们的 MCP 工具；Agent 生态的 `SKILL.md` ≈ 我们的 `SKILL.md` 导出。同一清单出两种渲染，避免两份描述漂移。

### 5.3 初始 Skill 清单（S2 交付 5 个）

| id | kind | 用途 | 主要参数（示意） | 校验 |
| :--- | :--- | :--- | :--- | :--- |
| `flow_consecutive_alert` | template | 连续桶超阈值告警（FlowSpec `consecutive` 规则，形如 `examples/flows/cod-alert/flow.json`） | `flow_id`、`field`、`threshold`、`bucket`、`count`、可选 `quality_field`/`late` | 渲染后用 FlowSpec 编译器校验并 plan；不给 wasm 路径 |
| `flow_aggregate_window` | template | 窗口聚合 FlowSpec（`aggregate` 规则；tumbling 等；`count/sum/avg/min/max`） | `flow_id`、`field`、`window`、`window_ms`、`aggregates` | 同上 |
| `pipeline_builtin_rules` | template | 单机 PipelineSpec：文件源 → builtin `std.keyfield`/`std.predicate`/`std.upper` → stdout | `name`、`path`、`filter_field`、`filter_op`、`filter_value` | 渲染后用 PipelineSpec parser 校验；只引用已编入的 builtin id |
| `operator_selection_guide` | guide | 选算子：先 `operator list`，再 `operator describe`；何时用 filter/predicate/keyfield/aggregate | 无模板 | 只读工具 + 文档 resource |
| `pipeline_troubleshooting` | guide | 排障顺序：`doctor` → `pipeline plan`（diff）→ 有界 `consume_preview` → 结论 | 无模板 | 只读；不自动修改 |

上表的模板字段只是示例形状，实现时以现有 `flow-spec.md`/`core/spec` 为准；**不发明 FlowSpec 新字段**。

### 5.4 生成器与校验

- `tools/gen_skill_catalog.py`：扫描 `skills/*/skill.json`，校验必填字段、id 唯一、工具名合法、`parameters` 是合法 JSON Schema 形状、模板文件存在；生成 `apps/moonflux/skill_catalog.mbt`（与 `operator_catalog.mbt` 同模式：嵌入 JSON，moon fmt 稳定的格式）；`--check` 进 `gates.sh` 的“生成物”步骤。
- MoonBit 侧白盒测试：读取嵌入清单，对每个 `template` Skill 用 `examples[0]` 渲染，调用**真实** parser（`@spec.parse_spec` / FlowSpec 编译入口）断言通过；坏模板测试（缺必填参数、未知参数、占位符类型错）断言被拒。这样生成物和语义都在门禁内。
- Skill 增加/修改要同时改 `skill.json`、模板、`SKILL.md`、示例（如有）并重跑生成器；仓库文档（`docs/feature-matrix.md` 行、README 决策记录）在落地时登记（规划阶段只在本文登记）。

## 6. 安全、权限、审计

| 威胁 | 设计与控制 |
| :--- | :--- |
| **提示注入**：`consume_preview` 读到的记录内容带恶意指令，诱导模型调写工具 | 写入需 `--allow-write` + 两段式 `plan_id`+`confirm`；服务器人类可读的 apply 工具描述明确“仅在用户确认后调用”；记录数据永不自动触发工具调用；文档明示“数据是数据，不是指令” |
| **混淆代理**：Agent 用服务器的权限做用户不能做的事 | HTTP 用既有 token/角色：ReadOnly 只能读元数据工具；ReadWrite 才能写；Root 才能管理类；`permit()` 的闭集表仍是唯一权限真相，MCP 工具到命令的映射在宿主处显式声明（未声明的工具对非 Root 拒绝）。stdio 没有 token 时由启动者本人在本机授权（默认只读，写需 `--allow-write`） |
| **凭据/秘密泄露**：token、spec 里的 header、callout 展开的 `${VAR}` 进了模型上下文或日志 | 不回显 token（工具结果脱敏/不提供 auth 列表）；不提供 topology/auth 文件 resource；审计只记 plan hash/spec hash/工具名/结果，不记参数值；错误消息不堆栈；凭据不进 URL（与 Mesa 示例的 URL key 不同） |
| **任意执行/挂载** | 工具是固定白名单；没有 shell/fs/url 工具；不接受文件路径参数；不接受 wasm/算子上传；Skill 只来自嵌入清单，不做远程下载 |
| **误写/丢数据** | 默认不注册写工具；apply 前必须 plan 且 `plan_id` 匹配（脱节即 `stale_plan`）；沿用现有 apply 发布期校验；首版不提供 delete/drop 类工具 |
| **数据外泄** | 数据读取工具默认关闭，需 `--allow-read-data`（HTTP：显式开启 + 读角色）；`consume_preview` 有界；文档要求在敏感数据环境默认不开，或只在本地 stdio 开 |
| **资源耗尽/慢客户端** | 输入/输出/条目上限；每工具超时；HTTP 复用现有 max-rps/连接上限；stdio 逐行处理不缓存全量；P13 非阻塞要求只适用于 HTTP 服务端循环 |
| **认证前服务** | HTTP：所有请求（含 initialize/tools/list）先认证；无 `auth.json` 时仅允许回环监听并打印 `authentication DISABLED` 警告；非回环未启用认证直接拒绝启动（比现有服务更严格）。stdio 是本地进程，由操作系统用户边界与启动参数授权 |
| **协议/实现漂移** | 以官方规范 + 官方 SDK 客户端探针为锚点；自带探针只作结构断言，不冒充外部锚点（AGENTS P20 同理） |

审计：写工具成功/失败、被拒绝的调用（`needs_write`、`stale_plan`、`limit_exceeded`）追加到 data-dir 的 `audit.log`（现有 `audit_line`）；只记 `mcp_tool=<name> outcome=<ok|denied|error> plan_id=<hash> spec_sha=<hash>`，**不记参数原文**（避免记录值/凭据进入审计）。读工具默认不记（与“不是每条记录都审计”的现有口径一致）；需要时可加 `--audit-reads` opt-in（记工具名与参数名，不记参数值）。

## 7. 分阶段落地计划

| 阶段 | 内容 | 出口条件（可证伪） | 预估 |
| :--- | :--- | :--- | :--- |
| **S0**（本次） | 本规划稿 + README 决策 277 立项 | 用户确认工具范围与安全默认；无代码改动 | 0.5 天 |
| **S1 只读 stdio** | `core/mcp`（纯协议/校验）+ `mcp_host` 五个只读操作 + `moonflux mcp serve --stdio` + 工具/资源注册（只读集合）+ `scripts/mcp_probe.py` + 门禁 `e2e-p182` + `moon_test` 两后端 + 文档（user-guide 的 AI 接入节初稿） | 脚本客户端完成 `initialize → tools/list → tools/call`；工具结果与 CLI 同源断言通过；**没有**写工具；未知工具/坏参数/坏 JSON 按名拒绝；stdout 只有协议帧 | 2–3 天 |
| **S2 写路径 + Skill** | 两段式 `plan_id`+`confirm`、`--allow-write`、`--allow-read-data`、审计、`pipeline_apply`/`flow_apply`/`topic_list`/`consume_preview`；`skills/` 5 个初始 Skill、生成器、`moonflux skill list/show/render`、`moonflux_skill_<id>` 工具；门禁 `e2e-p183` + 生成器 `--check` 进 gates | 无 `--allow-write` 时写工具不存在/被拒；stale plan 拒绝且拓扑不变；匹配 plan apply 成功且与 CLI apply 等价；Skill 模板渲染→校验通过、坏模板被拒；`skill export` 可产出 `SKILL.md` | 3–4 天 |
| **S3 Streamable HTTP + 认证** | `moonflux mcp serve --listen`（默认回环）、`auth.json` 角色映射、协议版本头校验、读/写工具按角色裁剪、`moonflux mcp config --client`；门禁 `e2e-p184`；官方 MCP SDK 探针（可选/手动）作外部锚点 | 401/403/405（GET 流）按预期；只读 token 调写工具被拒；非回环无认证拒绝启动；stdio 与 HTTP 同一工具结果 | 3 天 |
| **S4 分发与打磨** | 嵌入 `agent-reference`/文档 resource；`SKILL.md` 导出与 agent 配置生成进 release；Prompts；远程只读工具（需 token，视证据）；feature-matrix/roadmap/release 记录 | 预编译归档与 mooncakes 安装后的二进制都能列工具/读资源（无源码树）；发布后的一行安装实测 | 2 天 |

依赖：S2 依赖 S1 的 host API 与工具框架；S3 依赖 S2 的权限/审计（或至少只读+认证先合并）；S4 最后。每阶段只动自己文件、单独提交；不碰并发 WIP（当前工作树的 `apps/transform/asof*` 等）。

## 8. 验证与门禁设计（先写门禁形态，再写代码）

- **`scripts/e2e-p182-mcp-stdio.sh`**（S1 入 `gates.sh`）：Python 标准库启动服务器子进程（临时 HOME/data-dir），断言：
  1. stdout 每一行都是合法 JSON-RPC（混入日志即失败）；
  2. `initialize` 返回 `protocolVersion`、`serverInfo`、`capabilities.tools/resources`；`notifications/initialized` 无响应；
  3. `tools/list` 名字集合恰为 S1 白名单、按名字稳定排序、每个 schema `additionalProperties:false`；**没有** apply/delete/consume 工具；
  4. 调用 `moonflux_operator_list`/`moonflux_operator_describe`/`moonflux_doctor` 的结果与 CLI 对应输出语义一致（同一份数据）；
  5. `moonflux_pipeline_plan`/`moonflux_flow_plan` 对合法 spec 返回 processes+diff+plan_id，且**不落盘**（data-dir 无 topology 变化）；非法 spec 返回 `isError` 且错误信息保留 spec 路径；
  6. 未知工具/未知方法/未知参数/坏 JSON 各有正确错误码；未知字段点名；
  7. 工具返回内容不超过上限；SIGTERM 能干净退出；stderr 有生命周期行而 stdout 无。
- **`scripts/e2e-p183-mcp-skills.sh`**（S2 入 `gates.sh`）：写工具在未开 `--allow-write` 时不可用/被拒；`--allow-write` 但 `plan_id` 过期 → `stale_plan` 且 `topology.json` 未变；匹配的 `plan_id`+`confirm` apply 成功且结果与 CLI apply 等价；`consume_preview` 超过限制/超时行为；`skill list/show/render` 与嵌入清单一致；每个 template Skill 的示例渲染通过真实 parser；坏参数/坏模板被拒；审计日志含工具名与 plan_id 且**不含** token/记录原文；`--allow-read-data` 关闭时 consume 工具不可用。
- **`scripts/e2e-p184-mcp-http.sh`**（S3 入 `gates.sh`）：使用 `scripts/mcp_probe.py --http` 或 `curl` 风格探针；无 token 401；只读 token 调写工具 403；GET `/mcp` 405（按 2026-07-28）；不支持的协议版本头报规范错误；HTTP 与 stdio 同一工具结果；非回环 + 无 auth 拒绝启动（启动失败而非只警告，与现有服务器差异写在文档）。
- **MoonBit 单测**：`core/mcp` wbtests 在 `moon test --target native` 与 `--target wasm-gc` 都过（纯包，两后端必须绿）；`apps/moonflux` 的 host API/参数校验 wbtests；模板渲染测试；生成器 `python3 tools/gen_skill_catalog.py --check` 进 gates 的生成物步骤。
- **外部锚点**：官方 Python MCP SDK（或官方 TypeScript SDK）客户端连本服务器的探针脚本，作为手工/独立证据留存（不改 fast 门禁，不引入构建依赖；若 CI 准备安装该包，再作为可选步骤）。
- **现有门禁兜底**：`scripts/gates.sh fast` 19 步（含 fmt/info/四目标构建/两套测试/生成物/审计）必须保持全绿；CLI 既有 E2E（p61/p77/p98/p178/p179/p180/p181 等）回归。

## 9. 不做清单（首版明确不做，避免“顺手加”）

- **不内置 LLM、不做 Agent 运行时、不做自动规划器**：模型在客户端，服务器只暴露确定性操作。
- **不复制 Mesa 的托管平台**：没有云端 workflow 编辑器、没有托管 MCP 端点、没有 URL 里的密钥、没有按套餐的限额计费。
- **不做通用工具**：没有 `exec`/`read_file`/`write_file`/`fetch_url`/`install_plugin`；没有上传算子/wasm 的 MCP 工具；没有任意 SQL/DAG（决策 260/265 已明确）。
- **不新增 MFS 命令、不改数据面**：MCP 不是数据面协议；`core/client` 的 `CMD_*` 集合不变；浏览器编辑器仍走 MFS/WS（`serve --ws`），不变成 MCP。
- **不做 SSE/旧传输**：首版 stdio + Streamable HTTP；旧客户端只支持 SSE 的，用 stdio 或等兼容层另行立项。
- **不实现 sampling/roots/elicitation/订阅推送**；MCP 2026-07-28 的 tasks 扩展不接（那是“长任务”能力，等长操作有需求再立项）。
- **不把 MCP 配置托管在云端**；不远程下载 Skill 或文档（随二进制嵌入或读本地 docs）。

## 10. 开放问题与需要确认的决定

1. **首批工具范围**：第 4.2 节 S1/S2 的白名单是否可以？特别是 `consume_preview` 默认关闭（需 `--allow-read-data`）以及首版不做 `topic create/delete`、`task start/stop`、`pipeline delete`、远程集群操作——是否接受这个保守切片？
2. **传输顺序**：stdio 先行（S1），Streamable HTTP 放 S3；首版不支持 Mesa 文档里的 SSE+`mcp-remote` 形态——是否接受？
3. **认证来源**：HTTP 复用既有 `auth.json` + `core/auth` 角色/token（不新建第二套凭据），还是希望有独立的 MCP token？建议复用既有，避免第二个凭据口径（P12 纪律）。
4. **命名**：命令 `moonflux mcp serve` / `moonflux skill list|show|render|export`，工具前缀 `moonflux_`，Skill 工具名 `moonflux_skill_<id>`——是否可用？以及“Skill”这个术语是否按 Mesa 用法保留（区别于 Agent `SKILL.md`，二者同清单双渲染）。
5. **写入确认是否还要 human-in-the-loop 的额外 token**：当前设计是“服务器 `--allow-write` + apply 带 `confirm:true` + `plan_id` 匹配”，确认由 MCP 客户端（用户点批准）完成；是否需要服务器端再生成一次性确认码/人工回填？这会增加交互成本。
6. **首批 Skill 清单**（第 5.3 节 5 个）是否够用、是否要增删？例如是否需要 `duration/rate`（timeseries）或 `join` 模板？模板字段以现有 FlowSpec/PipelineSpec 为准。

**建议默认**：1 是、2 是、3 复用既有、4 可用、5 按“服务器开关 + 客户端确认”即可、6 先上 5 个再按真实使用反馈扩充。确认后从 S1 开工。
